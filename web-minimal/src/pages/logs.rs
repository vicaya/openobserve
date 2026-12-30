// Copyright 2026 OpenObserve Inc.
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <http://www.gnu.org/licenses/>.

use leptos::{ev::SubmitEvent, prelude::*, task::spawn_local};
use serde_json::Value;

use crate::{
    api::{self, PAGE_SIZE, Search},
    chart::Bars,
    controls::{Problem, TimeControls},
    query::{Histogram, Level, Range, count, filter_term, level_field, step_seconds, where_clause},
    state::{load, state},
    time,
};

const TIME: &str = "_timestamp";
const MESSAGE_FIELDS: [&str; 7] = ["message", "msg", "log", "body", "content", "event", "error"];

#[component]
pub fn Logs() -> impl IntoView {
    let state = state();
    let org = state.org();
    let stream = state.field(|view| view.stream.clone());
    let search_text = state.field(|view| view.search.clone());
    let streams = load(move || {
        state.refreshes.track();
        Some(api::streams(org.get(), "logs"))
    });
    Effect::new(move || {
        let Some(list) = streams.value() else {
            return;
        };
        if stream.get().is_empty()
            && let Some(first) = list
                .iter()
                .max_by(|a, b| a.stats.doc_num.total_cmp(&b.stats.doc_num))
        {
            state.fill_in(|view| view.stream = first.name.clone());
        }
    });
    let fields = Memo::new(move |_| {
        let list = streams.value()?;
        let found = list.iter().find(|s| s.name == stream.get())?;
        Some(found.fields().to_vec())
    });
    let window = state.window();
    let search = Memo::new(move |_| {
        let (start, end) = window.get();
        let fields = fields.get()?;
        Some(Search {
            org: org.get(),
            stream: stream.get(),
            where_clause: where_clause(&search_text.get(), &fields),
            level: level_field(&fields),
            start,
            end,
        })
    });
    let histogram = load(move || {
        search
            .get()
            .map(|search| async move { search.histogram().await })
    });
    let first_rows = load(move || {
        let search = search.get()?;
        Some(async move { Ok((search.rows(0).await?, search)) })
    });

    // rows below the first page, and whether there are more
    let more_rows = RwSignal::new(Vec::<Value>::new());
    let has_more = RwSignal::new(false);
    let is_loading_more = RwSignal::new(false);
    let more_problem = RwSignal::new(None::<String>);
    Effect::new(move || {
        let count = first_rows.value().map_or(0, |(rows, _)| rows.len());
        more_rows.set(vec![]);
        more_problem.set(None);
        is_loading_more.set(false);
        has_more.set(count == PAGE_SIZE);
    });
    let load_more = move |_| {
        let Some((rows, search)) = first_rows.value() else {
            return;
        };
        let from = rows.len() + more_rows.with_untracked(Vec::len);
        is_loading_more.set(true);
        spawn_local(async move {
            let reply = state.request(search.rows(from)).await;
            // a new search may have replaced these rows
            let current = first_rows.reply.try_with_untracked(|reply| match reply {
                Some(Ok((_, current))) => *current == search,
                _ => false,
            });
            if current != Some(true) {
                return;
            }
            is_loading_more.set(false);
            match reply {
                Some(Ok(rows)) => {
                    has_more.set(rows.len() == PAGE_SIZE);
                    more_rows.update(|all| all.extend(rows));
                }
                Some(Err(message)) => more_problem.set(Some(message)),
                None => {}
            }
        });
    };

    let input = RwSignal::new(String::new());
    Effect::new(move || input.set(search_text.get()));
    let submit = move |event: SubmitEvent| {
        event.prevent_default();
        if input.get_untracked() == search_text.get_untracked() {
            state.refresh();
        }
        state.go(|view| view.search = input.get_untracked());
    };
    let options = move || {
        let mut names: Vec<String> = streams
            .value()
            .unwrap_or_default()
            .into_iter()
            .map(|s| s.name)
            .collect();
        let current = stream.get();
        if !current.is_empty() && !names.contains(&current) {
            names.push(current.clone());
        }
        let options = names.into_iter().map(|name| {
            view! { <option value=name.clone() selected=name == current>{name.clone()}</option> }
        });
        options.collect_view()
    };
    let pick_stream = move |event: leptos::ev::Event| {
        state.go(|view| view.stream = event_target_value(&event));
    };
    let shown = Signal::derive(move || {
        histogram.value().unwrap_or_else(|| {
            let (start, end) = window.get();
            Histogram::new(start, end, step_seconds(start, end))
        })
    });
    let total = move || match (histogram.value(), histogram.error()) {
        (Some(h), _) => format!("{} records", count(h.sum())),
        (None, Some(_)) => String::new(),
        (None, None) => "Counting…".to_string(),
    };
    let pick_time = move |start, end| state.go(|view| view.range = Range::Between(start, end));
    let level = Signal::derive(move || search.with(|search| search.as_ref()?.level.clone()));
    let rows = move || {
        let rows = first_rows.value().map(|(rows, _)| rows).unwrap_or_default();
        rows.into_iter()
            .map(|record| view! { <Row record level /> })
            .collect_view()
    };
    let is_waiting = move || first_rows.is_loading.get() || histogram.is_loading.get();
    let empty = move || {
        let no_streams = streams.value().is_some_and(|list| list.is_empty());
        let no_rows = first_rows.value().is_some_and(|(rows, _)| rows.is_empty());
        let is_missing = !no_streams && streams.value().is_some() && fields.with(Option::is_none);
        let text = if no_streams {
            "No logs have arrived yet."
        } else if is_missing {
            "This stream does not exist."
        } else if no_rows {
            "Nothing was found in this time range."
        } else {
            return None;
        };
        Some(view! { <p>{text}</p> })
    };
    view! {
        <form class="controls" on:submit=submit>
            <select aria-label="Stream" on:change=pick_stream>{options}</select>
            <input
                type="search"
                aria-label="Search"
                placeholder="timeout -debug level=error code>=500"
                bind:value=input
            />
            <button class="primary">"Search"</button>
            <TimeControls />
        </form>
        <Problem text=Signal::derive(move || streams.error().or(first_rows.error()).or(histogram.error())) />
        <section class:waiting=is_waiting aria-busy=move || is_waiting().to_string()>
            <h2>{total}</h2>
            <Bars histogram=shown on_pick=pick_time />
        </section>
        <section class="rows" class:waiting=move || first_rows.is_loading.get()>
            {rows}
            <For each=move || more_rows.get().into_iter().enumerate() key=|(index, _)| *index let((_, record))>
                <Row record level />
            </For>
            {empty}
            <Problem text=more_problem />
            <Show when=move || has_more.get()>
                <button type="button" disabled=is_loading_more on:click=load_more>"Show more"</button>
            </Show>
        </section>
    }
}

fn text_of(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        value => value.to_string(),
    }
}

fn message_of(record: &Value) -> String {
    let text = |name: &&str| {
        record
            .get(*name)
            .and_then(Value::as_str)
            .filter(|text| !text.is_empty())
    };
    match MESSAGE_FIELDS.iter().find_map(text) {
        Some(text) => text.to_string(),
        None => {
            let fields = record
                .as_object()
                .into_iter()
                .flatten()
                .filter(|(name, _)| *name != TIME);
            let fields = fields.map(|(name, value)| format!("{name}={}", text_of(value)));
            fields.collect::<Vec<_>>().join(" ")
        }
    }
}

#[component]
fn Row(record: Value, level: Signal<Option<String>>) -> impl IntoView {
    let is_open = RwSignal::new(false);
    let time = record.get(TIME).and_then(Value::as_i64).map(time::full);
    let level_name = level.with_untracked(|field| {
        let name = record.get(field.as_deref()?)?.as_str()?;
        (!name.is_empty()).then(|| name.to_string())
    });
    let class = Level::parse(level_name.as_deref().unwrap_or_default()).class();
    let message = message_of(&record);
    let record = StoredValue::new(record);
    let details = move || is_open.get().then(|| view! { <Details record /> });
    view! {
        <div class="row">
            <button
                type="button"
                aria-expanded=move || is_open.get().to_string()
                on:click=move |_| is_open.update(|open| *open = !*open)
            >
                <time>{time}</time>
                <span class="level">{level_name.map(|name| view! { <i class=class></i>{name} })}</span>
                <span class="message">{message}</span>
            </button>
            {details}
        </div>
    }
}

/// All fields of a record. A click adds one to the search.
#[component]
fn Details(record: StoredValue<Value>) -> impl IntoView {
    let state = state();
    let add = move |name: &str, value: &str, exclude: bool| {
        let term = filter_term(name, value, exclude);
        state.go(|view| view.search = format!("{} {term}", view.search).trim().to_string());
    };
    let rows = record.with_value(|record| {
        let fields = record.as_object().into_iter().flatten().filter(|(_, value)| !value.is_null());
        let rows = fields.map(|(name, value)| {
            let text = StoredValue::new((name.clone(), text_of(value)));
            let button = move |label: &'static str, exclude: bool| {
                let click = move |_| text.with_value(|(name, value)| add(name, value, exclude));
                view! { <button type="button" on:click=click>{label}</button> }
            };
            let buttons = (name != TIME && !value.is_object() && !value.is_array())
                .then(|| view! { {button("Only", false)} {button("Without", true)} });
            view! { <tr><th>{name.clone()}</th><td>{text_of(value)}</td><td class="number">{buttons}</td></tr> }
        });
        rows.collect_view()
    });
    view! { <table class="details"><tbody>{rows}</tbody></table> }
}
