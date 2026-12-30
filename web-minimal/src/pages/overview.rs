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

use std::collections::BTreeMap;

use leptos::{prelude::*, task::spawn_local};

use crate::{
    api::{self, Search, Stream},
    chart::{Bars, Sparkline},
    controls::{Problem, TimeControls},
    query::{Histogram, Level, Page, Range, count, level_field, megabytes, short, step_seconds},
    state::{Reply, load, now, state},
    time,
};

/// Every stream costs a search, which is a lot of work for a small server.
const MAX_STREAMS: usize = 20;

#[component]
fn Tile(name: &'static str, #[prop(into)] value: Signal<Option<String>>) -> impl IntoView {
    view! { <div class="tile"><span>{name}</span><b>{move || value.get().unwrap_or("–".into())}</b></div> }
}

#[component]
pub fn Overview() -> impl IntoView {
    let state = state();
    let org = state.org();
    let logs = load(move || {
        state.refreshes.track();
        Some(api::streams(org.get(), "logs"))
    });
    let metrics = load(move || {
        state.refreshes.track();
        Some(api::streams(org.get(), "metrics"))
    });
    let window = state.window();
    // the statistics change all the time, but only the names and fields need a new search
    let searches = Memo::new(move |_| {
        let mut streams = logs.value()?;
        streams.sort_by(|a, b| b.stats.doc_num.total_cmp(&a.stats.doc_num));
        let (start, end) = window.get();
        let searches = streams.into_iter().take(MAX_STREAMS).map(|stream| Search {
            org: org.get_untracked(),
            level: level_field(stream.fields()),
            stream: stream.name,
            where_clause: String::new(),
            start,
            end,
        });
        Some(searches.collect::<Vec<_>>())
    });
    let counts = RwSignal::new(BTreeMap::<String, Reply<Histogram>>::new());
    let newest = StoredValue::new(0u32);
    Effect::new(move || {
        let Some(searches) = searches.get() else {
            return;
        };
        newest.update_value(|n| *n += 1);
        let id = newest.get_value();
        let is_kept = |name: &String| searches.iter().any(|search| search.stream == *name);
        counts.update(|counts| counts.retain(|name, _| is_kept(name)));
        spawn_local(async move {
            // one after the other, for the same reason
            for search in searches {
                let Some(reply) = state.request(search.histogram()).await else {
                    return;
                };
                if newest.try_get_value() != Some(id) {
                    return;
                }
                counts.update(|counts| {
                    counts.insert(search.stream, reply);
                });
            }
        });
    });
    let sum = Memo::new(move |_| {
        let (start, end) = window.get();
        let mut sum = Histogram::new(start, end, step_seconds(start, end));
        counts.with(|counts| {
            let same = (sum.start, sum.step);
            let current = counts
                .values()
                .flatten()
                .filter(|h| (h.start, h.step) == same);
            current.for_each(|histogram| sum.merge(histogram));
        });
        sum
    });
    let of_streams = |list: Option<Vec<Stream>>, get: fn(&Stream) -> f64| {
        list.map(|list| list.iter().map(get).sum::<f64>())
    };
    let is_counted = move || counts.with(|counts| !counts.is_empty());
    let tile = move |level: Level| {
        Signal::derive(move || is_counted().then(|| short(sum.with(|sum| sum.total(level)))))
    };
    let stored = move || {
        let size = |stream: &Stream| stream.stats.compressed_size + stream.stats.index_size;
        let size = of_streams(logs.value(), size)? + of_streams(metrics.value(), size)?;
        Some(megabytes(size))
    };
    let records = Signal::derive(move || is_counted().then(|| short(sum.with(Histogram::sum))));
    let metric_count = move || Some(count(metrics.value()?.len() as f64));
    let pick = move |start, end| state.go(|view| view.range = Range::Between(start, end));
    let rows = move || {
        let mut streams = logs.value().unwrap_or_default();
        streams.sort_by(|a, b| b.stats.doc_num.total_cmp(&a.stats.doc_num));
        let hidden = streams.len().saturating_sub(MAX_STREAMS);
        streams.truncate(MAX_STREAMS);
        let rows = streams.into_iter().map(|stream| {
            view! { <StreamRow reply=counts.with(|c| c.get(&stream.name).cloned()) stream /> }
        });
        (rows.collect_view(), (hidden > 0).then(|| view! {
            <tr><td colspan="7">{hidden} " more streams are not counted here. Search them on the Logs page."</td></tr>
        }))
    };
    let is_empty = move || logs.value().is_some_and(|list| list.is_empty());
    let problem = Signal::derive(move || logs.error().or(metrics.error()));
    view! {
        <div class="controls"><TimeControls /></div>
        <Problem text=problem />
        <div class="tiles">
            <Tile name="Log records in this range" value=records />
            <Tile name="Errors" value=tile(Level::Error) />
            <Tile name="Warnings" value=tile(Level::Warning) />
            <Tile name="Metrics" value=Signal::derive(metric_count) />
            <Tile name="Saved data" value=Signal::derive(stored) />
        </div>
        <section>
            <h2>"Log records over time"</h2>
            <Bars histogram=sum on_pick=pick />
        </section>
        <section>
            <h2>"Log streams"</h2>
            <Show when=move || !is_empty() fallback=|| view! { <p>"No logs have arrived yet."</p> }>
                <div class="scroll">
                    <table>
                        <thead>
                            <tr>
                                <th>"Stream"</th>
                                <th>"In this range"</th>
                                <th class="number">"Records"</th>
                                <th class="number">"Errors"</th>
                                <th class="number">"Warnings"</th>
                                <th class="number">"Saved in total"</th>
                                <th>"Last saved record"</th>
                            </tr>
                        </thead>
                        <tbody>{rows}</tbody>
                    </table>
                </div>
            </Show>
        </section>
    }
}

#[component]
fn StreamRow(stream: Stream, reply: Option<Reply<Histogram>>) -> impl IntoView {
    let state = state();
    let name = stream.name.clone();
    let open = move |_| {
        state.go(|view| {
            view.page = Page::Logs;
            view.stream = name.clone();
            view.search.clear();
        });
    };
    let last = match stream.stats.doc_time_max {
        0 => "–".to_string(),
        time => time::ago(time, now()),
    };
    let counts = match reply {
        Some(Ok(h)) => {
            let numbers = [h.sum(), h.total(Level::Error), h.total(Level::Warning)];
            let numbers = numbers.map(|n| view! { <td class="number">{count(n)}</td> });
            view! { <td><Sparkline histogram=h /></td>{numbers} }.into_any()
        }
        Some(Err(message)) => view! { <td colspan="4" class="problem">{message}</td> }.into_any(),
        None => view! { <td colspan="4">"Counting…"</td> }.into_any(),
    };
    view! {
        <tr>
            <td><button type="button" class="link" on:click=open>{stream.name}</button></td>
            {counts}
            <td class="number">{count(stream.stats.doc_num)}</td>
            <td>{last}</td>
        </tr>
    }
}
