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

use leptos::{ev::SubmitEvent, prelude::*};

use crate::{
    api::{self, Series},
    chart::{Line, LineChart, Lines, MAX_LINES},
    controls::{Problem, TimeControls},
    query::{SECOND, default_promql, metric_step, short},
    state::{load, state},
};

const MAX_ROWS: usize = 100;

fn to_lines(series: Vec<Series>, start: i64, end: i64) -> Lines {
    let lines = series.into_iter().map(|series| Line {
        name: series.name(),
        points: series.points(),
    });
    let mut lines: Vec<Line> = lines.filter(|line| !line.points.is_empty()).collect();
    let last = |line: &Line| line.points.last().map_or(0.0, |point| point.1);
    lines.sort_by(|a, b| last(b).total_cmp(&last(a)));
    // by name, so that a refresh does not give the lines other colors
    let drawn = lines.len().min(MAX_LINES);
    lines[..drawn].sort_by(|a, b| a.name.cmp(&b.name));
    Lines {
        start: start / SECOND,
        end: end / SECOND,
        step: metric_step(start, end),
        lines,
    }
}

#[component]
pub fn Metrics() -> impl IntoView {
    let state = state();
    let org = state.org();
    let promql = state.field(|view| view.promql.clone());
    let metrics = load(move || Some(api::streams(org.get(), "metrics")));
    let window = state.window();
    let result = load(move || {
        let promql = promql.get();
        let (start, end) = window.get();
        let org = org.get();
        (!promql.is_empty()).then_some(async move {
            let series = api::metric(org, promql, start, end).await?;
            Ok(to_lines(series, start, end))
        })
    });

    let input = RwSignal::new(String::new());
    Effect::new(move || input.set(promql.get()));
    let submit = move |event: SubmitEvent| {
        event.prevent_default();
        if input.get_untracked() == promql.get_untracked() {
            state.refresh();
        }
        state.go(|view| view.promql = input.get_untracked().trim().to_string());
    };
    let select = NodeRef::<leptos::html::Select>::new();
    let pick = move |event: leptos::ev::Event| {
        let name = event_target_value(&event);
        let list = metrics.value().unwrap_or_default();
        let info = list
            .into_iter()
            .find(|s| s.name == name)
            .and_then(|s| s.metrics_meta);
        let kind = info.and_then(|info| Some(info.metric_type.as_str()?.to_string()));
        if !name.is_empty() {
            let promql = default_promql(&name, &kind.unwrap_or_default());
            state.go(|view| view.promql = promql);
            // the query may be changed from here on, so no metric stays picked
            if let Some(select) = select.get_untracked() {
                select.set_value("");
            }
        }
    };
    let options = move || {
        let names = metrics
            .value()
            .unwrap_or_default()
            .into_iter()
            .map(|s| s.name);
        names
            .map(|name| view! { <option value=name.clone()>{name.clone()}</option> })
            .collect_view()
    };
    let lines = Signal::derive(move || result.value().unwrap_or_default());
    let drawn = Signal::derive(move || {
        let mut lines = lines.get();
        lines.lines.truncate(MAX_LINES);
        lines
    });
    let note = move || {
        let count = lines.with(|lines| lines.lines.len());
        (count > MAX_LINES).then(|| {
            view! { <p>{format!("The graph shows the {MAX_LINES} series with the highest last value, of {count}.")}</p> }
        })
    };
    let rows = move || {
        let lines = lines.get().lines.into_iter().take(MAX_ROWS).enumerate();
        let rows = lines.map(|(index, line)| {
            let values = || line.points.iter().map(|point| point.1);
            let last = values().next_back().unwrap_or_default();
            let numbers = [
                last,
                values().fold(f64::MAX, f64::min),
                values().fold(f64::MIN, f64::max),
            ];
            let key = (index < MAX_LINES).then(|| view! { <i class=format!("line s{index}")></i> });
            let numbers = numbers.map(|n| view! { <td class="number">{short(n)}</td> });
            view! { <tr><td>{key}{line.name}</td>{numbers}</tr> }
        });
        rows.collect_view()
    };
    let has_lines = Memo::new(move |_| lines.with(|lines| !lines.lines.is_empty()));
    let empty = move || {
        let text = if promql.get().is_empty() {
            match metrics.value().is_some_and(|list| list.is_empty()) {
                true => "No metrics have arrived yet.",
                false => "Pick a metric, or write a PromQL query.",
            }
        } else if result.is_loading.get() && result.value().is_none() {
            "Loading…"
        } else if result.error().is_some() {
            ""
        } else {
            "Nothing was found in this time range."
        };
        view! { <p>{text}</p> }
    };
    view! {
        <form class="controls" on:submit=submit>
            <select aria-label="Metric" node_ref=select on:change=pick>
                <option value="">"Pick a metric"</option>
                {options}
            </select>
            <input type="search" aria-label="PromQL query" placeholder="PromQL query" bind:value=input />
            <button class="primary">"Run"</button>
            <TimeControls />
        </form>
        <Problem text=Signal::derive(move || result.error().or(metrics.error())) />
        <section class:waiting=move || result.is_loading.get()>
            <Show when=move || has_lines.get() fallback=empty>
                <LineChart data=drawn />
                {note}
                <div class="scroll">
                    <table>
                        <thead>
                            <tr>
                                <th>"Series"</th>
                                <th class="number">"Last"</th>
                                <th class="number">"Lowest"</th>
                                <th class="number">"Highest"</th>
                            </tr>
                        </thead>
                        <tbody>{rows}</tbody>
                    </table>
                </div>
            </Show>
        </section>
    }
}
