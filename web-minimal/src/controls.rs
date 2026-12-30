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

//! The time range, the refresh, and messages, as on every page.

use leptos::prelude::*;

use crate::{
    query::Range,
    state::{now, state},
    time,
};

const LAST: [(i64, &str); 7] = [
    (900, "Last 15 minutes"),
    (3600, "Last hour"),
    (6 * 3600, "Last 6 hours"),
    (86_400, "Last 24 hours"),
    (3 * 86_400, "Last 3 days"),
    (7 * 86_400, "Last 7 days"),
    (30 * 86_400, "Last 30 days"),
];
const REFRESH: [(u32, &str); 4] = [
    (0, "No auto refresh"),
    (10, "Every 10 seconds"),
    (60, "Every minute"),
    (300, "Every 5 minutes"),
];

#[component]
pub fn TimeControls() -> impl IntoView {
    let state = state();
    let range = state.field(|view| view.range);
    let is_custom = move || match range.get() {
        Range::Last(seconds) => !LAST.iter().any(|(last, _)| *last == seconds),
        Range::Between(..) => true,
    };
    let last = LAST.map(|(seconds, name)| {
        let is_selected = move || range.get() == Range::Last(seconds);
        view! { <option value=seconds.to_string() selected=is_selected>{name}</option> }
    });
    let pick = move |event: leptos::ev::Event| {
        let range = match event_target_value(&event).parse() {
            Ok(seconds) => Range::Last(seconds),
            Err(_) => {
                let (start, end) = range.get_untracked().resolve(now());
                Range::Between(start, end)
            }
        };
        state.go(|view| view.range = range);
    };
    let between = move || {
        let Range::Between(start, end) = range.get() else {
            return None;
        };
        let set = move |text: String, is_start: bool| {
            let Some(time) = time::from_input(&text) else {
                return;
            };
            let (start, end) = if is_start { (time, end) } else { (start, time) };
            if start < end {
                state.go(|view| view.range = Range::Between(start, end));
            }
        };
        Some(view! {
            <input type="datetime-local" step="1" aria-label="From" prop:value=time::to_input(start)
                on:change=move |event| set(event_target_value(&event), true) />
            <input type="datetime-local" step="1" aria-label="To" prop:value=time::to_input(end)
                on:change=move |event| set(event_target_value(&event), false) />
        })
    };
    let refresh = REFRESH.map(|(seconds, name)| {
        let is_selected = move || state.refresh_seconds.get() == seconds;
        view! { <option value=seconds.to_string() selected=is_selected>{name}</option> }
    });
    let pick_refresh = move |event: leptos::ev::Event| {
        let seconds = event_target_value(&event).parse().unwrap_or(0);
        state.refresh_seconds.set(seconds);
    };
    view! {
        <select aria-label="Time range" on:change=pick>
            {last}
            <option value="custom" selected=is_custom>"Custom range"</option>
        </select>
        {between}
        <button type="button" on:click=move |_| state.refresh()>"Refresh"</button>
        <select aria-label="Auto refresh" on:change=pick_refresh>{refresh}</select>
    }
}

#[component]
pub fn Problem(#[prop(into)] text: Signal<Option<String>>) -> impl IntoView {
    move || {
        text.get()
            .map(|text| view! { <p class="problem" role="alert">{text}</p> })
    }
}
