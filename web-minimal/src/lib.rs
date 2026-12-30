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

//! A small web UI for OpenObserve: counts, simple graphs, log search and metrics. It is made for
//! edge clusters, where the full UI in `web/` is most of the server's size.

use leptos::{prelude::*, task::spawn_local};
use wasm_bindgen::prelude::wasm_bindgen;

mod api;
#[cfg(feature = "edge")]
#[path = "edge.rs"]
mod backend;
#[cfg(not(feature = "edge"))]
#[path = "sql.rs"]
mod backend;
mod chart;
mod controls;
mod pages;
mod query;
mod state;
mod time;

use pages::{login::LoginPage, logs::Logs, metrics::Metrics, overview::Overview};
use query::Page;
use state::{Login, State, state};

#[wasm_bindgen(start)]
pub fn main() {
    if let Some(element) = document().get_element_by_id("loading") {
        element.remove();
    }
    leptos::mount::mount_to_body(App);
}

/// Asks who is logged in, and picks an organization if the address has none.
pub fn check_login(state: State) {
    spawn_local(async move {
        let Some(reply) = state.request(api::organizations()).await else {
            return;
        };
        match reply {
            Ok(orgs) => {
                let org = state.view.with_untracked(|view| view.org.clone());
                if !orgs.iter().any(|o| o.identifier == org) {
                    let default = orgs.iter().find(|o| o.identifier == "default");
                    let first = default.or(orgs.first()).map(|o| o.identifier.clone());
                    state.fill_in(|view| view.org = first.unwrap_or_default());
                }
                state.login.set(Login::In(orgs));
            }
            Err(message) => state.login.set(Login::Failed(message)),
        }
    });
}

#[component]
fn App() -> impl IntoView {
    let state = State::new();
    provide_context(state);
    check_login(state);
    move || match state.login.get() {
        Login::Checking => view! { <p class="center">"Loading…"</p> }.into_any(),
        Login::Failed(message) => view! {
            <div class="center">
                <p class="problem" role="alert">{message}</p>
                <button type="button" on:click=move |_| check_login(state)>"Try again"</button>
            </div>
        }
        .into_any(),
        Login::Out => view! { <LoginPage /> }.into_any(),
        Login::In(orgs) => view! { <Main orgs /> }.into_any(),
    }
}

#[component]
fn Main(orgs: Vec<api::Org>) -> impl IntoView {
    let state = state();
    let page = state.page();
    let problem = RwSignal::new(None::<String>);
    let tabs = Page::ALL.into_iter().map(|tab| {
        let is_open = move || (page.get() == tab).then_some("page");
        view! {
            <button type="button" aria-current=is_open on:click=move |_| state.go(|view| view.page = tab)>
                {tab.name()}
            </button>
        }
    });
    let log_out = move |_| {
        spawn_local(async move {
            match state.request(api::log_out()).await {
                Some(Err(message)) => problem.set(Some(message)),
                _ => state.login.set(Login::Out),
            }
        });
    };
    let org_picker = (orgs.len() > 1).then(|| {
        let org = state.org();
        let options = orgs.into_iter().map(|o| {
            let id = o.identifier.clone();
            view! { <option value=o.identifier selected=move || org.get() == id>{o.name}</option> }
        });
        let pick = move |event: leptos::ev::Event| {
            state.go(|view| {
                view.org = event_target_value(&event);
                view.stream.clear();
                view.search.clear();
                view.promql.clear();
            });
        };
        view! { <select aria-label="Organization" on:change=pick>{options.collect_view()}</select> }
    });
    view! {
        <header>
            <strong>"OpenObserve"</strong>
            <nav>{tabs.collect_view()}</nav>
            <span class="space"></span>
            {org_picker}
            <button type="button" on:click=log_out>"Log out"</button>
        </header>
        <main>
            {move || problem.get().map(|text| view! { <p class="problem" role="alert">{text}</p> })}
            {move || match page.get() {
                Page::Overview => view! { <Overview /> }.into_any(),
                Page::Logs => view! { <Logs /> }.into_any(),
                Page::Metrics => view! { <Metrics /> }.into_any(),
            }}
        </main>
    }
}
