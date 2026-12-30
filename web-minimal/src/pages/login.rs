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

use crate::{
    api::{self, Error},
    check_login,
    state::state,
};

#[component]
pub fn LoginPage() -> impl IntoView {
    let state = state();
    let name = RwSignal::new(String::new());
    let password = RwSignal::new(String::new());
    let is_waiting = RwSignal::new(false);
    let problem = RwSignal::new(None::<String>);
    let submit = move |event: SubmitEvent| {
        event.prevent_default();
        is_waiting.set(true);
        problem.set(None);
        spawn_local(async move {
            let name = name.get_untracked().trim().to_string();
            let reply = api::log_in(name, password.get_untracked()).await;
            is_waiting.set(false);
            match reply {
                Ok(()) => check_login(state),
                Err(Error::LoggedOut) => problem.set(Some("Wrong email or password".into())),
                Err(Error::Message(message)) => problem.set(Some(message)),
            }
        });
    };
    view! {
        <form class="login center" on:submit=submit>
            <h1>"OpenObserve"</h1>
            <label>"Email" <input type="text" name="username" autocomplete="username" required bind:value=name /></label>
            <label>
                "Password"
                <input type="password" name="password" autocomplete="current-password" required bind:value=password />
            </label>
            <button class="primary" disabled=is_waiting>"Log in"</button>
            {move || problem.get().map(|text| view! { <p class="problem" role="alert">{text}</p> })}
        </form>
    }
}
