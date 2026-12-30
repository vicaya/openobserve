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

//! What all pages share.

use std::future::Future;

use gloo_timers::future::TimeoutFuture;
use leptos::{prelude::*, task::spawn_local};
use wasm_bindgen::JsValue;

use crate::{
    api::{Error, Org, Result},
    query::{Page, Range, SECOND, View},
};

#[derive(Clone, Debug)]
pub enum Login {
    Checking,
    Failed(String),
    Out,
    In(Vec<Org>),
}

#[derive(Clone, Copy)]
pub struct State {
    pub view: RwSignal<View>,
    pub login: RwSignal<Login>,
    /// Counts the refreshes, by hand or by the timer.
    pub refreshes: RwSignal<u32>,
    pub refresh_seconds: RwSignal<u32>,
    pending: RwSignal<u32>,
}

pub fn state() -> State {
    expect_context()
}

pub fn now() -> i64 {
    js_sys::Date::now() as i64 * 1000
}

fn hash() -> String {
    let hash = window().location().hash().unwrap_or_default();
    hash.trim_start_matches('#').to_string()
}

impl State {
    pub fn new() -> Self {
        let state = Self {
            view: RwSignal::new(View::decode(&hash())),
            login: RwSignal::new(Login::Checking),
            refreshes: RwSignal::new(0),
            refresh_seconds: RwSignal::new(0),
            pending: RwSignal::new(0),
        };
        let listener = window_event_listener(leptos::ev::hashchange, move |_| {
            let view = View::decode(&hash());
            if view != state.view.get_untracked() {
                state.view.set(view);
            }
        });
        on_cleanup(move || listener.remove());
        spawn_local(state.refresh_by_timer());
        state
    }

    async fn refresh_by_timer(self) {
        let mut waited = 0;
        loop {
            TimeoutFuture::new(1000).await;
            waited += 1;
            let seconds = self.refresh_seconds.get_untracked();
            // a slow server must not get more searches than it can answer
            // and an open record must not close while someone reads it
            let is_open = document().query_selector(".row [aria-expanded=true]");
            let is_idle = self.pending.get_untracked() == 0
                && !document().hidden()
                && !matches!(is_open, Ok(Some(_)));
            if seconds > 0 && waited >= seconds && is_idle {
                waited = 0;
                self.refresh();
            }
        }
    }

    pub fn refresh(self) {
        self.refreshes.update(|n| *n += 1);
    }

    /// Changes the view and its address. The browser's back button undoes it.
    pub fn go(self, change: impl FnOnce(&mut View)) {
        let mut view = self.view.get_untracked();
        change(&mut view);
        if view != self.view.get_untracked() {
            self.view.set(view.clone());
            let _ = window().location().set_hash(&view.encode());
        }
    }

    /// Like [`Self::go`], for a choice the user did not make.
    pub fn fill_in(self, change: impl FnOnce(&mut View)) {
        let mut view = self.view.get_untracked();
        change(&mut view);
        let address = format!("#{}", view.encode());
        self.view.set(view);
        let history = window().history();
        let _ = history.map(|h| h.replace_state_with_url(&JsValue::NULL, "", Some(&address)));
    }

    pub fn field<T: PartialEq + Send + Sync + 'static>(self, get: fn(&View) -> T) -> Memo<T> {
        Memo::new(move |_| self.view.with(get))
    }

    pub fn page(self) -> Memo<Page> {
        self.field(|view| view.page)
    }

    pub fn org(self) -> Memo<String> {
        self.field(|view| view.org.clone())
    }

    /// The range at this moment. It is taken again at every refresh.
    pub fn window(self) -> Memo<(i64, i64)> {
        let range = self.field(|view| view.range);
        Memo::new(move |_| {
            self.refreshes.track();
            let (start, end) = range.get().resolve(now());
            // whole seconds, because the metrics API takes no less
            let end = match range.get() {
                Range::Last(_) => end / SECOND * SECOND + SECOND,
                Range::Between(..) => end,
            };
            (start, end)
        })
    }

    /// Runs a request, and shows the login page when the server asks for it.
    pub async fn request<T>(self, request: impl Future<Output = Result<T>>) -> Option<Reply<T>> {
        self.pending.update(|n| *n += 1);
        let result = request.await;
        self.pending.update(|n| *n -= 1);
        match result {
            Ok(value) => Some(Ok(value)),
            Err(Error::Message(message)) => Some(Err(message)),
            Err(Error::LoggedOut) => {
                self.login.set(Login::Out);
                None
            }
        }
    }
}

/// A value, or the message why there is none.
pub type Reply<T> = std::result::Result<T, String>;

/// The newest reply to a request that runs again whenever a signal in it changes. The previous
/// reply stays until then.
pub struct Loaded<T: Send + Sync + 'static> {
    pub reply: RwSignal<Option<Reply<T>>>,
    pub is_loading: RwSignal<bool>,
}

impl<T: Send + Sync + 'static> Clone for Loaded<T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T: Send + Sync + 'static> Copy for Loaded<T> {}

pub fn load<T, F>(request: impl Fn() -> Option<F> + 'static) -> Loaded<T>
where
    T: Send + Sync + 'static,
    F: Future<Output = Result<T>> + 'static,
{
    let state = state();
    let loaded = Loaded {
        reply: RwSignal::new(None),
        is_loading: RwSignal::new(false),
    };
    let newest = StoredValue::new(0u32);
    Effect::new(move || {
        let Some(request) = request() else {
            return;
        };
        newest.update_value(|n| *n += 1);
        let id = newest.get_value();
        loaded.is_loading.set(true);
        spawn_local(async move {
            let reply = state.request(request).await;
            // the page may be gone, or a newer request may run
            if newest.try_get_value() == Some(id) {
                loaded.is_loading.set(false);
                if reply.is_some() {
                    loaded.reply.set(reply);
                }
            }
        });
    });
    loaded
}

impl<T: Send + Sync + 'static> Loaded<T> {
    pub fn error(self) -> Option<String> {
        let error = |reply: &Option<Reply<T>>| reply.as_ref()?.as_ref().err().cloned();
        self.reply.with(error)
    }

    pub fn value(self) -> Option<T>
    where
        T: Clone,
    {
        self.reply
            .with(|reply| reply.as_ref()?.as_ref().ok().cloned())
    }
}
