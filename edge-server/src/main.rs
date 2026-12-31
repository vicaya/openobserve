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

//! A small server for logs and metrics on edge devices. It keeps them in Lance tables, and
//! acknowledges a write only once it is on the disk.

mod config;
mod engine;
mod files;
mod http;
mod index;
mod logs;
mod metrics;
mod promql;
mod record;
mod remote;
mod search;
mod summary;
mod table;
mod wal;
mod words;

use std::{
    env,
    error::Error,
    ffi::{c_int, c_long},
    time::Duration,
};

use tokio::{
    net::TcpListener,
    signal::unix::{SignalKind, signal},
};

#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

unsafe extern "C" {
    fn mi_option_set(option: c_int, value: c_long);
}

/// Its position in the enum of mimalloc.h, in versions 2 and 3.
const MI_OPTION_PURGE_DELAY: c_int = 15;

/// Each further thread keeps memory of its own.
const THREADS: usize = 2;

fn main() -> Result<(), Box<dyn Error>> {
    // SAFETY: no other thread runs yet
    unsafe {
        // gives memory back at once
        mi_option_set(MI_OPTION_PURGE_DELAY, 0);
        for name in ["LANCE_CPU_THREADS", "LANCE_IO_THREADS"] {
            if env::var_os(name).is_none() {
                env::set_var(name, THREADS.to_string());
            }
        }
    }
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(THREADS)
        .max_blocking_threads(4 * THREADS)
        .thread_keep_alive(Duration::from_secs(1))
        .enable_all()
        .build()?
        .block_on(run())
}

async fn run() -> Result<(), Box<dyn Error>> {
    let config = config::Config::from_env()?;
    let listener = TcpListener::bind(&config.addr).await?;
    let engine = engine::Engine::open(config.clone()).await?;
    let (used, max) = engine.disk_usage();
    println!(
        "Listening on {}, with {} of {} MB used",
        config.addr,
        used >> 20,
        max >> 20
    );
    let maintenance = tokio::spawn(engine.clone().maintain());
    let uploads = tokio::spawn(engine.clone().upload());
    let mut terminate = signal(SignalKind::terminate())?;
    tokio::select! {
        result = axum::serve(listener, http::router(engine, config)) => result?,
        result = maintenance => result?,
        result = uploads => result?,
        // everything acknowledged is on the disk, and clients send the rest again
        _ = terminate.recv() => {}
        _ = tokio::signal::ctrl_c() => {}
    }
    Ok(())
}
