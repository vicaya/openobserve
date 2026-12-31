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

use std::{env, path::PathBuf, str::FromStr, time::Duration};

use crate::remote::Remote;

const MB: u64 = 1 << 20;

#[derive(Clone, Debug)]
pub struct Config {
    pub addr: String,
    pub data_dir: PathBuf,
    pub user: String,
    pub password: String,
    /// How long a write waits for others to share its fsync.
    pub sync_delay: Duration,
    /// How much may be only in memory and the log before it is written to files.
    pub memory_limit: usize,
    pub flush_interval: Duration,
    /// None for most of the space that is free at the first start.
    pub max_disk: Option<u64>,
    pub max_age: Option<Duration>,
    /// Where on S3 all records go, so that the local disk needs only the newest.
    pub remote: Option<Remote>,
}

fn var(name: &str) -> Option<String> {
    env::var(name).ok().filter(|value| !value.is_empty())
}

fn number<T: FromStr>(name: &str, default: T) -> Result<T, String> {
    match var(name) {
        Some(value) => value
            .parse()
            .map_err(|_| format!("{name}={value} is not a number")),
        None => Ok(default),
    }
}

impl Config {
    pub fn from_env() -> Result<Self, String> {
        let required = |name: &str| var(name).ok_or(format!("{name} has to be set"));
        let days: u64 = number("ZO_COMPACT_DATA_RETENTION_DAYS", 0)?;
        let max_disk: u64 = number("ZO_EDGE_MAX_DISK_MB", 0)?;
        Ok(Self {
            addr: format!(
                "{}:{}",
                var("ZO_HTTP_ADDR").unwrap_or("0.0.0.0".into()),
                number::<u16>("ZO_HTTP_PORT", 5080)?
            ),
            data_dir: var("ZO_DATA_DIR").unwrap_or("./data/".into()).into(),
            user: required("ZO_ROOT_USER_EMAIL")?,
            password: required("ZO_ROOT_USER_PASSWORD")?,
            sync_delay: Duration::from_millis(number("ZO_WAL_FSYNC_DELAY_MS", 50)?),
            memory_limit: (number::<u64>("ZO_EDGE_MEMORY_MB", 4)?.max(1) * MB) as usize,
            flush_interval: Duration::from_secs(number("ZO_MAX_FILE_RETENTION_TIME", 600)?),
            max_disk: (max_disk > 0).then_some(max_disk * MB),
            max_age: (days > 0).then_some(Duration::from_secs(days * 86_400)),
            remote: match var("ZO_S3_URI") {
                Some(uri) => Some(Remote::from_env(&uri).map_err(|e| format!("ZO_S3_URI: {e}"))?),
                None => None,
            },
        })
    }
}

#[cfg(test)]
impl Config {
    pub fn for_test(dir: &std::path::Path) -> Self {
        Self {
            addr: String::new(),
            data_dir: dir.to_path_buf(),
            user: "u".into(),
            password: "p".into(),
            sync_delay: Duration::ZERO,
            memory_limit: 16 << 20,
            flush_interval: Duration::from_secs(600),
            max_disk: None,
            max_age: None,
            remote: None,
        }
    }
}
