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

//! Takes writes, and moves them from the write-ahead log to segments. One thread writes the log
//! and one task changes the segments.

use std::{
    collections::BTreeMap,
    ffi::CString,
    fs::{self, File},
    io,
    os::unix::ffi::OsStrExt,
    path::Path,
    sync::{
        Arc, RwLock,
        atomic::{AtomicU64, AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant, SystemTime},
};

use lance_core::{Result, cache::LanceCache};
use tokio::sync::{Notify, oneshot};

use crate::{
    config::Config,
    files::Files,
    logs::Logs,
    metrics::{self, Metrics},
    record,
    remote::Remote,
    table::{Segment, Table},
    wal::{self, Wal},
};

const MAX_BATCH: usize = 8 << 20;
/// Merging goes on until segments have this size in memory. Log records only pass through the
/// memory, while all samples have to fit into it.
const LOGS_SEGMENT: u64 = 64 << 20;
const METRICS_SEGMENT: u64 = 16 << 20;
const MIN_UPLOAD_RETRY: Duration = Duration::from_secs(5);
const MAX_UPLOAD_RETRY: Duration = Duration::from_secs(120);
const LOGS: u8 = 1;
const METRICS: u8 = 2;
/// A bit set on the kind of a record whose body is compressed.
const COMPRESSED: u8 = 128;

pub enum Data {
    Logs {
        stream: String,
        chunk: record::Chunk,
    },
    /// Also as the client sent it, since that is small and the log needs no other format.
    Metrics {
        chunk: metrics::Chunk,
        body: Vec<u8>,
    },
}

struct Write {
    org: String,
    data: Data,
    record: Vec<u8>,
    reply: oneshot::Sender<std::result::Result<(), String>>,
}

enum Message {
    Write(Box<Write>),
    /// Asks for the number of the last file of the log that goes with the frozen records.
    Freeze(oneshot::Sender<u64>),
}

#[derive(Clone)]
enum Store {
    Logs(Arc<Logs>),
    Metrics(Arc<Metrics>),
}

impl Store {
    fn table(&self) -> &Table {
        match self {
            Self::Logs(logs) => &logs.table,
            Self::Metrics(metrics) => &metrics.table,
        }
    }

    fn name(&self) -> String {
        match self {
            Self::Logs(logs) => format!("the log stream {}/{}", logs.org, logs.name),
            Self::Metrics(metrics) => format!("the metrics of {}", metrics.org),
        }
    }

    fn freeze(&self, through: u64) {
        match self {
            Self::Logs(logs) => logs.freeze(through),
            Self::Metrics(metrics) => metrics.freeze(through),
        }
    }

    async fn flush(&self) -> Result<usize> {
        match self {
            Self::Logs(logs) => logs.flush().await,
            Self::Metrics(metrics) => metrics.flush().await,
        }
    }

    async fn compact(&self) -> Result<bool> {
        match self {
            Self::Logs(logs) => logs.compact(LOGS_SEGMENT).await,
            Self::Metrics(metrics) => metrics.compact(METRICS_SEGMENT).await,
        }
    }
}

type LogsMap = BTreeMap<(String, String), Arc<Logs>>;

pub struct Engine {
    config: Config,
    max_disk: u64,
    cache: Arc<LanceCache>,
    logs: RwLock<LogsMap>,
    metrics: RwLock<BTreeMap<String, Arc<Metrics>>>,
    sender: mpsc::Sender<Message>,
    /// The bytes of the records that are in no segment yet, with those that wait for the log.
    memory: AtomicUsize,
    wal_bytes: AtomicU64,
    wake: Notify,
    upload_wake: Notify,
    /// What marks an address on S3 as belonging to this server.
    owner_id: String,
    _lock: File,
}

/// A directory name for any text.
pub fn clean_name(name: &str) -> String {
    let clean = name.chars().take(100).map(|c| match c {
        c if c.is_ascii_alphanumeric() || c == '-' => c.to_ascii_lowercase(),
        _ => '_',
    });
    let clean: String = clean.collect();
    if clean.is_empty() {
        "default".to_string()
    } else {
        clean
    }
}

pub fn now() -> i64 {
    let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH);
    now.map_or(0, |now| now.as_micros() as i64)
}

fn free_space(path: &Path) -> io::Result<u64> {
    let path = CString::new(path.as_os_str().as_bytes())?;
    // SAFETY: the struct has only numbers, and the path ends with a zero byte
    let stats = unsafe {
        let mut stats: libc::statvfs = std::mem::zeroed();
        if libc::statvfs(path.as_ptr(), &mut stats) != 0 {
            return Err(io::Error::last_os_error());
        }
        stats
    };
    Ok(stats.f_bavail * stats.f_frsize)
}

fn dir_size(dir: &Path) -> io::Result<u64> {
    let mut size = 0;
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let metadata = entry.metadata()?;
        size += match metadata.is_dir() {
            true => dir_size(&entry.path())?,
            false => metadata.len(),
        };
    }
    Ok(size)
}

/// Most of the space that is free or already used by this server. The largest value so far is
/// kept in a file: if the disk is full for a while, a restart must not delete records.
fn default_max_disk(dir: &Path, free: u64) -> io::Result<u64> {
    let path = dir.join("max_disk");
    let known = fs::read_to_string(&path).ok();
    let known = known
        .and_then(|known| known.trim().parse().ok())
        .unwrap_or(0);
    let max = (free + dir_size(dir)?) / 5 * 4;
    if max <= known {
        return Ok(known);
    }
    if let Err(error) = fs::write(&path, max.to_string()) {
        eprintln!("The disk limit cannot be saved: {error}");
    }
    Ok(max)
}

fn subdirs(dir: &Path) -> io::Result<Vec<String>> {
    let entries = match fs::read_dir(dir) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(vec![]),
        entries => entries?,
    };
    entries
        .map(|entry| Ok(entry?.file_name().to_string_lossy().into_owned()))
        .collect()
}

impl Write {
    fn encode(org: &str, data: &Data) -> io::Result<Vec<u8>> {
        let (mut kind, stream, mut body) = match data {
            Data::Logs { stream, chunk } => (LOGS, stream.as_str(), chunk.encode()),
            Data::Metrics { body, .. } => (METRICS, "", body.clone()),
        };
        if kind == LOGS && body.len() > 500 {
            body = zstd::encode_all(&*body, 1)?;
            kind |= COMPRESSED;
        }
        let names = [kind, org.len() as u8, stream.len() as u8];
        Ok([&names, org.as_bytes(), stream.as_bytes(), &body].concat())
    }

    fn decode(record: &[u8]) -> Option<(String, Data)> {
        let ([kind, org, stream], rest) = record.split_first_chunk()?;
        let (org, rest) = rest.split_at_checked(*org as usize)?;
        let (stream, body) = rest.split_at_checked(*stream as usize)?;
        let text = |bytes: &[u8]| String::from_utf8(bytes.to_vec()).ok();
        let body = match kind & COMPRESSED {
            0 => body.to_vec(),
            _ => zstd::decode_all(body).ok()?,
        };
        let data = match kind & !COMPRESSED {
            LOGS => Data::Logs {
                stream: text(stream)?,
                chunk: record::Chunk::decode(&body)?,
            },
            METRICS => Data::Metrics {
                chunk: metrics::parse(&body).ok()?,
                body: vec![],
            },
            _ => return None,
        };
        Some((text(org)?, data))
    }
}

impl Engine {
    pub async fn open(config: Config) -> Result<Arc<Self>> {
        let dir = &config.data_dir;
        fs::create_dir_all(dir)?;
        let lock = File::create(dir.join("lock"))?;
        lock.try_lock()
            .map_err(|e| io::Error::other(format!("Another server uses this directory: {e}")))?;
        let max_disk = match config.max_disk {
            Some(max) => max,
            None => default_max_disk(dir, free_space(dir)?)?,
        };

        let owner_id = match &config.remote {
            Some(remote) => remote.claim(dir).await?,
            None => String::new(),
        };

        let (sender, receiver) = mpsc::channel();
        let mut engine = Self {
            cache: Arc::new(LanceCache::with_capacity(config.memory_limit)),
            max_disk,
            logs: RwLock::default(),
            metrics: RwLock::default(),
            sender,
            memory: AtomicUsize::new(0),
            wal_bytes: AtomicU64::new(0),
            wake: Notify::new(),
            upload_wake: Notify::new(),
            owner_id,
            _lock: lock,
            config,
        };
        engine.open_tables().await?;
        let wal = engine.replay().await?;
        let engine = Arc::new(engine);
        let writer = engine.clone();
        thread::Builder::new()
            .name("log".to_string())
            .spawn(move || writer.write_log(wal, &receiver))?;
        Ok(engine)
    }

    async fn files(&self, path: &[&str]) -> Result<Files> {
        let dir = path
            .iter()
            .fold(self.config.data_dir.clone(), |dir, name| dir.join(name));
        let remote = self.config.remote.clone();
        let remote = remote.map(|r| path.iter().fold(r, |remote, name| remote.join(name)));
        Files::new(dir, remote, self.cache.clone()).await
    }

    async fn open_logs(&self, org: &str, stream: &str) -> Result<Arc<Logs>> {
        let key = (org.to_string(), stream.to_string());
        if let Some(logs) = self.logs.read().unwrap().get(&key) {
            return Ok(logs.clone());
        }
        let files = self.files(&["logs", org, stream]).await?;
        let logs = Logs::open(org, stream, files).await?;
        let mut all = self.logs.write().unwrap();
        Ok(all.entry(key).or_insert(Arc::new(logs)).clone())
    }

    async fn open_metrics(&self, org: &str) -> Result<Arc<Metrics>> {
        if let Some(metrics) = self.metrics.read().unwrap().get(org) {
            return Ok(metrics.clone());
        }
        let files = self.files(&["metrics", org]).await?;
        let metrics = Metrics::open(org, files).await?;
        let mut all = self.metrics.write().unwrap();
        Ok(all
            .entry(org.to_string())
            .or_insert(Arc::new(metrics))
            .clone())
    }

    async fn open_tables(&self) -> Result<()> {
        let dir = self.config.data_dir.join("logs");
        for org in subdirs(&dir)? {
            for stream in subdirs(&dir.join(&org))? {
                self.open_logs(&org, &stream).await?;
            }
        }
        for org in subdirs(&self.config.data_dir.join("metrics"))? {
            self.open_metrics(&org).await?;
        }
        Ok(())
    }

    async fn open_store(&self, org: &str, data: &Data) -> Result<Store> {
        Ok(match data {
            Data::Logs { stream, .. } => Store::Logs(self.open_logs(org, stream).await?),
            Data::Metrics { .. } => Store::Metrics(self.open_metrics(org).await?),
        })
    }

    fn apply(store: &Store, data: Data) -> usize {
        match (store, data) {
            (Store::Logs(logs), Data::Logs { chunk, .. }) => {
                let bytes = chunk.bytes;
                logs.apply(chunk);
                bytes
            }
            (Store::Metrics(metrics), Data::Metrics { chunk, .. }) => metrics.apply(chunk),
            _ => unreachable!("the store was opened for this data"),
        }
    }

    /// Brings back what was only in the log when the server stopped.
    async fn replay(&mut self) -> Result<Wal> {
        let dir = self.config.data_dir.join("wal");
        let mut records = vec![];
        let mut wal = Wal::open(&dir, |file, record| records.push((file, record.to_vec())))?;
        for (file, record) in records {
            let Some((org, data)) = Write::decode(&record) else {
                return Err(io::Error::other("A record of the log is not readable").into());
            };
            let store = self.open_store(&org, &data).await?;
            if file > store.table().flushed() {
                *self.memory.get_mut() += Self::apply(&store, data);
            }
        }
        // the log may be empty, but its numbers must never start again
        for store in self.stores() {
            wal.start_after(store.table().flushed());
        }
        *self.wal_bytes.get_mut() = wal.size;
        Ok(wal)
    }

    fn stores(&self) -> Vec<Store> {
        let logs = self.logs.read().unwrap();
        let metrics = self.metrics.read().unwrap();
        let logs = logs.values().cloned().map(Store::Logs);
        logs.chain(metrics.values().cloned().map(Store::Metrics))
            .collect()
    }

    /// Returns once the data is durable. After an error the client has to send it again.
    pub async fn write(&self, org: String, data: Data) -> std::result::Result<(), String> {
        if self.memory.load(Ordering::Relaxed) > 2 * self.config.memory_limit {
            self.wake.notify_one();
            return Err("The records so far cannot be saved to the disk fast enough".to_string());
        }
        // opened here since the thread of the log cannot wait for the disk
        let opened = self.open_store(&org, &data).await;
        opened.map_err(|e| format!("The stream cannot be opened: {e}"))?;
        let record = Write::encode(&org, &data).map_err(|e| e.to_string())?;
        let size = record.len();
        let (reply, result) = oneshot::channel();
        let write = Write {
            org,
            data,
            record,
            reply,
        };
        // writes that wait for the log need memory too
        self.memory.fetch_add(size, Ordering::Relaxed);
        let sent = self.sender.send(Message::Write(Box::new(write)));
        let result = match sent {
            Ok(()) => result.await.ok(),
            Err(_) => None,
        };
        self.memory.fetch_sub(size, Ordering::Relaxed);
        result.unwrap_or(Err("The server stops".to_string()))
    }

    fn write_log(&self, mut wal: Wal, receiver: &mpsc::Receiver<Message>) {
        while let Ok(mut message) = receiver.recv() {
            let deadline = Instant::now() + self.config.sync_delay;
            let (mut writes, mut size, mut freeze) = (vec![], 0, None);
            loop {
                match message {
                    Message::Write(write) => {
                        size += write.record.len();
                        writes.push(*write);
                    }
                    Message::Freeze(reply) => {
                        freeze = Some(reply);
                        break;
                    }
                }
                let wait = deadline.saturating_duration_since(Instant::now());
                match receiver.recv_timeout(wait) {
                    Ok(next) if size < MAX_BATCH => message = next,
                    Ok(next) => {
                        self.append(&mut wal, std::mem::take(&mut writes));
                        (size, message) = (0, next);
                    }
                    Err(_) => break,
                }
            }
            self.append(&mut wal, writes);
            if let Some(reply) = freeze {
                let through = wal.rotate();
                for store in self.stores() {
                    store.freeze(through);
                }
                let _ = reply.send(through);
            }
        }
    }

    fn append(&self, wal: &mut Wal, writes: Vec<Write>) {
        if writes.is_empty() {
            return;
        }
        let records: Vec<&[u8]> = writes.iter().map(|write| &*write.record).collect();
        let size: usize = records.iter().map(|record| record.len()).sum();
        if let Err(error) = wal.append(&records) {
            eprintln!("The log cannot be written: {error}");
            for write in writes {
                let _ = write
                    .reply
                    .send(Err(format!("The log cannot be written: {error}")));
            }
            return;
        }
        self.wal_bytes.fetch_add(size as u64, Ordering::Relaxed);
        for write in writes {
            let store = match &write.data {
                Data::Logs { stream, .. } => {
                    let logs = self.logs.read().unwrap();
                    logs.get(&(write.org.clone(), stream.clone()))
                        .cloned()
                        .map(Store::Logs)
                }
                Data::Metrics { .. } => {
                    let metrics = self.metrics.read().unwrap();
                    metrics.get(&write.org).cloned().map(Store::Metrics)
                }
            };
            let store = store.expect("opened before it was sent");
            let bytes = Self::apply(&store, write.data);
            self.memory.fetch_add(bytes, Ordering::Relaxed);
            let _ = write.reply.send(Ok(()));
        }
        if self.is_full() {
            self.wake.notify_one();
        }
    }

    fn is_full(&self) -> bool {
        self.memory.load(Ordering::Relaxed) > self.config.memory_limit
            || self.wal_bytes.load(Ordering::Relaxed) > 4 * self.config.memory_limit as u64
    }

    /// Runs for as long as the server.
    pub async fn maintain(self: Arc<Self>) {
        let mut frozen = None;
        let mut last_flush = Instant::now();
        let mut retry = Duration::from_secs(1);
        loop {
            let due = self
                .config
                .flush_interval
                .saturating_sub(last_flush.elapsed());
            let wait = if frozen.is_some() { retry } else { due };
            if frozen.is_some() || !self.is_full() {
                let woken = self.wake.notified();
                // a full memory cannot make a failed flush work sooner
                match frozen.is_some() {
                    true => tokio::time::sleep(wait).await,
                    false => {
                        let _ = tokio::time::timeout(wait, woken).await;
                    }
                }
            }
            let is_due = last_flush.elapsed() >= self.config.flush_interval;
            if frozen.is_none() && !is_due && !self.is_full() {
                continue;
            }
            last_flush = Instant::now();
            if let Err(error) = self.flush(&mut frozen).await {
                eprintln!("Records cannot be saved, which will be tried again: {error}");
                retry = (retry * 2).min(Duration::from_secs(30));
                continue;
            }
            retry = Duration::from_secs(1);
            if let Err(error) = self.tidy().await {
                eprintln!("Old records cannot be tidied up: {error}");
            }
            self.upload_wake.notify_one();
        }
    }

    /// Moves everything from the memory and the log to segments. After an error, `frozen` says
    /// what the next call has to finish first.
    async fn flush(&self, frozen: &mut Option<u64>) -> Result<()> {
        if self.memory.load(Ordering::Relaxed) == 0 {
            return Ok(());
        }
        self.enforce_limits(self.memory.load(Ordering::Relaxed) as u64 / 4)
            .await?;
        let through = match *frozen {
            Some(through) => through,
            None => {
                let (reply, result) = oneshot::channel();
                let _ = self.sender.send(Message::Freeze(reply));
                result.await.map_err(io::Error::other)?
            }
        };
        *frozen = Some(through);
        for store in self.stores() {
            let result = store.flush().await;
            let freed = result.inspect_err(|_| eprintln!("Saving {} failed", store.name()))?;
            self.memory.fetch_sub(freed, Ordering::Relaxed);
        }
        *frozen = None;
        let freed = wal::delete_through(&self.config.data_dir.join("wal"), through)?;
        let wal_bytes = self.wal_bytes.load(Ordering::Relaxed);
        self.wal_bytes
            .fetch_sub(freed.min(wal_bytes), Ordering::Relaxed);
        Ok(())
    }

    async fn tidy(&self) -> Result<()> {
        for store in self.stores() {
            while store.compact().await? {
                if self.is_full() {
                    return Ok(());
                }
            }
        }
        self.enforce_limits(0).await
    }

    /// Keeps S3 up to date, for as long as the server runs.
    pub async fn upload(self: Arc<Self>) {
        let Some(remote) = &self.config.remote else {
            return std::future::pending().await;
        };
        let mut retry = MIN_UPLOAD_RETRY;
        loop {
            match self.upload_all(remote).await {
                Ok(sent) => {
                    if sent > 0 {
                        println!("Uploaded {} KB", sent >> 10);
                    }
                    retry = MIN_UPLOAD_RETRY;
                    self.upload_wake.notified().await;
                }
                Err(error) => {
                    eprintln!("Records cannot be uploaded, which will be tried again: {error}");
                    // many servers that lose their connection together must not return together
                    let random = f64::from(uuid::Uuid::new_v4().as_bytes()[0]) / 255.0;
                    tokio::time::sleep(retry.mul_f64(0.5 + random / 2.0)).await;
                    retry = (retry * 2).min(MAX_UPLOAD_RETRY);
                }
            }
        }
    }

    async fn upload_all(&self, remote: &Remote) -> Result<u64> {
        let mut due = vec![];
        for store in self.stores() {
            if store.table().is_upload_due().await {
                due.push(store);
            }
        }
        if due.is_empty() {
            return Ok(0);
        }
        remote.check_owner(&self.owner_id).await?;
        let mut sent = 0;
        for store in due {
            let table = store.table();
            let to = table.files.remote.as_ref().expect("set for all tables");
            sent += table.upload(to).await?;
        }
        Ok(sent)
    }

    pub fn disk_usage(&self) -> (u64, u64) {
        let tables = self
            .stores()
            .iter()
            .map(|store| store.table().local_bytes())
            .sum::<u64>();
        (
            tables + self.wal_bytes.load(Ordering::Relaxed),
            self.max_disk,
        )
    }

    /// Deletes the oldest segments until `needed` more bytes fit, and those past the age limit.
    /// With S3, only copies of what is there make room, and it is an error if that is too little.
    async fn enforce_limits(&self, needed: u64) -> Result<()> {
        let mut excess = (self.disk_usage().0 + needed).saturating_sub(self.max_disk);
        let has_remote = self.config.remote.is_some();
        if has_remote {
            // others can fill the disk too
            excess = excess.max(needed.saturating_sub(free_space(&self.config.data_dir)?));
        }
        let max_age = self.config.max_age;
        let oldest = max_age.map_or(i64::MIN, |age| now() - age.as_micros() as i64);
        let mut segments: Vec<(usize, Arc<Segment>)> = vec![];
        let stores = self.stores();
        for (index, store) in stores.iter().enumerate() {
            let all = store.table().segments();
            segments.extend(all.iter().map(|segment| (index, segment.clone())));
        }
        segments.sort_by_key(|(_, segment)| segment.info.end);
        let mut remove: BTreeMap<usize, Vec<Arc<Segment>>> = BTreeMap::new();
        let (mut is_waiting, mut summaries) = (false, vec![]);
        for (index, segment) in segments {
            let is_old = segment.info.end < oldest;
            if excess == 0 && !is_old {
                break;
            }
            let mut bytes = segment.local_bytes();
            if is_old || !has_remote {
                remove.entry(index).or_default().push(segment);
            } else if !segment.is_uploaded() {
                is_waiting = true;
                continue;
            } else {
                if segment.is_local() {
                    segment.evict();
                    bytes -= segment.local_bytes();
                } else {
                    bytes = 0;
                }
                summaries.push(segment);
            }
            excess = excess.saturating_sub(bytes);
        }
        for (index, segments) in remove {
            println!(
                "Deleting {} old segments of {}",
                segments.len(),
                stores[index].name()
            );
            stores[index].table().remove(segments).await?;
        }
        // the summaries are what is left of segments that are only on S3
        for segment in summaries {
            if excess == 0 {
                break;
            }
            excess = excess.saturating_sub(segment.local_bytes());
            segment.evict_summary();
        }
        if excess > 0 && is_waiting {
            self.upload_wake.notify_one();
            let message = "The disk limit is reached, and older records still have to go to S3";
            return Err(io::Error::other(message).into());
        }
        Ok(())
    }

    pub fn orgs(&self) -> Vec<String> {
        let mut orgs = vec!["default".to_string()];
        orgs.extend(self.logs.read().unwrap().keys().map(|(org, _)| org.clone()));
        orgs.extend(self.metrics.read().unwrap().keys().cloned());
        orgs.sort();
        orgs.dedup();
        orgs
    }

    pub fn logs(&self, org: &str) -> Vec<Arc<Logs>> {
        let logs = self.logs.read().unwrap();
        logs.values()
            .filter(|logs| logs.org == org)
            .cloned()
            .collect()
    }

    pub fn log_stream(&self, org: &str, stream: &str) -> Option<Arc<Logs>> {
        let logs = self.logs.read().unwrap();
        logs.get(&(org.to_string(), stream.to_string())).cloned()
    }

    pub fn metrics(&self, org: &str) -> Option<Arc<Metrics>> {
        self.metrics.read().unwrap().get(org).cloned()
    }
}

#[cfg(test)]
#[path = "engine_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "remote_tests.rs"]
mod remote_tests;
