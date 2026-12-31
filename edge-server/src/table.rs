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

//! A Lance table that is a list of segments: data files that never change, each with a range of
//! times. Only the maintenance task changes it, so changes need no lock against each other.

use std::{
    collections::{HashMap, HashSet},
    ops::Range,
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use lance_core::{Error, Result, datatypes::Schema};
use lance_table::format::{DataFile, Fragment, Manifest};
use roaring::RoaringBitmap;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    files::{Batches, Files},
    index,
    remote::Remote,
    summary::Summary,
    words::Term,
};

const SEGMENTS: &str = "edge.segments";
const FLUSHED: &str = "edge.flushed";
const MIN_MERGE: usize = 8;

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct Info {
    pub rows: u64,
    /// The first and last time in microseconds.
    pub start: i64,
    pub end: i64,
    /// The size in memory, before compression.
    pub raw: u64,
    pub bytes: u64,
    pub index_bytes: u64,
    /// The size of the summary. Segments of older versions have none.
    #[serde(default)]
    pub summary_bytes: u64,
}

pub struct Segment {
    pub name: String,
    pub info: Info,
    file: DataFile,
    files: Files,
    is_obsolete: AtomicBool,
    is_local: AtomicBool,
    has_summary: AtomicBool,
    /// Whether the manifest on S3 has it too.
    is_uploaded: AtomicBool,
}

impl Drop for Segment {
    fn drop(&mut self) {
        // the last reader is gone
        if self.is_obsolete.load(Ordering::Relaxed) {
            self.files.delete(&self.name);
            self.files.delete_summary(&self.name);
        }
    }
}

impl Segment {
    pub fn is_indexed(&self) -> bool {
        self.info.index_bytes > 0
    }

    pub async fn read(&self, columns: Option<&[&str]>, rows: Option<&[u32]>) -> Result<Batches> {
        let size = Some(self.info.bytes);
        self.files.read(&self.name, size, columns, rows).await
    }

    pub async fn search_index(&self, terms: &[&Term], first: &[String]) -> Result<RoaringBitmap> {
        let size = self.info.index_bytes;
        index::search(&self.files, &self.name, size, terms, first).await
    }

    /// Also says whether the segment may have all of the words. A search works without it too.
    pub async fn summary(&self, words: Vec<String>) -> Option<(Summary, bool)> {
        if self.info.summary_bytes == 0 {
            return None;
        }
        let found = self.files.read_summary(&self.name, words).await;
        if let Err(error) = &found {
            eprintln!("A summary cannot be read: {error}");
        }
        let has_summary = self.files.has_summary(&self.name);
        self.has_summary.store(has_summary, Ordering::Relaxed);
        found.ok()
    }

    pub fn add_summary(&mut self, summary: &Summary, words: &[u32]) -> Result<()> {
        let content = summary.encode(words)?;
        self.info.summary_bytes = self.files.write_summary(&self.name, &content)?;
        self.has_summary = AtomicBool::new(true);
        Ok(())
    }

    /// The bytes on the local disk.
    pub fn local_bytes(&self) -> u64 {
        let summary = match self.has_summary.load(Ordering::Relaxed) {
            true => self.info.summary_bytes,
            false => 0,
        };
        match self.is_local() {
            true => self.info.bytes + self.info.index_bytes + summary,
            false => summary,
        }
    }

    pub fn is_local(&self) -> bool {
        self.is_local.load(Ordering::Relaxed)
    }

    pub fn is_uploaded(&self) -> bool {
        self.is_uploaded.load(Ordering::Relaxed)
    }

    /// Deletes the summary too. It comes back with the next search.
    pub fn evict_summary(&self) {
        assert!(self.is_uploaded());
        self.has_summary.store(false, Ordering::Relaxed);
        self.files.delete_summary(&self.name);
    }

    /// Deletes the local files apart from the summary. From then on reads go to S3.
    pub fn evict(&self) {
        assert!(self.is_uploaded());
        self.is_local.store(false, Ordering::Relaxed);
        self.files.delete(&self.name);
    }

    pub fn field_ids(&self) -> &[i32] {
        &self.file.fields
    }
}

pub type Segments = Arc<Vec<Arc<Segment>>>;

#[derive(Default)]
struct Committed {
    manifest: Option<Manifest>,
    /// Segments of a failed commit, which may still be what is on the disk.
    unsure: Vec<Arc<Segment>>,
}

pub struct Table {
    pub files: Files,
    segments: RwLock<Segments>,
    committed: Mutex<Committed>,
    uploads: tokio::sync::Mutex<Option<Uploads>>,
}

/// What is on S3.
struct Uploads {
    version: u64,
    listed: HashSet<String>,
    /// Also those that the manifest does not list, or no longer.
    segments: HashSet<String>,
}

pub struct Change {
    pub schema: Schema,
    pub remove: Vec<Arc<Segment>>,
    pub add: Option<Arc<Segment>>,
    pub metadata: HashMap<String, String>,
}

impl Table {
    pub async fn open(files: Files) -> Result<Self> {
        let manifest = files.read_manifest().await?;
        let mut segments = vec![];
        if let Some(manifest) = &manifest {
            let infos = manifest.table_metadata.get(SEGMENTS);
            let infos: HashMap<String, Info> =
                serde_json::from_str(infos.map_or("{}", String::as_str))?;
            for fragment in manifest.fragments.iter() {
                let file = fragment.files.first();
                let file = file.ok_or(Error::internal("A fragment has no file"))?;
                let info = infos.get(&file.path);
                let info = info.ok_or(Error::internal("A fragment has no description"))?;
                let is_local = files.is_local(&file.path);
                if !is_local && files.remote.is_none() {
                    let message = "Some records are only on S3, so ZO_S3_URI has to be set";
                    return Err(Error::io(message));
                }
                segments.push(Arc::new(Segment {
                    name: file.path.clone(),
                    info: info.clone(),
                    file: file.clone(),
                    files: files.clone(),
                    is_obsolete: AtomicBool::new(false),
                    is_local: AtomicBool::new(is_local),
                    has_summary: AtomicBool::new(files.has_summary(&file.path)),
                    is_uploaded: AtomicBool::new(!is_local),
                }));
            }
        }
        let names: Vec<&str> = segments.iter().map(|segment| &*segment.name).collect();
        let local = segments.iter().filter(|segment| segment.is_local());
        let local: Vec<&str> = local.map(|segment| &*segment.name).collect();
        files.delete_unused(&names, &local)?;
        Ok(Self {
            files,
            segments: RwLock::new(Arc::new(segments)),
            committed: Mutex::new(Committed {
                manifest,
                unsure: vec![],
            }),
            uploads: tokio::sync::Mutex::default(),
        })
    }

    pub fn segments(&self) -> Segments {
        self.segments.read().unwrap().clone()
    }

    pub fn schema(&self) -> Option<Schema> {
        let committed = self.committed.lock().unwrap();
        committed.manifest.as_ref().map(|m| m.schema.clone())
    }

    pub fn metadata(&self, key: &str) -> Option<String> {
        let committed = self.committed.lock().unwrap();
        committed
            .manifest
            .as_ref()?
            .table_metadata
            .get(key)
            .cloned()
    }

    /// The last file of the log whose records are all in the segments.
    pub fn flushed(&self) -> u64 {
        let flushed = self.metadata(FLUSHED);
        flushed
            .and_then(|flushed| flushed.parse().ok())
            .unwrap_or(0)
    }

    pub fn flushed_entry(through: u64) -> (String, String) {
        (FLUSHED.to_string(), through.to_string())
    }

    pub fn bytes(&self) -> u64 {
        let segments = self.segments();
        let sizes = segments
            .iter()
            .map(|s| s.info.bytes + s.info.index_bytes + s.info.summary_bytes);
        sizes.sum()
    }

    pub fn local_bytes(&self) -> u64 {
        self.segments().iter().map(|s| s.local_bytes()).sum()
    }

    /// Writes a segment, which is part of the table only after a commit.
    pub async fn write(&self, schema: &Schema, batches: Batches, info: Info) -> Result<Segment> {
        let name = format!("{}.lance", Uuid::new_v4().simple());
        match self.files.write(&name, schema, batches).await {
            Ok(file) => Ok(Segment {
                info: Info {
                    bytes: file.file_size_bytes.get().map_or(0, |size| size.get()),
                    ..info
                },
                name,
                file,
                files: self.files.clone(),
                is_obsolete: AtomicBool::new(true),
                is_local: AtomicBool::new(true),
                has_summary: AtomicBool::new(false),
                is_uploaded: AtomicBool::new(false),
            }),
            Err(error) => {
                self.files.delete(&name);
                Err(error)
            }
        }
    }

    /// Whether the outcome of all commits is known. If not, only a commit helps.
    pub fn is_settled(&self) -> bool {
        self.committed.lock().unwrap().unsure.is_empty()
    }

    /// Makes a change durable. It is visible once the result goes to [`Self::publish`].
    pub async fn commit(&self, change: Change) -> Result<Segments> {
        let mut segments = self.segments().to_vec();
        segments.retain(|s| !change.remove.iter().any(|removed| removed.name == s.name));
        segments.extend(change.add.clone());
        segments.sort_by_key(|segment| (segment.info.start, segment.info.end));

        let previous = self.committed.lock().unwrap().manifest.clone();
        let old = previous.as_ref().map(|m| (&m.fragments, m.max_fragment_id));
        let mut next = old.map_or(0, |(_, max)| max.map_or(0, |id| u64::from(id) + 1));
        let mut infos = HashMap::new();
        let mut fragments = vec![];
        for segment in &segments {
            let same = |f: &&Fragment| f.files.first().is_some_and(|f| f.path == segment.name);
            let known = old.and_then(|(fragments, _)| fragments.iter().find(same));
            fragments.push(known.cloned().unwrap_or_else(|| {
                let mut fragment = Fragment::new(next);
                next += 1;
                fragment.files.push(segment.file.clone());
                fragment.physical_rows = Some(segment.info.rows as usize);
                fragment
            }));
            infos.insert(segment.name.clone(), segment.info.clone());
        }
        fragments.sort_by_key(|fragment| fragment.id);
        let mut metadata = previous
            .as_ref()
            .map(|m| m.table_metadata.clone())
            .unwrap_or_default();
        metadata.extend(change.metadata);
        metadata.insert(SEGMENTS.to_string(), serde_json::to_string(&infos)?);

        let result = self
            .files
            .commit(previous.as_ref(), change.schema, fragments, metadata)
            .await;
        let mut committed = self.committed.lock().unwrap();
        // it may have reached the disk all the same, and then a crash brings it back
        if let Some(added) = &change.add {
            added.is_obsolete.store(false, Ordering::Relaxed);
        }
        match result {
            Ok(manifest) => {
                committed.manifest = Some(manifest);
                let is_unused = |s: &Arc<Segment>| !segments.iter().any(|new| new.name == s.name);
                let unsure = std::mem::take(&mut committed.unsure);
                for segment in unsure.into_iter().chain(change.remove).filter(is_unused) {
                    segment.is_obsolete.store(true, Ordering::Relaxed);
                }
                Ok(Arc::new(segments))
            }
            Err(error) => {
                committed.unsure.extend(change.add);
                Err(error)
            }
        }
    }

    pub fn publish(&self, segments: Segments) {
        *self.segments.write().unwrap() = segments;
    }

    /// Removes segments that are too old.
    pub async fn remove(&self, remove: Vec<Arc<Segment>>) -> Result<()> {
        let Some(schema) = self.schema() else {
            return Ok(());
        };
        let change = Change {
            schema,
            remove,
            add: None,
            metadata: HashMap::new(),
        };
        self.publish(self.commit(change).await?);
        Ok(())
    }

    /// Whether S3 has something else than this table.
    pub async fn is_upload_due(&self) -> bool {
        let segments = self.segments();
        match &*self.uploads.lock().await {
            None => true,
            Some(uploads) => {
                segments.len() != uploads.listed.len() || segments.iter().any(|s| !s.is_uploaded())
            }
        }
    }

    /// Brings the copy on S3 up to date. Returns the number of bytes sent.
    pub async fn upload(&self, to: &Remote) -> Result<u64> {
        let mut uploads = self.uploads.lock().await;
        if uploads.is_none() {
            *uploads = Some(self.read_uploads(to).await?);
        }
        let uploads = uploads.as_mut().expect("set above");
        let mut sent = 0;
        let mut last_commit = Instant::now();
        for segment in self.segments().iter() {
            if uploads.segments.contains(&segment.name) || segment.is_uploaded() {
                continue;
            }
            self.files.upload(to, &segment.name).await?;
            uploads.segments.insert(segment.name.clone());
            sent += segment.local_bytes();
            if last_commit.elapsed() > Duration::from_secs(60) {
                self.commit_uploads(to, uploads).await?;
                last_commit = Instant::now();
            }
        }
        self.commit_uploads(to, uploads).await?;
        Ok(sent)
    }

    async fn read_uploads(&self, to: &Remote) -> Result<Uploads> {
        let manifest = to.read_manifest().await?;
        let fragments = manifest.iter().flat_map(|m| m.fragments.iter());
        let listed: HashSet<String> = fragments
            .flat_map(|fragment| &fragment.files)
            .map(|file| file.path.clone())
            .collect();
        for segment in self.segments().iter() {
            if listed.contains(&segment.name) {
                segment.is_uploaded.store(true, Ordering::Relaxed);
            }
        }
        // an upload that a crash interrupted has to start again
        for name in to.segments().await? {
            let is_known = self.segments().iter().any(|s| s.name == name);
            if !listed.contains(&name) && !is_known {
                to.delete_segment(&name).await?;
            }
        }
        Ok(Uploads {
            version: manifest.map_or(0, |manifest| manifest.version),
            segments: listed.clone(),
            listed,
        })
    }

    /// Lists on S3 those segments of the table that are there, and deletes the others.
    async fn commit_uploads(&self, to: &Remote, uploads: &mut Uploads) -> Result<()> {
        let segments = self.segments();
        let committed = self.committed.lock().unwrap().manifest.clone();
        let Some(mut manifest) = committed else {
            return Ok(());
        };
        let is_there = |fragment: &&Fragment| {
            let name = fragment.files.first().map(|file| &file.path);
            let segment = segments.iter().find(|s| Some(&s.name) == name);
            segment.is_some_and(|s| uploads.segments.contains(&s.name) || !s.is_local())
        };
        let fragments: Vec<Fragment> = manifest
            .fragments
            .iter()
            .filter(is_there)
            .cloned()
            .collect();
        let files = fragments.iter().flat_map(|fragment| &fragment.files);
        let listed: HashSet<String> = files.map(|file| file.path.clone()).collect();
        if listed != uploads.listed {
            let infos = segments.iter().filter(|s| listed.contains(&s.name));
            let infos: HashMap<&str, &Info> = infos.map(|s| (&*s.name, &s.info)).collect();
            let infos = serde_json::to_string(&infos)?;
            manifest
                .table_metadata_mut()
                .insert(SEGMENTS.to_string(), infos);
            manifest.fragments = Arc::new(fragments);
            manifest.version = uploads.version + 1;
            to.write_manifest(&mut manifest).await?;
            uploads.version = manifest.version;
            uploads.listed = listed;
        }
        for segment in segments.iter() {
            if uploads.listed.contains(&segment.name) {
                segment.is_uploaded.store(true, Ordering::Relaxed);
            }
        }
        let is_unused = |name: &&String| !segments.iter().any(|s| s.name == **name);
        let unused: Vec<String> = uploads.segments.iter().filter(is_unused).cloned().collect();
        for name in unused.iter().filter(|name| !uploads.listed.contains(*name)) {
            to.delete_segment(name).await?;
            uploads.segments.remove(name);
        }
        Ok(())
    }

    /// Neighbours that are small enough to become one segment.
    pub fn mergeable(&self, target: u64) -> Vec<Arc<Segment>> {
        let segments = self.segments();
        let size = |segment: &Arc<Segment>| match segment.is_local() {
            true => segment.info.raw,
            // not worth a download
            false => target,
        };
        let sizes: Vec<u64> = segments.iter().map(size).collect();
        pick_merge(&sizes, target).map_or(vec![], |range| segments[range].to_vec())
    }
}

/// At least [`MIN_MERGE`] segments, the largest of which is at most half of the result. So a
/// record is rewritten only each time its segment has doubled in size.
fn pick_merge(sizes: &[u64], target: u64) -> Option<Range<usize>> {
    (0..sizes.len()).rev().find_map(|start| {
        let (mut sum, mut max, mut best) = (0, 0, None);
        for (index, size) in sizes.iter().enumerate().skip(start) {
            (sum, max) = (sum + size, max.max(*size));
            if max >= target || sum > 2 * target {
                break;
            }
            if index + 1 - start >= MIN_MERGE && sum >= 2 * max {
                best = Some(start..index + 1);
            }
        }
        best
    })
}

pub fn merged_info(segments: &[Arc<Segment>]) -> Info {
    let infos = || segments.iter().map(|segment| &segment.info);
    Info {
        rows: infos().map(|info| info.rows).sum(),
        start: infos().map(|info| info.start).min().unwrap_or(0),
        end: infos().map(|info| info.end).max().unwrap_or(0),
        raw: infos().map(|info| info.raw).sum(),
        ..Info::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merges_small_neighbours() {
        assert_eq!(pick_merge(&[1; 7], 100), None);
        assert_eq!(pick_merge(&[1; 9], 100), Some(1..9));
        assert_eq!(pick_merge(&[90, 1, 1, 1, 1, 1, 1, 1, 1], 100), Some(1..9));
        assert_eq!(
            pick_merge(&[100, 100, 100, 100, 100, 100, 100, 100], 100),
            None
        );
    }

    #[test]
    fn rewrites_little_and_leaves_few_segments() {
        let (mut sizes, mut written) = (vec![], 0);
        for _ in 0..20_000 {
            sizes.push(1);
            while let Some(range) = pick_merge(&sizes, 1000) {
                let sum = sizes[range.clone()].iter().sum();
                written += sum;
                sizes.splice(range, [sum]);
            }
            assert!(sizes.len() < 100, "{sizes:?}");
        }
        assert!(written < 10 * 20_000, "{written}");
    }
}
