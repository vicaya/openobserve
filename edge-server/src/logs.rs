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

//! One log stream: records in memory, which the write-ahead log protects, and a Lance table.

use std::{
    collections::{BTreeSet, HashMap},
    sync::{Arc, Mutex, RwLock},
};

use arrow_array::{RecordBatch, new_null_array};
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use futures::{StreamExt, TryStreamExt, stream};
use lance_core::{Result, datatypes::Schema};

use crate::{
    files::{BATCH_ROWS, Files},
    index::{self, Words},
    record::{Chunk, Fields, Kind, OVERFLOW, Reader, TEXT_FIELDS, TIME, to_batch},
    summary::Summary,
    table::{Change, Info, Segment, Segments, Table, merged_info},
    words::each_word,
};

/// The fields after these many have no column of their own.
const MAX_FIELDS: usize = 200;
const MAX_NAMES: usize = 1000;
const EXTRA_FIELDS: &str = "edge.extra_fields";
/// Reading all rows of a smaller segment takes less time than opening an index.
const MIN_INDEXED: u64 = 1 << 20;

pub type Chunks = Arc<Vec<Arc<Chunk>>>;

#[derive(Default)]
struct State {
    active: Chunks,
    /// On its way to a segment, with the last file of the log that has any of it.
    frozen: Option<(Chunks, u64)>,
    fields: Arc<Fields>,
    /// Names of fields that have no column.
    extra: BTreeSet<String>,
}

pub struct Logs {
    pub org: String,
    pub name: String,
    pub table: Table,
    state: RwLock<State>,
    /// The frozen records in a segment that is not committed yet.
    written: Mutex<Option<Arc<Segment>>>,
}

/// Everything that is in the stream at one moment.
pub struct Snapshot {
    pub chunks: Vec<Arc<Chunk>>,
    pub fields: Arc<Fields>,
    pub segments: Segments,
}

fn base_schema() -> Result<Schema> {
    Schema::try_from(&ArrowSchema::new(vec![
        Field::new(TIME, DataType::Int64, false),
        Field::new(OVERFLOW, DataType::Utf8, true),
    ]))
}

fn add_index(
    segment: &mut Segment,
    mut summary: Summary,
    (size, words): (u64, Words),
) -> Result<()> {
    segment.info.index_bytes = size;
    summary.first_words = words.first;
    segment.add_summary(&summary, &words.hashes)
}

impl Logs {
    pub async fn open(org: &str, name: &str, files: Files) -> Result<Self> {
        let table = Table::open(files).await?;
        let mut fields = vec![];
        for field in table.schema().iter().flat_map(|schema| &schema.fields) {
            let is_own = field.name == TIME || field.name == OVERFLOW;
            let kind = Kind::from_data_type(&field.data_type()).filter(|_| !is_own);
            fields.extend(kind.map(|kind| (field.name.clone(), kind)));
        }
        let extra = table.metadata(EXTRA_FIELDS);
        let state = State {
            fields: Arc::new(fields),
            extra: serde_json::from_str(extra.as_deref().unwrap_or("[]"))?,
            ..State::default()
        };
        Ok(Self {
            org: org.to_string(),
            name: name.to_string(),
            table,
            state: RwLock::new(state),
            written: Mutex::default(),
        })
    }

    /// Makes records visible that are in the write-ahead log.
    pub fn apply(&self, chunk: Chunk) {
        let mut state = self.state.write().unwrap();
        let state = &mut *state;
        for (name, kind) in &chunk.fields {
            if state.fields.iter().any(|(known, _)| known == name) {
                continue;
            }
            if state.fields.len() < MAX_FIELDS {
                Arc::make_mut(&mut state.fields).push((name.clone(), *kind));
            } else if state.extra.len() < MAX_NAMES {
                state.extra.insert(name.clone());
            }
        }
        Arc::make_mut(&mut state.active).push(Arc::new(chunk));
    }

    pub fn snapshot(&self) -> Snapshot {
        let state = self.state.read().unwrap();
        let frozen = state.frozen.iter().flat_map(|(chunks, _)| chunks.iter());
        Snapshot {
            chunks: frozen.chain(state.active.iter()).cloned().collect(),
            fields: state.fields.clone(),
            segments: self.table.segments(),
        }
    }

    pub fn fields(&self) -> (Arc<Fields>, BTreeSet<String>) {
        let state = self.state.read().unwrap();
        (state.fields.clone(), state.extra.clone())
    }

    pub fn has_field(&self, name: &str) -> bool {
        let state = self.state.read().unwrap();
        state.fields.iter().any(|(field, _)| field == name) || state.extra.contains(name)
    }

    pub fn freeze(&self, through: u64) {
        let mut state = self.state.write().unwrap();
        if !state.active.is_empty() {
            assert!(state.frozen.is_none(), "the last flush has not finished");
            state.frozen = Some((std::mem::take(&mut state.active), through));
        }
    }

    /// The schema of the table with a column for each field so far.
    fn schema(&self, fields: &Fields) -> Result<Schema> {
        let mut schema = match self.table.schema() {
            Some(schema) => schema,
            None => base_schema()?,
        };
        for (name, kind) in fields {
            if schema.field(name).is_none() {
                let field = Field::new(name, kind.data_type(), true);
                schema.fields.push((&field).try_into()?);
            }
        }
        schema.set_field_id(None);
        Ok(schema)
    }

    /// Writes the frozen records to a segment, and returns how many bytes of memory that frees.
    /// After an error it can be called again.
    pub async fn flush(&self) -> Result<usize> {
        let (chunks, through, fields, extra) = {
            let state = self.state.read().unwrap();
            let Some((chunks, through)) = &state.frozen else {
                return Ok(0);
            };
            let extra = serde_json::to_string(&state.extra)?;
            (chunks.clone(), *through, state.fields.clone(), extra)
        };
        let bytes = chunks.iter().map(|chunk| chunk.bytes).sum();
        let schema = self.schema(&fields)?;
        let written = self.written.lock().unwrap().take();
        let segment = match written {
            Some(segment) => segment,
            None => Arc::new(self.write(&chunks, &fields, &schema, bytes).await?),
        };
        let metadata = [
            Table::flushed_entry(through),
            (EXTRA_FIELDS.to_string(), extra),
        ];
        let change = Change {
            schema,
            remove: vec![],
            add: Some(segment.clone()),
            metadata: HashMap::from(metadata),
        };
        match self.table.commit(change).await {
            Ok(segments) => {
                // in one step, so that no search sees the records twice or not at all
                let mut state = self.state.write().unwrap();
                state.frozen = None;
                self.table.publish(segments);
                Ok(bytes)
            }
            Err(error) => {
                *self.written.lock().unwrap() = Some(segment);
                Err(error)
            }
        }
    }

    async fn write(
        &self,
        chunks: &Chunks,
        fields: &Fields,
        schema: &Schema,
        raw: usize,
    ) -> Result<Segment> {
        let mut rows: Vec<(i64, &str)> = chunks
            .iter()
            .flat_map(|chunk| chunk.rows.iter().map(|(time, json)| (*time, &**json)))
            .collect();
        rows.sort_by_key(|(time, _)| *time);
        let info = Info {
            rows: rows.len() as u64,
            start: rows.first().map_or(0, |(time, _)| *time),
            end: rows.last().map_or(0, |(time, _)| *time),
            raw: raw as u64,
            ..Info::default()
        };
        let batch = to_batch(rows, fields, None);
        let names: Vec<String> = batch
            .schema_ref()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect();
        let mut summary = Summary::new(info.start, info.end);
        let slices: Vec<_> = (0..batch.num_rows())
            .step_by(BATCH_ROWS)
            .map(|start| Ok(batch.slice(start, BATCH_ROWS.min(batch.num_rows() - start))))
            .collect();
        slices.iter().flatten().for_each(|slice| summary.add(slice));
        drop(batch);
        let batches = stream::iter(slices).boxed();
        let schema = schema.project(&names)?;
        let mut segment = self.table.write(&schema, batches, info).await?;
        if segment.info.raw >= MIN_INDEXED {
            let words = self.read_words(&segment).await?;
            let index = words.write(&self.table.files, &segment.name).await?;
            add_index(&mut segment, summary, index)?;
        } else {
            segment.add_summary(&summary, &[])?;
        }
        Ok(segment)
    }

    async fn read_words(&self, segment: &Segment) -> Result<index::Builder> {
        let columns: Vec<&str> = TEXT_FIELDS.into_iter().chain([OVERFLOW]).collect();
        let mut words = index::Builder::default();
        let mut batches = segment.read(Some(&columns), None).await?;
        let mut first = 0;
        while let Some(batch) = batches.try_next().await? {
            let reader = Reader::new(&batch);
            for row in 0..batch.num_rows() {
                for text in reader.texts(row) {
                    each_word(&text, |word| words.add(first + row as u32, word));
                }
            }
            first += batch.num_rows() as u32;
        }
        Ok(words)
    }

    /// Makes one index of those of the segments, in whose order the rows are.
    async fn merge_words(&self, segments: &[Arc<Segment>], name: &str) -> Result<(u64, Words)> {
        let (mut sources, mut first) = (vec![], 0);
        for segment in segments {
            let source = match segment.is_indexed() {
                true => index::Source::File(segment.name.clone()),
                false => index::Source::Memory(self.read_words(segment).await?),
            };
            sources.push((source, first));
            first += segment.info.rows as u32;
        }
        index::write(&self.table.files, name, sources).await
    }

    /// Merges small segments, and returns whether there may be more to do.
    pub async fn compact(&self, target: u64) -> Result<bool> {
        let segments = self.table.mergeable(target);
        let Some(schema) = self.table.schema() else {
            return Ok(false);
        };
        if segments.is_empty() || !self.table.is_settled() {
            return Ok(false);
        }
        let has = |id: &i32| {
            segments
                .iter()
                .any(|segment| segment.field_ids().contains(id))
        };
        let fields = schema.fields.iter().filter(|field| has(&field.id));
        let names: Vec<&String> = fields.map(|field| &field.name).collect();
        let merged = schema.project(&names)?;
        let arrow = Arc::new(ArrowSchema::from(&merged));
        let info = merged_info(&segments);
        let summary = Arc::new(Mutex::new(Summary::new(info.start, info.end)));
        let adding = summary.clone();
        let batches = stream::iter(segments.clone())
            .then(async |segment: Arc<Segment>| segment.read(None, None).await)
            .try_flatten()
            .and_then(move |batch| {
                let columns = arrow.fields().iter().map(|field| {
                    let column = batch.column_by_name(field.name()).cloned();
                    column.unwrap_or_else(|| new_null_array(field.data_type(), batch.num_rows()))
                });
                let result = RecordBatch::try_new(arrow.clone(), columns.collect());
                async move { Ok(result?) }
            })
            .inspect_ok(move |batch| adding.lock().unwrap().add(batch))
            .boxed();
        let mut segment = self.table.write(&merged, batches, info).await?;
        let summary = std::mem::take(&mut *summary.lock().unwrap());
        if segment.info.raw >= MIN_INDEXED {
            let index = self.merge_words(&segments, &segment.name).await?;
            add_index(&mut segment, summary, index)?;
        } else {
            segment.add_summary(&summary, &[])?;
        }
        let change = Change {
            schema,
            remove: segments,
            add: Some(Arc::new(segment)),
            metadata: HashMap::new(),
        };
        self.table.publish(self.table.commit(change).await?);
        Ok(true)
    }
}
