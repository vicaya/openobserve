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

//! The metrics of one organization: samples in memory, which the write-ahead log protects, and a
//! Lance table with one row per series and stretch of time.

use std::{
    collections::{BTreeMap, HashMap, hash_map::Entry},
    sync::{Arc, Mutex, RwLock},
};

use arrow_array::{
    ArrayRef, Float64Array, Int64Array, ListArray, RecordBatch, StringArray,
    builder::{Float64Builder, Int64Builder, ListBuilder},
    cast::AsArray,
    types::{Float64Type, Int64Type},
};
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use futures::{StreamExt, TryStreamExt, stream};
use lance_core::{Error, Result, datatypes::Schema};
use promql_parser::label::Matchers;
use prost::Message;
use serde::{Deserialize, Serialize};

use crate::{
    files::Files,
    record::TIME,
    table::{Change, Info, Segment, Segments, Table, merged_info},
};

const DESCRIPTIONS: &str = "edge.metrics";
/// The samples of a row are read all or none, so this keeps short time ranges fast.
const MAX_SAMPLES: usize = 2048;
const ROWS: usize = 256;
/// A query that needs more would use up the memory.
const MAX_QUERY_SAMPLES: usize = 10_000_000;

/// The messages of the Prometheus remote write protocol.
mod proto {
    #[derive(Clone, PartialEq, prost::Message)]
    pub struct WriteRequest {
        #[prost(message, repeated, tag = "1")]
        pub timeseries: Vec<TimeSeries>,
        #[prost(message, repeated, tag = "3")]
        pub metadata: Vec<Metadata>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct TimeSeries {
        #[prost(message, repeated, tag = "1")]
        pub labels: Vec<Label>,
        #[prost(message, repeated, tag = "2")]
        pub samples: Vec<Sample>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct Label {
        #[prost(string, tag = "1")]
        pub name: String,
        #[prost(string, tag = "2")]
        pub value: String,
    }

    #[derive(Clone, Copy, PartialEq, prost::Message)]
    pub struct Sample {
        #[prost(double, tag = "1")]
        pub value: f64,
        /// Milliseconds
        #[prost(int64, tag = "2")]
        pub timestamp: i64,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct Metadata {
        #[prost(int32, tag = "1")]
        pub kind: i32,
        #[prost(string, tag = "2")]
        pub name: String,
        #[prost(string, tag = "4")]
        pub help: String,
    }
}

/// The time in microseconds and the value.
pub type Sample = (i64, f64);
pub type Labels = BTreeMap<String, String>;

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct Description {
    pub kind: String,
    pub help: String,
}

/// The samples of one request. The name of a series is that of the metric, and the other labels
/// as a JSON object.
#[derive(Default)]
pub struct Chunk {
    series: Vec<((String, String), Vec<Sample>)>,
    descriptions: Vec<(String, Description)>,
}

/// Reads the body of a remote write request.
pub fn parse(body: &[u8]) -> std::result::Result<Chunk, String> {
    let size = snap::raw::decompress_len(body).map_err(|e| e.to_string())?;
    if size > 256 << 20 {
        return Err("The request is too large".to_string());
    }
    let bytes = snap::raw::Decoder::new()
        .decompress_vec(body)
        .map_err(|e| format!("The body is not compressed with snappy: {e}"))?;
    let request = proto::WriteRequest::decode(&*bytes)
        .map_err(|e| format!("The body is no remote write request: {e}"))?;
    let mut chunk = Chunk::default();
    for series in request.timeseries {
        let labels = series.labels.into_iter();
        let mut labels: Labels = labels
            .filter(|label| !label.value.is_empty())
            .map(|label| (label.name, label.value))
            .collect();
        let Some(name) = labels.remove("__name__") else {
            continue;
        };
        let samples = series.samples.into_iter();
        let samples = samples.map(|sample| (sample.timestamp.saturating_mul(1000), sample.value));
        let labels = serde_json::to_string(&labels).unwrap_or_default();
        chunk.series.push(((name, labels), samples.collect()));
    }
    let kinds = [
        "Unknown",
        "Counter",
        "Gauge",
        "Histogram",
        "GaugeHistogram",
        "Summary",
        "Info",
        "StateSet",
    ];
    for metadata in request.metadata {
        let kind = kinds.get(metadata.kind as usize).unwrap_or(&"Unknown");
        let description = Description {
            kind: kind.to_string(),
            help: metadata.help,
        };
        chunk.descriptions.push((metadata.name, description));
    }
    Ok(chunk)
}

type Series = HashMap<(String, String), Vec<Sample>>;

/// Returns by how many bytes the memory grows.
fn add(series: &mut Series, key: (String, String), samples: Vec<Sample>) -> usize {
    let size = samples.len() * size_of::<Sample>();
    match series.entry(key) {
        Entry::Occupied(mut entry) => {
            entry.get_mut().extend(samples);
            size
        }
        Entry::Vacant(entry) => {
            let (name, labels) = entry.key();
            let size = size + name.len() + labels.len() + 100;
            entry.insert(samples);
            size
        }
    }
}

/// Sorts by time, and keeps one sample per time. Of repeated ones the last wins.
fn normalize(samples: &mut Vec<Sample>) {
    if !samples.is_sorted_by(|a, b| a.0 < b.0) {
        samples.sort_by_key(|(time, _)| *time);
        samples.reverse();
        samples.dedup_by_key(|(time, _)| *time);
        samples.reverse();
    }
}

#[derive(Default)]
struct State {
    active: Series,
    active_bytes: usize,
    frozen: Option<Frozen>,
    descriptions: BTreeMap<String, Description>,
}

struct Frozen {
    series: Arc<Series>,
    bytes: usize,
    through: u64,
}

pub struct Metrics {
    pub org: String,
    pub table: Table,
    state: RwLock<State>,
    /// The frozen samples in a segment that is not committed yet.
    written: Mutex<Option<Arc<Segment>>>,
}

/// What a series has in one place.
#[derive(Clone, Debug)]
pub struct Summary {
    pub name: String,
    pub labels: String,
    pub samples: u64,
    pub end: i64,
}

fn list(data_type: DataType) -> DataType {
    DataType::List(Arc::new(Field::new("item", data_type, true)))
}

fn arrow_schema() -> Arc<ArrowSchema> {
    let field = |name: &str, data_type| Field::new(name, data_type, false);
    Arc::new(ArrowSchema::new(vec![
        field("metric", DataType::Utf8),
        field("labels", DataType::Utf8),
        field(TIME, DataType::Int64),
        field("end", DataType::Int64),
        field("samples", DataType::Int64),
        field("times", list(DataType::Int64)),
        field("values", list(DataType::Float64)),
    ]))
}

fn to_batch(rows: &[(&(String, String), &[Sample])]) -> Result<RecordBatch> {
    let strings = |text: fn(&(String, String)) -> &String| {
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|(key, _)| text(key)),
        )) as ArrayRef
    };
    let numbers = |number: fn(&[Sample]) -> i64| {
        let numbers = rows.iter().map(|(_, samples)| number(samples));
        Arc::new(Int64Array::from_iter_values(numbers)) as ArrayRef
    };
    let mut times = ListBuilder::new(Int64Builder::new());
    let mut values = ListBuilder::new(Float64Builder::new());
    for (_, samples) in rows {
        for (time, value) in *samples {
            times.values().append_value(*time);
            values.values().append_value(*value);
        }
        times.append(true);
        values.append(true);
    }
    Ok(RecordBatch::try_new(
        arrow_schema(),
        vec![
            strings(|(name, _)| name),
            strings(|(_, labels)| labels),
            numbers(|samples| samples.first().map_or(0, |(time, _)| *time)),
            numbers(|samples| samples.last().map_or(0, |(time, _)| *time)),
            numbers(|samples| samples.len() as i64),
            Arc::new(times.finish()),
            Arc::new(values.finish()),
        ],
    )?)
}

fn strings<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a StringArray> {
    let column = batch.column_by_name(name);
    let column = column.and_then(|column| column.as_string_opt::<i32>());
    column.ok_or_else(|| Error::internal(format!("The column {name} is missing")))
}

fn numbers<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a Int64Array> {
    let column = batch.column_by_name(name);
    let column = column.and_then(|column| column.as_primitive_opt::<Int64Type>());
    column.ok_or_else(|| Error::internal(format!("The column {name} is missing")))
}

/// The samples of a row.
fn samples(batch: &RecordBatch) -> Result<impl Fn(usize) -> Vec<Sample>> {
    let lists = |name: &str| -> Result<ListArray> {
        let column = batch.column_by_name(name);
        let column = column.and_then(|column| column.as_list_opt::<i32>());
        column
            .cloned()
            .ok_or_else(|| Error::internal(format!("The column {name} is missing")))
    };
    let (times, values) = (lists("times")?, lists("values")?);
    Ok(move |row: usize| {
        let (times, values) = (times.value(row), values.value(row));
        let times: &Int64Array = times.as_primitive::<Int64Type>();
        let values: &Float64Array = values.as_primitive::<Float64Type>();
        let pairs = times.values().iter().zip(values.values());
        pairs.map(|(time, value)| (*time, *value)).collect()
    })
}

/// Whether a series is wanted.
pub fn matches(matchers: &Matchers, name: &str, labels: &Labels) -> bool {
    let is_match = |matcher: &promql_parser::label::Matcher| {
        let value = match matcher.name.as_str() {
            "__name__" => name,
            label => labels.get(label).map_or("", String::as_str),
        };
        matcher.is_match(value)
    };
    let or = &matchers.or_matchers;
    matchers.matchers.iter().all(is_match)
        && (or.is_empty() || or.iter().any(|all| all.iter().all(is_match)))
}

/// A quick look at the name of a metric, before its labels are read.
fn may_match(matchers: &Matchers, name: &str) -> bool {
    let mut matchers = matchers.matchers.iter();
    matchers.all(|matcher| matcher.name != "__name__" || matcher.is_match(name))
}

impl Metrics {
    pub async fn open(org: &str, files: Files) -> Result<Self> {
        let table = Table::open(files).await?;
        let descriptions = table.metadata(DESCRIPTIONS);
        let state = State {
            descriptions: serde_json::from_str(descriptions.as_deref().unwrap_or("{}"))?,
            ..State::default()
        };
        Ok(Self {
            org: org.to_string(),
            table,
            state: RwLock::new(state),
            written: Mutex::default(),
        })
    }

    /// Makes samples visible that are in the write-ahead log. Returns their size in memory.
    pub fn apply(&self, chunk: Chunk) -> usize {
        let mut state = self.state.write().unwrap();
        state.descriptions.extend(chunk.descriptions);
        let mut bytes = 0;
        for (key, samples) in chunk.series {
            bytes += add(&mut state.active, key, samples);
        }
        state.active_bytes += bytes;
        bytes
    }

    pub fn descriptions(&self) -> BTreeMap<String, Description> {
        self.state.read().unwrap().descriptions.clone()
    }

    pub fn freeze(&self, through: u64) {
        let mut state = self.state.write().unwrap();
        if !state.active.is_empty() {
            assert!(state.frozen.is_none(), "the last flush has not finished");
            state.frozen = Some(Frozen {
                series: Arc::new(std::mem::take(&mut state.active)),
                bytes: std::mem::take(&mut state.active_bytes),
                through,
            });
        }
    }

    /// Writes the frozen samples to a segment, and returns how many bytes of memory that frees.
    /// After an error it can be called again.
    pub async fn flush(&self) -> Result<usize> {
        let (series, bytes, through, descriptions) = {
            let state = self.state.read().unwrap();
            let Some(frozen) = &state.frozen else {
                return Ok(0);
            };
            let descriptions = serde_json::to_string(&state.descriptions)?;
            (
                frozen.series.clone(),
                frozen.bytes,
                frozen.through,
                descriptions,
            )
        };
        let written = self.written.lock().unwrap().take();
        let segment = match written {
            Some(segment) => segment,
            None => {
                let mut series: Vec<_> = series.iter().map(|(k, s)| (k, s.clone())).collect();
                Arc::new(self.write(&mut series, bytes as u64).await?)
            }
        };
        let metadata = [
            Table::flushed_entry(through),
            (DESCRIPTIONS.to_string(), descriptions),
        ];
        let change = Change {
            schema: self.schema()?,
            remove: vec![],
            add: Some(segment.clone()),
            metadata: HashMap::from(metadata),
        };
        match self.table.commit(change).await {
            Ok(segments) => {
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

    fn schema(&self) -> Result<Schema> {
        match self.table.schema() {
            Some(schema) => Ok(schema),
            None => Schema::try_from(arrow_schema().as_ref()),
        }
    }

    async fn write(
        &self,
        series: &mut [(&(String, String), Vec<Sample>)],
        raw: u64,
    ) -> Result<Segment> {
        series.sort_unstable_by_key(|(key, _)| *key);
        series
            .iter_mut()
            .for_each(|(_, samples)| normalize(samples));
        let rows: Vec<(&(String, String), &[Sample])> = series
            .iter()
            .flat_map(|(key, samples)| samples.chunks(MAX_SAMPLES).map(|part| (*key, part)))
            .collect();
        let info = Info {
            rows: rows.len() as u64,
            start: rows.iter().map(|(_, s)| s[0].0).min().unwrap_or(0),
            end: rows
                .iter()
                .map(|(_, s)| s[s.len() - 1].0)
                .max()
                .unwrap_or(0),
            raw,
            ..Info::default()
        };
        let batches: Vec<_> = rows.chunks(ROWS).map(to_batch).collect();
        let batches = stream::iter(batches).boxed();
        self.table.write(&self.schema()?, batches, info).await
    }

    /// Merges small segments, and returns whether there may be more to do.
    pub async fn compact(&self, target: u64) -> Result<bool> {
        let segments = self.table.mergeable(target);
        if segments.is_empty() || !self.table.is_settled() {
            return Ok(false);
        }
        let mut merged = Series::new();
        for segment in &segments {
            let mut batches = self.table.files.read(&segment.name, None, None).await?;
            while let Some(batch) = batches.try_next().await? {
                let (names, labels) = (strings(&batch, "metric")?, strings(&batch, "labels")?);
                let samples = samples(&batch)?;
                for row in 0..batch.num_rows() {
                    let key = (names.value(row).to_string(), labels.value(row).to_string());
                    add(&mut merged, key, samples(row));
                }
            }
        }
        let mut series: Vec<_> = merged
            .iter_mut()
            .map(|(k, s)| (k, std::mem::take(s)))
            .collect();
        let segment = self.write(&mut series, merged_info(&segments).raw).await?;
        let change = Change {
            schema: self.schema()?,
            remove: segments,
            add: Some(Arc::new(segment)),
            metadata: HashMap::new(),
        };
        self.table.publish(self.table.commit(change).await?);
        Ok(true)
    }

    /// Calls `f` with each series in memory while no sample can be added.
    fn with_memory(&self, mut f: impl FnMut(&(String, String), &[Sample])) -> Segments {
        let state = self.state.read().unwrap();
        let frozen = state.frozen.iter().flat_map(|frozen| frozen.series.iter());
        for (key, samples) in frozen.chain(&state.active) {
            f(key, samples);
        }
        self.table.segments()
    }

    /// Where any series with samples between the times are, both included. Without a start, only
    /// what is on the local disk counts: a list of names is not worth reading everything on S3.
    pub async fn summaries(&self, start: i64, end: i64) -> Result<Vec<Summary>> {
        let mut found = vec![];
        let segments = self.with_memory(|(name, labels), samples| {
            if samples.iter().any(|(time, _)| (start..=end).contains(time)) {
                found.push(Summary {
                    name: name.clone(),
                    labels: labels.clone(),
                    samples: samples.len() as u64,
                    end: samples.iter().map(|(time, _)| *time).max().unwrap_or(0),
                });
            }
        });
        let columns = ["metric", "labels", TIME, "end", "samples"];
        for segment in overlapping(&segments, start, end) {
            if start == i64::MIN && !segment.is_local() {
                continue;
            }
            let mut batches = self
                .table
                .files
                .read(&segment.name, Some(&columns), None)
                .await?;
            while let Some(batch) = batches.try_next().await? {
                let (names, labels) = (strings(&batch, "metric")?, strings(&batch, "labels")?);
                let (first, last) = (numbers(&batch, TIME)?, numbers(&batch, "end")?);
                let counts = numbers(&batch, "samples")?;
                let rows = 0..batch.num_rows();
                let rows = rows.filter(|row| first.value(*row) <= end && last.value(*row) >= start);
                found.extend(rows.map(|row| Summary {
                    name: names.value(row).to_string(),
                    labels: labels.value(row).to_string(),
                    samples: counts.value(row) as u64,
                    end: last.value(row),
                }));
            }
        }
        Ok(found)
    }

    /// The samples of the matching series between the times, both included.
    pub async fn select(
        &self,
        matchers: &Matchers,
        start: i64,
        end: i64,
    ) -> Result<Vec<(Labels, Vec<Sample>)>> {
        let mut known: HashMap<String, bool> = HashMap::new();
        let mut is_wanted = |name: &str, labels: &str| {
            if !may_match(matchers, name) {
                return false;
            }
            if let Some(known) = known.get(labels) {
                return *known;
            }
            let parsed: Labels = serde_json::from_str(labels).unwrap_or_default();
            // the name can only be left out of the cache if it is the same for all
            let result = matches(matchers, name, &parsed);
            if matchers
                .matchers
                .iter()
                .any(|m| m.name == "__name__" && !is_pattern(m))
            {
                known.insert(labels.to_string(), result);
            }
            result
        };
        let in_range = |(time, _): &Sample| (start..=end).contains(time);
        let mut found = Series::new();
        let mut in_memory = vec![];
        let segments = self.with_memory(|key, samples| {
            let samples: Vec<Sample> = samples.iter().copied().filter(in_range).collect();
            if !samples.is_empty() && is_wanted(&key.0, &key.1) {
                in_memory.push((key.clone(), samples));
            }
        });
        let mut count = 0;
        for segment in overlapping(&segments, start, end) {
            for (key, samples) in self.read(segment, start, end, &mut is_wanted).await? {
                let samples: Vec<Sample> = samples.into_iter().filter(in_range).collect();
                count += samples.len();
                if count > MAX_QUERY_SAMPLES {
                    return Err(Error::invalid_input(
                        "The query needs too many samples. Choose a shorter time or more labels",
                    ));
                }
                add(&mut found, key, samples);
            }
        }
        for (key, samples) in in_memory {
            add(&mut found, key, samples);
        }
        let series = found.into_iter().map(|((name, labels), mut samples)| {
            normalize(&mut samples);
            let mut labels: Labels = serde_json::from_str(&labels).unwrap_or_default();
            labels.insert("__name__".to_string(), name);
            (labels, samples)
        });
        let mut series: Vec<_> = series.filter(|(_, samples)| !samples.is_empty()).collect();
        series.sort_by(|(a, _), (b, _)| a.cmp(b));
        Ok(series)
    }

    async fn read(
        &self,
        segment: &Segment,
        start: i64,
        end: i64,
        is_wanted: &mut impl FnMut(&str, &str) -> bool,
    ) -> Result<Vec<((String, String), Vec<Sample>)>> {
        let files = &self.table.files;
        let columns = ["metric", "labels", TIME, "end"];
        let mut batches = files.read(&segment.name, Some(&columns), None).await?;
        let (mut keys, mut rows, mut offset) = (vec![], vec![], 0);
        while let Some(batch) = batches.try_next().await? {
            let (names, labels) = (strings(&batch, "metric")?, strings(&batch, "labels")?);
            let (first, last) = (numbers(&batch, TIME)?, numbers(&batch, "end")?);
            for row in 0..batch.num_rows() {
                let (name, labels) = (names.value(row), labels.value(row));
                let is_in_range = first.value(row) <= end && last.value(row) >= start;
                if is_in_range && is_wanted(name, labels) {
                    keys.push((name.to_string(), labels.to_string()));
                    rows.push(offset + row as u32);
                }
            }
            offset += batch.num_rows() as u32;
        }
        let columns = ["times", "values"];
        let mut batches = files
            .read(&segment.name, Some(&columns), Some(&rows))
            .await?;
        let mut found = Vec::with_capacity(rows.len());
        while let Some(batch) = batches.try_next().await? {
            let samples = samples(&batch)?;
            found.extend((0..batch.num_rows()).map(&samples));
        }
        Ok(keys.into_iter().zip(found).collect())
    }
}

fn is_pattern(matcher: &promql_parser::label::Matcher) -> bool {
    !matches!(matcher.op, promql_parser::label::MatchOp::Equal)
}

fn overlapping(segments: &Segments, start: i64, end: i64) -> impl Iterator<Item = &Arc<Segment>> {
    let is_overlapping =
        move |segment: &&Arc<Segment>| segment.info.start <= end && segment.info.end >= start;
    segments.iter().filter(is_overlapping)
}

#[cfg(test)]
impl Chunk {
    pub fn for_test(name: &str, samples: impl Iterator<Item = Sample>) -> Self {
        Self {
            series: vec![((name.to_string(), "{}".to_string()), samples.collect())],
            descriptions: vec![],
        }
    }
}

/// The body that a client would send.
#[cfg(test)]
pub fn encode_for_test(chunk: &Chunk) -> Vec<u8> {
    let timeseries = chunk.series.iter().map(|((name, labels), samples)| {
        let mut labels: Labels = serde_json::from_str(labels).unwrap();
        labels.insert("__name__".to_string(), name.clone());
        let labels = labels
            .into_iter()
            .map(|(name, value)| proto::Label { name, value });
        let samples = samples.iter().map(|(time, value)| proto::Sample {
            value: *value,
            timestamp: time / 1000,
        });
        proto::TimeSeries {
            labels: labels.collect(),
            samples: samples.collect(),
        }
    });
    let request = proto::WriteRequest {
        timeseries: timeseries.collect(),
        metadata: vec![],
    };
    let mut encoder = snap::raw::Encoder::new();
    encoder.compress_vec(&request.encode_to_vec()).unwrap()
}
