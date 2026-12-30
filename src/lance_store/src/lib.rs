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

//! Prototype: one log stream in a Lance table that is written through MemWAL.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    hash::{DefaultHasher, Hash, Hasher},
    ops::Range,
    sync::Arc,
};

use arrow_array::{
    Array, Int64Array, RecordBatch, StringArray,
    cast::AsArray,
    types::{Int64Type, UInt64Type},
};
use arrow_schema::{DataType, Field, Schema};
use datafusion_expr::{Expr, col, lit};
use futures_util::{
    TryStreamExt,
    future::{try_join, try_join_all},
};
pub use lance::Error;
use lance::{
    Dataset, Result,
    dataset::{
        ProjectionRequest, ROW_ID,
        builder::DatasetBuilder,
        mem_wal::{
            DatasetMemWalExt, LsmScanner, ShardSnapshot, ShardWriter, ShardWriterConfig,
            scanner::{InMemoryMemTables, SsTableCache},
            util::sstable_uri,
        },
        scanner::ColumnOrdering,
    },
    deps::datafusion::common::ScalarValue,
    index::DatasetIndexExt,
};
use lance_datafusion::udf::CONTAINS_TOKENS_UDF;
use lance_file::version::LanceFileVersion;
use lance_index::{
    IndexType,
    mem_wal::SsTable,
    scalar::{
        FullTextSearchQuery,
        inverted::{
            InvertedIndexParams,
            query::{FtsQuery, MatchQuery, Operator},
        },
    },
};
use lance_io::object_store::{ObjectStoreParams, StorageOptionsAccessor};
use tokio::sync::Mutex;
use uuid::Uuid;

const ID: &str = "_id";
const TIMESTAMP: &str = "_timestamp";
const TEXT: &str = "_all";
/// What the histogram on the logs page is split by.
const LEVEL: &str = "_level";
const SOURCE: &str = "_source";
const TEXT_INDEX: &str = "_all_fts";
const COMPRESSION_META_KEY: &str = "lance-encoding:compression";
const COMPRESSION: &str = "zstd";
const SHARD: Uuid = Uuid::from_u128(1);
const MAX_OPEN_FILES: u64 = 1000;

/// Counts by start of the bucket and level.
pub type Histogram = BTreeMap<i64, BTreeMap<String, u64>>;

pub struct Row {
    /// A row with the id of an earlier one is that row sent again, and is found once.
    pub id: String,
    pub timestamp: i64,
    /// What a full text search looks at.
    pub text: String,
    pub level: Option<String>,
    /// The whole record as JSON.
    pub source: String,
}

pub struct LanceStore {
    dataset: Arc<Dataset>,
    /// None after a failed write, until the next one opens a new writer.
    writer: Mutex<Option<Arc<ShardWriter>>>,
    ids: std::sync::Mutex<Ids>,
    open_files: Arc<SsTableCache>,
    /// The time of the newest row in each flushed file, by its URI.
    newest_times: std::sync::Mutex<HashMap<String, i64>>,
}

struct Match {
    timestamp: i64,
    id: String,
    source: String,
}

/// Tells Lance which ids it has to look for in newer files, instead of every one.
#[derive(Default)]
struct Ids {
    /// Hashes, so an id can be taken for a repeated one, which only costs a lookup.
    seen: HashSet<u64>,
    repeated: Arc<HashSet<ScalarValue>>,
}

impl Ids {
    fn add(&mut self, id: &str) {
        let mut hasher = DefaultHasher::new();
        id.hash(&mut hasher);
        if !self.seen.insert(hasher.finish()) {
            Arc::make_mut(&mut self.repeated).insert(ScalarValue::from(id));
        }
    }
}

impl LanceStore {
    /// Opens the table, creates it if it is not there, and replays its WAL.
    pub async fn open(uri: &str) -> Result<Self> {
        let dataset = Arc::new(open_table(uri).await?);
        let writer = Mutex::new(Some(open_writer(&dataset).await?));
        let store = Self {
            dataset,
            writer,
            ids: Default::default(),
            open_files: Arc::new(SsTableCache::new(MAX_OPEN_FILES)),
            newest_times: Default::default(),
        };
        let (_, files) = store.snapshot().await?;
        // the times would otherwise be read by the first search, and slow it down
        try_join(store.read_ids(), store.newest_first(files)).await?;
        Ok(store)
    }

    /// Finds the ids that are in more than one file, each of which has an id once.
    async fn read_ids(&self) -> Result<()> {
        let scanner = self
            .every_copy()
            .await?
            .with_append_only(Default::default())
            .project(&[ID])?;
        let mut batches = scanner.try_into_stream().await?;
        while let Some(batch) = batches.try_next().await? {
            let column: &StringArray = batch.column(0).as_string();
            let mut ids = self.ids.lock().expect("ids");
            column.iter().flatten().for_each(|id| ids.add(id));
        }
        Ok(())
    }

    /// Returns after the rows are durable. After an error they may or may not be stored.
    pub async fn append(&self, rows: &[Row]) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        {
            // before the write, so that a reader that sees a row knows its id
            let mut ids = self.ids.lock().expect("ids");
            rows.iter().for_each(|row| ids.add(&row.id));
        }
        let writer = self.writer().await?;
        let result = writer.put(vec![self.to_batch(rows)?]).await;
        if result.is_err() {
            self.discard(&writer).await;
        }
        result.map(|_| ())
    }

    fn to_batch(&self, rows: &[Row]) -> Result<RecordBatch> {
        let columns: Vec<Arc<dyn Array>> = vec![
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| &r.id))),
            Arc::new(Int64Array::from_iter_values(
                rows.iter().map(|r| r.timestamp),
            )),
            // contains_tokens is case sensitive
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|r| r.text.to_lowercase()),
            )),
            Arc::new(StringArray::from_iter(
                rows.iter().map(|r| r.level.as_deref()),
            )),
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|r| &r.source),
            )),
        ];
        // an older table has other compression settings, and the writer compares those too
        let schema = Arc::new(Schema::from(self.dataset.schema()));
        Ok(RecordBatch::try_new(schema, columns)?)
    }

    pub async fn count(&self) -> Result<u64> {
        self.scanner().await?.count_rows().await
    }

    /// The JSON of every record.
    pub async fn sources(&self) -> Result<Vec<String>> {
        let scanner = self.scanner().await?.project(&[SOURCE])?;
        strings(&scanner.try_into_batch().await?)
    }

    /// The JSON of the records that have every word of `text`, best match first.
    pub async fn search(&self, text: &str, limit: Option<i64>) -> Result<Vec<String>> {
        let scanner = self
            .scanner()
            .await?
            .project(&[SOURCE])?
            .full_text_search(match_all(text).limit(limit))?;
        strings(&scanner.try_into_batch().await?)
    }

    /// Counts with a filter that the index answers, because a search would rank every match.
    pub async fn count_matches(&self, text: &str) -> Result<u64> {
        // the MemWAL scanner's SQL parser does not know contains_tokens
        let filter = CONTAINS_TOKENS_UDF.call(vec![col(TEXT), lit(text.to_lowercase())]);
        let scanner = self
            .scanner()
            .await?
            .with_memtable_filter_indexes(true)
            .filter_expr(filter);
        scanner.count_rows().await
    }

    /// The JSON of the newest records that have every word of `text`, what the logs page lists.
    pub async fn newest_matches(&self, text: &str, limit: usize) -> Result<Vec<String>> {
        let filter = CONTAINS_TOKENS_UDF.call(vec![col(TEXT), lit(text.to_lowercase())]);
        let (memory, files) = self.snapshot().await?;
        let mut files = self.newest_first(files).await?;
        let scanner = self
            .lsm_scanner(false, memory, vec![])
            .await?
            .with_append_only(self.repeated())
            .with_memtable_filter_indexes(true)
            .filter_expr(filter.clone())
            .project(&[ID, TIMESTAMP, SOURCE])?
            .order_by(Some(vec![newest_first()]))?
            .limit(Some(limit as i64), None)?;
        let in_memory = scanner.try_into_batch().await?;
        let mut found = newest(matches(&in_memory, &in_memory)?, limit);
        // one file is mostly enough, and a rare word that is in few files soon searches them all
        let mut at_once = 1;
        loop {
            let oldest = found.last().filter(|_| found.len() == limit);
            let oldest = oldest.map(|row| row.timestamp);
            let can_add = |(time, _): &&(i64, _)| oldest.is_none_or(|oldest| *time > oldest);
            let count = files.iter().take(at_once).take_while(can_add).count();
            if count == 0 {
                break;
            }
            let searches = files
                .drain(..count)
                .map(|(_, file)| tokio::spawn(newest_in_file(file, filter.clone(), limit)));
            for search in searches.collect::<Vec<_>>() {
                found.extend(search.await.map_err(|e| Error::internal(e.to_string()))??);
            }
            found = newest(found, limit);
            at_once *= 4;
        }
        Ok(found.into_iter().map(|row| row.source).collect())
    }

    /// The files with the time of their newest row, from the newest to the oldest.
    async fn newest_first(&self, files: Vec<SsTable>) -> Result<Vec<(i64, Arc<Dataset>)>> {
        let writer = self.writer().await?;
        let dir_id = &writer.config().dir_id;
        let mut opened = try_join_all(files.iter().map(|file| async move {
            let uri = sstable_uri(self.dataset.uri(), dir_id, &SHARD, &file.path);
            let session = Some(self.dataset.session());
            let store_params = Some(store_params());
            let open = self.open_files.get_or_open(&uri, session, store_params);
            self.newest_time(uri.clone(), open.await?).await
        }))
        .await?;
        if !self.dataset.fragments().is_empty() {
            let uri = self.dataset.uri().to_string();
            opened.push(self.newest_time(uri, self.dataset.clone()).await?);
        }
        opened.sort_by_key(|(time, _)| std::cmp::Reverse(*time));
        Ok(opened)
    }

    async fn newest_time(&self, uri: String, file: Arc<Dataset>) -> Result<(i64, Arc<Dataset>)> {
        let known = self.newest_times.lock().expect("times").get(&uri).copied();
        if let Some(time) = known {
            return Ok((time, file));
        }
        let newest = newest_times(&file, None, 1).await?;
        let times = newest[TIMESTAMP].as_primitive::<Int64Type>();
        let time = times.values().first().copied().unwrap_or(i64::MIN);
        self.newest_times.lock().expect("times").insert(uri, time);
        Ok((time, file))
    }

    /// [Self::count_matches] through a ranked search, to compare the two.
    pub async fn count_ranked(&self, text: &str) -> Result<u64> {
        let scanner = self.scanner().await?.full_text_search(match_all(text))?;
        scanner.count_rows().await
    }

    /// Rows per `width` microseconds and level, what the logs page shows when it opens.
    pub async fn histogram(&self, time: Range<i64>, width: i64) -> Result<Histogram> {
        let filter = col(TIMESTAMP)
            .gt_eq(lit(time.start))
            .and(col(TIMESTAMP).lt(lit(time.end)));
        let scanner = self
            .scanner()
            .await?
            .filter_expr(filter)
            .project(&[TIMESTAMP, LEVEL])?;
        let mut batches = scanner.try_into_stream().await?;
        let mut histogram = Histogram::new();
        while let Some(batch) = batches.try_next().await? {
            let times: &Int64Array = batch.column(0).as_primitive();
            let levels: &StringArray = batch.column(1).as_string();
            for (time, level) in times.values().iter().zip(levels) {
                let bucket = histogram.entry(time - time % width).or_default();
                let level = level.unwrap_or_default();
                match bucket.get_mut(level) {
                    Some(count) => *count += 1,
                    None => _ = bucket.insert(level.to_string(), 1),
                }
            }
        }
        Ok(histogram)
    }

    /// Bytes that the rows and indexes in memory take.
    pub async fn memory_bytes(&self) -> Result<usize> {
        Ok(self.writer().await?.memory().retained_bytes())
    }

    /// Lance disables a writer for good when its WAL cannot be written, such as on a full disk.
    async fn writer(&self) -> Result<Arc<ShardWriter>> {
        let mut writer = self.writer.lock().await;
        if let Some(writer) = writer.as_ref() {
            return Ok(writer.clone());
        }
        let opened = open_writer(&self.dataset).await?;
        *writer = Some(opened.clone());
        Ok(opened)
    }

    async fn discard(&self, failed: &Arc<ShardWriter>) {
        let mut writer = self.writer.lock().await;
        if writer.as_ref().is_some_and(|w| Arc::ptr_eq(w, failed)) {
            *writer = None;
            // the tasks of a disabled writer would otherwise keep its memory
            let _ = failed.abort().await;
        }
    }

    async fn scanner(&self) -> Result<LsmScanner> {
        let scanner = self.every_copy().await?;
        // after the scanner was made, so that it has the ids of all its rows
        Ok(scanner.with_append_only(self.repeated()))
    }

    fn repeated(&self) -> Arc<HashSet<ScalarValue>> {
        self.ids.lock().expect("ids").repeated.clone()
    }

    async fn every_copy(&self) -> Result<LsmScanner> {
        let (memory, files) = self.snapshot().await?;
        // Lance fails to filter by the index of a table that has no rows
        let has_rows = !self.dataset.fragments().is_empty();
        self.lsm_scanner(has_rows, memory, files).await
    }

    async fn snapshot(&self) -> Result<(InMemoryMemTables, Vec<SsTable>)> {
        let writer = self.writer().await?;
        // memory first: rows that are flushed in between are then seen twice, not missed
        let memory = writer.in_memory_memtable_refs().await?;
        let manifest = writer.manifest().await?;
        Ok((memory, manifest.map_or(vec![], |m| m.sstables)))
    }

    async fn lsm_scanner(
        &self,
        with_table: bool,
        memory: InMemoryMemTables,
        files: Vec<SsTable>,
    ) -> Result<LsmScanner> {
        let mut shard = ShardSnapshot::new(SHARD).with_current_generation(memory.active.generation);
        for file in files {
            shard = shard.with_sstable(file.generation, file.path);
        }
        let key = vec![ID.to_string()];
        let scanner = if with_table {
            LsmScanner::new(self.dataset.clone(), vec![shard], key)
        } else {
            let schema = Arc::new(Schema::from(self.dataset.schema()));
            LsmScanner::without_base_table(schema, self.dataset.uri(), vec![shard], key)
                .with_session(self.dataset.session())
                .with_store_params(store_params())
        };
        Ok(scanner
            .with_sstable_cache(self.open_files.clone())
            .with_mem_wal_dir_id(self.writer().await?.config().dir_id.clone())
            .with_in_memory_memtables(SHARD, memory))
    }
}

/// Without this Lance does not sync local files, even for "durable" writes.
fn store_params() -> ObjectStoreParams {
    ObjectStoreParams {
        storage_options_accessor: Some(Arc::new(StorageOptionsAccessor::with_static_options(
            HashMap::from([("local_fsync".to_string(), "true".to_string())]),
        ))),
        ..Default::default()
    }
}

/// A crash can leave a table without its index or MemWAL, so each step checks for itself.
async fn open_table(uri: &str) -> Result<Dataset> {
    let opened = DatasetBuilder::from_uri(uri)
        .with_store_params(store_params())
        .load()
        .await;
    let mut dataset = match opened {
        Ok(dataset) => dataset,
        Err(Error::DatasetNotFound { .. }) => create_table(uri, compressed(&schema())).await?,
        Err(e) => return Err(e),
    };
    let indexes = dataset.load_indices().await?;
    if !indexes.iter().any(|index| index.name == TEXT_INDEX) {
        let params = InvertedIndexParams::default()
            .stem(false)
            .remove_stop_words(false)
            // with a limit, Lance does not use the index for contains_tokens
            .max_token_length(None)
            .ascii_folding(false)
            // the text is in lower case already, and so the index is exact
            .lower_case(false);
        dataset
            .create_index(
                &[TEXT],
                IndexType::Inverted,
                Some(TEXT_INDEX.to_string()),
                &params,
                true,
            )
            .await?;
    }
    if dataset.mem_wal_index_details().await?.is_none() {
        dataset
            .initialize_mem_wal()
            .maintained_indexes([TEXT_INDEX])
            .execute()
            .await?;
    }
    Ok(dataset)
}

async fn create_table(uri: &str, schema: Arc<Schema>) -> Result<Dataset> {
    let empty = arrow_array::RecordBatchIterator::new(
        vec![Ok(RecordBatch::new_empty(schema.clone()))],
        schema,
    );
    let params = lance::dataset::WriteParams {
        store_params: Some(store_params()),
        // the default of Lance 15, so that an upgrade does not change the files unnoticed
        data_storage_version: Some(LanceFileVersion::V2_2),
        ..Default::default()
    };
    Dataset::write(empty, uri, Some(params)).await
}

async fn open_writer(dataset: &Dataset) -> Result<Arc<ShardWriter>> {
    let config = ShardWriterConfig::new(SHARD)
        .with_durable_write(true)
        .with_delete_flushed_wal(true)
        .with_index_compression(COMPRESSION);
    Ok(Arc::new(dataset.mem_wal_writer(SHARD, config).await?))
}

fn schema() -> Arc<Schema> {
    // Lance 15 also needs the key to scan: without one it takes all rows for the same row
    let key = HashMap::from([(
        "lance-schema:unenforced-primary-key".to_string(),
        "true".to_string(),
    )]);
    Arc::new(Schema::new(vec![
        Field::new(ID, DataType::Utf8, false).with_metadata(key),
        Field::new(TIMESTAMP, DataType::Int64, false),
        Field::new(TEXT, DataType::Utf8, false),
        Field::new(LEVEL, DataType::Utf8, true),
        Field::new(SOURCE, DataType::Utf8, false),
    ]))
}

fn compressed(schema: &Schema) -> Arc<Schema> {
    let fields = schema.fields().iter().map(|field| {
        let mut metadata = field.metadata().clone();
        metadata.insert(COMPRESSION_META_KEY.to_string(), COMPRESSION.to_string());
        field.as_ref().clone().with_metadata(metadata)
    });
    Arc::new(Schema::new(fields.collect::<Vec<_>>()))
}

fn match_all(text: &str) -> FullTextSearchQuery {
    let query = MatchQuery::new(text.to_lowercase())
        .with_column(Some(TEXT.to_string()))
        .with_fuzziness(Some(0))
        .with_operator(Operator::And);
    FullTextSearchQuery::new_query(FtsQuery::Match(query))
}

fn newest_first() -> ColumnOrdering {
    ColumnOrdering::desc_nulls_last(TIMESTAMP.to_string())
}

/// The times and row ids of the newest matches.
async fn newest_times(file: &Dataset, filter: Option<Expr>, limit: usize) -> Result<RecordBatch> {
    let mut scan = file.scan();
    if let Some(filter) = filter {
        scan.filter_expr(filter);
    }
    scan.project(&[TIMESTAMP])?
        .with_row_id()
        .order_by(Some(vec![newest_first()]))?
        .limit(Some(limit as i64), None)?;
    scan.try_into_batch().await
}

/// Reads the text of the newest matches only, because a common word is in most rows.
async fn newest_in_file(file: Arc<Dataset>, filter: Expr, limit: usize) -> Result<Vec<Match>> {
    let newest = newest_times(&file, Some(filter), limit).await?;
    let row_ids = newest[ROW_ID].as_primitive::<UInt64Type>().values();
    let columns = ProjectionRequest::from_columns([ID, SOURCE], file.schema());
    let rows = file.take_rows(row_ids, columns).await?;
    matches(&newest, &rows)
}

fn matches(times: &RecordBatch, rows: &RecordBatch) -> Result<Vec<Match>> {
    let times = times[TIMESTAMP].as_primitive::<Int64Type>().values();
    let ids = rows[ID].as_string::<i32>().iter().flatten();
    let rows = times.iter().zip(ids).zip(strings(rows)?);
    let to_match = |((&timestamp, id), source): ((_, &str), _)| Match {
        timestamp,
        id: id.to_string(),
        source,
    };
    Ok(rows.map(to_match).collect())
}

/// The newest `limit` rows, each id once.
fn newest(mut found: Vec<Match>, limit: usize) -> Vec<Match> {
    found.sort_by_key(|row| std::cmp::Reverse(row.timestamp));
    let mut seen = HashSet::new();
    found.retain(|row| seen.insert(row.id.clone()));
    found.truncate(limit);
    found
}

fn strings(batch: &RecordBatch) -> Result<Vec<String>> {
    let column = batch
        .column_by_name(SOURCE)
        .and_then(|c| c.as_any().downcast_ref::<StringArray>())
        .ok_or_else(|| Error::internal(format!("no {SOURCE} column in {}", batch.schema())))?;
    Ok(column.iter().flatten().map(str::to_string).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(i: usize, text: &str) -> Row {
        Row {
            id: i.to_string(),
            timestamp: i as i64,
            text: text.to_string(),
            level: (i % 2 == 0).then(|| "error".to_string()),
            source: format!("{{\"i\":{i}}}"),
        }
    }

    #[tokio::test]
    async fn test_search_finds_records_with_every_word() {
        let dir = tempfile::tempdir().unwrap();
        let store = LanceStore::open(dir.path().to_str().unwrap())
            .await
            .unwrap();
        let rows = [
            row(1, "disk is full"),
            row(2, "Disk OK"),
            row(3, "cpu full"),
        ];
        store.append(&rows).await.unwrap();
        assert_eq!(store.count_matches("disk").await.unwrap(), 2);
        assert_eq!(
            store.search("full disk", None).await.unwrap(),
            ["{\"i\":1}"]
        );
        assert_eq!(store.count_matches("dis").await.unwrap(), 0);
        for (limit, newest) in [(1, vec!["{\"i\":2}"]), (9, vec!["{\"i\":2}", "{\"i\":1}"])] {
            assert_eq!(store.newest_matches("disk", limit).await.unwrap(), newest);
        }

        let long = "a".repeat(100);
        store.append(&[row(4, &long)]).await.unwrap();
        for (words, found) in [("DISK", 2), ("full disk", 1), ("it's", 0), (&long, 1)] {
            assert_eq!(store.count_matches(words).await.unwrap(), found, "{words}");
            assert_eq!(store.count_ranked(words).await.unwrap(), found, "{words}");
        }
    }

    #[tokio::test]
    async fn test_rows_survive_a_writer_that_was_never_closed() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let store = LanceStore::open(uri).await.unwrap();
        store.append(&[row(1, "first")]).await.unwrap();
        std::mem::forget(store);

        let store = LanceStore::open(uri).await.unwrap();
        store.append(&[row(2, "second")]).await.unwrap();
        assert_eq!(store.count().await.unwrap(), 2);
        assert_eq!(store.count_matches("first").await.unwrap(), 1);
    }

    #[tokio::test]
    async fn test_histogram_counts_by_time_and_level() {
        let dir = tempfile::tempdir().unwrap();
        let store = LanceStore::open(dir.path().to_str().unwrap())
            .await
            .unwrap();
        let rows: Vec<Row> = (0..30).map(|i| row(i, "x")).collect();
        store.append(&rows).await.unwrap();
        let histogram = store.histogram(5..25, 10).await.unwrap();
        let counts = |none, error| BTreeMap::from([(String::new(), none), ("error".into(), error)]);
        let expected = [(0, counts(3, 2)), (10, counts(5, 5)), (20, counts(2, 3))];
        assert_eq!(histogram, BTreeMap::from(expected));
    }

    #[tokio::test]
    async fn test_a_resent_row_is_stored_once() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let store = LanceStore::open(uri).await.unwrap();
        store
            .append(&[row(1, "same"), row(2, "same")])
            .await
            .unwrap();
        store.append(&[row(1, "same")]).await.unwrap();
        assert_eq!(store.count().await.unwrap(), 2);
        assert_eq!(store.count_matches("same").await.unwrap(), 2);
        drop(store);

        let store = LanceStore::open(uri).await.unwrap();
        store.append(&[row(2, "same")]).await.unwrap();
        assert_eq!(store.count().await.unwrap(), 2);
        assert_eq!(store.count_matches("same").await.unwrap(), 2);
    }

    #[tokio::test]
    async fn test_copies_in_different_files_count_once() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut store = LanceStore::open(uri).await.unwrap();
        for ids in [1..4, 3..6, 5..8] {
            let rows: Vec<Row> = ids.map(|i| row(i, "same")).collect();
            store.append(&rows).await.unwrap();
            let writer = store.writer().await.unwrap();
            writer.force_freeze_active().await.unwrap();
            writer.wait_for_flush_drain().await.unwrap();
        }
        store
            .append(&[row(1, "same"), row(9, "same")])
            .await
            .unwrap();
        for reopened in [false, true] {
            if reopened {
                drop(store);
                store = LanceStore::open(uri).await.unwrap();
            }
            assert_eq!(store.count().await.unwrap(), 8);
            assert_eq!(store.count_matches("same").await.unwrap(), 8);
            let histogram = store.histogram(0..10, 10).await.unwrap();
            assert_eq!(histogram[&0].values().sum::<u64>(), 8);
            let repeated = store.ids.lock().unwrap().repeated.len();
            assert_eq!(repeated, 3);
        }
    }

    #[tokio::test]
    async fn test_saved_log_files_are_deleted_without_losing_rows() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let log_files = || {
            let mut dirs = vec![dir.path().to_path_buf()];
            let mut files = 0;
            while let Some(dir) = dirs.pop() {
                for entry in std::fs::read_dir(&dir).unwrap().map(|e| e.unwrap().path()) {
                    match entry.is_dir() {
                        true => dirs.push(entry),
                        false => files += usize::from(dir.ends_with("wal")),
                    }
                }
            }
            files
        };
        let store = LanceStore::open(uri).await.unwrap();
        for i in 0..5 {
            store.append(&[row(i, "same")]).await.unwrap();
        }
        assert_eq!(log_files(), 5);
        let writer = store.writer().await.unwrap();
        writer.force_freeze_active().await.unwrap();
        writer.wait_for_flush_drain().await.unwrap();
        store.append(&[row(5, "same")]).await.unwrap();
        // Aborting waits for the cleanup, and leaves row 5 only in the log
        writer.abort().await.unwrap();
        assert_eq!(log_files(), 2);
        drop((writer, store));

        let store = LanceStore::open(uri).await.unwrap();
        assert_eq!(store.count().await.unwrap(), 6);
        assert_eq!(store.count_matches("same").await.unwrap(), 6);
    }

    /// Tables from before the compression keep their settings and accept new rows.
    #[tokio::test]
    async fn test_an_uncompressed_table_can_still_be_used() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        create_table(uri, schema()).await.unwrap();
        for i in 0..2 {
            let store = LanceStore::open(uri).await.unwrap();
            store.append(&[row(i, "same")]).await.unwrap();
            assert_eq!(store.count_matches("same").await.unwrap(), i as u64 + 1);
            let writer = store.writer().await.unwrap();
            writer.force_freeze_active().await.unwrap();
            writer.wait_for_flush_drain().await.unwrap();
        }
    }

    /// Files overlap in time, and the newest one has late rows, as edge clusters send them.
    #[tokio::test]
    async fn test_newest_matches_are_the_newest_of_all_files() {
        let dir = tempfile::tempdir().unwrap();
        let store = LanceStore::open(dir.path().to_str().unwrap())
            .await
            .unwrap();
        let text = |i: usize| match i {
            0 => "even only once",
            i if i % 2 == 0 => "even",
            _ => "odd",
        };
        let files: [Vec<usize>; 4] = [
            (0..40).collect(),
            (60..90).chain(20..25).collect(),
            (35..70).collect(),
            (90..95).chain(5..15).collect(),
        ];
        for ids in files {
            let rows: Vec<Row> = ids.into_iter().map(|i| row(i, text(i))).collect();
            store.append(&rows).await.unwrap();
            let writer = store.writer().await.unwrap();
            writer.force_freeze_active().await.unwrap();
            writer.wait_for_flush_drain().await.unwrap();
        }
        let rows: Vec<Row> = [95, 50, 3].map(|i| row(i, text(i))).into();
        store.append(&rows).await.unwrap();
        for word in ["even", "odd", "even once", "none"] {
            for limit in [1, 2, 7, 30, 1000] {
                let has_word = |i: &usize| word.split(' ').all(|w| text(*i).contains(w));
                let expected = (0..96).rev().filter(has_word).take(limit);
                let expected: Vec<String> = expected.map(|i| row(i, "").source).collect();
                let found = store.newest_matches(word, limit).await.unwrap();
                assert_eq!(found, expected, "{word} {limit}");
            }
        }
    }

    #[tokio::test]
    async fn test_a_failed_writer_is_replaced() {
        let dir = tempfile::tempdir().unwrap();
        let store = LanceStore::open(dir.path().to_str().unwrap())
            .await
            .unwrap();
        store.append(&[row(1, "first")]).await.unwrap();
        // another writer takes the shard, so the first one can never write again
        let other = open_writer(&store.dataset).await.unwrap();
        assert!(store.append(&[row(2, "refused")]).await.is_err());
        drop(other);
        store.append(&[row(3, "third")]).await.unwrap();
        assert_eq!(store.count().await.unwrap(), 2);
    }
}
