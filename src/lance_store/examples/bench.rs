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

//! Compares text searches in Lance MemWAL, an ordinary Lance table and tantivy, and measures what
//! many small tables cost. Run it in release mode, with the page cache dropped before a query to
//! time a cold start:
//! bench tables DIR COUNT | bench build DIR ROWS | bench memwal|table|tantivy|fresh DIR ROWS

use std::{path::Path, sync::Arc, time::Instant};

use arrow_array::{RecordBatch, RecordBatchIterator, StringArray, cast::AsArray};
use arrow_schema::{DataType, Field, Schema};
use lance::{Dataset, index::DatasetIndexExt};
use lance_index::{
    IndexType,
    scalar::{
        FullTextSearchQuery,
        inverted::{
            InvertedIndexParams,
            query::{FtsQuery, MatchQuery, Operator},
        },
    },
};
use lance_store::{LanceStore, Row};
use tantivy::{
    DocAddress, DocSet, Index, IndexWriter, Searcher, TERMINATED, TantivyDocument, Term,
    collector::{Count, TopDocs},
    directory::MmapDirectory,
    doc,
    query::{BooleanQuery, EnableScoring, Query, TermQuery},
    schema::{IndexRecordOption, STORED, Schema as TantivySchema, TEXT, Value},
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

const BATCH: usize = 1000;
const LIMIT: usize = 100;
const FRESH_ROUNDS: usize = 100;
const SEARCHES: [&str; 6] = [
    "info",
    "error",
    "timeout",
    "error timeout",
    "req4242",
    "nosuchword",
];

fn line(i: usize) -> String {
    let h = (i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 20;
    let level = ["info", "info", "info", "info", "warn", "error"][(h % 6) as usize];
    let action = ["login", "checkout", "search", "upload", "refund"][(h / 6 % 5) as usize];
    let end = if h / 30 % 50 == 0 { "timeout" } else { "done" };
    format!(
        "{level} service{} {action} user{} took {}ms req{i} {end}",
        h / 1500 % 40,
        h / 60000 % 20000,
        h % 900
    )
}

fn rows(from: usize, to: usize) -> Vec<Row> {
    (from..to)
        .map(|i| Row {
            id: format!("{i:016}"),
            timestamp: i as i64,
            text: line(i),
            level: Some(["info", "warn", "error"][i % 3].to_string()),
            source: format!("{{\"_timestamp\":{i},\"message\":\"{}\"}}", line(i)),
        })
        .collect()
}

fn dir_bytes(path: &Path) -> u64 {
    let entries = std::fs::read_dir(path).into_iter().flatten().flatten();
    entries
        .map(|e| match e.metadata() {
            Ok(m) if m.is_dir() => dir_bytes(&e.path()),
            Ok(m) => m.len(),
            Err(_) => 0,
        })
        .sum()
}

fn status(key: &str) -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let line = status.lines().find(|l| l.starts_with(key));
    line.and_then(|l| l.split_whitespace().nth(1)?.parse().ok())
        .unwrap_or(0)
}

/// What a search has to find: how many rows, and the newest of them.
struct Expected {
    count: usize,
    newest: Vec<String>,
}

fn expected(words: &str, n: usize) -> Expected {
    let is_match = |i: &usize| {
        let line = line(*i);
        words.split(' ').all(|w| line.split(' ').any(|l| l == w))
    };
    let matches: Vec<usize> = (0..n).rev().filter(is_match).collect();
    let newest = matches.iter().take(LIMIT);
    Expected {
        count: matches.len(),
        newest: newest.map(|&i| rows(i, i + 1).remove(0).source).collect(),
    }
}

/// Runs a search for about 2 seconds, 100 times at most, and prints the first run on its own.
async fn time<T>(
    engine: &str,
    what: &str,
    words: &str,
    run: impl AsyncFn() -> Result<T>,
) -> Result<T> {
    let start = Instant::now();
    let mut found = run().await?;
    let first = start.elapsed().as_secs_f64() * 1e3;
    let mut ms = vec![];
    while ms.len() < 10 || (ms.len() < 100 && start.elapsed().as_secs() < 2) {
        let start = Instant::now();
        found = run().await?;
        ms.push(start.elapsed().as_secs_f64() * 1e3);
    }
    ms.sort_by(f64::total_cmp);
    println!(
        "{engine:8} {what:10} {words:14} first {first:8.2} median {:8.2} p95 {:8.2} ms",
        ms[ms.len() / 2],
        ms[ms.len() * 95 / 100]
    );
    Ok(found)
}

async fn build_mem_wal(dir: &Path, n: usize) -> Result<()> {
    let store = LanceStore::open(dir.to_str().ok_or("path")?).await?;
    let start = Instant::now();
    for from in (0..n).step_by(BATCH * 16) {
        let appends = (from..(from + BATCH * 16).min(n)).step_by(BATCH).map(|b| {
            let batch = rows(b, (b + BATCH).min(n));
            let store = &store;
            async move { store.append(&batch).await }
        });
        for result in futures_util::future::join_all(appends).await {
            result?;
        }
    }
    println!(
        "memwal: wrote {n} rows in {:.1}s, each batch synced, {} MB on disk",
        start.elapsed().as_secs_f64(),
        dir_bytes(dir) >> 20
    );
    Ok(())
}

/// Newest first, as OpenObserve sorts its files, so that a scan can stop at the limit.
async fn build_table(dir: &Path, n: usize) -> Result<()> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("_all", DataType::Utf8, false),
        Field::new("_source", DataType::Utf8, false),
    ]));
    let start = Instant::now();
    let batches = (0..n).step_by(BATCH * 16).rev().map(|from| {
        let rows = rows(from, (from + BATCH * 16).min(n));
        let text = StringArray::from_iter_values(rows.iter().rev().map(|r| &r.text));
        let source = StringArray::from_iter_values(rows.iter().rev().map(|r| &r.source));
        RecordBatch::try_new(schema.clone(), vec![Arc::new(text), Arc::new(source)])
    });
    let batches: Vec<_> = batches.collect();
    let reader = RecordBatchIterator::new(batches, schema);
    let mut table = Dataset::write(reader, dir.to_str().ok_or("path")?, None).await?;
    let params = InvertedIndexParams::default()
        .stem(false)
        .remove_stop_words(false)
        .ascii_folding(false)
        .lower_case(false)
        .max_token_length(None);
    table
        .create_index(&["_all"], IndexType::Inverted, None, &params, true)
        .await?;
    println!(
        "table: written and indexed in {:.1}s, {} MB on disk",
        start.elapsed().as_secs_f64(),
        dir_bytes(dir) >> 20
    );
    Ok(())
}

/// One segment, newest first, as OpenObserve writes an index file.
fn build_tantivy(dir: &Path, n: usize) -> Result<()> {
    let mut schema = TantivySchema::builder();
    let text = schema.add_text_field("_all", TEXT);
    let source = schema.add_text_field("_source", STORED);
    std::fs::create_dir_all(dir)?;
    let start = Instant::now();
    let index = Index::builder().schema(schema.build());
    let mut writer = index.single_segment_index_writer(MmapDirectory::open(dir)?, 1 << 30)?;
    for i in (0..n).rev() {
        let row = rows(i, i + 1).remove(0);
        writer.add_document(doc!(text => row.text, source => row.source))?;
    }
    writer.finalize()?;
    println!(
        "tantivy: indexed in {:.1}s, {} MB on disk",
        start.elapsed().as_secs_f64(),
        dir_bytes(dir) >> 20
    );
    Ok(())
}

async fn query_mem_wal(dir: &Path, n: usize) -> Result<()> {
    let start = Instant::now();
    let store = LanceStore::open(dir.to_str().ok_or("path")?).await?;
    println!(
        "memwal   opened in {:.0} ms",
        start.elapsed().as_secs_f64() * 1e3
    );
    for words in SEARCHES {
        let expected = expected(words, n);
        let count = time("memwal", "count", words, async || {
            Ok(store.count_matches(words).await?)
        });
        assert_eq!(count.await? as usize, expected.count);
        let newest = time("memwal", "newest 100", words, async || {
            Ok(store.newest_matches(words, LIMIT as i64).await?)
        });
        assert_eq!(newest.await?, expected.newest);
        let best = time("memwal", "best 100", words, async || {
            Ok(store.search(words, Some(LIMIT as i64)).await?)
        });
        assert_eq!(best.await?.len(), expected.newest.len());
    }
    Ok(())
}

fn sources(batch: &RecordBatch) -> Vec<String> {
    let column = batch["_source"].as_string::<i32>();
    column.iter().flatten().map(str::to_string).collect()
}

async fn query_table(dir: &Path, n: usize) -> Result<()> {
    let start = Instant::now();
    let table = Dataset::open(dir.to_str().ok_or("path")?).await?;
    println!(
        "table    opened in {:.0} ms",
        start.elapsed().as_secs_f64() * 1e3
    );
    for words in SEARCHES {
        let expected = expected(words, n);
        let filter = format!("contains_tokens(_all, '{words}')");
        let count = time("table", "count", words, async || {
            Ok(table.count_rows(Some(filter.clone())).await?)
        });
        assert_eq!(count.await?, expected.count);
        let newest = time("table", "newest 100", words, async || {
            let mut scan = table.scan();
            scan.filter(&filter)?.project(&["_source"])?;
            scan.limit(Some(LIMIT as i64), None)?;
            Ok(sources(&scan.try_into_batch().await?))
        });
        assert_eq!(newest.await?, expected.newest);
        let best = time("table", "best 100", words, async || {
            let query = MatchQuery::new(words.to_string())
                .with_column(Some("_all".to_string()))
                .with_operator(Operator::And);
            let query = FullTextSearchQuery::new_query(FtsQuery::Match(query));
            let mut scan = table.scan();
            scan.full_text_search(query.limit(Some(LIMIT as i64)))?;
            scan.project(&["_source"])?;
            Ok(sources(&scan.try_into_batch().await?))
        });
        assert_eq!(best.await?.len(), expected.newest.len());
    }
    Ok(())
}

/// Reads the documents in the order of the segment and stops at the limit, as OpenObserve does.
fn first_matches(searcher: &Searcher, query: &dyn Query) -> Result<Vec<DocAddress>> {
    let weight = query.weight(EnableScoring::disabled_from_searcher(searcher))?;
    let mut scorer = weight.scorer(searcher.segment_reader(0), 1.0)?;
    let mut found = vec![];
    while scorer.doc() != TERMINATED && found.len() < LIMIT {
        found.push(DocAddress::new(0, scorer.doc()));
        scorer.advance();
    }
    Ok(found)
}

async fn query_tantivy(dir: &Path, n: usize) -> Result<()> {
    let start = Instant::now();
    let index = Index::open_in_dir(dir)?;
    let searcher = index.reader()?.searcher();
    println!(
        "tantivy  opened in {:.0} ms",
        start.elapsed().as_secs_f64() * 1e3
    );
    let text = index.schema().get_field("_all")?;
    let source = index.schema().get_field("_source")?;
    let read = |found: Vec<DocAddress>| -> Result<Vec<String>> {
        let read = |address| {
            let doc: TantivyDocument = searcher.doc(address)?;
            let value = doc.get_first(source).and_then(|v| v.as_str());
            Ok(value.ok_or("source")?.to_string())
        };
        found.into_iter().map(read).collect()
    };
    for words in SEARCHES {
        let expected = expected(words, n);
        let query = |option| {
            let terms = words.split(' ').map(|w| {
                let term = Term::from_field_text(text, w);
                Box::new(TermQuery::new(term, option)) as Box<dyn Query>
            });
            BooleanQuery::intersection(terms.collect())
        };
        let count = time("tantivy", "count", words, async || {
            Ok(searcher.search(&query(IndexRecordOption::Basic), &Count)?)
        });
        assert_eq!(count.await?, expected.count);
        let newest = time("tantivy", "newest 100", words, async || {
            read(first_matches(&searcher, &query(IndexRecordOption::Basic))?)
        });
        assert_eq!(newest.await?, expected.newest);
        let best = time("tantivy", "best 100", words, async || {
            let best = TopDocs::with_limit(LIMIT).order_by_score();
            let best = searcher.search(&query(IndexRecordOption::WithFreqs), &best)?;
            read(best.into_iter().map(|(_, address)| address).collect())
        });
        assert_eq!(best.await?.len(), expected.newest.len());
    }
    Ok(())
}

fn report(what: &str, mut ms: Vec<f64>) {
    let first = ms[0];
    ms.sort_by(f64::total_cmp);
    println!(
        "{what:44} first {first:8.2} median {:8.2} p95 {:8.2} max {:8.2} ms",
        ms[ms.len() / 2],
        ms[ms.len() * 95 / 100],
        ms[ms.len() - 1]
    );
}

/// How soon a row can be found: writes `size` new rows to the filled stores, then searches for the
/// last of them at once.
async fn fresh(dir: &Path, n: usize, size: usize) -> Result<()> {
    let store = LanceStore::open(dir.join("memwal").to_str().ok_or("path")?).await?;
    let index = Index::open_in_dir(dir.join("tantivy"))?;
    let (text, source) = (
        index.schema().get_field("_all")?,
        index.schema().get_field("_source")?,
    );
    let mut writer: IndexWriter = index.writer_with_num_threads(1, 50 << 20)?;
    let reader = index.reader()?;
    let mut ms = [const { vec![] }; 4];
    let from = n + size * 1_000_000;
    for round in 0..FRESH_ROUNDS {
        let end = from + (round + 1) * size;
        let new = rows(end - size, end);
        let word = format!("req{}", end - 1);

        let start = Instant::now();
        store.append(&new).await?;
        ms[0].push(start.elapsed().as_secs_f64() * 1e3);
        let found = store.newest_matches(&word, 1).await?;
        ms[1].push(start.elapsed().as_secs_f64() * 1e3 - ms[0][round]);
        assert_eq!(found, [new[size - 1].source.clone()]);

        let start = Instant::now();
        for row in new {
            writer.add_document(doc!(text => row.text, source => row.source))?;
        }
        writer.commit()?;
        reader.reload()?;
        ms[2].push(start.elapsed().as_secs_f64() * 1e3);
        let query = TermQuery::new(Term::from_field_text(text, &word), IndexRecordOption::Basic);
        let found = reader.searcher().search(&query, &Count)?;
        ms[3].push(start.elapsed().as_secs_f64() * 1e3 - ms[2][round]);
        assert_eq!(found, 1);
    }
    let steps = [
        "memwal: write and sync",
        "memwal: then find the last row",
        "tantivy: index, commit and reload",
        "tantivy: then find the last row",
    ];
    for (step, ms) in steps.iter().zip(ms) {
        report(&format!("{size} rows, {step}"), ms);
    }
    Ok(())
}

/// What OpenObserve does with logs that are not in an index file yet, without the rest of its
/// query.
fn scan(size: usize) -> Result<()> {
    let text = arrow::array::StringArray::from_iter_values((0..size).map(line));
    let word = arrow::array::StringArray::new_scalar(format!("req{}", size - 1));
    let mut ms = vec![];
    for _ in 0..FRESH_ROUNDS {
        let start = Instant::now();
        let found = arrow::compute::contains(&text, &word)?.true_count();
        ms.push(start.elapsed().as_secs_f64() * 1e3);
        assert!(found > 0);
    }
    report(&format!("scan of {size} rows in memory"), ms);
    Ok(())
}

async fn many_tables(dir: &Path, tables: usize) -> Result<()> {
    let (rss, threads) = (status("VmRSS"), status("Threads"));
    let start = Instant::now();
    let mut stores = vec![];
    for i in 0..tables {
        let store = LanceStore::open(dir.join(i.to_string()).to_str().ok_or("path")?).await?;
        store.append(&rows(0, 10)).await?;
        stores.push(store);
    }
    println!(
        "{tables} small tables: {} KB of memory each, {} threads more, {} KB on disk each, {:.0} ms to create one",
        (status("VmRSS") - rss) / tables as u64,
        status("Threads") - threads,
        dir_bytes(dir) / 1024 / tables as u64,
        start.elapsed().as_secs_f64() * 1e3 / tables as f64
    );
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [what, dir, n] = args.as_slice() else {
        return Err("bench WHAT DIR NUMBER".into());
    };
    let (dir, n) = (Path::new(dir), n.parse()?);
    match what.as_str() {
        "tables" => many_tables(dir, n).await,
        "build" => {
            build_mem_wal(&dir.join("memwal"), n).await?;
            build_table(&dir.join("table"), n).await?;
            build_tantivy(&dir.join("tantivy"), n)
        }
        "memwal" => query_mem_wal(&dir.join(what), n).await,
        "table" => query_table(&dir.join(what), n).await,
        "tantivy" => query_tantivy(&dir.join(what), n).await,
        "fresh" => {
            fresh(dir, n, 1).await?;
            fresh(dir, n, BATCH).await?;
            scan(100_000)?;
            scan(n)
        }
        _ => Err("unknown benchmark".into()),
    }
}
