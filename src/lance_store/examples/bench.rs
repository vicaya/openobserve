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

//! Compares a search in Lance MemWAL with the same search in tantivy, and measures what many
//! small tables cost. Run it in release mode: bench ROWS TABLES

use std::{path::Path, sync::Arc, time::Instant};

use arrow_array::{RecordBatch, RecordBatchIterator, StringArray};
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
    Index, IndexWriter, Term,
    collector::Count,
    doc,
    query::{BooleanQuery, Query, TermQuery},
    schema::{IndexRecordOption, STORED, STRING, Schema as TantivySchema, TEXT},
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

const BATCH: usize = 1000;
const SEARCHES: [&str; 4] = ["error", "timeout", "error timeout", "req4242"];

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

/// The median of 15 runs, in ms.
fn median(mut ms: Vec<f64>) -> f64 {
    ms.sort_by(f64::total_cmp);
    ms[ms.len() / 2]
}

async fn lance(dir: &Path, n: usize) -> Result<()> {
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
    let took = start.elapsed().as_secs_f64();
    println!("lance: wrote {n} rows in {took:.1}s, each batch synced");
    println!(
        "lance: {} MB on disk, {} MB of rows and indexes in memory",
        dir_bytes(dir) >> 20,
        store.memory_bytes().await? >> 20
    );
    for words in SEARCHES {
        let (mut count, mut ranked, mut top, mut found) = (vec![], vec![], vec![], 0);
        for _ in 0..15 {
            let t = Instant::now();
            found = store.count_matches(words).await?;
            count.push(t.elapsed().as_secs_f64() * 1e3);
            let t = Instant::now();
            assert_eq!(store.count_ranked(words).await?, found);
            ranked.push(t.elapsed().as_secs_f64() * 1e3);
            let t = Instant::now();
            store.search(words, Some(100)).await?;
            top.push(t.elapsed().as_secs_f64() * 1e3);
        }
        println!(
            "lance: {words:14} {found:8} found, count by filter {:7.2} ms, by search {:7.2} ms, best 100 {:7.2} ms",
            median(count),
            median(ranked),
            median(top)
        );
    }
    Ok(())
}

/// The same rows in an ordinary Lance table, which is what moving them out of MemWAL gives.
async fn main_table(dir: &Path, n: usize) -> Result<()> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("_all", DataType::Utf8, false),
        Field::new("_source", DataType::Utf8, false),
    ]));
    let batches = (0..n).step_by(BATCH * 16).map(|from| {
        let rows = rows(from, (from + BATCH * 16).min(n));
        let text = StringArray::from_iter_values(rows.iter().map(|r| &r.text));
        let source = StringArray::from_iter_values(rows.iter().map(|r| &r.source));
        RecordBatch::try_new(schema.clone(), vec![Arc::new(text), Arc::new(source)])
    });
    let batches: Vec<_> = batches.collect();
    let uri = dir.to_str().ok_or("path")?;
    let reader = RecordBatchIterator::new(batches, schema);
    let mut table = Dataset::write(reader, uri, None).await?;
    let params = InvertedIndexParams::default()
        .stem(false)
        .remove_stop_words(false)
        .ascii_folding(false)
        .max_token_length(None);
    table
        .create_index(&["_all"], IndexType::Inverted, None, &params, true)
        .await?;
    println!("main table: {} MB on disk", dir_bytes(dir) >> 20);
    for words in SEARCHES {
        let filter = format!("contains_tokens(_all, '{words}')");
        let (mut by_filter, mut by_search, mut found) = (vec![], vec![], 0);
        for _ in 0..15 {
            let t = Instant::now();
            found = table.count_rows(Some(filter.clone())).await?;
            by_filter.push(t.elapsed().as_secs_f64() * 1e3);
            let query = MatchQuery::new(words.to_string())
                .with_column(Some("_all".to_string()))
                .with_operator(Operator::And);
            let mut scan = table.scan();
            scan.full_text_search(FullTextSearchQuery::new_query(FtsQuery::Match(query)))?;
            scan.project::<String>(&[])?.with_row_id();
            let t = Instant::now();
            assert_eq!(scan.try_into_batch().await?.num_rows(), found);
            by_search.push(t.elapsed().as_secs_f64() * 1e3);
        }
        println!(
            "main table: {words:14} {found:8} found, count by filter {:7.2} ms, by search {:7.2} ms",
            median(by_filter),
            median(by_search)
        );
    }
    let mut scan = table.scan();
    scan.filter("contains_tokens(_all, 'error')")?
        .project::<String>(&[])?
        .with_row_id();
    println!("{}", scan.explain_plan(true).await?);
    Ok(())
}

fn tantivy(dir: &Path, n: usize) -> Result<()> {
    let mut schema = TantivySchema::builder();
    let text = schema.add_text_field("_all", TEXT);
    let source = schema.add_text_field("_source", STORED);
    let id = schema.add_text_field("_id", STRING);
    std::fs::create_dir_all(dir)?;
    let index = Index::create_in_dir(dir, schema.build())?;
    let start = Instant::now();
    let mut writer: IndexWriter = index.writer(200 << 20)?;
    for row in rows(0, n) {
        writer.add_document(doc!(text => row.text, source => row.source, id => row.id))?;
    }
    writer.commit()?;
    writer.wait_merging_threads()?;
    let took = start.elapsed().as_secs_f64();
    println!(
        "tantivy: indexed in {took:.1}s, {} MB on disk",
        dir_bytes(dir) >> 20
    );
    let searcher = index.reader()?.searcher();
    for words in SEARCHES {
        let terms = words.split(' ').map(|w| {
            let term = Term::from_field_text(text, w);
            Box::new(TermQuery::new(term, IndexRecordOption::Basic)) as Box<dyn Query>
        });
        let query = BooleanQuery::intersection(terms.collect());
        let (mut count, mut found) = (vec![], 0);
        for _ in 0..15 {
            let t = Instant::now();
            found = searcher.search(&query, &Count)?;
            count.push(t.elapsed().as_secs_f64() * 1e3);
        }
        println!(
            "tantivy: {words:14} {found:8} found, count {:7.2} ms",
            median(count)
        );
    }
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
    let mut args = std::env::args().skip(1);
    let n = args.next().map_or(Ok(1_000_000), |a| a.parse())?;
    let tables = args.next().map_or(Ok(200), |a| a.parse())?;
    let dir = tempfile::tempdir()?;
    many_tables(&dir.path().join("many"), tables).await?;
    lance(&dir.path().join("lance"), n).await?;
    main_table(&dir.path().join("main"), n).await?;
    tantivy(&dir.path().join("tantivy"), n)
}
