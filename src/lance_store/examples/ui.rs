//! Times the histogram that the logs page shows when it opens: Lance and MemWAL against parquet.
//! cargo run --release -p lance_store --example ui -- ROWS RESENT

use std::{fs::File, ops::Range, path::Path, sync::Arc, time::Instant};

use arrow::array::AsArray as _;
use arrow_array::{Int64Array, RecordBatch, RecordBatchIterator, StringArray, cast::AsArray as _};
use arrow_schema::{DataType, Field, Schema};
use futures_util::TryStreamExt;
use lance::{Dataset, index::DatasetIndexExt};
use lance_index::{IndexType, scalar::ScalarIndexParams};
use lance_store::{Histogram, LanceStore, Row};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

const BATCH: usize = 1000;
const SECOND: i64 = 1_000_000;
const DAY: i64 = 86_400 * SECOND;
const TIMES: usize = 11;

fn row(i: usize, n: usize) -> Row {
    let level = ["info", "info", "info", "warn", "info", "error"][i % 6];
    let text = format!(
        "{level} request {i} to host{} took {} ms",
        i % 50,
        i * 31 % 997
    );
    Row {
        id: format!("edge-{i}"),
        timestamp: i as i64 * (DAY / n as i64),
        source: format!("{{\"level\":\"{level}\",\"message\":\"{text}\"}}"),
        text,
        level: Some(level.to_string()),
    }
}

fn add<'a>(
    histogram: &mut Histogram,
    times: &[i64],
    levels: impl Iterator<Item = &'a str>,
    width: i64,
) {
    for (time, level) in times.iter().zip(levels) {
        let bucket = histogram.entry(time - time % width).or_default();
        match bucket.get_mut(level) {
            Some(count) => *count += 1,
            None => _ = bucket.insert(level.to_string(), 1),
        }
    }
}

fn total(histogram: &Histogram) -> u64 {
    histogram.values().flat_map(|bucket| bucket.values()).sum()
}

/// The windows and bucket sizes that the logs page picks for 15 minutes and for a day.
fn queries() -> [(&'static str, Range<i64>, i64); 2] {
    [
        ("last 15 min", DAY - 900 * SECOND..DAY, 10 * SECOND),
        ("whole day", 0..DAY, 3600 * SECOND),
    ]
}

fn report(label: &str, query: &str, histogram: &Histogram, mut times: Vec<f64>) {
    let first = times[0];
    times.sort_by(f64::total_cmp);
    println!(
        "{label:22} {query:12} {:8} rows {:4} buckets {:8.2} ms (first {first:.1})",
        total(histogram),
        histogram.len(),
        times[times.len() / 2]
    );
}

async fn lance_table(dir: &Path, n: usize, expected: &mut Vec<Histogram>) -> Result<()> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("_timestamp", DataType::Int64, false),
        Field::new("_level", DataType::Utf8, true),
        Field::new("_source", DataType::Utf8, false),
    ]));
    let batches: Vec<_> = (0..n)
        .step_by(BATCH * 16)
        .map(|from| {
            let rows: Vec<Row> = (from..(from + BATCH * 16).min(n))
                .map(|i| row(i, n))
                .collect();
            let time = Int64Array::from_iter_values(rows.iter().map(|r| r.timestamp));
            let level = StringArray::from_iter(rows.iter().map(|r| r.level.as_deref()));
            let source = StringArray::from_iter_values(rows.iter().map(|r| &r.source));
            RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(time), Arc::new(level), Arc::new(source)],
            )
        })
        .collect();
    let reader = RecordBatchIterator::new(batches, schema);
    let mut table = Dataset::write(reader, dir.to_str().ok_or("path")?, None).await?;
    for label in ["lance table", "lance, indexed time"] {
        if label.ends_with("time") {
            let params = ScalarIndexParams::default();
            table
                .create_index(&["_timestamp"], IndexType::BTree, None, &params, true)
                .await?;
        }
        for (query, time, width) in queries() {
            let (mut times, mut histogram) = (vec![], Histogram::new());
            for _ in 0..TIMES {
                let started = Instant::now();
                histogram = Histogram::new();
                let mut scan = table.scan();
                scan.filter(&format!(
                    "_timestamp >= {} AND _timestamp < {}",
                    time.start, time.end
                ))?
                .project(&["_timestamp", "_level"])?;
                let mut batches = scan.try_into_stream().await?;
                while let Some(batch) = batches.try_next().await? {
                    let levels: &StringArray = batch.column(1).as_string();
                    let time: &Int64Array = batch.column(0).as_primitive();
                    add(
                        &mut histogram,
                        time.values(),
                        levels.iter().map(Option::unwrap_or_default),
                        width,
                    );
                }
                times.push(started.elapsed().as_secs_f64() * 1e3);
            }
            report(label, query, &histogram, times);
            expected.push(histogram);
        }
    }
    Ok(())
}

async fn mem_wal(dir: &Path, n: usize, resent: usize, expected: &[Histogram]) -> Result<()> {
    let store = LanceStore::open(dir.to_str().ok_or("path")?).await?;
    for from in (0..n).step_by(BATCH) {
        let rows: Vec<Row> = (from..(from + BATCH).min(n)).map(|i| row(i, n)).collect();
        store.append(&rows).await?;
    }
    if resent > 0 {
        let rows: Vec<Row> = (0..resent).map(|k| row(k * 997 % n, n)).collect();
        store.append(&rows).await?;
    }
    for words in ["error", "warn", "error host7", "4242"] {
        let (mut times, mut found) = (vec![], 0);
        for _ in 0..TIMES {
            let started = Instant::now();
            found = store.count_matches(words).await?;
            times.push(started.elapsed().as_secs_f64() * 1e3);
        }
        let first = times[0];
        times.sort_by(f64::total_cmp);
        println!(
            "MemWAL count {words:14} {found:8} {:8.2} ms (first {first:.1})",
            times[TIMES / 2]
        );
    }
    for ((query, time, width), expected) in queries().into_iter().zip(expected) {
        let (mut times, mut histogram) = (vec![], Histogram::new());
        for _ in 0..TIMES {
            let started = Instant::now();
            histogram = store.histogram(time.clone(), width).await?;
            times.push(started.elapsed().as_secs_f64() * 1e3);
        }
        assert_eq!(&histogram, expected);
        report("lance MemWAL", query, &histogram, times);
    }
    Ok(())
}

/// One file with the writer settings of OpenObserve, read with a filter on the time.
fn parquet_file(path: &Path, n: usize, expected: &[Histogram]) -> Result<()> {
    use arrow::{
        array::{ArrayRef, Int64Array, RecordBatch, Scalar, StringArray},
        compute::{and, kernels::cmp},
        datatypes::Int64Type,
    };
    use parquet::{
        arrow::{
            ArrowWriter, ProjectionMask,
            arrow_reader::{ArrowPredicateFn, ParquetRecordBatchReaderBuilder, RowFilter},
        },
        basic::{Compression, Encoding, ZstdLevel},
        file::properties::WriterProperties,
    };
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(128 * 1024))
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .set_column_dictionary_enabled("_timestamp".into(), false)
        .set_column_encoding("_timestamp".into(), Encoding::DELTA_BINARY_PACKED)
        .build();
    let mut writer: Option<ArrowWriter<File>> = None;
    for from in (0..n).step_by(BATCH * 16) {
        let rows: Vec<Row> = (from..(from + BATCH * 16).min(n))
            .map(|i| row(i, n))
            .collect();
        let time = Int64Array::from_iter_values(rows.iter().map(|r| r.timestamp));
        let level = StringArray::from_iter(rows.iter().map(|r| r.level.as_deref()));
        let source = StringArray::from_iter_values(rows.iter().map(|r| &r.source));
        let batch = RecordBatch::try_from_iter([
            ("_timestamp", Arc::new(time) as ArrayRef),
            ("_level", Arc::new(level)),
            ("_source", Arc::new(source)),
        ])?;
        if writer.is_none() {
            let file = File::create(path)?;
            writer = Some(ArrowWriter::try_new(
                file,
                batch.schema(),
                Some(props.clone()),
            )?);
        }
        writer.as_mut().ok_or("writer")?.write(&batch)?;
    }
    writer.ok_or("writer")?.close()?;
    for ((query, time, width), expected) in queries().into_iter().zip(expected) {
        let (mut times, mut histogram) = (vec![], Histogram::new());
        for _ in 0..TIMES {
            let started = Instant::now();
            histogram = Histogram::new();
            let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?;
            let columns = ProjectionMask::roots(builder.parquet_schema(), [0, 1]);
            let on_time = ProjectionMask::roots(builder.parquet_schema(), [0]);
            // what DataFusion does with the minimum and maximum of each row group
            let groups = (0..builder.metadata().num_row_groups())
                .filter(|i| {
                    let stats = builder.metadata().row_group(*i).column(0).statistics();
                    let Some(parquet::file::statistics::Statistics::Int64(s)) = stats else {
                        return true;
                    };
                    s.max_opt().is_none_or(|max| *max >= time.start)
                        && s.min_opt().is_none_or(|min| *min < time.end)
                })
                .collect();
            let (from, to) = (
                Scalar::new(Int64Array::from(vec![time.start])),
                Scalar::new(Int64Array::from(vec![time.end])),
            );
            let filter = ArrowPredicateFn::new(on_time, move |batch: RecordBatch| {
                let time = batch.column(0);
                and(&cmp::gt_eq(time, &from)?, &cmp::lt(time, &to)?)
            });
            let reader = builder
                .with_projection(columns)
                .with_row_groups(groups)
                .with_row_filter(RowFilter::new(vec![Box::new(filter)]))
                .with_batch_size(8192)
                .build()?;
            for batch in reader {
                let batch = batch?;
                let time = batch.column(0).as_primitive::<Int64Type>();
                let levels = batch.column(1).as_string::<i32>();
                add(
                    &mut histogram,
                    time.values(),
                    levels.iter().map(Option::unwrap_or_default),
                    width,
                );
            }
            times.push(started.elapsed().as_secs_f64() * 1e3);
        }
        assert_eq!(&histogram, expected);
        report("parquet, 1 file", query, &histogram, times);
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let argument = |i, default| std::env::args().nth(i).map_or(Ok(default), |n| n.parse());
    let n = argument(1, 1_000_000)?;
    let resent = argument(2, 0)?;
    let dir = tempfile::tempdir_in(".")?;
    let mut expected = vec![];
    lance_table(&dir.path().join("table"), n, &mut expected).await?;
    assert_eq!(expected[..2], expected[2..]);
    assert_eq!(total(&expected[1]), n as u64);
    parquet_file(&dir.path().join("file.parquet"), n, &expected)?;
    mem_wal(&dir.path().join("wal"), n, resent, &expected).await
}
