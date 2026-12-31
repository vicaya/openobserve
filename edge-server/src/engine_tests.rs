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

use std::ops::Range;

use serde_json::{Map, Value, json};

use super::*;
use crate::{promql, promql::Output, search::Search};

pub(super) const T0: i64 = 1_700_000_000_000_000;

pub(super) fn config(dir: &Path) -> Config {
    Config::for_test(dir)
}

pub(super) async fn write(engine: &Engine, records: Value) {
    let (chunk, _) = record::parse(records.to_string().as_bytes(), now()).unwrap();
    let stream = "s".to_string();
    let data = Data::Logs { stream, chunk };
    engine.write("o".into(), data).await.unwrap();
}

pub(super) async fn write_metric(engine: &Engine, minutes: Range<i64>) {
    let chunk = metrics::Chunk::for_test("m", minutes.map(|m| (T0 + m * 60_000_000, m as f64)));
    let body = metrics::encode_for_test(&chunk);
    let data = Data::Metrics { chunk, body };
    engine.write("o".into(), data).await.unwrap();
}

pub(super) async fn search(engine: &Engine, text: &str) -> Vec<Map<String, Value>> {
    let logs = engine.log_stream("o", "s").unwrap();
    let search = Search::new(&logs, text, T0, T0 + (1 << 40));
    let records = search.records(0, 100_000).await.unwrap();
    let counts = search.count(None, None).await.unwrap();
    assert_eq!(counts.values().sum::<u64>(), records.len() as u64, "{text}");
    assert!(records.is_sorted_by(|a, b| a["_timestamp"].as_i64() >= b["_timestamp"].as_i64()));
    let page = search.records(3, 5).await.unwrap();
    let expected = records.iter().skip(3).take(5);
    assert!(
        page.iter()
            .map(|r| &r["_timestamp"])
            .eq(expected.map(|r| &r["_timestamp"]))
    );
    records
}

type Counted = Vec<BTreeMap<(i64, String), u64>>;
type Found = (Vec<Map<String, Value>>, Counted);

/// The results and counts of all searches. In several threads, since it takes long.
pub(super) fn search_all(engine: &Engine, texts: &[&str]) -> Vec<Found> {
    let handle = tokio::runtime::Handle::current();
    std::thread::scope(|scope| {
        let start = |text| {
            let handle = handle.clone();
            scope.spawn(move || {
                handle.block_on(async { (search(engine, text).await, counts(engine, text).await) })
            })
        };
        let mut found = vec![];
        for texts in texts.chunks(4) {
            let threads: Vec<_> = texts.iter().map(|text| start(*text)).collect();
            found.extend(threads.into_iter().map(|thread| thread.join().unwrap()));
        }
        found
    })
}

/// Counts by several times and fields, also of only a part of the time.
pub(super) async fn counts(engine: &Engine, text: &str) -> Counted {
    const MINUTE: i64 = 60_000_000;
    let has_field = text.contains(['=', '<']);
    if !has_field && !["", "timeout"].contains(&text) {
        // takes too long for all
        return vec![];
    }
    let logs = engine.log_stream("o", "s").unwrap();
    let mut found = vec![];
    for (start, end) in [(T0, T0 + (1 << 40)), (T0 + 34_567_890, T0 + 321_987_654)] {
        let search = Search::new(&logs, text, start, end);
        for step in [None, Some(MINUTE), Some(60 * MINUTE), Some(7_000_000)] {
            for by in [
                None,
                Some("level"),
                Some("code"),
                Some("n"),
                Some("missing"),
            ] {
                let counts = search.count(step, by).await.unwrap();
                let counts = counts.into_iter();
                let counts = counts.map(|((time, value), n)| ((time, format!("{value:?}")), n));
                found.push(counts.collect());
            }
        }
    }
    found
}

pub(super) fn numbers(records: &[Map<String, Value>]) -> Vec<i64> {
    let mut numbers: Vec<i64> = records.iter().map(|r| r["n"].as_i64().unwrap()).collect();
    numbers.sort_unstable();
    numbers
}

pub(super) async fn samples(engine: &Engine) -> f64 {
    let metrics = engine.metrics("o").unwrap();
    let time = T0 + 1000 * 60_000_000;
    let output = promql::query(Some(&metrics), "count_over_time(m[2000m])", &[time]).await;
    match output.unwrap() {
        Output::Vector(series) => series[0].values[0].unwrap(),
        output => panic!("{output:?}"),
    }
}

/// Records with common, rare and missing words, and with fields of changing types.
pub(super) fn log(n: i64) -> Value {
    let levels = ["info", "error", "warn"];
    let words = [
        "timeout",
        "retry",
        "HTTPServerError",
        "数据",
        "ok",
        "GET /api_v1",
    ];
    let word = |k: i64| words[((n * 7919 + k * 31) % 6) as usize];
    let message = format!("{} {} request {n} took {}ms", word(0), word(n % 5), n % 977);
    let mut record = json!({
        "_timestamp": T0 + n * 20_000 + (n * 7) % 13, "n": n, "message": message,
        "level": levels[(n % 3) as usize], "code": n % 700,
    });
    if n % 10 == 0 {
        record["code"] = json!("none");
    }
    if n % 50 == 0 {
        record["message"] = json!(n);
        record["error"] = json!({ "kind": "x", "text": "broken pipe" });
    }
    if n % 77 == 0 {
        record["body"] = json!(["broken", n]);
    }
    record
}

#[tokio::test]
async fn nothing_is_lost_or_repeated_after_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let all: Vec<i64> = (0..60).collect();
    for round in 0..6 {
        let engine = Engine::open(config(dir.path())).await.unwrap();
        for n in round * 10..(round + 1) * 10 {
            write(&engine, json!([log(n)])).await;
        }
        write_metric(&engine, round * 10..(round + 1) * 10).await;
        if round % 2 == 1 {
            engine.flush(&mut None).await.unwrap();
            assert_eq!(engine.memory.load(Ordering::Relaxed), 0);
            assert_eq!(wal_files(dir.path()), 0);
        }
        let expected = &all[..(round as usize + 1) * 10];
        assert_eq!(numbers(&search(&engine, "").await), expected);
        assert_eq!(samples(&engine).await, expected.len() as f64);
        stop(engine).await;
    }
}

fn wal_files(dir: &Path) -> usize {
    fs::read_dir(dir.join("wal")).unwrap().count()
}

/// The thread of the log keeps the engine alive, so only its lock is given back.
pub(super) async fn stop(engine: Arc<Engine>) {
    engine._lock.unlock().unwrap();
}

#[tokio::test]
async fn a_failed_flush_keeps_everything() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(config(dir.path())).await.unwrap();
    write(&engine, json!([log(1)])).await;
    write_metric(&engine, 0..5).await;
    let table = dir.path().join("logs/o/s");
    for blocked in ["data", "_versions"] {
        let _ = fs::remove_dir_all(table.join(blocked));
        fs::create_dir_all(&table).unwrap();
        fs::write(table.join(blocked), "").unwrap();
        let mut frozen = None;
        for _ in 0..3 {
            assert!(engine.flush(&mut frozen).await.is_err());
            assert!(frozen.is_some());
        }
        write(&engine, json!([log(2)])).await;
        let found = search(&engine, "").await.len();
        fs::remove_file(table.join(blocked)).unwrap();
        // what a crash at this point would leave
        let copy = tempfile::tempdir().unwrap();
        copy_dir(dir.path(), copy.path());
        let other = Engine::open(config(copy.path())).await.unwrap();
        assert_eq!(search(&other, "").await.len(), found);
        engine.flush(&mut frozen).await.unwrap();
        assert_eq!(search(&engine, "").await.len(), found);
        assert_eq!(samples(&engine).await, 5.0);
        engine.flush(&mut frozen).await.unwrap();
        // the rest of the loop starts without segments in the way
        let logs = engine.log_stream("o", "s").unwrap();
        let segments = logs.table.segments().to_vec();
        logs.table.remove(segments).await.unwrap();
        assert_eq!(fs::read_dir(table.join("data")).unwrap().count(), 0);
        write(&engine, json!([log(3)])).await;
    }
}

fn copy_dir(from: &Path, to: &Path) {
    let status = std::process::Command::new("cp")
        .arg("-r")
        .arg(from.join("."))
        .arg(to)
        .status();
    assert!(status.unwrap().success());
}

#[tokio::test]
async fn counts_by_fields_that_some_segments_lack() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(config(dir.path())).await.unwrap();
    let record = |n: i64| json!({ "_timestamp": T0 + n, "message": "a timeout" });
    write(&engine, (0..20).map(record).collect()).await;
    engine.flush(&mut None).await.unwrap();
    write(&engine, json!([log(5000)])).await;
    engine.flush(&mut None).await.unwrap();
    let logs = engine.log_stream("o", "s").unwrap();
    for has_summary in [true, false] {
        for (text, expected) in [
            ("", 21),
            ("timeout", 20),
            ("-level=warn", 20),
            ("level!=x", 21),
        ] {
            let search = Search::new(&logs, text, T0, T0 + (1 << 40));
            for by in [None, Some("x"), Some("level")] {
                let counts = search.count(None, by).await.unwrap();
                assert_eq!(
                    counts.values().sum::<u64>(),
                    expected,
                    "{text} {has_summary}"
                );
            }
        }
        if has_summary {
            fs::remove_dir_all(dir.path().join("logs/o/s/meta")).unwrap();
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_search_finds_the_same_everywhere() {
    const ROWS: i64 = 24_000;
    let searches = [
        "",
        "timeout",
        "TIMEOUT retry",
        "servererror",
        "server",
        "数据",
        "api",
        "v1 -ok",
        "broken",
        "\"broken pipe\"",
        "request 23999",
        "tim*",
        "*rror",
        "-request",
        "level=error timeout",
        "code=none",
        "code>=650 retry",
        "code!=5 broken",
        "error_kind=x",
        "missing",
        "n<100",
    ];
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(config(dir.path())).await.unwrap();
    for start in (0..ROWS).step_by(500) {
        write(&engine, (start..start + 500).map(log).collect()).await;
    }
    let expected = search_all(&engine, &searches);
    assert_eq!(expected[0].0.len() as i64, ROWS);
    assert!(expected[1].0.len() > 1000 && expected[19].0.is_empty());

    engine.flush(&mut None).await.unwrap();
    let logs = engine.log_stream("o", "s").unwrap();
    assert!(logs.table.segments()[0].is_indexed());
    let found = search_all(&engine, &searches);
    for ((text, expected), found) in searches.iter().zip(&expected).zip(&found) {
        assert!(found == expected, "{text}");
    }

    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(config(dir.path())).await.unwrap();
    for start in (0..ROWS).step_by(800) {
        write(&engine, (start..start + 800).map(log).collect()).await;
        write_metric(&engine, start / 80..start / 80 + 10).await;
        engine.flush(&mut None).await.unwrap();
    }
    assert_eq!(samples(&engine).await, 300.0);
    engine.tidy().await.unwrap();
    assert_eq!(samples(&engine).await, 300.0);
    let logs = engine.log_stream("o", "s").unwrap();
    let segments = logs.table.segments();
    let sizes: Vec<u64> = segments.iter().map(|s| s.info.raw).collect();
    assert!(
        sizes.len() < 10 && segments.iter().any(|s| s.is_indexed()),
        "{sizes:?}"
    );
    assert_eq!(
        fs::read_dir(dir.path().join("logs/o/s/data"))
            .unwrap()
            .count(),
        segments.len()
    );
    let found = search_all(&engine, &searches);
    for ((text, expected), found) in searches.iter().zip(&expected).zip(&found) {
        assert!(found == expected, "{text}");
    }

    // segments of older versions have no summary
    fs::remove_dir_all(dir.path().join("logs/o/s/meta")).unwrap();
    let found = search_all(&engine, &searches);
    for ((text, expected), found) in searches.iter().zip(&expected).zip(&found) {
        assert!(found == expected, "{text} without a summary");
    }
}

#[tokio::test]
async fn the_oldest_records_make_room() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = config(dir.path());
    config.max_disk = Some(200_000);
    let engine = Engine::open(config).await.unwrap();
    for start in (0..20_000).step_by(1000) {
        write(&engine, (start..start + 1000).map(log).collect()).await;
        engine.flush(&mut None).await.unwrap();
        engine.tidy().await.unwrap();
        assert!(dir_size(dir.path()).unwrap() < 250_000);
    }
    let found = numbers(&search(&engine, "").await);
    assert!(
        found.len() > 2000 && found.len() < 19_000,
        "{}",
        found.len()
    );
    assert!(
        found
            .iter()
            .copied()
            .eq(20_000 - found.len() as i64..20_000)
    );
}

#[test]
fn a_full_disk_does_not_lower_the_limit() {
    let dir = tempfile::tempdir().unwrap();
    assert_eq!(default_max_disk(dir.path(), 1000).unwrap(), 800);
    assert_eq!(default_max_disk(dir.path(), 0).unwrap(), 800);
    assert!(default_max_disk(dir.path(), 10_000).unwrap() >= 8000);
}
