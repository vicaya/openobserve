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

//! S3 is a directory here. An outage is a file in its place.

use std::path::PathBuf;

use object_store::{ObjectStoreExt, local::LocalFileSystem};
use serde_json::json;
use tempfile::TempDir;

use super::{tests::*, *};

const URI: &str = "s3://bucket/device-1";

struct Setup {
    data: TempDir,
    bucket: TempDir,
}

fn remote(bucket: &Path) -> Remote {
    let store = LocalFileSystem::new_with_prefix(bucket.join("b")).unwrap();
    Remote::new(Arc::new(store), URI).unwrap()
}

impl Setup {
    fn new() -> Self {
        let bucket = tempfile::tempdir().unwrap();
        fs::create_dir(bucket.path().join("b")).unwrap();
        let data = tempfile::tempdir().unwrap();
        Self { data, bucket }
    }

    fn config(&self, max_disk: Option<u64>) -> Config {
        Config {
            max_disk,
            remote: Some(remote(self.bucket.path())),
            ..Config::for_test(self.data.path())
        }
    }

    fn break_link(&self) {
        let dir = self.bucket.path();
        fs::rename(dir.join("b"), dir.join("away")).unwrap();
        fs::write(dir.join("b"), "").unwrap();
    }

    fn mend_link(&self) {
        let dir = self.bucket.path();
        fs::remove_file(dir.join("b")).unwrap();
        fs::rename(dir.join("away"), dir.join("b")).unwrap();
    }

    fn table_on_s3(&self) -> PathBuf {
        self.bucket.path().join("b/device-1/logs/o/s")
    }
}

fn count(dir: &Path) -> usize {
    fs::read_dir(dir).map_or(0, Iterator::count)
}

async fn upload(engine: &Engine) -> Result<u64> {
    engine
        .upload_all(engine.config.remote.as_ref().unwrap())
        .await
}

async fn write_flushed(engine: &Engine, range: std::ops::Range<i64>) {
    write(engine, range.clone().map(log).collect()).await;
    write_metric(engine, range.start / 100..range.end / 100).await;
    engine.flush(&mut None).await.unwrap();
}

fn segments(engine: &Engine) -> Vec<Arc<Segment>> {
    let stores = engine.stores();
    let segments = stores.iter().map(|store| store.table().segments());
    segments.flat_map(|segments| segments.to_vec()).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn reads_from_s3_what_is_no_longer_local() {
    let setup = Setup::new();
    let engine = Engine::open(setup.config(None)).await.unwrap();
    for start in (0..12_000).step_by(1200) {
        write_flushed(&engine, start..start + 1200).await;
    }
    upload(&engine).await.unwrap();
    // merged segments replace the others there too
    engine.tidy().await.unwrap();
    upload(&engine).await.unwrap();
    let logs = engine.log_stream("o", "s").unwrap();
    let names = logs.table.segments().len();
    assert!(names < 10 && logs.table.segments().iter().any(|s| s.is_indexed()));
    assert_eq!(count(&setup.table_on_s3().join("data")), names);
    assert_eq!(count(&setup.table_on_s3().join("_versions")), 1);
    assert_eq!(upload(&engine).await.unwrap(), 0);

    let searches = ["", "timeout", "tim*", "level=error timeout", "n<100"];
    let mut expected = search_all(&engine, &searches);
    for segment in segments(&engine) {
        segment.evict();
    }
    assert_eq!(count(&setup.data.path().join("logs/o/s/data")), 0);
    assert_eq!(count(&setup.data.path().join("logs/o/s/text")), 0);
    // the summaries stay
    assert_eq!(count(&setup.data.path().join("logs/o/s/meta")), names);
    assert!(engine.disk_usage().0 < 50_000);
    write(&engine, json!([log(12_000)])).await;
    stop(engine).await;
    let engine = Engine::open(setup.config(None)).await.unwrap();
    let found = search_all(&engine, &searches);
    for ((text, expected), found) in searches.iter().zip(&mut expected).zip(&found).skip(1) {
        assert!(found == expected, "{text}");
    }
    assert_eq!(
        numbers(&search(&engine, "").await),
        Vec::from_iter(0..=12_000)
    );
    assert_eq!(samples(&engine).await, 120.0);

    // names without a time range must not read everything
    let metrics = engine.metrics("o").unwrap();
    assert!(
        metrics
            .summaries(i64::MIN, i64::MAX)
            .await
            .unwrap()
            .is_empty()
    );
    engine.flush(&mut None).await.unwrap();
    engine.tidy().await.unwrap();
    upload(&engine).await.unwrap();
    assert_eq!(count(&setup.table_on_s3().join("data")), names + 1);

    for segment in segments(&engine) {
        segment.evict();
    }
    setup.break_link();
    // the summaries know these without S3, and the words of large segments
    let known = async |text, rows: std::ops::Range<i64>| {
        let logs = engine.log_stream("o", "s").unwrap();
        let search = crate::search::Search::new(
            &logs,
            text,
            T0 + rows.start * 20_000,
            T0 + rows.end * 20_000,
        );
        let counts = search.count(Some(60_000_000), Some("level")).await;
        assert!(counts.is_ok(), "{text}");
        counts.unwrap().values().sum::<u64>()
    };
    assert_eq!(known("", 0..13_000).await, 12_001);
    assert_eq!(known("level=error", 0..13_000).await, 4000);
    assert_eq!(known("level=fatal", 0..13_000).await, 0);
    assert_eq!(known("absent", 3000..11_000).await, 0);
    assert_eq!(known("n>20000", 0..13_000).await, 0);
    let logs = engine.log_stream("o", "s").unwrap();
    let old = crate::search::Search::new(&logs, "", T0, T0 + (1 << 40));
    assert!(old.records(0, 100).await.is_err());

    stop(engine).await;
    let mut config = setup.config(None);
    config.remote = None;
    let error = Engine::open(config).await.err().unwrap().to_string();
    assert!(error.contains("ZO_S3_URI"), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
async fn deletes_nothing_while_s3_is_away() {
    const LIMIT: u64 = 150_000;
    let setup = Setup::new();
    let engine = Engine::open(setup.config(Some(LIMIT))).await.unwrap();
    write_flushed(&engine, 0..1000).await;
    upload(&engine).await.unwrap();
    setup.break_link();
    let (mut next, mut frozen) = (1000, None);
    loop {
        write(&engine, (next..next + 1000).map(log).collect()).await;
        next += 1000;
        if engine.flush(&mut frozen).await.is_err() {
            break;
        }
        assert!(upload(&engine).await.is_err());
        assert!(next < 100_000, "the limit has no effect");
    }
    assert!(next > 3000, "{next}");
    let segments = segments(&engine);
    assert!(segments.iter().any(|s| !s.is_local()));
    assert!(segments.iter().all(|s| s.is_local() != s.is_uploaded()));
    stop(engine).await;

    // a restart needs no connection
    let engine = Engine::open(setup.config(Some(LIMIT))).await.unwrap();
    assert!(engine.flush(&mut None).await.is_err());
    setup.mend_link();
    upload(&engine).await.unwrap();
    let mut frozen = None;
    engine.flush(&mut frozen).await.unwrap();
    for _ in 0..10 {
        write(&engine, (next..next + 1000).map(log).collect()).await;
        next += 1000;
        engine.flush(&mut frozen).await.unwrap();
        engine.tidy().await.unwrap();
        upload(&engine).await.unwrap();
    }
    assert!(engine.disk_usage().0 <= LIMIT);
    assert!(numbers(&search(&engine, "").await).into_iter().eq(0..next));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_device_takes_over() {
    let mut setup = Setup::new();
    let engine = Engine::open(setup.config(None)).await.unwrap();
    for start in (0..3000).step_by(1000) {
        write_flushed(&engine, start..start + 1000).await;
    }
    upload(&engine).await.unwrap();
    write_flushed(&engine, 3000..3100).await;

    let old_data = std::mem::replace(&mut setup.data, tempfile::tempdir().unwrap());
    let new = Engine::open(setup.config(None)).await.unwrap();
    assert_eq!(numbers(&search(&new, "").await), Vec::from_iter(0..3000));
    assert_eq!(samples(&new).await, 30.0);
    write_flushed(&new, 3000..3200).await;
    write(&new, json!([log(3200)])).await;
    upload(&new).await.unwrap();
    stop(new).await;
    let new = Engine::open(setup.config(None)).await.unwrap();
    assert_eq!(numbers(&search(&new, "").await), Vec::from_iter(0..=3200));
    let summaries = setup.data.path().join("logs/o/s/meta");
    assert_eq!(
        count(&summaries),
        segments(&new)
            .iter()
            .filter(|s| s.info.summary_bytes > 0)
            .count()
    );

    let error = upload(&engine).await.unwrap_err().to_string();
    assert!(error.contains("taken over"), "{error}");
    let logs = new.log_stream("o", "s").unwrap();
    let there = count(&setup.table_on_s3().join("data"));
    assert_eq!(there, logs.table.segments().len());

    // another server with records of its own must not mix them with these
    fs::remove_file(old_data.path().join("s3_owner")).unwrap();
    stop(engine).await;
    let mut config = setup.config(None);
    config.data_dir = old_data.path().to_path_buf();
    let error = Engine::open(config).await.err().unwrap().to_string();
    assert!(error.contains("another server"), "{error}");
}

#[tokio::test]
async fn deletes_old_records_on_s3_too() {
    let setup = Setup::new();
    let mut config = setup.config(None);
    let engine = Engine::open(config.clone()).await.unwrap();
    write_flushed(&engine, 0..1000).await;
    upload(&engine).await.unwrap();
    assert_eq!(count(&setup.table_on_s3().join("data")), 1);
    // what a crash during an upload leaves
    fs::write(setup.table_on_s3().join("data/lost.lance"), "").unwrap();
    stop(engine).await;
    config.max_age = Some(Duration::from_secs(60));
    let engine = Engine::open(config).await.unwrap();
    engine.tidy().await.unwrap();
    upload(&engine).await.unwrap();
    assert_eq!(count(&setup.table_on_s3().join("data")), 0);
    assert!(search(&engine, "").await.is_empty());
}

#[tokio::test]
async fn uploads_large_files_in_parts() {
    let setup = Setup::new();
    let to = remote(setup.bucket.path());
    for size in [0, 1, 5 << 20, (5 << 20) + 1, 11 << 20] {
        let content: Vec<u8> = (0..size as u32).map(|i| (i % 251) as u8).collect();
        let from = setup.data.path().join("f");
        fs::write(&from, &content).unwrap();
        to.upload(&from, "data", "f").await.unwrap();
        let path = object_store::path::Path::from("device-1/data/f");
        let found = to.store.inner.get(&path).await.unwrap();
        assert!(found.bytes().await.unwrap() == content, "{size}");
    }
}
