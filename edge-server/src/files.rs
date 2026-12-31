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

//! Lance files and tables on the local disk, where everything is durable once a function returns.
//! Data files that are no longer there are read from S3.

use std::{collections::HashMap, fs, io, path::PathBuf, pin::Pin, sync::Arc};

use arrow_array::{RecordBatch, UInt32Array};
use futures::{Stream, StreamExt, TryStreamExt};
use lance_core::{Result, cache::LanceCache, datatypes::Schema};
use lance_encoding::decoder::{DecoderPlugins, FilterExpression};
use lance_file::{
    reader::{FileReader, FileReaderOptions},
    version::ConcreteFileVersion,
    versions,
    writer::FileWriterOptions,
};
use lance_io::{
    ReadBatchParams,
    object_store::{ObjectStore, ObjectStoreParams, ObjectStoreRegistry, StorageOptionsAccessor},
    scheduler::{ScanScheduler, SchedulerConfig},
    utils::CachedFileSize,
};
use lance_table::{
    feature_flags::apply_feature_flags,
    format::{DataFile, DataStorageFormat, Fragment, Manifest},
    io::{
        commit::{ManifestNamingScheme, write_manifest_file_to_path},
        manifest::read_manifest,
    },
};
use object_store::path::Path;

use crate::remote::Remote;

pub const BATCH_ROWS: usize = 8192;
const VERSION: ConcreteFileVersion = ConcreteFileVersion::V2_2;

pub type Batches = Pin<Box<dyn Stream<Item = Result<RecordBatch>> + Send>>;

/// The files of one table.
#[derive(Clone)]
pub struct Files {
    dir: PathBuf,
    root: Path,
    store: Arc<ObjectStore>,
    cache: Arc<LanceCache>,
    pub remote: Option<Remote>,
}

fn delete(result: io::Result<()>) {
    if let Err(error) = result
        && error.kind() != io::ErrorKind::NotFound
    {
        eprintln!("An unused file could not be deleted: {error}");
    }
}

impl Files {
    pub async fn new(dir: PathBuf, remote: Option<Remote>, cache: Arc<LanceCache>) -> Result<Self> {
        let options = HashMap::from([("local_fsync".into(), "true".into())]);
        let params = ObjectStoreParams {
            storage_options_accessor: Some(Arc::new(StorageOptionsAccessor::with_static_options(
                options,
            ))),
            ..Default::default()
        };
        let registry = Arc::new(ObjectStoreRegistry::default());
        let uri = std::path::absolute(&dir)?;
        let uri = uri.to_string_lossy();
        let (store, root) = ObjectStore::from_uri_and_params(registry, &uri, &params).await?;
        Ok(Self {
            dir,
            root,
            store,
            cache,
            remote,
        })
    }

    pub async fn read_manifest(&self) -> Result<Option<Manifest>> {
        let mut newest = None;
        for name in self.names("_versions")? {
            newest = newest.max(ManifestNamingScheme::V2.parse_version(&name));
        }
        let Some(version) = newest else {
            return Ok(None);
        };
        let path = ManifestNamingScheme::V2.manifest_path(&self.root, version);
        Ok(Some(read_manifest(&self.store, &path, None).await?))
    }

    /// Makes this the content of the table, and forgets the older versions.
    pub async fn commit(
        &self,
        previous: Option<&Manifest>,
        schema: Schema,
        fragments: Vec<Fragment>,
        metadata: HashMap<String, String>,
    ) -> Result<Manifest> {
        let fragments = Arc::new(fragments);
        let mut manifest = match previous {
            Some(previous) => Manifest::new_from_previous(previous, schema, fragments),
            None => {
                let format = DataStorageFormat::new(VERSION);
                Manifest::new(schema, fragments, format, HashMap::new())
            }
        };
        *manifest.table_metadata_mut() = metadata;
        manifest.update_max_fragment_id();
        manifest.set_timestamp(chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0) as u128);
        apply_feature_flags(&mut manifest, false, true)?;
        let path = ManifestNamingScheme::V2.manifest_path(&self.root, manifest.version);
        write_manifest_file_to_path(&self.store, &mut manifest, None, &path, None).await?;
        for name in self.names("_versions").unwrap_or_default() {
            let version = ManifestNamingScheme::V2.parse_version(&name);
            if version.is_some_and(|version| version < manifest.version) {
                delete(fs::remove_file(self.dir.join("_versions").join(name)));
            }
        }
        Ok(manifest)
    }

    fn names(&self, dir: &str) -> io::Result<Vec<String>> {
        let entries = match fs::read_dir(self.dir.join(dir)) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(vec![]),
            entries => entries?,
        };
        entries
            .map(|entry| Ok(entry?.file_name().to_string_lossy().into_owned()))
            .collect()
    }

    /// Deletes what a crash left behind: files that no manifest names.
    pub fn delete_unused(&self, used: &[&str]) -> io::Result<()> {
        for name in self.names("data")? {
            if !used.contains(&name.as_str()) {
                delete(fs::remove_file(self.dir.join("data").join(name)));
            }
        }
        for name in self.names("text")? {
            if !used.contains(&name.as_str()) {
                delete(fs::remove_file(self.dir.join("text").join(name)));
            }
        }
        for name in self.names("_versions")? {
            if ManifestNamingScheme::V2.parse_version(&name).is_none() {
                delete(fs::remove_file(self.dir.join("_versions").join(name)));
            }
        }
        Ok(())
    }

    pub fn is_local(&self, name: &str) -> bool {
        self.dir.join("data").join(name).exists()
    }

    pub async fn upload(&self, to: &Remote, name: &str, is_indexed: bool) -> Result<()> {
        if is_indexed {
            to.upload(&self.dir.join("text").join(name), "text", name)
                .await?;
        }
        to.upload(&self.dir.join("data").join(name), "data", name)
            .await
    }

    /// Deletes the local files of a segment.
    pub fn delete(&self, name: &str) {
        delete(fs::remove_file(self.dir.join("data").join(name)));
        delete(fs::remove_file(self.dir.join("text").join(name)));
    }

    /// Writes a data file. The batches may lack columns of the schema only if all of them do.
    pub async fn write(&self, name: &str, schema: &Schema, batches: Batches) -> Result<DataFile> {
        self.write_file("data", name, schema, batches).await
    }

    /// Writes a file that belongs to the data file with the same name, and returns its size.
    pub async fn write_index(&self, name: &str, schema: &Schema, blocks: Batches) -> Result<u64> {
        let file = self.write_file("text", name, schema, blocks).await?;
        Ok(file.file_size_bytes.get().map_or(0, |size| size.get()))
    }

    async fn write_file(
        &self,
        dir: &str,
        name: &str,
        schema: &Schema,
        mut batches: Batches,
    ) -> Result<DataFile> {
        let path = self.root.clone().join(dir).join(name);
        let options = FileWriterOptions {
            data_cache_bytes: Some(4 << 20),
            ..Default::default()
        };
        let writer = self.store.create(&path).await?;
        let mut writer = versions::create_writer(VERSION, writer, schema.clone(), options)?;
        while let Some(batch) = batches.try_next().await? {
            writer.write_batch(&batch).await?;
        }
        let summary = writer.finish().await?;
        let (fields, columns) = writer
            .field_id_to_column_indices()
            .iter()
            .map(|(field, column)| (*field as i32, *column as i32))
            .unzip();
        let size = std::num::NonZero::new(summary.size_bytes);
        Ok(DataFile::new(name, fields, columns, VERSION, size, None))
    }

    /// Reads the given rows, or all, of those columns that are in the file.
    pub async fn read(
        &self,
        name: &str,
        columns: Option<&[&str]>,
        rows: Option<&[u32]>,
    ) -> Result<Batches> {
        self.read_file("data", name, columns, rows, BATCH_ROWS)
            .await
    }

    /// Reads from a file that [`Self::write_index`] wrote.
    pub async fn read_index(
        &self,
        name: &str,
        columns: &[&str],
        rows: Option<&[u32]>,
        batch_rows: usize,
    ) -> Result<Batches> {
        self.read_file("text", name, Some(columns), rows, batch_rows)
            .await
    }

    async fn read_file(
        &self,
        dir: &str,
        name: &str,
        columns: Option<&[&str]>,
        rows: Option<&[u32]>,
        batch_rows: usize,
    ) -> Result<Batches> {
        let open = async |store: &Arc<ObjectStore>, root: &Path| {
            let path = root.clone().join(dir).join(name);
            let config = SchedulerConfig::max_bandwidth(store);
            let scheduler = ScanScheduler::new(store.clone(), config);
            let file = scheduler
                .open_file(&path, &CachedFileSize::unknown())
                .await?;
            Result::Ok((path, file))
        };
        let (path, file) = match (open(&self.store, &self.root).await, &self.remote) {
            (Err(_), Some(remote)) if !self.dir.join(dir).join(name).exists() => {
                open(&remote.store, &remote.root).await?
            }
            (local, _) => local?,
        };
        let reader = FileReader::try_open(
            file,
            None,
            Arc::<DecoderPlugins>::default(),
            &self.cache.with_key_prefix(path.as_ref()),
            FileReaderOptions::default(),
        )
        .await?;
        let params = match rows {
            None => ReadBatchParams::RangeFull,
            Some([]) => return Ok(futures::stream::empty().boxed()),
            Some(rows) => {
                let (first, last) = (rows[0], rows[rows.len() - 1]);
                match (last - first) as usize == rows.len() - 1 {
                    true => ReadBatchParams::Range(first as usize..last as usize + 1),
                    false => ReadBatchParams::Indices(UInt32Array::from(rows.to_vec())),
                }
            }
        };
        let (size, ahead) = (batch_rows as u32, 2);
        let filter = FilterExpression::no_filter();
        let stream = match columns {
            None => reader.read_stream(params, size, ahead, filter).await?,
            Some(columns) => {
                let schema = reader.schema().clone();
                let columns: Vec<&str> = columns
                    .iter()
                    .copied()
                    .filter(|column| schema.field(column).is_some())
                    .collect();
                let projection =
                    versions::reader_projection_from_column_names(VERSION, &schema, &columns)?;
                reader
                    .read_stream_projected(params, size, ahead, projection, filter)
                    .await?
            }
        };
        Ok(stream.boxed())
    }
}
