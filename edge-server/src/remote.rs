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

//! The copy of the tables on S3. One server owns an address, and writes there what its own disk
//! already has. A new server without records takes over what it finds.

use std::{fs, path::Path as FilePath, sync::Arc};

use futures::TryStreamExt;
use lance_core::{Error, Result};
use lance_io::object_store::ObjectStore;
use lance_table::{
    format::Manifest,
    io::{
        commit::{ManifestNamingScheme, write_manifest_file_to_path},
        manifest::read_manifest,
    },
};
#[cfg(any(feature = "s3", test))]
use object_store::DynObjectStore;
use object_store::{ObjectStoreExt, path::Path};
use tokio::io::AsyncReadExt;
#[cfg(any(feature = "s3", test))]
use url::Url;
use uuid::Uuid;

use crate::files::write_synced;

/// The smallest part that S3 takes.
const PART: usize = 5 << 20;
/// Which server writes to the address, on both sides.
const OWNER: &str = "s3_owner";

/// A directory on S3.
#[derive(Clone, Debug)]
pub struct Remote {
    pub store: Arc<ObjectStore>,
    pub root: Path,
    uri: Arc<str>,
}

fn failed(error: object_store::Error) -> Error {
    Error::io(format!("S3: {error}"))
}

impl Remote {
    #[cfg(any(feature = "s3", test))]
    pub fn new(store: Arc<DynObjectStore>, uri: &str) -> std::result::Result<Self, String> {
        let url = Url::parse(uri).map_err(|error| format!("{uri} is not valid: {error}"))?;
        let root = Path::from_url_path(url.path()).map_err(|error| error.to_string())?;
        let block_size = Some(64 << 10);
        let store = ObjectStore::new(store, url, block_size, None, true, true, 8, 3, None);
        Ok(Self {
            store: Arc::new(store),
            root,
            uri: uri.trim_end_matches('/').into(),
        })
    }

    /// Keys and addresses come from the usual `AWS_...` variables.
    #[cfg(feature = "s3")]
    pub fn from_env(uri: &str) -> std::result::Result<Self, String> {
        use std::time::Duration;

        use object_store::{
            ClientConfigKey, RetryConfig,
            aws::{AmazonS3Builder, AmazonS3ConfigKey},
        };

        let timeout = AmazonS3ConfigKey::Client(ClientConfigKey::Timeout);
        let mut builder = AmazonS3Builder::from_env().with_url(uri);
        if builder.get_config_value(&timeout).is_none() {
            // enough for one part on a slow link
            builder = builder.with_config(timeout, "600 seconds");
        }
        let retry = RetryConfig {
            max_retries: 3,
            retry_timeout: Duration::from_secs(20),
            ..RetryConfig::default()
        };
        let store = builder.with_retry(retry).build();
        Self::new(Arc::new(store.map_err(|error| error.to_string())?), uri)
    }

    #[cfg(not(feature = "s3"))]
    pub fn from_env(_uri: &str) -> std::result::Result<Self, String> {
        Err("this program was built without S3 support".to_string())
    }

    pub fn join(&self, dir: &str) -> Self {
        Self {
            root: self.root.clone().join(dir),
            ..self.clone()
        }
    }

    fn path(&self, name: &str) -> Path {
        self.root.clone().join(name)
    }

    async fn owner(&self) -> Result<Option<String>> {
        match self.store.inner.get(&self.path(OWNER)).await {
            Ok(found) => {
                let owner = found.bytes().await.map_err(failed)?;
                Ok(Some(String::from_utf8_lossy(&owner).trim().to_string()))
            }
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(error) => Err(failed(error)),
        }
    }

    pub async fn check_owner(&self, id: &str) -> Result<()> {
        match self.owner().await? {
            Some(owner) if owner == id => Ok(()),
            _ => Err(Error::io(format!(
                "Another server has taken over {}, so nothing is uploaded",
                self.uri
            ))),
        }
    }

    /// Makes the server with this data directory the owner, and returns its id. Needs S3 only
    /// the first time.
    pub async fn claim(&self, dir: &FilePath) -> Result<String> {
        if let Ok(known) = fs::read_to_string(dir.join(OWNER)) {
            let (id, uri) = known.trim().split_once(' ').unwrap_or_default();
            if uri != &*self.uri {
                let message = format!("The records are at {uri}, and not at {}", self.uri);
                return Err(Error::io(message));
            }
            return Ok(id.to_string());
        }
        let started = dir.join("s3_takeover");
        let has_records = ["logs", "metrics", "wal"]
            .iter()
            .any(|name| dir.join(name).exists());
        let is_taken = self.owner().await?.is_some();
        if is_taken && has_records && !started.exists() {
            return Err(Error::io(format!(
                "{} has the records of another server, and this one has its own",
                self.uri
            )));
        }
        let id = Uuid::new_v4().simple().to_string();
        if is_taken {
            fs::write(&started, "")?;
            self.take_over(dir).await?;
        }
        let put = self
            .store
            .inner
            .put(&self.path(OWNER), id.clone().into())
            .await;
        put.map_err(failed)?;
        write_synced(dir, OWNER, format!("{id} {}", self.uri).as_bytes())?;
        if is_taken {
            fs::remove_file(started)?;
        }
        Ok(id)
    }

    /// Fetches the manifests. The other files stay where they are.
    async fn take_over(&self, dir: &FilePath) -> Result<()> {
        let mut tables = vec![];
        for org in self.join("logs").subdirs().await? {
            let streams = self.join("logs").join(&org).subdirs().await?;
            tables.extend(
                streams
                    .into_iter()
                    .map(|name| vec!["logs".into(), org.clone(), name]),
            );
        }
        let metrics = self.join("metrics").subdirs().await?;
        tables.extend(metrics.into_iter().map(|org| vec!["metrics".into(), org]));
        for table in tables {
            let remote = table
                .iter()
                .fold(self.clone(), |remote, name| remote.join(name));
            let Some(version) = remote.newest_version().await? else {
                continue;
            };
            let path = ManifestNamingScheme::V2.manifest_path(&Path::default(), version);
            let from = remote.root.parts().chain(path.parts()).collect();
            let manifest = self.store.inner.get(&from).await.map_err(failed)?;
            let manifest = manifest.bytes().await.map_err(failed)?;
            let versions = table
                .iter()
                .fold(dir.to_path_buf(), |dir, name| dir.join(name));
            let versions = versions.join("_versions");
            fs::create_dir_all(&versions)?;
            let name = path.filename().unwrap_or_default();
            write_synced(&versions, name, &manifest)?;
            println!("Taking over {} from {}", table.join("/"), self.uri);
        }
        Ok(())
    }

    async fn subdirs(&self) -> Result<Vec<String>> {
        let list = self.store.inner.list_with_delimiter(Some(&self.root)).await;
        let dirs = list.map_err(failed)?.common_prefixes;
        Ok(dirs
            .iter()
            .filter_map(|dir| Some(dir.filename()?.to_string()))
            .collect())
    }

    async fn names(&self, dir: &str) -> Result<Vec<String>> {
        let list = self.store.inner.list(Some(&self.path(dir)));
        list.map_err(failed)
            .try_filter_map(async |file| Ok(file.location.filename().map(str::to_string)))
            .try_collect()
            .await
    }

    async fn newest_version(&self) -> Result<Option<u64>> {
        let names = self.names("_versions").await?;
        let versions = names
            .iter()
            .filter_map(|name| ManifestNamingScheme::V2.parse_version(name));
        Ok(versions.max())
    }

    pub async fn read_manifest(&self) -> Result<Option<Manifest>> {
        let Some(version) = self.newest_version().await? else {
            return Ok(None);
        };
        let path = ManifestNamingScheme::V2.manifest_path(&self.root, version);
        Ok(Some(read_manifest(&self.store, &path, None).await?))
    }

    /// Writes a manifest, and deletes the older ones.
    pub async fn write_manifest(&self, manifest: &mut Manifest) -> Result<()> {
        let path = ManifestNamingScheme::V2.manifest_path(&self.root, manifest.version);
        write_manifest_file_to_path(&self.store, manifest, None, &path, None).await?;
        for name in self.names("_versions").await? {
            let version = ManifestNamingScheme::V2.parse_version(&name);
            if version.is_some_and(|version| version < manifest.version) {
                self.delete("_versions", &name).await?;
            }
        }
        Ok(())
    }

    /// The names of the segments that have a file here.
    pub async fn segments(&self) -> Result<Vec<String>> {
        let mut names = self.names("data").await?;
        names.extend(self.names("text").await?);
        names.extend(self.names("meta").await?);
        names.sort();
        names.dedup();
        Ok(names)
    }

    pub async fn upload(&self, from: &FilePath, dir: &str, name: &str) -> Result<()> {
        let to = self.path(dir).join(name);
        let mut file = tokio::fs::File::open(from).await?;
        let size = file.metadata().await?.len() as usize;
        let mut part = vec![0; size.min(PART)];
        file.read_exact(&mut part).await?;
        if size <= PART {
            let put = self.store.inner.put(&to, part.into()).await;
            put.map_err(failed)?;
            return Ok(());
        }
        let mut upload = self.store.inner.put_multipart(&to).await.map_err(failed)?;
        let mut left = size - part.len();
        let result = loop {
            // one after the other, since there is little memory
            if let Err(error) = upload.put_part(part.into()).await {
                break Err(error);
            }
            if left == 0 {
                break upload.complete().await.map(|_| ());
            }
            part = vec![0; left.min(PART)];
            file.read_exact(&mut part).await?;
            left -= part.len();
        };
        if result.is_err() {
            let _ = upload.abort().await;
        }
        result.map_err(failed)
    }

    pub async fn download(&self, dir: &str, name: &str) -> Result<Vec<u8>> {
        let found = self.store.inner.get(&self.path(dir).join(name)).await;
        let bytes = found.map_err(failed)?.bytes().await.map_err(failed)?;
        Ok(bytes.to_vec())
    }

    pub async fn delete_segment(&self, name: &str) -> Result<()> {
        for dir in ["data", "text", "meta"] {
            self.delete(dir, name).await?;
        }
        Ok(())
    }

    async fn delete(&self, dir: &str, name: &str) -> Result<()> {
        match self.store.inner.delete(&self.path(dir).join(name)).await {
            Err(error) if !matches!(error, object_store::Error::NotFound { .. }) => {
                Err(failed(error))
            }
            _ => Ok(()),
        }
    }
}
