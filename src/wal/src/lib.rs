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

mod errors;
mod reader;
mod writer;

use std::{
    collections::{BTreeSet, HashMap},
    path::{Path, PathBuf},
};

pub use errors::*;
pub use reader::Reader;
pub use writer::Writer;

const SOFT_MAX_BUFFER_LEN: usize = 1024 * 128; // 128KB

pub const FILE_TYPE_IDENTIFIER_LEN: usize = 13;
pub const ENTRY_HEADER_LEN: u64 = 8;
type FileTypeIdentifier = [u8; FILE_TYPE_IDENTIFIER_LEN];
const FILE_TYPE_IDENTIFIER: &FileTypeIdentifier = b"OPENOBSERVEV2";
const FILE_TYPE_IDENTIFIER_WITH_HEADER: &FileTypeIdentifier = b"OPENOBSERVEV3";
/// File extension for segment files.
const FILE_EXTENSION: &str = "wal";

pub type FilePosition = u64;
pub type FileHeader = HashMap<String, String>;
pub const WAL_FILE_HEADER_LEN: usize = 4;

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub enum ReadFrom {
    #[default]
    Beginning,
    End,
    Checkpoint(FilePosition),
}

pub fn build_file_path(
    root_dir: impl Into<PathBuf>,
    org_id: &str,
    stream_type: &str,
    id: String,
) -> PathBuf {
    let mut path = root_dir.into();
    path.push(org_id);
    path.push(stream_type);
    path.push(id);
    path.set_extension(FILE_EXTENSION);
    path
}

/// Makes the directory entries of `files` durable, up to the WAL directory. Does nothing when
/// fsync is disabled.
pub fn sync_parent_dirs<'a>(files: impl IntoIterator<Item = &'a Path>) -> std::io::Result<()> {
    let cfg = config::get_config();
    if cfg.common.wal_fsync_disabled {
        return Ok(());
    }
    sync_dirs_up_to(files, Path::new(&cfg.common.data_wal_dir))
}

fn sync_dirs_up_to<'a>(
    files: impl IntoIterator<Item = &'a Path>,
    root: &Path,
) -> std::io::Result<()> {
    let mut dirs = BTreeSet::new();
    for file in files {
        for (depth, dir) in file.ancestors().skip(1).enumerate() {
            // the file's own directory is always synced, even outside of `root`
            if dir.as_os_str().is_empty() || (depth > 0 && !dir.starts_with(root)) {
                break;
            }
            if !dirs.insert(dir) {
                break;
            }
        }
    }
    // Windows cannot open a directory as a file
    #[cfg(unix)]
    for dir in dirs {
        match std::fs::File::open(dir) {
            Ok(dir) => dir.sync_all()?,
            // the upload job removes directories that it has emptied
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_build_file_path_basic() {
        let path = build_file_path("/data", "myorg", "logs", "123".to_string());
        assert_eq!(path, PathBuf::from("/data/myorg/logs/123.wal"));
    }

    #[test]
    fn test_build_file_path_extension_is_wal() {
        let path = build_file_path("/tmp", "org", "metrics", "xyz".to_string());
        assert_eq!(path.extension().unwrap(), "wal");
    }

    #[test]
    fn test_build_file_path_contains_org_and_stream() {
        let path = build_file_path("/root", "tenant1", "traces", "abc-123".to_string());
        let s = path.to_str().unwrap();
        assert!(s.contains("tenant1"));
        assert!(s.contains("traces"));
        assert!(s.ends_with(".wal"));
    }

    #[test]
    fn test_read_from_default_is_beginning() {
        let r: ReadFrom = Default::default();
        assert_eq!(r, ReadFrom::Beginning);
    }

    #[test]
    fn test_read_from_checkpoint_stores_position() {
        let pos: FilePosition = 42;
        let r = ReadFrom::Checkpoint(pos);
        assert_eq!(r, ReadFrom::Checkpoint(42));
    }

    #[test]
    fn test_sync_dirs_up_to() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("a/b");
        std::fs::create_dir_all(&dir).unwrap();
        let (kept, gone) = (dir.join("1.wal"), root.path().join("gone/2.wal"));
        // a directory that was removed meanwhile is not an error
        sync_dirs_up_to([kept.as_path(), gone.as_path()], root.path()).unwrap();
        sync_dirs_up_to([kept.as_path()], Path::new("/elsewhere")).unwrap();
    }

    #[test]
    fn test_a_wal_cut_short_anywhere_keeps_its_complete_entries() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("1.wal");
        let (mut writer, _) = Writer::new(path.clone(), 0, 1024, None).unwrap();
        writer.write(b"first").unwrap();
        let first_end = writer.size().0;
        writer.write(b"second").unwrap();
        writer.sync().unwrap();
        let bytes = std::fs::read(&path).unwrap();
        // the file header is longer than what `size` counts for it
        let first_end = first_end + bytes.len() - writer.size().0;
        for len in first_end..bytes.len() {
            let cut = dir.path().join("cut.wal");
            std::fs::write(&cut, &bytes[..len]).unwrap();
            let mut reader = Reader::from_path(&cut).unwrap();
            assert_eq!(reader.read_entry().unwrap().unwrap(), b"first");
            // a damaged entry is skipped by replay, any other error stops it
            match reader.read_entry() {
                Ok(None)
                | Err(Error::UnableToReadData { .. })
                | Err(Error::LengthMismatch { .. })
                | Err(Error::ChecksumMismatch { .. }) => {}
                other => panic!("cut at {len}: {other:?}"),
            }
            assert!(reader.read_entry().unwrap().is_none());
        }
    }

    #[test]
    fn test_sync_to_skips_what_an_earlier_sync_covered() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("1.wal");
        let (mut writer, _) = Writer::new(path.clone(), 0, 1024, None).unwrap();
        let on_disk = || std::fs::metadata(&path).unwrap().len();
        writer.write(b"first").unwrap();
        let first = writer.size().0;
        writer.sync_to(first).unwrap();
        let synced = on_disk();
        writer.write(b"second").unwrap();
        writer.sync_to(first).unwrap();
        assert_eq!(on_disk(), synced);
        writer.sync_to(writer.size().0).unwrap();
        assert!(on_disk() > synced);
    }
}
