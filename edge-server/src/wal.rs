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

//! The log that makes a write durable before it is acknowledged. All streams share it, so that
//! one fsync covers everything that arrives in the same moment.

use std::{
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
};

const HEADER: usize = 8;
const MAX_RECORD: usize = 1 << 30;

pub struct Wal {
    dir: PathBuf,
    sequence: u64,
    file: Option<File>,
    /// The bytes of all files that are still there.
    pub size: u64,
}

fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

fn file_path(dir: &Path, sequence: u64) -> PathBuf {
    dir.join(format!("{sequence:020}.log"))
}

fn files(dir: &Path) -> io::Result<Vec<(u64, PathBuf)>> {
    let mut files = vec![];
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        let name = path.file_name().and_then(|name| name.to_str());
        let sequence = name.and_then(|name| name.strip_suffix(".log")?.parse().ok());
        files.extend(sequence.map(|sequence| (sequence, path)));
    }
    files.sort();
    Ok(files)
}

/// The records up to the first one that is incomplete or damaged, and whether all were good.
fn records(mut bytes: &[u8]) -> (Vec<&[u8]>, bool) {
    let mut records = vec![];
    while let Some((header, rest)) = bytes.split_first_chunk::<HEADER>() {
        let [a, b, c, d, e, f, g, h] = *header;
        let length = u32::from_le_bytes([a, b, c, d]) as usize;
        let checksum = u32::from_le_bytes([e, f, g, h]);
        let Some((record, rest)) = rest.split_at_checked(length) else {
            break;
        };
        // a hole that the file system left reads as empty records, whose checksum is 0 too
        if length == 0 || crc32fast::hash(record) != checksum {
            break;
        }
        records.push(record);
        bytes = rest;
    }
    (records, bytes.is_empty())
}

impl Wal {
    /// Calls `replay` with each record and the number of its file.
    pub fn open(dir: &Path, mut replay: impl FnMut(u64, &[u8])) -> io::Result<Self> {
        fs::create_dir_all(dir)?;
        sync_dir(dir.parent().unwrap_or(dir))?;
        let mut wal = Self {
            dir: dir.to_path_buf(),
            sequence: 0,
            file: None,
            size: 0,
        };
        for (sequence, path) in files(dir)? {
            let bytes = fs::read(&path)?;
            let (records, is_complete) = records(&bytes);
            if !is_complete {
                // expected after a crash: such a record was never acknowledged
                eprintln!("{} ends with an incomplete record", path.display());
            }
            records
                .into_iter()
                .for_each(|record| replay(sequence, record));
            wal.size += bytes.len() as u64;
            wal.sequence = sequence;
        }
        wal.sequence += 1;
        Ok(wal)
    }

    /// Skips the numbers that tables have already recorded as written to files.
    pub fn start_after(&mut self, sequence: u64) {
        self.sequence = self.sequence.max(sequence + 1);
    }

    /// Returns after all records are durable. After an error none of them count as written.
    pub fn append(&mut self, records: &[&[u8]]) -> io::Result<()> {
        let mut bytes = Vec::with_capacity(records.iter().map(|r| r.len() + HEADER).sum());
        for record in records {
            if record.is_empty() || record.len() > MAX_RECORD {
                return Err(io::Error::other("The size of a log record is out of range"));
            }
            bytes.extend((record.len() as u32).to_le_bytes());
            bytes.extend(crc32fast::hash(record).to_le_bytes());
            bytes.extend_from_slice(record);
        }
        let result = self.write(&bytes);
        match &result {
            Ok(()) => self.size += bytes.len() as u64,
            // A torn record hides what follows it, and after a failed fsync the kernel may have
            // dropped the data. So nothing more goes into this file.
            Err(_) => self.abandon(),
        }
        result
    }

    fn write(&mut self, bytes: &[u8]) -> io::Result<()> {
        if self.file.is_none() {
            let path = file_path(&self.dir, self.sequence);
            let file = OpenOptions::new()
                .create_new(true)
                .append(true)
                .open(path)?;
            sync_dir(&self.dir)?;
            self.file = Some(file);
        }
        let file = self.file.as_mut().expect("just opened");
        file.write_all(bytes)?;
        file.sync_data()
    }

    fn abandon(&mut self) {
        let path = file_path(&self.dir, self.sequence);
        self.file = None;
        self.sequence += 1;
        // a full disk would otherwise collect files without any whole record
        if fs::read(&path).is_ok_and(|bytes| records(&bytes).0.is_empty()) {
            let _ = fs::remove_file(path);
        }
    }

    /// Starts a new file, and returns the number that all records so far are below or in.
    pub fn rotate(&mut self) -> u64 {
        let sequence = self.sequence;
        self.file = None;
        self.sequence += 1;
        sequence
    }
}

/// Deletes the files up to and including `sequence`, and returns how many bytes that freed.
pub fn delete_through(dir: &Path, sequence: u64) -> io::Result<u64> {
    let mut freed = 0;
    for (number, path) in files(dir)? {
        if number <= sequence {
            freed += fs::metadata(&path)?.len();
            fs::remove_file(path)?;
        }
    }
    Ok(freed)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(dir: &Path) -> (Wal, Vec<(u64, Vec<u8>)>) {
        let mut found = vec![];
        let wal = Wal::open(dir, |file, record| found.push((file, record.to_vec()))).unwrap();
        (wal, found)
    }

    #[test]
    fn replays_what_was_appended() {
        let dir = tempfile::tempdir().unwrap();
        let (mut wal, found) = read(dir.path());
        assert!(found.is_empty());
        wal.append(&[b"a", b"bc"]).unwrap();
        assert_eq!(wal.rotate(), 1);
        wal.append(&[b"d"]).unwrap();
        let (_, found) = read(dir.path());
        assert_eq!(
            found,
            [(1, b"a".to_vec()), (1, b"bc".to_vec()), (2, b"d".to_vec())]
        );
        delete_through(dir.path(), 1).unwrap();
        let (mut wal, found) = read(dir.path());
        assert_eq!(found, [(2, b"d".to_vec())]);
        wal.append(&[b"e"]).unwrap();
        assert_eq!(read(dir.path()).1.last(), Some(&(3, b"e".to_vec())));
    }

    #[test]
    fn a_torn_or_damaged_tail_is_ignored() {
        let dir = tempfile::tempdir().unwrap();
        read(dir.path()).0.append(&[b"first", b"second"]).unwrap();
        let path = file_path(dir.path(), 1);
        let whole = fs::read(&path).unwrap();
        for length in 0..whole.len() {
            fs::write(&path, &whole[..length]).unwrap();
            let expected = usize::from(length >= 13);
            assert_eq!(read(dir.path()).1.len(), expected, "{length} bytes");
        }
        for position in 13..whole.len() {
            let mut damaged = whole.clone();
            damaged[position] ^= 1;
            fs::write(&path, damaged).unwrap();
            assert_eq!(read(dir.path()).1.len(), 1, "byte {position}");
        }
        fs::write(&path, [whole.clone(), vec![0; 4096]].concat()).unwrap();
        assert_eq!(read(dir.path()).1.len(), 2);
    }

    #[test]
    fn a_failed_write_does_not_hide_later_ones() {
        let dir = tempfile::tempdir().unwrap();
        let (mut wal, _) = read(dir.path());
        wal.append(&[b"a"]).unwrap();
        wal.file = Some(File::open(file_path(dir.path(), 1)).unwrap());
        assert!(wal.append(&[b"lost"]).is_err());
        wal.append(&[b"b"]).unwrap();
        let found: Vec<_> = read(dir.path()).1.into_iter().map(|(_, r)| r).collect();
        assert_eq!(found, [b"a".to_vec(), b"b".to_vec()]);
    }
}
