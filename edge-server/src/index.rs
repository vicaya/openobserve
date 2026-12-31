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

//! The word index of a segment: each word with the rows that have it. It is a Lance file with a
//! block of sorted words per row, so that a search reads only the first words and one block.

use std::{
    borrow::Cow,
    collections::{BTreeMap, HashMap, VecDeque},
    sync::{Arc, Mutex},
};

use arrow_array::{ArrayRef, BinaryArray, RecordBatch, StringArray, cast::AsArray};
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use futures::{StreamExt, TryStreamExt, stream};
use lance_core::{Error, Result, datatypes::Schema};
use roaring::RoaringBitmap;

use crate::{
    files::{Batches, Files},
    summary,
    words::{MAX_INDEXED, Term},
};

const BLOCK_BYTES: usize = 16 << 10;
const FIRST: &str = "first";
const BLOCK: &str = "block";

fn write_number(mut number: u32, bytes: &mut Vec<u8>) {
    while number > 127 {
        bytes.push(number as u8 | 128);
        number >>= 7;
    }
    bytes.push(number as u8);
}

fn read_number(bytes: &mut &[u8]) -> Option<u32> {
    let (mut number, mut shift) = (0, 0);
    loop {
        let (byte, rest) = bytes.split_first()?;
        *bytes = rest;
        number |= u32::from(byte & 127).checked_shl(shift)?;
        shift += 7;
        if *byte < 128 {
            return Some(number);
        }
    }
}

/// Ascending row numbers, each as the distance from the one before.
#[derive(Default)]
struct Rows {
    bytes: Vec<u8>,
    last: Option<u32>,
}

impl Rows {
    fn push(&mut self, row: u32) {
        if self.last != Some(row) {
            write_number(row - self.last.unwrap_or(0), &mut self.bytes);
            self.last = Some(row);
        }
    }

    fn read(mut bytes: &[u8]) -> impl Iterator<Item = u32> {
        let mut last = 0;
        std::iter::from_fn(move || {
            last += read_number(&mut bytes)?;
            Some(last)
        })
    }
}

type Entry = (String, Vec<u8>);

/// Collects the words of a segment in memory.
#[derive(Default)]
pub struct Builder(HashMap<String, Rows>);

impl Builder {
    /// The rows must come in ascending order.
    pub fn add(&mut self, row: u32, word: &str) {
        // a longer word is ASCII, so any position is the start of a character
        let word = &word[..word.len().min(MAX_INDEXED)];
        match self.0.get_mut(word) {
            Some(rows) => rows.push(row),
            None => {
                let mut rows = Rows::default();
                rows.push(row);
                self.0.insert(word.to_string(), rows);
            }
        }
    }

    fn entries(self) -> VecDeque<Entry> {
        let entries = self.0.into_iter().map(|(word, rows)| (word, rows.bytes));
        let mut entries: Vec<Entry> = entries.collect();
        entries.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        entries.into()
    }

    pub async fn write(self, files: &Files, name: &str) -> Result<(u64, Words)> {
        write(files, name, vec![(Source::Memory(self), 0)]).await
    }
}

/// Sorted words, each with those that share its start, as a compressed block.
#[derive(Default)]
struct Block {
    first: String,
    last: String,
    bytes: Vec<u8>,
}

impl Block {
    fn push(&mut self, word: String, rows: &[u8]) {
        if self.bytes.is_empty() {
            self.first.clone_from(&word);
        }
        let pairs = self.last.bytes().zip(word.bytes());
        let shared = pairs.take_while(|(a, b)| a == b).count();
        let rest = &word.as_bytes()[shared..];
        for (number, bytes) in [(shared, &[][..]), (rest.len(), rest), (rows.len(), rows)] {
            write_number(number as u32, &mut self.bytes);
            self.bytes.extend_from_slice(bytes);
        }
        self.last = word;
    }

    fn read(block: &[u8]) -> Result<VecDeque<Entry>> {
        let bytes = zstd::decode_all(block)?;
        let damaged = || Error::internal("A block of the word index is damaged");
        let mut rest = &*bytes;
        let mut entries = VecDeque::new();
        let mut last = vec![];
        while !rest.is_empty() {
            let mut next = |is_length: bool| {
                let number = read_number(&mut rest)? as usize;
                let (part, after) = rest.split_at_checked(if is_length { number } else { 0 })?;
                rest = after;
                Some((number, part))
            };
            let (shared, _) = next(false).ok_or_else(damaged)?;
            let (_, end) = next(true).ok_or_else(damaged)?;
            let (_, rows) = next(true).ok_or_else(damaged)?;
            last.truncate(shared);
            last.extend_from_slice(end);
            let word = String::from_utf8(last.clone()).map_err(|_| damaged())?;
            entries.push_back((word, rows.to_vec()));
        }
        Ok(entries)
    }
}

/// What a summary needs to know about an index.
#[derive(Default)]
pub struct Words {
    /// The first word of each block.
    pub first: Vec<String>,
    pub hashes: Vec<u32>,
}

pub enum Source {
    Memory(Builder),
    /// The index with this name.
    File(String),
}

/// Reads the entries of a source block by block.
struct Cursor {
    entries: VecDeque<Entry>,
    blocks: Batches,
    /// What to add to the row numbers.
    offset: u32,
}

impl Cursor {
    async fn new(files: &Files, source: Source, offset: u32) -> Result<Self> {
        Ok(match source {
            Source::Memory(builder) => Self {
                entries: builder.entries(),
                blocks: stream::empty().boxed(),
                offset,
            },
            Source::File(name) => Self {
                entries: VecDeque::new(),
                blocks: files.read_index(&name, None, &[BLOCK], None, 1).await?,
                offset,
            },
        })
    }

    async fn next(&mut self) -> Result<Option<Entry>> {
        while self.entries.is_empty() {
            let Some(batch) = self.blocks.try_next().await? else {
                return Ok(None);
            };
            for block in batch.column(0).as_binary::<i32>().iter().flatten() {
                self.entries.extend(Block::read(block)?);
            }
        }
        Ok(self.entries.pop_front())
    }
}

/// The words of several sources in one order.
struct Merge {
    cursors: Vec<Cursor>,
    next: BTreeMap<(String, usize), Vec<u8>>,
    words: Arc<Mutex<Words>>,
}

impl Merge {
    async fn advance(&mut self, index: usize) -> Result<()> {
        if let Some((word, rows)) = self.cursors[index].next().await? {
            self.next.insert((word, index), rows);
        }
        Ok(())
    }

    /// The next word with the rows of all sources that have it.
    async fn next(&mut self) -> Result<Option<(String, Rows)>> {
        let Some(((word, mut index), mut bytes)) = self.next.pop_first() else {
            return Ok(None);
        };
        let mut rows = Rows::default();
        loop {
            let offset = self.cursors[index].offset;
            Rows::read(&bytes).for_each(|row| rows.push(row + offset));
            self.advance(index).await?;
            match self.next.first_entry() {
                Some(entry) if entry.key().0 == word => {
                    ((_, index), bytes) = entry.remove_entry();
                }
                _ => return Ok(Some((word, rows))),
            }
        }
    }

    async fn block(&mut self) -> Result<Option<RecordBatch>> {
        let mut block = Block::default();
        let mut hashes = vec![];
        while block.bytes.len() < BLOCK_BYTES {
            let Some((word, rows)) = self.next().await? else {
                break;
            };
            hashes.push(summary::hash(&word));
            block.push(word, &rows.bytes);
        }
        if block.bytes.is_empty() {
            return Ok(None);
        }
        let mut words = self.words.lock().unwrap();
        words.first.push(block.first.clone());
        words.hashes.extend(hashes);
        let bytes = zstd::encode_all(&*block.bytes, 1)?;
        let columns: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from_iter_values([block.first])),
            Arc::new(BinaryArray::from_iter_values([bytes])),
        ];
        Ok(Some(RecordBatch::try_new(arrow_schema(), columns)?))
    }
}

fn arrow_schema() -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new(vec![
        Field::new(FIRST, DataType::Utf8, false),
        Field::new(BLOCK, DataType::Binary, false),
    ]))
}

/// Writes one index for the sources, each of which starts at its own row, in ascending order.
/// Returns the size of the file, and what is in it.
pub async fn write(files: &Files, name: &str, sources: Vec<(Source, u32)>) -> Result<(u64, Words)> {
    let words = Arc::new(Mutex::new(Words::default()));
    let mut merge = Merge {
        cursors: vec![],
        next: BTreeMap::new(),
        words: words.clone(),
    };
    for (index, (source, offset)) in sources.into_iter().enumerate() {
        merge
            .cursors
            .push(Cursor::new(files, source, offset).await?);
        merge.advance(index).await?;
    }
    let blocks = stream::try_unfold(merge, |mut merge| async {
        Ok(merge.block().await?.map(|block| (block, merge)))
    });
    let schema = Schema::try_from(arrow_schema().as_ref())?;
    let size = files.write_index(name, &schema, blocks.boxed()).await?;
    let words = std::mem::take(&mut *words.lock().unwrap());
    Ok((size, words))
}

/// Whether [`search`] can find the term.
pub fn is_searchable(term: &Term) -> bool {
    match term {
        // the index has only the start of a longer word
        Term::Whole(word) => word.len() < MAX_INDEXED,
        Term::Prefix(start) => start.len() <= MAX_INDEXED,
        Term::Suffix(_) | Term::Contains(_) => false,
    }
}

/// The rows that have all terms. The first words of the blocks save a request if they are known.
pub async fn search(
    files: &Files,
    name: &str,
    size: u64,
    terms: &[&Term],
    first: &[String],
) -> Result<RoaringBitmap> {
    let size = Some(size);
    let mut first = Cow::Borrowed(first);
    if first.is_empty() {
        let mut batches = files.read_index(name, size, &[FIRST], None, 1024).await?;
        while let Some(batch) = batches.try_next().await? {
            let words = batch.column(0).as_string::<i32>().iter().flatten();
            first.to_mut().extend(words.map(str::to_string));
        }
    }
    let mut found: Option<RoaringBitmap> = None;
    for term in terms {
        let (Term::Whole(word) | Term::Prefix(word)) = term else {
            return Err(Error::internal("The index cannot find such a term"));
        };
        // the last block that starts before the word may have it as well
        let start = first
            .partition_point(|start| start < word)
            .saturating_sub(1);
        let is_after = |start: &String| start > word && !term.matches(start);
        let end = first.partition_point(|start| !is_after(start));
        let numbers: Vec<u32> = (start as u32..end as u32).collect();
        let mut rows = RoaringBitmap::new();
        let mut batches = files
            .read_index(name, size, &[BLOCK], Some(&numbers), 16)
            .await?;
        while let Some(batch) = batches.try_next().await? {
            for block in batch.column(0).as_binary::<i32>().iter().flatten() {
                let entries = Block::read(block)?;
                let entries = entries.iter().filter(|(word, _)| term.matches(word));
                entries.for_each(|(_, bytes)| rows.extend(Rows::read(bytes)));
            }
        }
        let all = match found {
            Some(found) => found & rows,
            None => rows,
        };
        if all.is_empty() {
            return Ok(all);
        }
        found = Some(all);
    }
    Ok(found.unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::words::terms;

    fn words(row: u32) -> Vec<String> {
        let long = format!("{}{}", "x".repeat(MAX_INDEXED), row % 3);
        let mut words = vec![
            format!("w{}", row * row % 5003),
            format!("k{}", row % 7),
            "all".into(),
        ];
        words.extend((row % 100 == 0).then_some(long));
        words
    }

    fn builder(rows: std::ops::Range<u32>, offset: u32) -> Builder {
        let mut builder = Builder::default();
        for row in rows {
            words(row)
                .iter()
                .for_each(|word| builder.add(row - offset, word));
        }
        builder
    }

    #[tokio::test]
    async fn finds_the_rows_of_each_word() {
        const ROWS: u32 = 30_000;
        let dir = tempfile::tempdir().unwrap();
        let cache = Arc::new(lance_core::cache::LanceCache::no_cache());
        let files = Files::new(dir.path().to_path_buf(), None, cache)
            .await
            .unwrap();
        let whole = builder(0..ROWS, 0).write(&files, "whole").await.unwrap();
        let mut sources = vec![];
        for (index, start) in (0..ROWS).step_by(3000).enumerate() {
            let part = builder(start..start + 3000, start);
            let name = format!("part{index}");
            let source = if index % 2 == 0 {
                part.write(&files, &name).await.unwrap();
                Source::File(name)
            } else {
                Source::Memory(part)
            };
            sources.push((source, start));
        }
        let merged = write(&files, "merged", sources).await.unwrap();
        assert_eq!(whole.1.hashes, merged.1.hashes);
        for text in [
            "all",
            "w1",
            "k6 w4",
            "w49*",
            "w*",
            "none",
            "a",
            "zz*",
            "xx*",
            "k3 all w1*",
        ] {
            let terms = terms(text);
            assert!(terms.iter().all(is_searchable));
            let terms: Vec<&Term> = terms.iter().collect();
            let is_match = |row: &u32| {
                let words = words(*row);
                terms
                    .iter()
                    .all(|term| words.iter().any(|word| term.matches(word)))
            };
            let expected: RoaringBitmap = (0..ROWS).filter(is_match).collect();
            for (name, (size, words)) in [("whole", &whole), ("merged", &merged)] {
                for first in [&[][..], &words.first] {
                    let found = search(&files, name, *size, &terms, first).await.unwrap();
                    assert_eq!(found, expected, "{text} in {name}");
                }
            }
        }
    }
}
