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

//! What is known about a segment without reading it: counts, ranges and a filter of its words. It
//! is a small file that stays on the local disk when the segment is only on S3.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    io::{self, Read, Seek, SeekFrom},
    path::Path,
};

use arrow_array::{
    Array, RecordBatch,
    cast::AsArray,
    types::{Float64Type, Int64Type},
};
use arrow_schema::DataType;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::record::{Cell, OVERFLOW, Reader, TIME};

/// The rows of a group are read all or none.
pub const GROUP: usize = 1024;
const MINUTE: i64 = 60_000_000;
/// With more different values, a field is not counted by value.
const MAX_VALUES: usize = 16;
const MAX_VALUE_BYTES: usize = 100;
const MAX_NAMES: usize = 1000;
/// Whole numbers up to here are exact as a float.
const MAX_EXACT: f64 = 9e15;
const BLOCK: usize = 64;

/// The number of records for each time slot and value.
type Counts = BTreeMap<(i64, u8), u32>;

#[derive(Default, Deserialize, Serialize)]
struct Values {
    /// None is a missing value.
    values: Vec<Option<Value>>,
    #[serde(with = "pairs")]
    counts: Counts,
}

/// The smallest and the largest number of each group that has one.
type Ranges = Vec<Option<(f64, f64)>>;

#[derive(Default, Deserialize, Serialize)]
pub struct Summary {
    /// The microseconds of a time slot.
    unit: i64,
    #[serde(with = "pairs")]
    totals: Counts,
    /// The first and last time of each group.
    pub times: Vec<(i64, i64)>,
    /// The fields with few values.
    values: BTreeMap<String, Values>,
    numbers: BTreeMap<String, Ranges>,
    /// Fields that have other values than those above. All others are missing in all records.
    others: BTreeSet<String>,
    /// Whether there are more such fields than have room.
    has_more: bool,
    /// The first word of each block of the index.
    pub first_words: Vec<String>,
}

/// A map as a list, since the keys are no texts.
mod pairs {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    use super::Counts;

    pub fn serialize<S: Serializer>(counts: &Counts, serializer: S) -> Result<S::Ok, S::Error> {
        let mut last = 0;
        let list = counts.iter().map(|((slot, value), count)| {
            let step = slot - std::mem::replace(&mut last, *slot);
            (step, *value, *count)
        });
        list.collect::<Vec<_>>().serialize(serializer)
    }

    pub fn deserialize<'d, D: Deserializer<'d>>(deserializer: D) -> Result<Counts, D::Error> {
        let mut slot = 0;
        let list = Vec::<(i64, u8, u32)>::deserialize(deserializer)?;
        let list = list.into_iter().map(|(step, value, count)| {
            slot += step;
            ((slot, value), count)
        });
        Ok(list.collect())
    }
}

impl Summary {
    /// The times are those of the first and the last record.
    pub fn new(start: i64, end: i64) -> Self {
        // divides the steps of the UI for times that are at least as long
        let unit = match (end - start) / MINUTE {
            ..1440 => MINUTE,
            1440..5760 => 30 * MINUTE,
            5760..86_400 => 60 * MINUTE,
            _ => 1440 * MINUTE,
        };
        Self {
            unit,
            others: BTreeSet::from([TIME.to_string()]),
            ..Self::default()
        }
    }

    /// For a segment that has no summary.
    pub fn unknown() -> Self {
        Self {
            has_more: true,
            ..Self::default()
        }
    }

    /// Adds the next rows. All batches have the same columns.
    pub fn add(&mut self, batch: &RecordBatch) {
        let Some(times) = batch.column_by_name(TIME) else {
            return;
        };
        let times = times.as_primitive::<Int64Type>().values();
        let first: usize = self.totals.values().map(|count| *count as usize).sum();
        for (row, time) in (first..).zip(times) {
            if row / GROUP == self.times.len() {
                self.times.push((*time, *time));
            }
            let range = &mut self.times[row / GROUP];
            *range = (range.0.min(*time), range.1.max(*time));
            *self.totals.entry((self.slot(*time), 0)).or_insert(0) += 1;
        }
        if let Some(overflow) = batch.column_by_name(OVERFLOW) {
            for text in overflow.as_string::<i32>().iter().flatten() {
                let names = serde_json::from_str::<BTreeMap<String, Value>>(text);
                names
                    .unwrap_or_default()
                    .into_keys()
                    .for_each(|name| self.forget(name));
            }
        }
        let reader = Reader::new(batch);
        let fields = batch.schema();
        let names = fields.fields().iter().map(|field| field.name());
        for name in names.filter(|name| *name != TIME && *name != OVERFLOW) {
            self.add_numbers(batch, name, first);
            self.add_values(&reader, name, times, first == 0);
        }
    }

    fn slot(&self, time: i64) -> i64 {
        time.div_euclid(self.unit)
    }

    /// The field has values that do not fit its column.
    fn forget(&mut self, name: String) {
        self.values.remove(&name);
        self.numbers.remove(&name);
        if self.others.len() < MAX_NAMES {
            self.others.insert(name);
        } else {
            self.has_more = true;
        }
    }

    fn add_values(&mut self, reader: &Reader, name: &str, times: &[i64], is_first: bool) {
        if is_first && !self.others.contains(name) {
            self.values.insert(name.to_string(), Values::default());
        }
        let Some(mut found) = self.values.remove(name) else {
            return;
        };
        for (row, time) in times.iter().enumerate() {
            let value = reader.get(name, row);
            let is_same = |known: &Option<Value>| match (known, &value) {
                (None, None) => true,
                (Some(known), Some(cell)) => Cell::from_json(known).as_ref() == Some(cell),
                _ => false,
            };
            let index = match found.values.iter().position(is_same) {
                Some(index) => index,
                None => {
                    let value = value.map(Cell::json);
                    let is_short = value.as_ref().is_none_or(|value| match value {
                        Value::String(text) => text.len() <= MAX_VALUE_BYTES,
                        Value::Number(number) => number.is_i64(),
                        _ => true,
                    });
                    if !is_short || found.values.len() == MAX_VALUES {
                        self.others.insert(name.to_string());
                        return;
                    }
                    found.values.push(value);
                    found.values.len() - 1
                }
            };
            let key = (self.slot(*time), index as u8);
            *found.counts.entry(key).or_insert(0) += 1;
        }
        self.values.insert(name.to_string(), found);
    }

    fn add_numbers(&mut self, batch: &RecordBatch, name: &str, first: usize) {
        let column = batch.column_by_name(name).expect("a name of the batch");
        let is_number = matches!(column.data_type(), DataType::Int64 | DataType::Float64);
        if first == 0 && is_number && !self.others.contains(name) && !self.has_more {
            self.numbers.insert(name.to_string(), vec![]);
        }
        let Some(mut ranges) = self.numbers.remove(name) else {
            return;
        };
        let rows = first + batch.num_rows();
        ranges.resize(rows.div_ceil(GROUP), None);
        for row in (0..batch.num_rows()).filter(|row| column.is_valid(*row)) {
            let value = match column.data_type() {
                DataType::Int64 => column.as_primitive::<Int64Type>().value(row) as f64,
                _ => column.as_primitive::<Float64Type>().value(row),
            };
            if value.is_nan() || value.abs() > MAX_EXACT {
                self.others.insert(name.to_string());
                return;
            }
            let range = ranges[(first + row) / GROUP].get_or_insert((value, value));
            *range = (range.0.min(value), range.1.max(value));
        }
        self.numbers.insert(name.to_string(), ranges);
    }

    /// The different values of a field, if they are known. None is a missing value.
    pub fn values(&self, name: &str) -> Option<Vec<Option<Cell<'_>>>> {
        if let Some(found) = self.values.get(name) {
            let values = found.values.iter().map(Option::as_ref);
            return Some(values.map(|value| Cell::from_json(value?)).collect());
        }
        self.is_missing(name).then(|| vec![None])
    }

    /// Whether no record has the field.
    pub fn is_missing(&self, name: &str) -> bool {
        let is_known = self.values.contains_key(name)
            || self.numbers.contains_key(name)
            || self.others.contains(name);
        !is_known && !self.has_more
    }

    /// The start of each time slot, with an index into [`Self::values`] and the number of records.
    pub fn counts(&self, name: Option<&str>) -> impl Iterator<Item = (i64, usize, u64)> {
        let counts = name.and_then(|name| self.values.get(name));
        let counts = counts.map_or(&self.totals, |found| &found.counts);
        let counts = counts.iter();
        counts.map(|((slot, value), count)| (slot * self.unit, *value as usize, u64::from(*count)))
    }

    /// Whether each time slot is within one of these steps.
    pub fn fits(&self, step: i64) -> bool {
        step % self.unit == 0
    }

    /// The range of a number in a group. The outer None says that it is not known, the inner one
    /// that no record of the group has the field.
    pub fn range(&self, name: &str, group: usize) -> Option<Option<(f64, f64)>> {
        if self.is_missing(name) {
            return Some(None);
        }
        self.numbers.get(name)?.get(group).copied()
    }

    /// The content of the file: the length of the summary, the summary, and the filter.
    pub fn encode(&self, words: &[u32]) -> io::Result<Vec<u8>> {
        let summary = zstd::encode_all(&*serde_json::to_vec(self)?, 3)?;
        let mut content = (summary.len() as u32).to_le_bytes().to_vec();
        content.extend(summary);
        content.extend(filter(words));
        Ok(content)
    }

    /// Reads a file, and whether the segment may have all of the words.
    pub fn read(path: &Path, words: &[String]) -> io::Result<(Self, bool)> {
        let mut file = File::open(path)?;
        let size = file.metadata()?.len();
        Self::decode(&mut file, size, words)
    }

    pub fn decode(
        file: &mut (impl Read + Seek),
        size: u64,
        words: &[String],
    ) -> io::Result<(Self, bool)> {
        let mut length = [0; 4];
        file.read_exact(&mut length)?;
        let length = u64::from(u32::from_le_bytes(length));
        let start = 4 + length;
        if start > size {
            return Err(io::Error::other("A summary is damaged"));
        }
        let mut summary = vec![0; length as usize];
        file.read_exact(&mut summary)?;
        let summary: Self = serde_json::from_slice(&zstd::decode_all(&*summary)?)?;
        let blocks = (size - start) / BLOCK as u64;
        let mut has_all = true;
        for word in words.iter().filter(|_| blocks > 0) {
            let hash = hash(word);
            let mut block = [0; BLOCK];
            file.seek(SeekFrom::Start(
                start + block_of(hash, blocks) * BLOCK as u64,
            ))?;
            file.read_exact(&mut block)?;
            has_all &= bits(hash).all(|bit| block[bit / 8] & 1 << (bit % 8) != 0);
        }
        Ok((summary, has_all))
    }
}

/// The same on all devices and in all versions, since it decides about files.
pub fn hash(word: &str) -> u32 {
    let hash = word.bytes().fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
    });
    ((hash ^ hash >> 32).wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 32) as u32
}

fn block_of(hash: u32, blocks: u64) -> u64 {
    (u64::from(hash) * blocks) >> 32
}

fn bits(hash: u32) -> impl Iterator<Item = usize> {
    let mixed = u64::from(hash).wrapping_mul(0xd6e8_feb8_6659_fd93);
    (0..5).map(move |index| (mixed >> (index * 9 + 19)) as usize % (8 * BLOCK))
}

/// A Bloom filter with eight bits per word. All bits of a word are in one block.
fn filter(words: &[u32]) -> Vec<u8> {
    let blocks = words.len().div_ceil(BLOCK);
    let mut filter = vec![0; blocks * BLOCK];
    for hash in words {
        let block = block_of(*hash, blocks as u64) as usize * BLOCK;
        bits(*hash).for_each(|bit| filter[block + bit / 8] |= 1 << (bit % 8));
    }
    filter
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_fit_the_steps_of_the_ui() {
        // as in web-minimal/src/query.rs
        let steps = [
            60, 120, 300, 600, 900, 1800, 3600, 7200, 21_600, 43_200, 86_400,
        ];
        for minutes in 1..200_000 {
            let step = steps.iter().find(|step| minutes * 60 / **step < 90);
            let step = step.copied().unwrap_or(86_400) * 1_000_000;
            assert!(Summary::new(0, minutes * MINUTE).fits(step), "{minutes}");
        }
    }

    #[test]
    fn the_filter_knows_its_words() {
        let words: Vec<String> = (0..20_000).map(|n| format!("word{n}")).collect();
        let hashes: Vec<u32> = words.iter().map(|word| hash(word)).collect();
        let content = Summary::new(0, 0).encode(&hashes).unwrap();
        let has = |word: String| {
            let mut file = io::Cursor::new(&content);
            Summary::decode(&mut file, content.len() as u64, &[word])
                .unwrap()
                .1
        };
        assert!(words.into_iter().step_by(7).all(has));
        let wrong = (0..2000).filter(|n| has(format!("other{n}"))).count();
        assert!(wrong < 120, "{wrong}");
        assert_eq!(hash("timeout"), 1_091_857_640);
    }
}
