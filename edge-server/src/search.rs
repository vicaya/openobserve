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

//! Finds log records.

use std::{
    borrow::Cow,
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use arrow_array::{Int64Array, RecordBatch, cast::AsArray};
use futures::TryStreamExt;
use lance_core::Result;
use serde_json::{Map, Value};

use crate::{
    index,
    logs::{Logs, Snapshot},
    record::{Cell, Chunk, Fields, OVERFLOW, Reader, TEXT_FIELDS, TIME, to_batch},
    table::Segment,
    words::{self, Term},
};

#[derive(Clone, Copy, Debug, PartialEq)]
enum Operator {
    Equal,
    NotEqual,
    Less,
    LessEqual,
    Greater,
    GreaterEqual,
}

impl Operator {
    fn holds(self, ordering: Ordering) -> bool {
        match self {
            Self::Equal => ordering.is_eq(),
            Self::NotEqual => ordering.is_ne(),
            Self::Less => ordering.is_lt(),
            Self::LessEqual => ordering.is_le(),
            Self::Greater => ordering.is_gt(),
            Self::GreaterEqual => ordering.is_ge(),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
enum Condition {
    Field {
        name: String,
        operator: Operator,
        value: String,
        exclude: bool,
    },
    Words {
        terms: Vec<Term>,
        exclude: bool,
    },
}

/// Splits at spaces outside of double quotes. The quotes stay, `\"` and `\\` are resolved by
/// [`unquote`].
fn split_terms(text: &str) -> Vec<String> {
    let mut terms = vec![];
    let mut term = String::new();
    let (mut quoted, mut escaped) = (false, false);
    for c in text.chars() {
        if c.is_whitespace() && !quoted {
            terms.push(std::mem::take(&mut term));
            continue;
        }
        if c == '"' && !escaped {
            quoted = !quoted;
        }
        escaped = quoted && c == '\\' && !escaped;
        term.push(c);
    }
    terms.push(term);
    terms.retain(|term| !term.is_empty());
    terms
}

fn unquote(text: &str) -> String {
    let Some(inner) = text.strip_prefix('"') else {
        return text.to_string();
    };
    let mut result = String::new();
    let mut chars = inner.chars();
    while let Some(c) = chars.next() {
        match c {
            '\\' => result.extend(chars.next()),
            '"' => {}
            c => result.push(c),
        }
    }
    result
}

/// Whether the comparison holds, or None if a text is compared with a number.
fn compare(cell: &Cell, operator: Operator, value: &str) -> Option<bool> {
    let is_order = !matches!(operator, Operator::Equal | Operator::NotEqual);
    let number = match cell {
        Cell::Int(number) => match value.parse::<i64>() {
            Ok(value) => return Some(operator.holds(number.cmp(&value))),
            Err(_) => Some(*number as f64),
        },
        Cell::Float(number) => Some(*number),
        Cell::Text(text) if is_order => text.parse().ok(),
        _ => None,
    };
    let ordering = match (number, value.parse::<f64>()) {
        (Some(number), Ok(value)) => number.partial_cmp(&value)?,
        (None, Ok(_)) if is_order => return None,
        _ => cell.text().as_ref().cmp(value),
    };
    Some(operator.holds(ordering))
}

impl Condition {
    /// Reads a search like `timeout -debug level=error code>=500 path="/a b"`. Words are looked
    /// up in the text fields. A name that is no field makes the term a word.
    fn parse(search: &str, is_field: impl Fn(&str) -> bool) -> Vec<Self> {
        let conditions = split_terms(search).into_iter().filter_map(|term| {
            let (exclude, term) = match term.strip_prefix('-') {
                Some(rest) if !rest.is_empty() => (true, rest),
                _ => (false, term.as_str()),
            };
            if let Some(condition) = Self::parse_field(term, exclude, &is_field) {
                return Some(condition);
            }
            let terms = words::terms(&unquote(term));
            (!terms.is_empty()).then_some(Self::Words { terms, exclude })
        });
        conditions.collect()
    }

    fn parse_field(term: &str, exclude: bool, is_field: impl Fn(&str) -> bool) -> Option<Self> {
        let end = term.find(['=', '!', '<', '>'])?;
        let (name, rest) = term.split_at(end);
        if name != TIME && !is_field(name) {
            return None;
        }
        let operators = [
            ("!=", Operator::NotEqual),
            (">=", Operator::GreaterEqual),
            ("<=", Operator::LessEqual),
            ("=", Operator::Equal),
            (">", Operator::Greater),
            ("<", Operator::Less),
        ];
        let (operator, value) = operators
            .into_iter()
            .find_map(|(text, operator)| Some((operator, rest.strip_prefix(text)?)))?;
        Some(Self::Field {
            name: name.to_string(),
            operator,
            value: unquote(value),
            exclude,
        })
    }

    fn matches(&self, reader: &Reader, row: usize) -> bool {
        match self {
            Self::Words { terms, exclude } => {
                let texts: Vec<Cow<str>> = reader.texts(row).collect();
                words::match_all(terms, texts.iter().map(Cow::as_ref)) != *exclude
            }
            Self::Field {
                name,
                operator,
                value,
                exclude,
            } => match reader
                .get(name, row)
                .map(|cell| compare(&cell, *operator, value))
            {
                Some(Some(holds)) => holds != *exclude,
                Some(None) => false,
                // a missing value differs from any, but is not greater or less
                None => matches!(
                    (operator, exclude),
                    (Operator::NotEqual, false) | (Operator::Equal, true)
                ),
            },
        }
    }

    fn columns(&self) -> Vec<&str> {
        match self {
            Self::Words { .. } => TEXT_FIELDS.to_vec(),
            Self::Field { name, .. } => vec![name],
        }
    }

    /// The terms that the index can look up instead of [`Self::matches`].
    fn indexed_terms(&self) -> Option<&[Term]> {
        match self {
            Self::Words {
                terms,
                exclude: false,
            } if terms.iter().all(index::is_searchable) => Some(terms),
            _ => None,
        }
    }
}

/// Records of one place, which are numbered from 0.
enum Source {
    Memory {
        rows: Vec<(Arc<Chunk>, usize)>,
        fields: Arc<Fields>,
    },
    Segment(Arc<Segment>),
}

impl Source {
    async fn times(&self) -> Result<Vec<i64>> {
        match self {
            Self::Memory { rows, .. } => {
                Ok(rows.iter().map(|(chunk, row)| chunk.rows[*row].0).collect())
            }
            Self::Segment(_) => {
                let batches = self.read(Some(&[TIME]), None).await?;
                let times = batches.iter().filter_map(|batch| {
                    let times: &Int64Array = batch.column_by_name(TIME)?.as_primitive_opt()?;
                    Some(times.values().iter().copied())
                });
                Ok(times.flatten().collect())
            }
        }
    }

    /// Reads rows, whose numbers must be ascending.
    async fn read(
        &self,
        columns: Option<&[&str]>,
        rows: Option<&[u32]>,
    ) -> Result<Vec<RecordBatch>> {
        match self {
            Self::Memory { rows: all, fields } => {
                let only: Option<Vec<String>> =
                    columns.map(|columns| columns.iter().map(|c| c.to_string()).collect());
                let numbers = 0..all.len() as u32;
                let numbers = rows.map_or_else(|| numbers.collect(), <[u32]>::to_vec);
                let rows = numbers.iter().map(|number| {
                    let (chunk, row) = &all[*number as usize];
                    let (time, json) = &chunk.rows[*row];
                    (*time, &**json)
                });
                Ok(vec![to_batch(rows, fields, only.as_deref())])
            }
            Self::Segment(segment) => {
                let batches = segment.read(columns, rows).await?;
                batches.try_collect().await
            }
        }
    }
}

/// A search with a fixed time range, whose end is not included.
pub struct Search {
    conditions: Vec<Condition>,
    start: i64,
    end: i64,
    sources: Vec<Source>,
}

/// Where a record is: time, source, row. Later records are greater.
type Place = (i64, usize, u32);

impl Search {
    pub fn new(logs: &Logs, text: &str, start: i64, end: i64) -> Self {
        let Snapshot {
            chunks,
            fields,
            segments,
        } = logs.snapshot();
        let is_in_range =
            |segment: &&Arc<Segment>| segment.info.start < end && segment.info.end >= start;
        let segments = segments.iter().filter(is_in_range).cloned();
        let mut sources: Vec<Source> = segments.map(Source::Segment).collect();
        let rows = chunks.iter().flat_map(|chunk| {
            let rows = chunk.rows.iter().enumerate();
            let rows = rows.filter(|(_, (time, _))| (start..end).contains(time));
            rows.map(|(row, _)| (chunk.clone(), row))
        });
        sources.push(Source::Memory {
            rows: rows.collect(),
            fields,
        });
        Self {
            conditions: Condition::parse(text, |name| logs.has_field(name)),
            start,
            end,
            sources,
        }
    }

    /// The rows in the time range that may match, and the conditions that still have to be
    /// checked.
    async fn candidates(&self, source: &Source) -> Result<(Vec<(i64, u32)>, Vec<&Condition>)> {
        let mut conditions: Vec<&Condition> = self.conditions.iter().collect();
        let mut found = None;
        if let Source::Segment(segment) = source
            && segment.is_indexed()
        {
            let terms = conditions.iter().filter_map(|c| c.indexed_terms());
            let terms: Vec<&Term> = terms.flatten().collect();
            if !terms.is_empty() {
                found = Some(segment.search_index(&terms).await?);
                conditions.retain(|condition| condition.indexed_terms().is_none());
            }
        }
        if found.as_ref().is_some_and(|found| found.is_empty()) {
            return Ok((vec![], conditions));
        }
        let times = source.times().await?;
        let rows = times.into_iter().zip(0..);
        let rows = rows.filter(|(time, row)| {
            (self.start..self.end).contains(time)
                && found.as_ref().is_none_or(|found| found.contains(*row))
        });
        Ok((rows.collect(), conditions))
    }

    /// Calls `f` for each of the rows that matches, with a reader of the columns.
    async fn check(
        source: &Source,
        conditions: &[&Condition],
        columns: &[&str],
        rows: &[u32],
        mut f: impl FnMut(&Reader, usize, u32),
    ) -> Result<()> {
        let needed = conditions.iter().flat_map(|c| c.columns());
        let needed: BTreeSet<&str> = needed.chain(columns.iter().copied()).collect();
        let mut needed: Vec<&str> = needed.into_iter().collect();
        needed.extend([TIME, OVERFLOW]);
        // in parts, so that not all of the columns are in memory at once
        for rows in rows.chunks(1 << 16) {
            let mut numbers = rows.iter();
            for batch in source.read(Some(&needed), Some(rows)).await? {
                let reader = Reader::new(&batch);
                for (index, row) in (0..batch.num_rows()).zip(&mut numbers) {
                    if conditions.iter().all(|c| c.matches(&reader, index)) {
                        f(&reader, index, *row);
                    }
                }
            }
        }
        Ok(())
    }

    /// The newest records first.
    pub async fn records(&self, from: usize, size: usize) -> Result<Vec<Map<String, Value>>> {
        let wanted = from + size;
        let mut newest: Vec<usize> = (0..self.sources.len()).collect();
        newest.sort_by_key(|index| {
            std::cmp::Reverse(match &self.sources[*index] {
                Source::Memory { .. } => i64::MAX,
                Source::Segment(segment) => segment.info.end,
            })
        });
        let mut best: Vec<Place> = vec![];
        for index in newest {
            let source = &self.sources[index];
            let worst = (best.len() >= wanted).then(|| best.last().map_or(0, |place| place.0));
            if let (Source::Segment(segment), Some(worst)) = (source, worst)
                && segment.info.end < worst
            {
                break;
            }
            let (mut rows, conditions) = self.candidates(source).await?;
            rows.sort_unstable_by(|a, b| b.cmp(a));
            let (mut offset, mut length) = (0, wanted.max(1024));
            while offset < rows.len() {
                let part = &rows[offset..rows.len().min(offset + length)];
                if best.len() >= wanted && best.last().is_some_and(|place| place.0 > part[0].0) {
                    break;
                }
                let place = |row: &(i64, u32)| (row.0, index, row.1);
                if conditions.is_empty() {
                    best.extend(part.iter().map(place));
                } else {
                    let times: BTreeMap<u32, i64> =
                        part.iter().map(|(t, row)| (*row, *t)).collect();
                    let numbers: Vec<u32> = times.keys().copied().collect();
                    Self::check(source, &conditions, &[], &numbers, |_, _, row| {
                        best.push((times[&row], index, row));
                    })
                    .await?;
                }
                best.sort_unstable_by(|a, b| b.cmp(a));
                best.truncate(wanted);
                offset += part.len();
                length = (length * 2).min(1 << 16);
            }
        }
        self.read_records(best.get(from..).unwrap_or_default())
            .await
    }

    async fn read_records(&self, places: &[Place]) -> Result<Vec<Map<String, Value>>> {
        let mut by_source: BTreeMap<usize, Vec<(u32, usize)>> = BTreeMap::new();
        for (position, (_, source, row)) in places.iter().enumerate() {
            by_source.entry(*source).or_default().push((*row, position));
        }
        let mut records = vec![Map::new(); places.len()];
        for (source, mut rows) in by_source {
            rows.sort_unstable();
            let numbers: Vec<u32> = rows.iter().map(|(row, _)| *row).collect();
            let mut positions = rows.iter().map(|(_, position)| *position);
            for batch in self.sources[source].read(None, Some(&numbers)).await? {
                let reader = Reader::new(&batch);
                for (row, position) in (0..batch.num_rows()).zip(&mut positions) {
                    records[position] = reader.record(row);
                }
            }
        }
        Ok(records)
    }

    /// The number of records by the start of their time bucket, and by the values of a field.
    pub async fn count(
        &self,
        step: Option<i64>,
        by: Option<&str>,
    ) -> Result<BTreeMap<(i64, Option<String>), u64>> {
        let bucket = |time: i64| step.map_or(0, |step| time.div_euclid(step) * step);
        let mut counts = BTreeMap::new();
        for source in &self.sources {
            let (rows, conditions) = self.candidates(source).await?;
            if conditions.is_empty() && by.is_none() {
                for (time, _) in rows {
                    *counts.entry((bucket(time), None)).or_insert(0) += 1;
                }
                continue;
            }
            let numbers: Vec<u32> = rows.iter().map(|(_, row)| *row).collect();
            let columns: Vec<&str> = by.into_iter().collect();
            Self::check(source, &conditions, &columns, &numbers, |reader, row, _| {
                let Some(Cell::Int(time)) = reader.get(TIME, row) else {
                    return;
                };
                let value = by.and_then(|by| reader.get(by, row));
                let value = value.map(|value| value.text().into_owned());
                *counts.entry((bucket(time), value)).or_insert(0) += 1;
            })
            .await?;
        }
        Ok(counts)
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::record;

    fn found(search: &str) -> Vec<i64> {
        let records = json!([
            {"_timestamp": 1e15 as i64 + 1, "message": "Request timeout", "level": "error", "code": 500},
            {"_timestamp": 1e15 as i64 + 2, "message": "all good", "level": "info", "code": 200, "path": "/a b"},
            {"_timestamp": 1e15 as i64 + 3, "message": "request done", "code": "none"},
        ]);
        let (chunk, _) = record::parse(records.to_string().as_bytes(), 0).unwrap();
        let rows = chunk.rows.iter().map(|(time, json)| (*time, &**json));
        let batch = to_batch(rows, &chunk.fields, None);
        let reader = Reader::new(&batch);
        let is_field = |name: &str| chunk.fields.iter().any(|(field, _)| field == name);
        let conditions = Condition::parse(search, is_field);
        let rows = 0..batch.num_rows();
        rows.filter(|row| conditions.iter().all(|c| c.matches(&reader, *row)))
            .map(|row| row as i64 + 1)
            .collect()
    }

    #[test]
    fn conditions_select_records() {
        for (search, expected) in [
            ("", vec![1, 2, 3]),
            ("request", vec![1, 3]),
            ("request -timeout", vec![3]),
            ("reque*", vec![1, 3]),
            ("\"timeout request\"", vec![1]),
            ("level=error", vec![1]),
            ("level!=error", vec![2, 3]),
            ("-level=error", vec![2, 3]),
            ("-level!=error", vec![1]),
            ("code>=500", vec![1]),
            ("code<500.5 level>a", vec![1, 2]),
            ("code=none", vec![3]),
            ("-code>300", vec![2]),
            ("path=\"/a b\"", vec![2]),
            ("nofield=timeout", vec![]),
            ("-", vec![1, 2, 3]),
        ] {
            assert_eq!(found(search), expected, "{search}");
        }
    }
}
