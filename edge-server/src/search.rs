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

use arrow_array::RecordBatch;
use futures::{
    FutureExt, StreamExt, TryStreamExt,
    future::{BoxFuture, try_join_all},
    stream,
};
use lance_core::Result;
use serde_json::{Map, Value};

use crate::{
    index,
    logs::{Logs, Snapshot},
    record::{Cell, Chunk, Fields, OVERFLOW, Reader, TEXT_FIELDS, TIME, to_batch},
    summary::{GROUP, Summary},
    table::Segment,
    words::{self, Term},
};

/// How many segments are read at once if some are on S3, where each request takes long.
const REMOTE_READS: usize = 8;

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
            Self::Field { name, .. } => self.holds(reader.get(name, row).as_ref()),
        }
    }

    /// Whether the condition holds for this value of its field.
    fn holds(&self, cell: Option<&Cell>) -> bool {
        let Self::Field {
            operator,
            value,
            exclude,
            ..
        } = self
        else {
            return true;
        };
        match cell.map(|cell| compare(cell, *operator, value)) {
            Some(Some(holds)) => holds != *exclude,
            Some(None) => false,
            // a missing value differs from any, but is not greater or less
            None => matches!(
                (operator, exclude),
                (Operator::NotEqual, false) | (Operator::Equal, true)
            ),
        }
    }

    fn field(&self) -> Option<&str> {
        match self {
            Self::Words { .. } => None,
            Self::Field { name, .. } => Some(name),
        }
    }

    /// Whether a record of this group can match, as far as its smallest and largest number say.
    fn may_match(&self, summary: &Summary, group: usize) -> bool {
        let Self::Field {
            name,
            operator,
            value,
            exclude: false,
        } = self
        else {
            return true;
        };
        let (Some(range), Ok(value)) = (summary.range(name, group), value.parse::<f64>()) else {
            return true;
        };
        let Some((min, max)) = range else {
            return self.holds(None);
        };
        match operator {
            Operator::Equal => min <= value && value <= max,
            Operator::Less => min < value,
            Operator::LessEqual => min <= value,
            Operator::Greater => max > value,
            Operator::GreaterEqual => max >= value,
            Operator::NotEqual => true,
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
    fn is_local(&self) -> bool {
        match self {
            Self::Memory { .. } => true,
            Self::Segment(segment) => segment.is_local(),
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

/// Neighbouring rows, and the first and last time of their group.
struct Group {
    first: i64,
    last: i64,
    rows: Vec<u32>,
}

/// What is left to read of a source: the rows that may match, and the conditions that still have
/// to be checked.
#[derive(Default)]
struct Plan<'a> {
    groups: Vec<Group>,
    conditions: Vec<&'a Condition>,
}

/// Whether records of this time or before are not wanted any more.
fn is_enough(best: &[Place], wanted: usize, time: i64) -> bool {
    best.len() >= wanted && best.last().is_none_or(|place| place.0 > time)
}

type Counts = BTreeMap<(i64, Option<String>), u64>;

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

    /// The terms that the index can look up.
    fn indexed_terms(&self) -> Vec<&Term> {
        let terms = self.conditions.iter().filter_map(|c| c.indexed_terms());
        terms.flatten().collect()
    }

    /// The summary of a segment, and whether any of its records can match.
    async fn summary(&self, source: &Source) -> Result<(Option<Summary>, bool)> {
        let Source::Segment(segment) = source else {
            return Ok((None, true));
        };
        let words = self
            .indexed_terms()
            .into_iter()
            .filter_map(|term| match term {
                Term::Whole(word) => Some(word.clone()),
                _ => None,
            });
        let Some((summary, has_words)) = segment.summary(words.collect()).await else {
            return Ok((None, true));
        };
        let can_hold = |condition: &Condition| {
            let values = condition.field().and_then(|name| summary.values(name));
            values.is_none_or(|values| values.iter().any(|value| condition.holds(value.as_ref())))
        };
        let can_match = has_words && self.conditions.iter().all(can_hold);
        Ok((Some(summary), can_match))
    }

    async fn plan(&self, source: &Source) -> Result<Plan<'_>> {
        match self.summary(source).await? {
            (_, false) => Ok(Plan::default()),
            (summary, true) => self.plan_with(source, summary).await,
        }
    }

    async fn plan_with(&self, source: &Source, summary: Option<Summary>) -> Result<Plan<'_>> {
        let mut conditions: Vec<&Condition> = self.conditions.iter().collect();
        let segment = match source {
            Source::Memory { rows, .. } => {
                let times = || rows.iter().map(|(chunk, row)| chunk.rows[*row].0);
                let groups = times().min().zip(times().max()).map(|(first, last)| Group {
                    first,
                    last,
                    rows: (0..rows.len() as u32).collect(),
                });
                return Ok(Plan {
                    groups: groups.into_iter().collect(),
                    conditions,
                });
            }
            Source::Segment(segment) => segment,
        };
        let (rows, summary) = (
            segment.info.rows as u32,
            summary.unwrap_or_else(Summary::unknown),
        );
        let mut found = None;
        let terms = self.indexed_terms();
        if segment.is_indexed() && !terms.is_empty() {
            let rows = segment.search_index(&terms, &summary.first_words).await?;
            found = Some(rows);
            conditions.retain(|condition| condition.indexed_terms().is_none());
        }
        let (times, size) = match summary.times.is_empty() {
            true => (vec![(segment.info.start, segment.info.end)], rows),
            false => (summary.times.clone(), GROUP as u32),
        };
        let mut groups = vec![];
        for (index, (first, last)) in times.into_iter().enumerate() {
            let start = index as u32 * size;
            let all = start..rows.min(start + size);
            let is_in_range = first < self.end && last >= self.start;
            if !is_in_range || !conditions.iter().all(|c| c.may_match(&summary, index)) {
                continue;
            }
            let rows: Vec<u32> = match &found {
                None => all.collect(),
                Some(found) => found.range(all).collect(),
            };
            if !rows.is_empty() {
                groups.push(Group { first, last, rows });
            }
        }
        Ok(Plan { groups, conditions })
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
        needed.push(OVERFLOW);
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

    /// Adds the newest matches of a source to the best so far.
    async fn add_newest(
        &self,
        best: &mut Vec<Place>,
        wanted: usize,
        (index, source): (usize, &Source),
        mut plan: Plan<'_>,
    ) -> Result<()> {
        plan.groups.sort_by_key(|group| group.last);
        let mut length = wanted.max(GROUP);
        while let Some(group) = plan.groups.pop() {
            if is_enough(best, wanted, group.last) {
                break;
            }
            let mut rows = group.rows;
            while rows.len() < length
                && let Some(group) = plan.groups.pop_if(|g| !is_enough(best, wanted, g.last))
            {
                rows.extend(group.rows);
            }
            rows.sort_unstable();
            Self::check(
                source,
                &plan.conditions,
                &[TIME],
                &rows,
                |reader, row, n| {
                    if let Some(Cell::Int(time)) = reader.get(TIME, row)
                        && (self.start..self.end).contains(&time)
                    {
                        best.push((time, index, n));
                    }
                },
            )
            .await?;
            best.sort_unstable_by(|a, b| b.cmp(a));
            best.truncate(wanted);
            length = (length * 2).min(1 << 16);
        }
        Ok(())
    }

    /// The newest records first.
    pub async fn records(&self, from: usize, size: usize) -> Result<Vec<Map<String, Value>>> {
        let wanted = from + size;
        let newest_time = |source: &Source| match source {
            Source::Memory { .. } => i64::MAX,
            Source::Segment(segment) => segment.info.end,
        };
        let mut newest: Vec<(usize, &Source)> = self.sources.iter().enumerate().collect();
        newest.sort_by_key(|(_, source)| std::cmp::Reverse(newest_time(source)));
        let is_local = newest.iter().all(|(_, source)| source.is_local());
        let mut best: Vec<Place> = vec![];
        // one first, since the newest records are often enough
        let (mut rest, mut at_once) = (&newest[..], 1);
        while let Some((_, next)) = rest.first()
            && !is_enough(&best, wanted, newest_time(next))
        {
            let (now, later) = rest.split_at(at_once.min(rest.len()));
            rest = later;
            if !is_local {
                at_once = (at_once * 2).min(REMOTE_READS);
            }
            let plans = now.iter().map(|(_, source)| self.plan(source).boxed());
            let plans = try_join_all(plans.collect::<Vec<_>>()).await?;
            for ((index, source), plan) in now.iter().zip(plans) {
                self.add_newest(&mut best, wanted, (*index, source), plan)
                    .await?;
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
    pub async fn count(&self, step: Option<i64>, by: Option<&str>) -> Result<Counts> {
        // texts need much memory
        let is_heavy = |c: &Condition| c.field().is_none() && c.indexed_terms().is_none();
        let at_once = match self.sources.iter().all(Source::is_local) {
            true => 1,
            false if self.conditions.iter().any(is_heavy) => 2,
            false => REMOTE_READS,
        };
        // boxed one by one, since the compiler cannot follow the lifetimes otherwise
        let reads: Vec<BoxFuture<Result<Counts>>> = self
            .sources
            .iter()
            .map(|source| self.count_source(source, step, by).boxed())
            .collect();
        let mut counts = stream::iter(reads).buffer_unordered(at_once);
        let mut all = Counts::new();
        while let Some(counts) = counts.try_next().await? {
            for (key, count) in counts {
                *all.entry(key).or_insert(0) += count;
            }
        }
        Ok(all)
    }

    async fn count_source(
        &self,
        source: &Source,
        step: Option<i64>,
        by: Option<&str>,
    ) -> Result<Counts> {
        let (summary, can_match) = self.summary(source).await?;
        if !can_match {
            return Ok(Counts::new());
        }
        let known = summary.as_ref();
        let by = by.filter(|by| known.is_none_or(|known| !known.is_missing(by)));
        if let Some(counts) = known.and_then(|known| self.known_counts(source, known, step, by)) {
            return Ok(counts);
        }
        let bucket = |time: i64| step.map_or(0, |step| time.div_euclid(step) * step);
        let mut counts = Counts::new();
        let plan = self.plan_with(source, summary).await?;
        // the times need not be read of groups that are in one bucket
        let is_whole = |group: &Group| {
            let is_in_range = group.first >= self.start && group.last < self.end;
            is_in_range && bucket(group.first) == bucket(group.last)
        };
        let (whole, split): (Vec<Group>, _) = plan.groups.into_iter().partition(is_whole);
        let value = |reader: &Reader, row| {
            let value = by.and_then(|by| reader.get(by, row));
            value.map(|value| value.text().into_owned())
        };
        let by: Vec<&str> = by.into_iter().collect();
        if by.is_empty() && plan.conditions.is_empty() {
            for group in whole {
                *counts.entry((bucket(group.first), None)).or_insert(0) += group.rows.len() as u64;
            }
        } else {
            let rows: Vec<u32> = whole.iter().flat_map(|g| g.rows.iter().copied()).collect();
            Self::check(source, &plan.conditions, &by, &rows, |reader, row, n| {
                let group = whole.partition_point(|group| group.rows[0] <= n) - 1;
                let key = (bucket(whole[group].first), value(reader, row));
                *counts.entry(key).or_insert(0) += 1;
            })
            .await?;
        }
        let rows: Vec<u32> = split.iter().flat_map(|g| g.rows.iter().copied()).collect();
        let columns: Vec<&str> = by.iter().copied().chain([TIME]).collect();
        Self::check(
            source,
            &plan.conditions,
            &columns,
            &rows,
            |reader, row, _| {
                if let Some(Cell::Int(time)) = reader.get(TIME, row)
                    && (self.start..self.end).contains(&time)
                {
                    *counts
                        .entry((bucket(time), value(reader, row)))
                        .or_insert(0) += 1;
                }
            },
        )
        .await?;
        Ok(counts)
    }

    /// The counts if the summary of the segment has them all.
    fn known_counts(
        &self,
        source: &Source,
        summary: &Summary,
        step: Option<i64>,
        by: Option<&str>,
    ) -> Option<Counts> {
        let Source::Segment(segment) = source else {
            return None;
        };
        let is_whole = segment.info.start >= self.start && segment.info.end < self.end;
        if !is_whole || !step.is_none_or(|step| summary.fits(step)) {
            return None;
        }
        // counts of two fields together are not known
        let name = by.or_else(|| self.conditions.first()?.field());
        if self
            .conditions
            .iter()
            .any(|c| c.field().is_none() || c.field() != name)
        {
            return None;
        }
        let values = match name {
            Some(name) => summary.values(name)?,
            None => vec![None],
        };
        let is_wanted = |value: &Option<Cell>| {
            let value = value.as_ref();
            self.conditions.iter().all(|c| c.holds(value))
        };
        let wanted: Vec<bool> = values.iter().map(is_wanted).collect();
        let mut counts = Counts::new();
        for (time, value, count) in summary.counts(name) {
            if wanted[value] {
                let time = step.map_or(0, |step| time.div_euclid(step) * step);
                let text = values[value].as_ref().filter(|_| by.is_some());
                let text = text.map(|value| value.text().into_owned());
                *counts.entry((time, text)).or_insert(0) += count;
            }
        }
        Some(counts)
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
