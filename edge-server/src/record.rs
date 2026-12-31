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

//! Turns the JSON of a client into flat records, and those into columns.

use std::{borrow::Cow, collections::BTreeMap, sync::Arc};

use arrow_array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
    builder::{BooleanBuilder, Float64Builder, Int64Builder, StringBuilder},
};
use arrow_schema::{DataType, Field, Schema};
use chrono::DateTime;
use serde_json::{Map, Value};

pub const TIME: &str = "_timestamp";
/// A JSON object with the fields that have no column, or whose value does not fit into it.
pub const OVERFLOW: &str = "_overflow";
/// The fields that a word search looks at.
pub const TEXT_FIELDS: [&str; 9] = [
    "log", "message", "msg", "content", "data", "body", "json", "error", "event",
];

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Kind {
    Int,
    Float,
    Bool,
    Text,
}

impl Kind {
    fn of(value: &Value) -> Self {
        match value {
            Value::Bool(_) => Self::Bool,
            Value::Number(number) if number.is_i64() => Self::Int,
            Value::Number(number) if number.is_f64() => Self::Float,
            _ => Self::Text,
        }
    }

    pub fn data_type(self) -> DataType {
        match self {
            Self::Int => DataType::Int64,
            Self::Float => DataType::Float64,
            Self::Bool => DataType::Boolean,
            Self::Text => DataType::Utf8,
        }
    }

    pub fn from_data_type(data_type: &DataType) -> Option<Self> {
        [Self::Int, Self::Float, Self::Bool, Self::Text]
            .into_iter()
            .find(|kind| kind.data_type() == *data_type)
    }
}

/// Fields with the type of their first value, in the order in which they appeared.
pub type Fields = Vec<(String, Kind)>;

/// The records of one request.
#[derive(Debug, Default, PartialEq)]
pub struct Chunk {
    /// The time in microseconds, and the other fields as JSON.
    pub rows: Vec<(i64, Box<str>)>,
    pub fields: Fields,
    pub bytes: usize,
}

impl Chunk {
    fn push(&mut self, time: i64, record: &Map<String, Value>) {
        for (name, value) in record {
            if !self.fields.iter().any(|(known, _)| known == name) {
                self.fields.push((name.clone(), Kind::of(value)));
            }
        }
        let json = serde_json::to_string(record).unwrap_or_default();
        self.bytes += json.len() + size_of::<(i64, Box<str>)>();
        self.rows.push((time, json.into()));
    }

    /// One line per record, as the log keeps them.
    pub fn encode(&self) -> Vec<u8> {
        let lines = self
            .rows
            .iter()
            .map(|(time, json)| format!("{time} {json}"));
        lines.collect::<Vec<_>>().join("\n").into_bytes()
    }

    pub fn decode(bytes: &[u8]) -> Option<Self> {
        let mut chunk = Self::default();
        for line in std::str::from_utf8(bytes).ok()?.lines() {
            let (time, json) = line.split_once(' ')?;
            chunk.push(time.parse().ok()?, &serde_json::from_str(json).ok()?);
        }
        Some(chunk)
    }
}

/// Reads an array of records, one record, or one record per line. Returns how many of them were
/// no JSON objects.
pub fn parse(body: &[u8], now: i64) -> Result<(Chunk, usize), String> {
    let mut chunk = Chunk::default();
    let mut failed = 0;
    for value in serde_json::Deserializer::from_slice(body).into_iter::<Value>() {
        let value = value.map_err(|e| format!("The body is not valid JSON: {e}"))?;
        let values = match value {
            Value::Array(values) => values,
            value => vec![value],
        };
        for value in values {
            let Value::Object(record) = value else {
                failed += 1;
                continue;
            };
            let time = [TIME, "@timestamp", "timestamp"]
                .iter()
                .find_map(|name| time(record.get(*name)?));
            let mut flat = Map::new();
            flatten("", record, &mut flat);
            flat.remove(TIME);
            chunk.push(time.unwrap_or(now), &flat);
        }
    }
    Ok((chunk, failed))
}

/// Microseconds since 1970, of a number in any usual unit or of an RFC 3339 text.
fn time(value: &Value) -> Option<i64> {
    let number = match value {
        Value::Number(number) => number.as_f64()?,
        Value::String(text) => match DateTime::parse_from_rfc3339(text) {
            Ok(time) => return Some(time.timestamp_micros()),
            Err(_) => text.parse().ok()?,
        },
        _ => return None,
    };
    let exact = value.as_i64();
    Some(match number {
        n if n <= 0.0 || !n.is_finite() => return None,
        n if n < 1e11 => (n * 1e6) as i64,
        n if n < 1e14 => (n * 1e3) as i64,
        n if n < 1e17 => exact.unwrap_or(n as i64),
        n => exact.unwrap_or(n as i64) / 1000,
    })
}

fn flatten(prefix: &str, record: Map<String, Value>, flat: &mut Map<String, Value>) {
    for (name, value) in record {
        let mut name: String = name
            .chars()
            .map(|c| if c.is_alphanumeric() { c } else { '_' })
            .flat_map(char::to_lowercase)
            .collect();
        if !prefix.is_empty() {
            name = format!("{prefix}_{name}");
        }
        if name == OVERFLOW || name.is_empty() {
            name.push('_');
        }
        match value {
            Value::Null => {}
            Value::Object(nested) => flatten(&name, nested, flat),
            Value::Array(_) => {
                flat.insert(name, Value::String(value.to_string()));
            }
            value => {
                flat.insert(name, value);
            }
        }
    }
}

enum Builder {
    Int(Int64Builder),
    Float(Float64Builder),
    Bool(BooleanBuilder),
    Text(StringBuilder),
}

impl Builder {
    fn new(kind: Kind) -> Self {
        match kind {
            Kind::Int => Self::Int(Int64Builder::new()),
            Kind::Float => Self::Float(Float64Builder::new()),
            Kind::Bool => Self::Bool(BooleanBuilder::new()),
            Kind::Text => Self::Text(StringBuilder::new()),
        }
    }

    /// False if the value has another type. The row is then null.
    fn append(&mut self, value: Option<&Value>) -> bool {
        let fits = match (self, value) {
            (Self::Int(column), value) => {
                let number = value.and_then(Value::as_i64);
                column.append_option(number);
                number.is_some()
            }
            (Self::Float(column), value) => {
                // a large integer would lose digits
                let is_exact =
                    |n: &f64| value.and_then(Value::as_i64).is_none_or(|i| *n as i64 == i);
                let number = value.and_then(Value::as_f64).filter(is_exact);
                column.append_option(number);
                number.is_some()
            }
            (Self::Bool(column), value) => {
                let flag = value.and_then(Value::as_bool);
                column.append_option(flag);
                flag.is_some()
            }
            (Self::Text(column), value) => {
                let text = value.and_then(Value::as_str);
                column.append_option(text);
                text.is_some()
            }
        };
        fits || value.is_none()
    }

    fn finish(self) -> ArrayRef {
        match self {
            Self::Int(mut column) => Arc::new(column.finish()),
            Self::Float(mut column) => Arc::new(column.finish()),
            Self::Bool(mut column) => Arc::new(column.finish()),
            Self::Text(mut column) => Arc::new(column.finish()),
        }
    }
}

/// The records as columns, without those that would be empty. `only` limits the columns.
pub fn to_batch<'a>(
    rows: impl IntoIterator<Item = (i64, &'a str)>,
    fields: &Fields,
    only: Option<&[String]>,
) -> RecordBatch {
    let is_wanted = |name: &str| only.is_none_or(|only| only.iter().any(|o| o == name));
    let index: BTreeMap<&str, usize> = fields
        .iter()
        .enumerate()
        .map(|(index, (name, _))| (name.as_str(), index))
        .collect();
    let mut columns: Vec<Option<Builder>> = fields
        .iter()
        .map(|(name, kind)| is_wanted(name).then(|| Builder::new(*kind)))
        .collect();
    let mut times = Int64Builder::new();
    let mut overflow = StringBuilder::new();
    for (time, json) in rows {
        let mut record: Map<String, Value> = serde_json::from_str(json).unwrap_or_default();
        times.append_value(time);
        for ((name, _), column) in fields.iter().zip(&mut columns) {
            if let Some(column) = column
                && column.append(record.get(name))
            {
                record.remove(name);
            }
        }
        // what is left has no column, or a value that does not fit into it
        record.retain(|name, _| match index.get(name.as_str()) {
            Some(index) => columns[*index].is_some(),
            None => is_wanted(name),
        });
        let rest = (!record.is_empty()).then(|| Value::Object(record).to_string());
        overflow.append_option(rest);
    }
    let named = fields.iter().zip(columns);
    let mut arrays = vec![(TIME, Arc::new(times.finish()) as ArrayRef)];
    arrays.extend(named.filter_map(|((name, _), column)| Some((name.as_str(), column?.finish()))));
    arrays.push((OVERFLOW, Arc::new(overflow.finish())));
    arrays.retain(|(name, array)| *name == TIME || array.null_count() < array.len());
    let schema = arrays
        .iter()
        .map(|(name, array)| Field::new(*name, array.data_type().clone(), *name != TIME));
    let schema = Arc::new(Schema::new(schema.collect::<Vec<_>>()));
    let arrays = arrays.into_iter().map(|(_, array)| array).collect();
    RecordBatch::try_new(schema, arrays).expect("the columns have equal lengths")
}

#[derive(Clone, Debug, PartialEq)]
pub enum Cell<'a> {
    Int(i64),
    Float(f64),
    Bool(bool),
    Text(Cow<'a, str>),
}

impl<'a> Cell<'a> {
    pub fn from_json(value: &'a Value) -> Option<Self> {
        Some(match value {
            Value::Number(number) => Self::Int(number.as_i64()?),
            Value::Bool(flag) => Self::Bool(*flag),
            Value::String(text) => Self::Text(text.into()),
            _ => return None,
        })
    }

    pub fn text(&self) -> Cow<'_, str> {
        match self {
            Self::Int(number) => number.to_string().into(),
            Self::Float(number) => number.to_string().into(),
            Self::Bool(flag) => flag.to_string().into(),
            Self::Text(text) => text.as_ref().into(),
        }
    }

    pub fn json(self) -> Value {
        match self {
            Self::Int(number) => number.into(),
            Self::Float(number) => number.into(),
            Self::Bool(flag) => flag.into(),
            Self::Text(text) => text.into(),
        }
    }
}

enum Column<'a> {
    Int(&'a Int64Array),
    Float(&'a Float64Array),
    Bool(&'a BooleanArray),
    Text(&'a StringArray),
}

impl<'a> Column<'a> {
    fn new(array: &'a ArrayRef) -> Option<Self> {
        let array = array.as_any();
        None.or_else(|| array.downcast_ref().map(Self::Int))
            .or_else(|| array.downcast_ref().map(Self::Float))
            .or_else(|| array.downcast_ref().map(Self::Bool))
            .or_else(|| array.downcast_ref().map(Self::Text))
    }

    fn get(&self, row: usize) -> Option<Cell<'a>> {
        match self {
            Self::Int(array) => array.is_valid(row).then(|| Cell::Int(array.value(row))),
            Self::Float(array) => array.is_valid(row).then(|| Cell::Float(array.value(row))),
            Self::Bool(array) => array.is_valid(row).then(|| Cell::Bool(array.value(row))),
            Self::Text(array) => array
                .is_valid(row)
                .then(|| Cell::Text(array.value(row).into())),
        }
    }
}

/// Reads records from a batch that [`to_batch`] made, also after it was in a file.
pub struct Reader<'a> {
    columns: BTreeMap<&'a str, Column<'a>>,
    overflow: Option<&'a StringArray>,
}

impl<'a> Reader<'a> {
    pub fn new(batch: &'a RecordBatch) -> Self {
        let schema = batch.schema_ref();
        let named = schema.fields().iter().zip(batch.columns());
        let columns = named.filter(|(field, _)| field.name() != OVERFLOW);
        let columns =
            columns.filter_map(|(field, array)| Some((field.name().as_str(), Column::new(array)?)));
        Self {
            columns: columns.collect(),
            overflow: batch
                .column_by_name(OVERFLOW)
                .and_then(|array| array.as_any().downcast_ref()),
        }
    }

    fn overflow(&self, row: usize) -> Option<Map<String, Value>> {
        let overflow = self.overflow.filter(|array| array.is_valid(row))?;
        serde_json::from_str(overflow.value(row)).ok()
    }

    pub fn get(&self, field: &str, row: usize) -> Option<Cell<'a>> {
        let column = self.columns.get(field).and_then(|column| column.get(row));
        column.or_else(|| {
            Some(match self.overflow(row)?.remove(field)? {
                Value::Number(number) => match number.as_i64() {
                    Some(number) => Cell::Int(number),
                    None => Cell::Float(number.as_f64()?),
                },
                Value::Bool(flag) => Cell::Bool(flag),
                Value::String(text) => Cell::Text(text.into()),
                _ => return None,
            })
        })
    }

    /// The texts of a record that a word search looks at.
    pub fn texts(&self, row: usize) -> impl Iterator<Item = Cow<'a, str>> {
        TEXT_FIELDS
            .into_iter()
            .filter_map(move |field| match self.get(field, row) {
                Some(Cell::Text(text)) => Some(text),
                _ => None,
            })
    }

    pub fn record(&self, row: usize) -> Map<String, Value> {
        let columns = self.columns.iter();
        let mut record: Map<String, Value> = columns
            .filter_map(|(name, column)| Some((name.to_string(), column.get(row)?.json())))
            .collect();
        record.extend(self.overflow(row).unwrap_or_default());
        record
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn records(batch: &RecordBatch) -> Vec<Value> {
        let reader = Reader::new(batch);
        let rows = 0..batch.num_rows();
        rows.map(|row| Value::Object(reader.record(row))).collect()
    }

    fn batch(chunk: &Chunk, only: Option<&[String]>) -> RecordBatch {
        let rows = chunk.rows.iter().map(|(time, json)| (*time, &**json));
        to_batch(rows, &chunk.fields, only)
    }

    #[test]
    fn records_keep_their_values() {
        let body =
            br#"[{"_timestamp":1700000000000000,"A-b":{"C":1,"d":[1,"x"]},"n":null,"code":5},
            {"_timestamp":1700000000000001,"code":"x","_overflow":true,"big":18446744073709551615},
            {"_timestamp":1700000000000002,"code":7.5}, 3]"#;
        let (chunk, failed) = parse(body, 0).unwrap();
        assert_eq!(failed, 1);
        let batch = batch(&chunk, None);
        assert_eq!(batch.column_by_name("code").unwrap().null_count(), 2);
        assert_eq!(
            records(&batch),
            [
                json!({"_timestamp":1700000000000000i64,"a_b_c":1,"a_b_d":"[1,\"x\"]","code":5}),
                json!({"_timestamp":1700000000000001i64,"code":"x","_overflow_":true,"big":18446744073709551615u64}),
                json!({"_timestamp":1700000000000002i64,"code":7.5}),
            ]
        );
        assert_eq!(Chunk::decode(&chunk.encode()).unwrap(), chunk);
        assert!(parse(b"{\"a\":", 0).is_err());
    }

    #[test]
    fn a_projection_finds_values_that_do_not_fit() {
        let (chunk, _) = parse(b"{\"a\":1,\"b\":2}\n{\"a\":\"x\",\"b\":\"y\"}", 9).unwrap();
        let batch = batch(&chunk, Some(&["a".to_string()]));
        assert_eq!(
            records(&batch),
            [
                json!({"_timestamp":9,"a":1}),
                json!({"_timestamp":9,"a":"x"})
            ]
        );
    }

    #[test]
    fn times_in_all_units() {
        for text in [
            r#"{"_timestamp":1700000000}"#,
            r#"{"@timestamp":1700000000000}"#,
            r#"{"_timestamp":1700000000000000}"#,
            r#"{"_timestamp":1700000000000000000}"#,
            r#"{"timestamp":"2023-11-14T22:13:20Z"}"#,
            r#"{"_timestamp":"1700000000"}"#,
        ] {
            let chunk = parse(text.as_bytes(), 5).unwrap().0;
            assert_eq!(chunk.rows[0].0, 1_700_000_000_000_000, "{text}");
        }
        assert_eq!(
            parse(b"{\"timestamp\":\"soon\"}", 5).unwrap().0.rows[0].0,
            5
        );
    }
}
