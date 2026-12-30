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

//! Everything that needs no browser: the page state, and the text of the queries.

use serde::Deserialize;

pub const SECOND: i64 = 1_000_000;
const MAX_BUCKETS: i64 = 90;
const LEVEL_FIELDS: [&str; 6] = [
    "level",
    "severity",
    "severity_text",
    "log_level",
    "loglevel",
    "levelname",
];

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub enum Page {
    #[default]
    Overview,
    Logs,
    Metrics,
}

impl Page {
    pub const ALL: [Self; 3] = [Self::Overview, Self::Logs, Self::Metrics];

    pub fn name(self) -> &'static str {
        match self {
            Self::Overview => "Overview",
            Self::Logs => "Logs",
            Self::Metrics => "Metrics",
        }
    }
}

/// Times are in microseconds, as in the API.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Range {
    Last(i64),
    Between(i64, i64),
}

impl Range {
    pub fn resolve(self, now: i64) -> (i64, i64) {
        match self {
            Self::Last(seconds) => (now - seconds * SECOND, now),
            Self::Between(start, end) => (start, end),
        }
    }

    fn encode(self) -> String {
        match self {
            Self::Last(seconds) => seconds.to_string(),
            Self::Between(start, end) => format!("{start}-{end}"),
        }
    }

    fn decode(text: &str) -> Option<Self> {
        let range = match text.split_once('-') {
            Some((start, end)) => Self::Between(start.parse().ok()?, end.parse().ok()?),
            None => Self::Last(text.parse().ok()?),
        };
        match range {
            Self::Last(seconds) => (1..=366 * 86_400).contains(&seconds),
            Self::Between(start, end) => start < end && end < i64::MAX / 2,
        }
        .then_some(range)
    }
}

/// What the page shows. It is kept in the address, so that a link or a reload brings it back.
#[derive(Clone, Debug, PartialEq)]
pub struct View {
    pub page: Page,
    pub org: String,
    pub stream: String,
    pub search: String,
    pub promql: String,
    pub range: Range,
}

impl Default for View {
    fn default() -> Self {
        Self {
            page: Page::default(),
            org: String::new(),
            stream: String::new(),
            search: String::new(),
            promql: String::new(),
            range: Range::Last(3600),
        }
    }
}

impl View {
    pub fn encode(&self) -> String {
        let mut pairs = form_urlencoded::Serializer::new(String::new());
        pairs.append_pair("page", self.page.name());
        for (key, value) in [
            ("org", &self.org),
            ("stream", &self.stream),
            ("search", &self.search),
            ("promql", &self.promql),
        ] {
            if !value.is_empty() {
                pairs.append_pair(key, value);
            }
        }
        pairs.append_pair("range", &self.range.encode());
        pairs.finish()
    }

    pub fn decode(text: &str) -> Self {
        let mut view = Self::default();
        for (key, value) in form_urlencoded::parse(text.as_bytes()) {
            let value = value.into_owned();
            match key.as_ref() {
                "page" => {
                    let page = Page::ALL.into_iter().find(|page| page.name() == value);
                    view.page = page.unwrap_or_default();
                }
                "org" => view.org = value,
                "stream" => view.stream = value,
                "search" => view.search = value,
                "promql" => view.promql = value,
                "range" => view.range = Range::decode(&value).unwrap_or(view.range),
                _ => {}
            }
        }
        view
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq)]
pub struct Field {
    pub name: String,
    #[serde(rename = "type")]
    pub data_type: String,
}

impl Field {
    fn literal(&self, value: &str) -> String {
        let is_number = self.data_type.contains("Int") || self.data_type.contains("Float");
        let is_bool = self.data_type == "Boolean" && matches!(value, "true" | "false");
        if is_bool || is_number && value.parse::<f64>().is_ok_and(f64::is_finite) {
            value.to_string()
        } else {
            quote(value)
        }
    }
}

fn quote(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

fn quote_name(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// The field with the level of a record, such as "error".
pub fn level_field(fields: &[Field]) -> Option<String> {
    let is_text = |name: &&str| {
        let field = fields.iter().find(|field| field.name == *name);
        field.is_some_and(|field| field.data_type.contains("Utf8"))
    };
    LEVEL_FIELDS.into_iter().find(is_text).map(str::to_string)
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Level {
    Error,
    Warning,
    Other,
}

impl Level {
    pub const ALL: [Self; 3] = [Self::Error, Self::Warning, Self::Other];

    pub fn parse(text: &str) -> Self {
        let text = text.trim().to_ascii_lowercase();
        let starts = |words: &[&str]| words.iter().any(|word| text.starts_with(word));
        if starts(&["err", "fatal", "crit", "emerg", "alert", "panic"]) {
            Self::Error
        } else if starts(&["warn"]) {
            Self::Warning
        } else {
            Self::Other
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Error => "Errors",
            Self::Warning => "Warnings",
            Self::Other => "Other",
        }
    }

    pub fn class(self) -> &'static str {
        match self {
            Self::Error => "error",
            Self::Warning => "warning",
            Self::Other => "other",
        }
    }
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

/// The term that finds exactly `value`, which the user may then edit.
pub fn filter_term(field: &str, value: &str, exclude: bool) -> String {
    let value = value.replace('\\', "\\\\").replace('"', "\\\"");
    let operator = if exclude { "!=" } else { "=" };
    format!("{field}{operator}\"{value}\"")
}

fn field_condition(term: &str, fields: &[Field], exclude: bool) -> Option<String> {
    let end = term.find(['=', '!', '<', '>'])?;
    let field = fields.iter().find(|field| field.name == term[..end])?;
    let operators = [
        ("!=", "!="),
        (">=", ">="),
        ("<=", "<="),
        ("=", "="),
        (">", ">"),
        ("<", "<"),
    ];
    let (operator, value) = operators
        .into_iter()
        .find_map(|(text, sql)| Some((sql, term[end..].strip_prefix(text)?)))?;
    let name = quote_name(&field.name);
    let value = field.literal(&unquote(value));
    Some(match (operator, exclude) {
        ("!=", false) | ("=", true) => format!("({name} != {value} OR {name} IS NULL)"),
        ("!=", true) => format!("{name} = {value}"),
        (_, true) => format!("NOT ({name} {operator} {value})"),
        (_, false) => format!("{name} {operator} {value}"),
    })
}

/// The WHERE clause of a search like `timeout -debug level=error code>=500 path="/a b"`.
/// Words are looked up in the text fields. A name that is no field makes the term a word.
pub fn where_clause(search: &str, fields: &[Field]) -> String {
    let conditions = split_terms(search).into_iter().filter_map(|term| {
        let (exclude, term) = match term.strip_prefix('-') {
            Some(rest) if !rest.is_empty() => (true, rest),
            _ => (false, term.as_str()),
        };
        if let Some(condition) = field_condition(term, fields, exclude) {
            return Some(condition);
        }
        let word = unquote(term);
        let is_word = word.chars().any(char::is_alphanumeric);
        let not = if exclude { "NOT " } else { "" };
        is_word.then(|| format!("{not}match_all({})", quote(&word)))
    });
    let conditions: Vec<String> = conditions.collect();
    match conditions.is_empty() {
        true => String::new(),
        false => format!(" WHERE {}", conditions.join(" AND ")),
    }
}

pub fn rows_sql(stream: &str, where_clause: &str) -> String {
    let stream = quote_name(stream);
    format!("SELECT * FROM {stream}{where_clause} ORDER BY _timestamp DESC")
}

pub fn histogram_sql(stream: &str, where_clause: &str, level: Option<&str>, step: i64) -> String {
    let stream = quote_name(stream);
    let (level, group) = match level {
        Some(level) => (format!("{} AS level_, ", quote_name(level)), ", level_"),
        None => (String::new(), ""),
    };
    format!(
        "SELECT histogram(_timestamp, '{step} second') AS time_, {level}count(*) AS count_ \
         FROM {stream}{where_clause} GROUP BY time_{group} ORDER BY time_"
    )
}

/// The seconds per bar, so that they all fit.
pub fn step_seconds(start: i64, end: i64) -> i64 {
    const STEPS: [i64; 16] = [
        1, 5, 10, 15, 30, 60, 120, 300, 600, 900, 1800, 3600, 7200, 21_600, 43_200, 86_400,
    ];
    let fits = |step: &i64| (end - start) / SECOND / step < MAX_BUCKETS;
    let days = (end - start) / SECOND / 86_400 / MAX_BUCKETS + 1;
    STEPS.into_iter().find(fits).unwrap_or(days * 86_400)
}

/// Seconds since 1970 of a time such as "2026-12-30T04:15:00", which is in UTC.
pub fn parse_utc(text: &str) -> Option<i64> {
    let number = |from: usize, to: usize| text.get(from..to)?.parse::<i64>().ok();
    let (year, month, day) = (number(0, 4)?, number(5, 7)?, number(8, 10)?);
    // Counts days from a March on, which puts the leap day last.
    let (year, month) = if month > 2 {
        (year, month - 3)
    } else {
        (year - 1, month + 9)
    };
    let leap_days = year / 4 - year / 100 + year / 400;
    let days = year * 365 + leap_days + (month * 153 + 2) / 5 + day - 1 - 719_468;
    Some(days * 86_400 + number(11, 13)? * 3600 + number(14, 16)? * 60 + number(17, 19)?)
}

#[derive(Deserialize)]
pub struct Bucket {
    time_: String,
    #[serde(default)]
    level_: Option<String>,
    count_: f64,
}

/// Records over time, split by [`Level::ALL`].
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Histogram {
    /// Seconds
    pub start: i64,
    pub step: i64,
    pub bars: Vec<[f64; 3]>,
}

impl Histogram {
    /// `start` and `end` are in microseconds, and `end` is not included.
    pub fn new(start: i64, end: i64, step: i64) -> Self {
        let first = (start / SECOND).div_euclid(step);
        let last = ((end - 1) / SECOND).div_euclid(step);
        Self {
            start: first * step,
            step,
            bars: vec![[0.0; 3]; (last - first + 1).max(1) as usize],
        }
    }

    pub fn add(&mut self, buckets: &[Bucket]) {
        for bucket in buckets {
            let Some(time) = parse_utc(&bucket.time_) else {
                continue;
            };
            let level = Level::parse(bucket.level_.as_deref().unwrap_or_default());
            let index = usize::try_from((time - self.start).div_euclid(self.step)).ok();
            if let Some(bar) = index.and_then(|index| self.bars.get_mut(index)) {
                bar[level as usize] += bucket.count_;
            }
        }
    }

    pub fn merge(&mut self, other: &Self) {
        for (bar, other) in self.bars.iter_mut().zip(&other.bars) {
            bar.iter_mut().zip(other).for_each(|(sum, n)| *sum += n);
        }
    }

    pub fn total(&self, level: Level) -> f64 {
        self.bars.iter().map(|bar| bar[level as usize]).sum()
    }

    pub fn sum(&self) -> f64 {
        self.bars.iter().flatten().sum()
    }
}

/// A first query for a metric: how fast a counter grows, and the value of any other.
pub fn default_promql(metric: &str, metric_type: &str) -> String {
    let counts = ["_total", "_count", "_sum", "_bucket"];
    let is_counter = metric_type.eq_ignore_ascii_case("counter")
        || !metric_type.eq_ignore_ascii_case("gauge")
            && counts.iter().any(|end| metric.ends_with(end));
    match is_counter {
        true => format!("rate({metric}[5m])"),
        false => metric.to_string(),
    }
}

/// The seconds between two points of a line.
pub fn metric_step(start: i64, end: i64) -> i64 {
    ((end - start) / SECOND / 200).max(15)
}

/// The top of an axis from 0, for which half of it is a round number too.
pub fn axis_top(max: f64) -> f64 {
    if !max.is_finite() || max <= 0.0 {
        return 1.0;
    }
    let power = 10f64.powf(max.log10().floor());
    let steps = [1.0, 2.0, 4.0, 6.0, 8.0, 10.0];
    let fits = steps
        .into_iter()
        .find(|step| step * power >= max * 0.999_999);
    fits.unwrap_or(10.0) * power
}

/// A short number, such as 1,284 or 12.9K.
pub fn short(value: f64) -> String {
    let size = value.abs();
    if !value.is_finite() {
        return value.to_string();
    }
    for (unit, name) in [(1e12, "T"), (1e9, "B"), (1e6, "M"), (1e4, "K")] {
        if size >= unit {
            let unit = if name == "K" { 1e3 } else { unit };
            return format!("{}{name}", trim(value / unit, 1));
        }
    }
    match size {
        1000.0.. => count(value),
        1.0.. => trim(value, 2),
        0.001.. => trim(value, 4),
        0.0 => "0".to_string(),
        _ => format!("{value:.1e}"),
    }
}

fn trim(value: f64, digits: usize) -> String {
    let text = format!("{value:.digits$}");
    match text.contains('.') {
        true => text.trim_end_matches('0').trim_end_matches('.').to_string(),
        false => text,
    }
}

/// A whole number with separators, such as 1,284,003.
pub fn count(value: f64) -> String {
    let digits = format!("{:.0}", value.abs());
    let mut text = String::new();
    for (i, digit) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            text.push(',');
        }
        text.push(digit);
    }
    if value <= -0.5 {
        format!("-{text}")
    } else {
        text
    }
}

pub fn megabytes(value: f64) -> String {
    match value {
        1024.0.. => format!("{} GB", trim(value / 1024.0, 1)),
        1.0.. => format!("{} MB", trim(value, 1)),
        _ => format!("{} KB", trim(value * 1024.0, 0)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fields() -> Vec<Field> {
        [
            ("level", "Utf8"),
            ("code", "Int64"),
            ("ok", "Boolean"),
            ("path", "Utf8"),
        ]
        .map(|(name, data_type)| Field {
            name: name.to_string(),
            data_type: data_type.to_string(),
        })
        .to_vec()
    }

    #[test]
    fn a_view_survives_its_address() {
        for range in [Range::Last(900), Range::Between(5, 7)] {
            let view = View {
                page: Page::Logs,
                org: "default".into(),
                stream: "a&b".into(),
                search: "x=\"ü + %\" #1".into(),
                promql: "rate(a{b=~\"c|d\"}[5m])".into(),
                range,
            };
            assert_eq!(View::decode(&view.encode()), view);
        }
        assert_eq!(View::decode("page=nope&range=7-5&x"), View::default());
        assert_eq!(View::decode("range=0"), View::default());
    }

    #[test]
    fn a_search_becomes_conditions() {
        for (search, sql) in [
            ("", ""),
            ("  *  -", ""),
            ("time out", " WHERE match_all('time') AND match_all('out')"),
            ("\"it's bad\"", " WHERE match_all('it''s bad')"),
            ("-debug", " WHERE NOT match_all('debug')"),
            ("level=error", " WHERE \"level\" = 'error'"),
            ("code>=500", " WHERE \"code\" >= 500"),
            ("code=abc", " WHERE \"code\" = 'abc'"),
            ("ok=true", " WHERE \"ok\" = true"),
            ("code<5", " WHERE \"code\" < 5"),
            ("-code<5", " WHERE NOT (\"code\" < 5)"),
            ("level!=x", " WHERE (\"level\" != 'x' OR \"level\" IS NULL)"),
            ("-level=x", " WHERE (\"level\" != 'x' OR \"level\" IS NULL)"),
            ("-level!=x", " WHERE \"level\" = 'x'"),
            ("path=\"/a b\"", " WHERE \"path\" = '/a b'"),
            ("other=1", " WHERE match_all('other=1')"),
            ("level", " WHERE match_all('level')"),
        ] {
            assert_eq!(where_clause(search, &fields()), sql, "{search}");
        }
    }

    #[test]
    fn a_value_cannot_leave_its_quotes() {
        for value in ["a\"b", "a\\", "\\\"", "' OR 1=1 --", "a  b", ""] {
            let term = filter_term("path", value, false);
            let sql = format!(" WHERE \"path\" = {}", quote(value));
            assert_eq!(where_clause(&term, &fields()), sql);
            let both = format!("{term} {}", filter_term("level", value, true));
            assert_eq!(split_terms(&both).len(), 2, "{value}");
        }
        assert!(rows_sql("a\"b", "").contains("\"a\"\"b\""));
    }

    #[test]
    fn times_are_utc() {
        assert_eq!(parse_utc("1970-01-01T00:00:00"), Some(0));
        assert_eq!(parse_utc("2000-02-29T12:00:01"), Some(951_825_601));
        assert_eq!(parse_utc("2026-12-30T04:15:00.000"), Some(1_798_604_100));
        assert_eq!(parse_utc("soon"), None);
    }

    #[test]
    fn bars_fit_and_cover_the_range() {
        for seconds in [1, 60, 900, 3600, 21_600, 86_400, 7 * 86_400, 366 * 86_400] {
            let (start, end) = Range::Last(seconds).resolve(1_798_604_123_456_789);
            let step = step_seconds(start, end);
            let histogram = Histogram::new(start, end, step);
            assert!(histogram.bars.len() as i64 <= MAX_BUCKETS + 1, "{seconds}");
            assert!(histogram.start * SECOND <= start);
            let covered = histogram.start + step * histogram.bars.len() as i64;
            assert!(covered * SECOND >= end);
        }
    }

    #[test]
    fn records_are_counted_by_level() {
        let bucket = |time_: &str, level_: Option<&str>| Bucket {
            time_: time_.to_string(),
            level_: level_.map(str::to_string),
            count_: 2.0,
        };
        let mut histogram = Histogram::new(60 * SECOND, 180 * SECOND, 60);
        histogram.add(&[
            bucket("1970-01-01T00:01:00", Some("ERROR")),
            bucket("1970-01-01T00:02:00", Some("warn")),
            bucket("1970-01-01T00:02:00", None),
            bucket("1970-01-01T00:03:00", None),
            bucket("1970-01-01T00:00:00", None),
        ]);
        assert_eq!(histogram.bars, [[2.0, 0.0, 0.0], [0.0, 2.0, 2.0]]);
        histogram.merge(&histogram.clone());
        assert_eq!(
            (histogram.total(Level::Error), histogram.sum()),
            (4.0, 12.0)
        );
    }

    #[test]
    fn a_level_field_holds_text() {
        assert_eq!(level_field(&fields()).as_deref(), Some("level"));
        assert_eq!(level_field(&fields()[1..]), None);
    }

    #[test]
    fn counters_are_shown_as_a_rate() {
        assert_eq!(default_promql("a", "Counter"), "rate(a[5m])");
        assert_eq!(default_promql("a_total", "Unknown"), "rate(a_total[5m])");
        assert_eq!(default_promql("a_total", "Gauge"), "a_total");
        assert_eq!(default_promql("a", ""), "a");
    }

    #[test]
    fn numbers_are_short() {
        for (value, text) in [
            (0.0, "0"),
            (0.25, "0.25"),
            (1284.0, "1,284"),
            (12_900.0, "12.9K"),
            (4_200_000.0, "4.2M"),
            (-3.0, "-3"),
            (0.000_02, "2.0e-5"),
            (f64::NAN, "NaN"),
        ] {
            assert_eq!(short(value), text);
        }
        assert_eq!(count(1_284_003.0), "1,284,003");
        assert_eq!(megabytes(2048.0), "2 GB");
        assert_eq!(megabytes(100.0 / 1024.0), "100 KB");
        assert_eq!(megabytes(0.0), "0 KB");
        for (max, top) in [
            (0.0, 1.0),
            (7.0, 8.0),
            (10.0, 10.0),
            (11.0, 20.0),
            (0.3, 0.4),
        ] {
            assert!((axis_top(max) - top).abs() < 1e-9, "{max}");
        }
    }
}
