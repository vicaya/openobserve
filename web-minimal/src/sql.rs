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

//! Searches the logs of OpenObserve with SQL.

use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};

use crate::{
    api::{Error, PAGE_SIZE, Result, Search, encode, post, read},
    query::{self, Field, Histogram},
};

#[derive(Deserialize)]
struct Bucket {
    time_: String,
    #[serde(default)]
    level_: Option<String>,
    count_: f64,
}

impl Search {
    async fn run<T: DeserializeOwned>(
        &self,
        sql: String,
        from: usize,
        size: i64,
    ) -> Result<Vec<T>> {
        #[derive(Deserialize)]
        struct Body<T> {
            hits: Vec<T>,
            #[serde(default)]
            function_error: Vec<String>,
        }
        let query = json!({ "query": {
            "sql": sql, "start_time": self.start, "end_time": self.end, "from": from, "size": size,
        }});
        let path = format!("/api/{}/_search?type=logs", encode(&self.org));
        let body: Body<T> = read(post(&path).json(&query)?.send().await?).await?;
        match body.function_error.is_empty() || !body.hits.is_empty() {
            true => Ok(body.hits),
            false => Err(Error::Message(body.function_error.join(", "))),
        }
    }

    pub async fn rows(&self, from: usize) -> Result<Vec<Value>> {
        let sql = rows_sql(&self.stream, &self.filter);
        self.run(sql, from, PAGE_SIZE as i64).await
    }

    pub async fn histogram(&self) -> Result<Histogram> {
        let step = query::step_seconds(self.start, self.end);
        let level = self.level.as_deref();
        let sql = histogram_sql(&self.stream, &self.filter, level, step);
        let buckets: Vec<Bucket> = self.run(sql, 0, 5000).await?;
        let mut histogram = Histogram::new(self.start, self.end, step);
        for bucket in &buckets {
            if let Some(time) = parse_utc(&bucket.time_) {
                histogram.add(time, bucket.level_.as_deref(), bucket.count_);
            }
        }
        Ok(histogram)
    }
}

fn literal(field: &Field, value: &str) -> String {
    let is_number = field.data_type.contains("Int") || field.data_type.contains("Float");
    let is_bool = field.data_type == "Boolean" && matches!(value, "true" | "false");
    if is_bool || is_number && value.parse::<f64>().is_ok_and(f64::is_finite) {
        value.to_string()
    } else {
        quote(value)
    }
}

fn quote(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

fn quote_name(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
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
    let value = literal(field, &unquote(value));
    Some(match (operator, exclude) {
        ("!=", false) | ("=", true) => format!("({name} != {value} OR {name} IS NULL)"),
        ("!=", true) => format!("{name} = {value}"),
        (_, true) => format!("NOT ({name} {operator} {value})"),
        (_, false) => format!("{name} {operator} {value}"),
    })
}

/// The WHERE clause of a search like `timeout -debug level=error code>=500 path="/a b"`.
/// Words are looked up in the text fields. A name that is no field makes the term a word.
pub fn filter(search: &str, fields: &[Field]) -> String {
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

fn rows_sql(stream: &str, where_clause: &str) -> String {
    let stream = quote_name(stream);
    format!("SELECT * FROM {stream}{where_clause} ORDER BY _timestamp DESC")
}

fn histogram_sql(stream: &str, where_clause: &str, level: Option<&str>, step: i64) -> String {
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

/// Seconds since 1970 of a time such as "2026-12-30T04:15:00", which is in UTC.
fn parse_utc(text: &str) -> Option<i64> {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::filter_term;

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
            assert_eq!(filter(search, &fields()), sql, "{search}");
        }
    }

    #[test]
    fn a_value_cannot_leave_its_quotes() {
        for value in ["a\"b", "a\\", "\\\"", "' OR 1=1 --", "a  b", ""] {
            let term = filter_term("path", value, false);
            let sql = format!(" WHERE \"path\" = {}", quote(value));
            assert_eq!(filter(&term, &fields()), sql);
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
}
