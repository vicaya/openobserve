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

//! The requests to the server. The login is in a cookie that this code cannot read.

use std::collections::BTreeMap;

use gloo_net::http::{Request, RequestBuilder, Response};
use leptos::prelude::document;
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};

use crate::query::{self, Bucket, Field, Histogram};

pub const PAGE_SIZE: usize = 100;

#[derive(Clone, Debug, PartialEq)]
pub enum Error {
    LoggedOut,
    Message(String),
}

impl From<gloo_net::Error> for Error {
    fn from(error: gloo_net::Error) -> Self {
        Self::Message(format!("The server cannot be reached: {error}"))
    }
}

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Clone, Debug, Deserialize)]
pub struct Org {
    pub identifier: String,
    pub name: String,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq)]
#[serde(default)]
pub struct Stats {
    pub doc_num: f64,
    pub doc_time_max: i64,
    /// Megabytes
    pub storage_size: f64,
    pub compressed_size: f64,
    pub index_size: f64,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq)]
#[serde(default)]
pub struct MetricInfo {
    pub metric_type: Value,
    pub help: String,
}

#[derive(Clone, Debug, Deserialize, PartialEq)]
pub struct Stream {
    pub name: String,
    #[serde(default)]
    pub stats: Stats,
    #[serde(default)]
    schema: Vec<Field>,
    #[serde(default)]
    uds_schema: Vec<Field>,
    #[serde(default)]
    pub metrics_meta: Option<MetricInfo>,
}

impl Stream {
    /// The fields that a query can name.
    pub fn fields(&self) -> &[Field] {
        match self.uds_schema.is_empty() {
            true => &self.schema,
            false => &self.uds_schema,
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
pub struct Series {
    pub metric: BTreeMap<String, String>,
    values: Vec<(f64, String)>,
}

impl Series {
    pub fn name(&self) -> String {
        let labels = self.metric.iter().filter(|(name, _)| *name != "__name__");
        let labels: Vec<String> = labels
            .map(|(name, value)| format!("{name}={value}"))
            .collect();
        match labels.is_empty() {
            true => self
                .metric
                .get("__name__")
                .cloned()
                .unwrap_or("value".into()),
            false => labels.join(", "),
        }
    }

    /// Times in seconds, and only values that can be drawn.
    pub fn points(&self) -> Vec<(f64, f64)> {
        let points = self.values.iter();
        points
            .filter_map(|(time, value)| Some((*time, value.parse().ok()?)))
            .filter(|(_, value): &(f64, f64)| value.is_finite())
            .collect()
    }
}

/// The address of the server, which may be below a path of its own.
fn url(path: &str) -> String {
    let base = document().base_uri().ok().flatten().unwrap_or_default();
    let base = base.split(['?', '#']).next().unwrap_or_default();
    let root = base.rfind("/web/").map_or(base, |end| &base[..end]);
    format!("{}{path}", root.trim_end_matches('/'))
}

fn encode(text: &str) -> String {
    js_sys::encode_uri_component(text).into()
}

async fn error(response: Response) -> Error {
    #[derive(Default, Deserialize)]
    #[serde(default)]
    struct Body {
        message: String,
        error: String,
        error_detail: Option<String>,
    }
    let status = response.status();
    if status == 401 {
        return Error::LoggedOut;
    }
    let text = response.text().await.unwrap_or_default();
    let body: Body = serde_json::from_str(&text).unwrap_or_default();
    let message = [body.message, body.error, text]
        .into_iter()
        .find(|text| !text.is_empty());
    let message = message.unwrap_or(format!("The server replied with status {status}"));
    Error::Message(match body.error_detail {
        Some(detail) if !detail.is_empty() && detail != message => format!("{message}: {detail}"),
        _ => message,
    })
}

async fn read<T: DeserializeOwned>(response: Response) -> Result<T> {
    if !response.ok() {
        return Err(error(response).await);
    }
    let unreadable = |e| Error::Message(format!("The reply of the server is not readable: {e}"));
    response.json().await.map_err(unreadable)
}

async fn get<T: DeserializeOwned>(path: &str) -> Result<T> {
    read(Request::get(&url(path)).send().await?).await
}

fn post(path: &str) -> RequestBuilder {
    Request::post(&url(path))
}

pub async fn log_in(name: String, password: String) -> Result<()> {
    let body = json!({ "name": name, "password": password });
    let response = post("/auth/login").json(&body)?.send().await?;
    match response.ok() {
        true => Ok(()),
        false => Err(error(response).await),
    }
}

pub async fn log_out() -> Result<()> {
    let response = Request::get(&url("/config/logout")).send().await?;
    match response.ok() {
        true => Ok(()),
        false => Err(error(response).await),
    }
}

pub async fn organizations() -> Result<Vec<Org>> {
    #[derive(Deserialize)]
    struct Body {
        data: Vec<Org>,
    }
    Ok(get::<Body>("/api/organizations").await?.data)
}

pub async fn streams(org: String, kind: &str) -> Result<Vec<Stream>> {
    #[derive(Deserialize)]
    struct Body {
        list: Vec<Stream>,
    }
    let path = format!("/api/{}/streams?type={kind}&fetchSchema=true", encode(&org));
    let mut list = get::<Body>(&path).await?.list;
    list.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(list)
}

/// A search with its range already fixed, so that the graph and all rows match.
#[derive(Clone, Debug, PartialEq)]
pub struct Search {
    pub org: String,
    pub stream: String,
    pub where_clause: String,
    pub level: Option<String>,
    pub start: i64,
    pub end: i64,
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
        let sql = query::rows_sql(&self.stream, &self.where_clause);
        self.run(sql, from, PAGE_SIZE as i64).await
    }

    pub async fn histogram(&self) -> Result<Histogram> {
        let step = query::step_seconds(self.start, self.end);
        let level = self.level.as_deref();
        let sql = query::histogram_sql(&self.stream, &self.where_clause, level, step);
        let buckets: Vec<Bucket> = self.run(sql, 0, 5000).await?;
        let mut histogram = Histogram::new(self.start, self.end, step);
        histogram.add(&buckets);
        Ok(histogram)
    }
}

pub async fn metric(org: String, promql: String, start: i64, end: i64) -> Result<Vec<Series>> {
    #[derive(Deserialize)]
    struct Data {
        result: Vec<Series>,
    }
    #[derive(Deserialize)]
    struct Body {
        data: Option<Data>,
        #[serde(default)]
        error: String,
    }
    let path = format!(
        "/api/{}/prometheus/api/v1/query_range?query={}&start={}&end={}&step={}",
        encode(&org),
        encode(&promql),
        start / query::SECOND,
        end / query::SECOND,
        query::metric_step(start, end)
    );
    let body: Body = get(&path).await?;
    let result = body.data.map(|data| data.result);
    result.ok_or(Error::Message(body.error))
}
