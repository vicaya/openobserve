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

//! The HTTP API, whose addresses for writing are those of OpenObserve.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use axum::{
    Form, Json, Router,
    body::{Body, Bytes},
    extract::{DefaultBodyLimit, Path, Query, RawQuery, Request, State},
    http::{HeaderMap, StatusCode, Uri, header},
    middleware::{self, Next},
    response::{IntoResponse, Redirect, Response},
    routing::{get, post},
};
use base64::{Engine as _, prelude::BASE64_STANDARD};
use hmac::{Hmac, Mac};
use rust_embed::RustEmbed;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::Sha256;
use tower_http::decompression::RequestDecompressionLayer;

use crate::{
    config::Config,
    engine::{Data, Engine, clean_name, now},
    metrics::{self, Labels, Metrics, Summary},
    promql::{self, Output, Series},
    record::{self, TIME},
    search::Search,
};

const SECOND: i64 = 1_000_000;
const COOKIE: &str = "edge_session";
const SESSION_SECONDS: i64 = 7 * 86_400;
const MAX_BODY: usize = 32 << 20;
const MAX_ROWS: usize = 100_000;

#[derive(RustEmbed)]
#[folder = "../web-minimal/dist-edge/"]
#[allow_missing = true]
struct Assets;

#[derive(Clone)]
struct App {
    engine: Arc<Engine>,
    config: Arc<Config>,
}

struct Failure(StatusCode, String);

impl IntoResponse for Failure {
    fn into_response(self) -> Response {
        let body = json!({ "code": self.0.as_u16(), "message": self.1 });
        (self.0, Json(body)).into_response()
    }
}

impl From<lance_core::Error> for Failure {
    fn from(error: lance_core::Error) -> Self {
        Self(StatusCode::INTERNAL_SERVER_ERROR, error.to_string())
    }
}

fn bad_request(message: impl Into<String>) -> Failure {
    Failure(StatusCode::BAD_REQUEST, message.into())
}

type Reply = Result<Json<Value>, Failure>;

pub fn router(engine: Arc<Engine>, config: Config) -> Router {
    let app = App {
        engine,
        config: Arc::new(config),
    };
    let prometheus = Router::new()
        .route("/query", get(query).post(query_form))
        .route("/query_range", get(query_range).post(query_range_form))
        .route("/labels", get(labels))
        .route("/label/{name}/values", get(label_values))
        .route("/series", get(series))
        .route("/metadata", get(metadata));
    let api = Router::new()
        .route("/organizations", get(organizations))
        .route("/{org}/streams", get(streams))
        .route("/{org}/_query", post(search))
        .route("/{org}/{stream}/_json", post(write_logs))
        .route("/{org}/{stream}/_multi", post(write_logs))
        .nest("/{org}/prometheus/api/v1", prometheus)
        .layer(RequestDecompressionLayer::new())
        // not below the layer above, which refuses the snappy that remote write announces
        .route("/{org}/prometheus/api/v1/write", post(write_metrics))
        .layer(DefaultBodyLimit::max(MAX_BODY))
        .layer(middleware::from_fn_with_state(app.clone(), require_login));
    Router::new()
        .nest("/api", api)
        .route("/auth/login", post(log_in))
        .route("/config/logout", get(log_out))
        .route(
            "/healthz",
            get(|| async { Json(json!({ "status": "ok" })) }),
        )
        .route("/", get(|| async { Redirect::temporary("web/") }))
        .route("/web", get(|| async { Redirect::temporary("web/") }))
        .fallback(get(asset))
        .with_state(app)
}

impl App {
    fn signature(&self, text: &str) -> Hmac<Sha256> {
        let key = format!("{}\0{}", self.config.user, self.config.password);
        let mut mac = Hmac::<Sha256>::new_from_slice(key.as_bytes()).expect("any key length");
        mac.update(text.as_bytes());
        mac
    }

    /// Compares in a time that does not depend on where they differ.
    fn is_login(&self, user: &str, password: &str) -> bool {
        let given = self.signature(&format!("{user}\0{password}"));
        let right = self.signature(&format!("{}\0{}", self.config.user, self.config.password));
        given.verify(&right.finalize().into_bytes()).is_ok()
    }

    fn session(&self) -> String {
        let end = (now() / SECOND + SESSION_SECONDS).to_string();
        let signature = self.signature(&end).finalize().into_bytes();
        format!("{end}.{}", BASE64_STANDARD.encode(signature))
    }

    fn is_session(&self, session: &str) -> bool {
        let Some((end, signature)) = session.split_once('.') else {
            return false;
        };
        let is_signed = BASE64_STANDARD
            .decode(signature)
            .is_ok_and(|signature| self.signature(end).verify_slice(&signature).is_ok());
        is_signed && end.parse().is_ok_and(|end: i64| end > now() / SECOND)
    }

    fn is_logged_in(&self, headers: &HeaderMap) -> bool {
        let text = |name| headers.get(name).and_then(|value| value.to_str().ok());
        if let Some(basic) = text(header::AUTHORIZATION).and_then(|t| t.strip_prefix("Basic ")) {
            let decoded = BASE64_STANDARD.decode(basic).unwrap_or_default();
            let decoded = String::from_utf8(decoded).unwrap_or_default();
            let login = decoded.split_once(':');
            return login.is_some_and(|(user, password)| self.is_login(user, password));
        }
        let mut cookies = text(header::COOKIE).unwrap_or_default().split("; ");
        cookies.any(|cookie| {
            let value = cookie
                .strip_prefix(COOKIE)
                .and_then(|rest| rest.strip_prefix('='));
            value.is_some_and(|value| self.is_session(value))
        })
    }
}

async fn require_login(State(app): State<App>, request: Request, next: Next) -> Response {
    match app.is_logged_in(request.headers()) {
        true => next.run(request).await,
        false => Failure(StatusCode::UNAUTHORIZED, "Please log in".into()).into_response(),
    }
}

#[derive(Deserialize)]
struct Login {
    name: String,
    password: String,
}

async fn log_in(State(app): State<App>, Json(login): Json<Login>) -> Response {
    if !app.is_login(&login.name, &login.password) {
        let message = "The name or password is wrong".to_string();
        return Failure(StatusCode::UNAUTHORIZED, message).into_response();
    }
    let cookie = format!(
        "{COOKIE}={}; Path=/; HttpOnly; SameSite=Strict; Max-Age={SESSION_SECONDS}",
        app.session()
    );
    (
        [(header::SET_COOKIE, cookie)],
        Json(json!({ "status": true })),
    )
        .into_response()
}

async fn log_out() -> Response {
    let cookie = format!("{COOKIE}=; Path=/; HttpOnly; SameSite=Strict; Max-Age=0");
    (
        [(header::SET_COOKIE, cookie)],
        Json(json!({ "status": true })),
    )
        .into_response()
}

async fn asset(uri: Uri) -> Response {
    let path = uri.path().strip_prefix("/web/").unwrap_or("-");
    let path = if path.is_empty() { "index.html" } else { path };
    let Some(file) = Assets::get(path) else {
        return Failure(StatusCode::NOT_FOUND, "Not found".into()).into_response();
    };
    let kind = match path.rsplit('.').next() {
        Some("html") => "text/html; charset=utf-8",
        Some("js") => "text/javascript",
        Some("css") => "text/css",
        Some("wasm") => "application/wasm",
        _ => "application/octet-stream",
    };
    let cache = match path.starts_with("assets/") {
        true => "public, max-age=31536000, immutable",
        false => "no-cache",
    };
    let headers = [(header::CONTENT_TYPE, kind), (header::CACHE_CONTROL, cache)];
    if path == "index.html" {
        // works below any path that a proxy adds
        let page = String::from_utf8_lossy(&file.data);
        let page = page.replace("<base href=\"/\" />", "<base href=\"./\" />");
        return (headers, page).into_response();
    }
    (headers, Body::from(file.data)).into_response()
}

async fn organizations(State(app): State<App>) -> Json<Value> {
    let orgs = app.engine.orgs().into_iter();
    let orgs: Vec<Value> = orgs
        .map(|org| json!({ "identifier": org, "name": org }))
        .collect();
    Json(json!({ "data": orgs }))
}

async fn write_logs(
    State(app): State<App>,
    Path((org, stream)): Path<(String, String)>,
    body: Bytes,
) -> Reply {
    let (chunk, failed) = record::parse(&body, now()).map_err(bad_request)?;
    drop(body);
    let stream = clean_name(&stream);
    let count = chunk.rows.len();
    let status = json!([{ "name": stream, "successful": count, "failed": failed }]);
    if count > 0 {
        let data = Data::Logs { stream, chunk };
        write(&app, &org, data).await?;
    }
    Ok(Json(json!({ "code": 200, "status": status })))
}

async fn write_metrics(
    State(app): State<App>,
    Path(org): Path<String>,
    body: Bytes,
) -> Result<StatusCode, Failure> {
    let chunk = metrics::parse(&body).map_err(bad_request)?;
    let body = body.to_vec();
    write(&app, &org, Data::Metrics { chunk, body }).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// The status tells clients to send the data again.
async fn write(app: &App, org: &str, data: Data) -> Result<(), Failure> {
    let result = app.engine.write(clean_name(org), data).await;
    result.map_err(|message| Failure(StatusCode::SERVICE_UNAVAILABLE, message))
}

#[derive(Deserialize)]
struct Kind {
    #[serde(rename = "type", default)]
    kind: String,
}

const MB: f64 = (1 << 20) as f64;

async fn streams(
    State(app): State<App>,
    Path(org): Path<String>,
    Query(Kind { kind }): Query<Kind>,
) -> Reply {
    let list = match kind.as_str() {
        "metrics" => metric_streams(&app, &org).await?,
        _ => log_streams(&app, &org),
    };
    Ok(Json(json!({ "list": list })))
}

fn log_streams(app: &App, org: &str) -> Vec<Value> {
    let streams = app.engine.logs(org).into_iter().map(|logs| {
        let snapshot = logs.snapshot();
        let infos = || snapshot.segments.iter().map(|segment| &segment.info);
        let sum = |f: fn(&crate::table::Info) -> u64| infos().map(f).sum::<u64>() as f64;
        let rows = || snapshot.chunks.iter().flat_map(|chunk| &chunk.rows);
        let last = infos()
            .map(|info| info.end)
            .chain(rows().map(|(time, _)| *time))
            .max();
        let memory: usize = snapshot.chunks.iter().map(|chunk| chunk.bytes).sum();
        let (fields, extra) = logs.fields();
        let field = |name: &str, kind: String| json!({ "name": name, "type": kind });
        let mut schema = vec![field(TIME, "Int64".into())];
        schema.extend(
            fields
                .iter()
                .map(|(name, kind)| field(name, kind.data_type().to_string())),
        );
        schema.extend(extra.iter().map(|name| field(name, "Utf8".into())));
        json!({
            "name": logs.name,
            "stream_type": "logs",
            "stats": {
                "doc_num": sum(|info| info.rows) + rows().count() as f64,
                "doc_time_max": last.unwrap_or(0),
                "storage_size": (sum(|info| info.raw) + memory as f64) / MB,
                "compressed_size": sum(|info| info.bytes) / MB,
                "index_size": sum(|info| info.index_bytes) / MB,
            },
            "schema": schema,
        })
    });
    streams.collect()
}

async fn metric_streams(app: &App, org: &str) -> Result<Vec<Value>, Failure> {
    let Some(metrics) = app.engine.metrics(org) else {
        return Ok(vec![]);
    };
    let summaries = metrics.summaries(i64::MIN, i64::MAX).await?;
    let total: u64 = summaries.iter().map(|summary| summary.samples).sum();
    let bytes_per_sample = metrics.table.bytes() as f64 / total.max(1) as f64;
    let mut by_name: BTreeMap<&str, (u64, i64, BTreeSet<String>)> = BTreeMap::new();
    for summary in &summaries {
        let (samples, end, names) = by_name.entry(&summary.name).or_default();
        *samples += summary.samples;
        *end = (*end).max(summary.end);
        names.extend(parse_labels(summary).into_keys());
    }
    let descriptions = metrics.descriptions();
    let streams = by_name.into_iter().map(|(name, (samples, end, names))| {
        let names = names
            .iter()
            .map(|name| json!({ "name": name, "type": "Utf8" }));
        let description = descriptions.get(name);
        json!({
            "name": name,
            "stream_type": "metrics",
            "stats": {
                "doc_num": samples,
                "doc_time_max": end,
                "storage_size": samples as f64 * 16.0 / MB,
                "compressed_size": samples as f64 * bytes_per_sample / MB,
            },
            "schema": names.collect::<Vec<_>>(),
            "metrics_meta": description.map(|d| json!({ "metric_type": d.kind, "help": d.help })),
        })
    });
    Ok(streams.collect())
}

fn parse_labels(summary: &Summary) -> Labels {
    let mut labels: Labels = serde_json::from_str(&summary.labels).unwrap_or_default();
    labels.insert("__name__".to_string(), summary.name.clone());
    labels
}

#[derive(Deserialize)]
struct SearchRequest {
    stream: String,
    #[serde(default)]
    search: String,
    /// Microseconds, and the end is not included.
    start: i64,
    end: i64,
    #[serde(default)]
    from: usize,
    #[serde(default = "default_size")]
    size: usize,
    /// Counts the records per this many seconds instead.
    step: Option<i64>,
    /// Counts the records per value of this field instead.
    by: Option<String>,
}

fn default_size() -> usize {
    100
}

async fn search(
    State(app): State<App>,
    Path(org): Path<String>,
    Json(request): Json<SearchRequest>,
) -> Reply {
    let logs = app.engine.log_stream(&org, &request.stream);
    let not_found = || format!("There is no log stream {}", request.stream);
    let logs = logs.ok_or_else(|| Failure(StatusCode::NOT_FOUND, not_found()))?;
    let search = Search::new(&logs, &request.search, request.start, request.end);
    if request.step.is_some() || request.by.is_some() {
        let step = request.step.map(|step| step.clamp(1, 1 << 30) * SECOND);
        let counts = search.count(step, request.by.as_deref()).await?;
        let counts = counts
            .into_iter()
            .map(|((time, value), count)| json!([time, value, count]));
        return Ok(Json(json!({ "counts": counts.collect::<Vec<_>>() })));
    }
    if request.from.saturating_add(request.size) > MAX_ROWS {
        return Err(bad_request(format!(
            "Only the first {MAX_ROWS} records can be read"
        )));
    }
    let hits = search.records(request.from, request.size).await?;
    Ok(Json(json!({ "hits": hits })))
}

/// A time as Prometheus accepts it: seconds since 1970, or RFC 3339.
fn parse_time(text: &str) -> Result<i64, Failure> {
    if let Ok(seconds) = text.parse::<f64>() {
        return Ok((seconds * 1e6).round() as i64);
    }
    let time = chrono::DateTime::parse_from_rfc3339(text);
    let time = time.map_err(|_| bad_request(format!("{text} is not a time")))?;
    Ok(time.timestamp_micros())
}

fn parse_step(text: &str) -> Result<i64, Failure> {
    if let Ok(seconds) = text.parse::<f64>() {
        return Ok((seconds * 1e6) as i64);
    }
    let step = promql_parser::util::parse_duration(text).map_err(bad_request)?;
    Ok(step.as_micros() as i64)
}

fn success(data: Value) -> Json<Value> {
    Json(json!({ "status": "success", "data": data }))
}

fn promql_failure(message: String) -> Response {
    let body = json!({ "status": "error", "errorType": "bad_data", "error": message });
    (StatusCode::BAD_REQUEST, Json(body)).into_response()
}

fn format_value(value: f64) -> String {
    match value {
        f64::INFINITY => "+Inf".to_string(),
        f64::NEG_INFINITY => "-Inf".to_string(),
        value => value.to_string(),
    }
}

#[derive(Deserialize)]
struct Instant {
    query: String,
    time: Option<String>,
}

async fn query(state: State<App>, path: Path<String>, Query(request): Query<Instant>) -> Response {
    query_form(state, path, Form(request)).await
}

async fn query_form(
    State(app): State<App>,
    Path(org): Path<String>,
    Form(request): Form<Instant>,
) -> Response {
    let time = match request.time.as_deref().map_or(Ok(now()), parse_time) {
        Ok(time) => time,
        Err(failure) => return failure.into_response(),
    };
    let metrics = app.engine.metrics(&org);
    let output = promql::query(metrics.as_deref(), &request.query, &[time]).await;
    let seconds = time as f64 / 1e6;
    let result = match output {
        Ok(Output::Scalar(values)) => {
            json!({ "resultType": "scalar", "result": [seconds, format_value(values[0])] })
        }
        Ok(Output::Text(text)) => json!({ "resultType": "string", "result": [seconds, text] }),
        Ok(Output::Vector(series)) => {
            let result = series.into_iter().filter_map(|series| {
                let value = format_value(series.values[0]?);
                Some(json!({ "metric": series.labels, "value": [seconds, value] }))
            });
            json!({ "resultType": "vector", "result": result.collect::<Vec<_>>() })
        }
        Err(message) => return promql_failure(message),
    };
    success(result).into_response()
}

#[derive(Deserialize)]
struct Range {
    query: String,
    start: String,
    end: String,
    step: String,
}

async fn query_range(
    state: State<App>,
    path: Path<String>,
    Query(request): Query<Range>,
) -> Response {
    query_range_form(state, path, Form(request)).await
}

async fn query_range_form(
    State(app): State<App>,
    Path(org): Path<String>,
    Form(request): Form<Range>,
) -> Response {
    let parsed = (
        parse_time(&request.start),
        parse_time(&request.end),
        parse_step(&request.step),
    );
    let (Ok(start), Ok(end), Ok(step)) = parsed else {
        return promql_failure("The start, end or step is not valid".to_string());
    };
    let times = match promql::steps(start, end, step) {
        Ok(times) => times,
        Err(message) => return promql_failure(message),
    };
    let metrics = app.engine.metrics(&org);
    let series = match promql::query(metrics.as_deref(), &request.query, &times).await {
        Ok(Output::Vector(series)) => series,
        Ok(Output::Scalar(values)) => vec![Series {
            labels: Labels::new(),
            values: values.into_iter().map(Some).collect(),
        }],
        Ok(Output::Text(_)) => return promql_failure("The result is a text".to_string()),
        Err(message) => return promql_failure(message),
    };
    let result = series.into_iter().map(|series| {
        let values = times.iter().zip(series.values);
        let values = values
            .filter_map(|(time, value)| Some(json!([*time as f64 / 1e6, format_value(value?)])));
        json!({ "metric": series.labels, "values": values.collect::<Vec<_>>() })
    });
    let result: Vec<Value> = result.collect();
    success(json!({ "resultType": "matrix", "result": result })).into_response()
}

/// The labels of the series that `match[]` selects, or of all series.
async fn selected(app: &App, org: &str, query: Option<String>) -> Result<Vec<Labels>, Failure> {
    let Some(metrics) = app.engine.metrics(org) else {
        return Ok(vec![]);
    };
    let pairs: Vec<(String, String)> = match Query::try_from_uri(
        &format!("/?{}", query.unwrap_or_default())
            .parse()
            .map_err(|_| bad_request("The query is not valid"))?,
    ) {
        Ok(Query(pairs)) => pairs,
        Err(error) => return Err(bad_request(error.to_string())),
    };
    let (mut matchers, mut start, mut end) = (vec![], i64::MIN, i64::MAX);
    for (name, value) in pairs {
        match name.as_str() {
            "match[]" => matchers.push(promql::parse_selector(&value).map_err(bad_request)?),
            "start" => start = parse_time(&value)?,
            "end" => end = parse_time(&value)?,
            _ => {}
        }
    }
    let summaries = metrics.summaries(start, end).await?;
    let mut found = BTreeSet::new();
    for summary in &summaries {
        let labels = parse_labels(summary);
        let is_match = |m| metrics::matches(m, &summary.name, &labels);
        if matchers.is_empty() || matchers.iter().any(is_match) {
            found.insert(labels);
        }
    }
    Ok(found.into_iter().collect())
}

async fn labels(
    State(app): State<App>,
    Path(org): Path<String>,
    RawQuery(query): RawQuery,
) -> Reply {
    let series = selected(&app, &org, query).await?;
    let names: BTreeSet<String> = series.into_iter().flat_map(Labels::into_keys).collect();
    Ok(success(json!(names)))
}

async fn label_values(
    State(app): State<App>,
    Path((org, name)): Path<(String, String)>,
    RawQuery(query): RawQuery,
) -> Reply {
    let series = selected(&app, &org, query).await?;
    let values = series
        .into_iter()
        .filter_map(|mut labels| labels.remove(&name));
    Ok(success(json!(values.collect::<BTreeSet<_>>())))
}

async fn series(
    State(app): State<App>,
    Path(org): Path<String>,
    RawQuery(query): RawQuery,
) -> Reply {
    Ok(success(json!(selected(&app, &org, query).await?)))
}

async fn metadata(State(app): State<App>, Path(org): Path<String>) -> Json<Value> {
    let descriptions = app
        .engine
        .metrics(&org)
        .as_deref()
        .map(Metrics::descriptions);
    let descriptions = descriptions
        .into_iter()
        .flatten()
        .map(|(name, description)| {
            let kind = description.kind.to_lowercase();
            (
                name,
                json!([{ "type": kind, "help": description.help, "unit": "" }]),
            )
        });
    success(descriptions.collect())
}

#[cfg(test)]
mod tests {
    use tower::ServiceExt;

    use super::*;

    #[tokio::test(flavor = "multi_thread")]
    async fn takes_requests_with_the_headers_of_vector() {
        let dir = tempfile::tempdir().unwrap();
        let config = Config::for_test(dir.path());
        let engine = Engine::open(config.clone()).await.unwrap();
        let router = router(engine.clone(), config);
        let send = async |uri: &str, encoding: Option<&str>, body: Vec<u8>| {
            let mut request = axum::http::Request::post(uri).header(
                header::AUTHORIZATION,
                format!("Basic {}", BASE64_STANDARD.encode("u:p")),
            );
            if let Some(encoding) = encoding {
                request = request.header(header::CONTENT_ENCODING, encoding);
            }
            let request = request.body(Body::from(body)).unwrap();
            router.clone().oneshot(request).await.unwrap().status()
        };
        let chunk = metrics::Chunk::for_test("m", [(now(), 1.0)].into_iter());
        let body = metrics::encode_for_test(&chunk);
        let uri = "/api/o/prometheus/api/v1/write";
        assert_eq!(
            send(uri, Some("snappy"), body).await,
            StatusCode::NO_CONTENT
        );
        assert!(engine.metrics("o").is_some());

        let body = br#"[{"n":1}]"#.to_vec();
        let packed = zstd::encode_all(&body[..], 1).unwrap();
        for (encoding, body) in [(None, body), (Some("zstd"), packed)] {
            assert_eq!(send("/api/o/s/_json", encoding, body).await, StatusCode::OK);
        }
        let logs = engine.log_stream("o", "s").unwrap();
        let records = Search::new(&logs, "", 0, i64::MAX).records(0, 10).await;
        assert_eq!(records.unwrap().len(), 2);
    }
}
