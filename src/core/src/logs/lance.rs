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

//! Prototype: sends the one stream that `ZO_LANCE_STREAM` names to a Lance table.

use config::{
    HISTOGRAM_BREAKDOWN_FIELDS, SQL_FULL_TEXT_SEARCH_FIELDS, TIMESTAMP_COL_NAME, get_config,
    meta::self_reporting::usage::RequestStats,
};
use infra::errors::{Error, Result};
use lance_store::{LanceStore, Row};
use serde_json::Value;
use tokio::sync::OnceCell;

use crate::ingestion::entries_request_stats;

/// Set by the sender, so that a record that it sends again is stored once.
const ID_FIELD: &str = "event_id";

static STORE: OnceCell<LanceStore> = OnceCell::const_new();

pub(super) fn is_lance_stream(org_id: &str, stream_name: &str) -> bool {
    get_config().common.lance_stream.split_once('/') == Some((org_id, stream_name))
}

/// Returns after the records are durable.
pub(super) async fn write(entries: &[ingester::Entry]) -> Result<RequestStats> {
    let rows: Vec<Row> = entries
        .iter()
        .flat_map(|entry| entry.data.iter())
        .map(|record| to_row(record))
        .collect();
    let written = async { store().await?.append(&rows).await }.await;
    if let Err(e) = written {
        log::error!("[LANCE] write error: {e}");
        return Err(Error::IngestionError(e.to_string()));
    }
    Ok(entries_request_stats(entries))
}

async fn store() -> std::result::Result<&'static LanceStore, lance_store::Error> {
    STORE
        .get_or_try_init(|| async {
            let common = &get_config().common;
            let table = format!("{}lance/{}", common.data_dir, common.lance_stream);
            LanceStore::open(&table).await
        })
        .await
}

fn to_row(record: &Value) -> Row {
    let text: Vec<&str> = SQL_FULL_TEXT_SEARCH_FIELDS
        .iter()
        .filter_map(|field| record.get(field)?.as_str())
        .collect();
    let level = HISTOGRAM_BREAKDOWN_FIELDS
        .iter()
        .find_map(|field| record.get(field)?.as_str());
    let id = record.get(ID_FIELD).and_then(Value::as_str);
    Row {
        id: id.map_or_else(config::ider::uuid, str::to_string),
        timestamp: record
            .get(TIMESTAMP_COL_NAME)
            .and_then(Value::as_i64)
            .unwrap_or_default(),
        text: text.join("\n"),
        level: level.map(str::to_string),
        source: record.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn test_to_row_searches_only_the_full_text_fields() {
        let row =
            to_row(&json!({"_timestamp": 7, "message": "disk full", "host": "a", "level": "warn"}));
        assert_eq!((row.timestamp, row.text.as_str()), (7, "disk full"));
        assert_eq!(row.level.as_deref(), Some("warn"));
        assert!(!row.id.is_empty());
        assert!(row.source.contains("\"host\":\"a\""));
    }
}
