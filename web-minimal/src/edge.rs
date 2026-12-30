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

//! Searches the logs of the small server in edge-server/, which understands the search itself.

use serde::Deserialize;
use serde_json::{Value, json};

use crate::{
    api::{PAGE_SIZE, Result, Search, encode, post, read},
    query::{self, Field, Histogram, SECOND},
};

pub fn filter(search: &str, _: &[Field]) -> String {
    search.to_string()
}

impl Search {
    fn path(&self) -> String {
        format!("/api/{}/_query", encode(&self.org))
    }

    pub async fn rows(&self, from: usize) -> Result<Vec<Value>> {
        #[derive(Deserialize)]
        struct Body {
            hits: Vec<Value>,
        }
        let query = json!({
            "stream": self.stream, "search": self.filter, "start": self.start, "end": self.end,
            "from": from, "size": PAGE_SIZE,
        });
        let body: Body = read(post(&self.path()).json(&query)?.send().await?).await?;
        Ok(body.hits)
    }

    pub async fn histogram(&self) -> Result<Histogram> {
        #[derive(Deserialize)]
        struct Body {
            counts: Vec<(i64, Option<String>, f64)>,
        }
        let step = query::step_seconds(self.start, self.end);
        let query = json!({
            "stream": self.stream, "search": self.filter, "start": self.start, "end": self.end,
            "step": step, "by": self.level,
        });
        let body: Body = read(post(&self.path()).json(&query)?.send().await?).await?;
        let mut histogram = Histogram::new(self.start, self.end, step);
        for (time, level, count) in body.counts {
            histogram.add(time / SECOND, level.as_deref(), count);
        }
        Ok(histogram)
    }
}
