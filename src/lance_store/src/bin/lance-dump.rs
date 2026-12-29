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

//! Prints the JSON of every record of a table, or only of those that match a search.
//! The server must be stopped, because opening the table takes it over.

use lance_store::LanceStore;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let uri = args.next().ok_or("usage: lance-dump TABLE [WORDS]")?;
    let store = LanceStore::open(&uri).await?;
    let records = match args.next() {
        Some(words) => store.search(&words, None).await?,
        None => store.sources().await?,
    };
    for record in records {
        println!("{record}");
    }
    Ok(())
}
