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

//! Times in the time zone of the browser.

use js_sys::Date;
use wasm_bindgen::JsValue;

use crate::query::SECOND;

const MONTHS: [&str; 12] = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];

fn date(time: i64) -> Date {
    Date::new(&JsValue::from_f64((time / 1000) as f64))
}

fn clock(date: &Date) -> String {
    format!("{:02}:{:02}", date.get_hours(), date.get_minutes())
}

fn day(date: &Date) -> String {
    format!(
        "{} {}",
        MONTHS[date.get_month() as usize % 12],
        date.get_date()
    )
}

/// Such as "Dec 30 04:15:07.123".
pub fn full(time: i64) -> String {
    let d = date(time);
    let (seconds, millis) = (d.get_seconds(), d.get_milliseconds());
    format!("{} {}:{seconds:02}.{millis:03}", day(&d), clock(&d))
}

/// Only what is needed to tell apart the times of one axis.
pub fn on_axis(time: i64, range_seconds: i64) -> String {
    let d = date(time);
    match range_seconds {
        ..=300 => format!("{}:{:02}", clock(&d), d.get_seconds()),
        301..=86_400 => clock(&d),
        86_401..=259_200 => format!("{} {}", day(&d), clock(&d)),
        _ => day(&d),
    }
}

/// The value of a `datetime-local` input.
pub fn to_input(time: i64) -> String {
    let d = date(time);
    let (year, month) = (d.get_full_year(), d.get_month() + 1);
    let day = d.get_date();
    format!(
        "{year:04}-{month:02}-{day:02}T{}:{:02}",
        clock(&d),
        d.get_seconds()
    )
}

pub fn from_input(text: &str) -> Option<i64> {
    let millis = Date::parse(text);
    millis.is_finite().then_some(millis as i64 * 1000)
}

pub fn ago(time: i64, now: i64) -> String {
    match (now - time) / SECOND {
        ..60 => "just now".to_string(),
        seconds @ 60..3600 => format!("{} min ago", seconds / 60),
        seconds @ 3600..172_800 => format!("{} h ago", seconds / 3600),
        seconds => format!("{} days ago", seconds / 86_400),
    }
}
