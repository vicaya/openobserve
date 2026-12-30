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

//! The two kinds of graphs: bars for counts, and lines for metrics.

use leptos::{ev::PointerEvent, prelude::*};
use wasm_bindgen::JsCast;

use crate::{
    query::{Histogram, Level, SECOND, axis_top, count, short},
    time,
};

const TIME_LABELS: i64 = 5;
/// There are no more colors that everyone can tell apart.
pub const MAX_LINES: usize = 8;

#[component]
fn Axes(top: f64, #[prop(optional)] bottom: f64, start: i64, end: i64) -> impl IntoView {
    let times = (0..TIME_LABELS).map(|i| {
        let time = start + (end - start) * i / (TIME_LABELS - 1);
        view! { <span>{time::on_axis(time * SECOND, end - start)}</span> }
    });
    view! {
        <div class="grid" aria-hidden="true">
            <span>{short(top)}</span>
            <span>{short((top + bottom) / 2.0)}</span>
            <span>{short(bottom)}</span>
        </div>
        <div class="times" aria-hidden="true">{times.collect_view()}</div>
    }
}

/// Keeps a tooltip at `percent` inside the graph.
fn tooltip_style(percent: f64) -> String {
    format!("left:{percent}%;transform:translateX(-{percent}%)")
}

/// Records over time. A click on a bar calls `on_pick` with the time range of the bar.
#[component]
pub fn Bars(
    #[prop(into)] histogram: Signal<Histogram>,
    on_pick: impl Fn(i64, i64) + Copy + Send + Sync + 'static,
) -> impl IntoView {
    let hovered = RwSignal::new(None::<usize>);
    let tooltip = move || {
        let index = hovered.get()?;
        let h = histogram.get();
        let bar = *h.bars.get(index)?;
        let percent = (index as f64 + 0.5) / h.bars.len() as f64 * 100.0;
        let levels = Level::ALL
            .into_iter()
            .filter(|level| bar[*level as usize] > 0.0);
        let levels = levels.map(|level| {
            view! {
                <div><i class=level.class()></i><b>{count(bar[level as usize])}</b> " " {level.name()}</div>
            }
        });
        Some(view! {
            <div class="tooltip" style=tooltip_style(percent)>
                <div>{time::full((h.start + h.step * index as i64) * SECOND)}</div>
                <div><b>{count(bar.iter().sum())}</b> " records"</div>
                {levels.collect_view()}
            </div>
        })
    };
    let plot = move || {
        let h = histogram.get();
        let sum = |bar: &[f64; 3]| bar.iter().sum::<f64>();
        let max = h.bars.iter().map(sum).fold(2.0, f64::max);
        let top = axis_top(max);
        let end = h.start + h.step * h.bars.len() as i64;
        let bars = h.bars.iter().enumerate().map(|(index, bar)| {
            let from = h.start + h.step * index as i64;
            let label = format!("{}: {} records", time::full(from * SECOND), count(sum(bar)));
            let parts = Level::ALL
                .into_iter()
                .rev()
                .filter(|level| bar[*level as usize] > 0.0);
            let parts = parts.map(|level| {
                let height = bar[level as usize] / top * 100.0;
                view! { <span class=level.class() style=format!("height:{height}%")></span> }
            });
            view! {
                <button
                    type="button"
                    aria-label=label
                    disabled=sum(bar) == 0.0
                    on:pointerenter=move |_| hovered.set(Some(index))
                    on:focus=move |_| hovered.set(Some(index))
                    on:blur=move |_| hovered.set(None)
                    on:click=move |_| on_pick(from * SECOND, (from + h.step) * SECOND)
                >
                    {parts.collect_view()}
                </button>
            }
        });
        view! {
            <Axes top start=h.start end />
            <div class="bars">{bars.collect_view()}</div>
        }
    };
    let legend = move || {
        let h = histogram.get();
        let is_split = h.total(Level::Error) + h.total(Level::Warning) > 0.0;
        let levels = Level::ALL.into_iter().map(|level| {
            view! { <span><i class=level.class()></i>{level.name()} " " <b>{count(h.total(level))}</b></span> }
        });
        is_split.then(|| view! { <div class="legend">{levels.collect_view()}</div> })
    };
    view! {
        <div class="chart" on:pointerleave=move |_| hovered.set(None)>{plot}{tooltip}</div>
        {legend}
    }
}

/// A small graph without axes, for a table row.
#[component]
pub fn Sparkline(histogram: Histogram) -> impl IntoView {
    let sums: Vec<f64> = histogram.bars.iter().map(|bar| bar.iter().sum()).collect();
    let max = sums.iter().copied().fold(1.0, f64::max);
    let bars = sums.into_iter().map(|sum| {
        view! { <span style=format!("height:{}%", sum / max * 100.0)></span> }
    });
    view! { <div class="sparkline" aria-hidden="true">{bars.collect_view()}</div> }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Line {
    pub name: String,
    /// Times in seconds
    pub points: Vec<(f64, f64)>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Lines {
    pub start: i64,
    pub end: i64,
    pub step: i64,
    pub lines: Vec<Line>,
}

impl Lines {
    /// The highest and lowest value of the axis, which always has the 0.
    fn axis(&self) -> (f64, f64) {
        let values = self
            .lines
            .iter()
            .flat_map(|line| &line.points)
            .map(|point| point.1);
        let (min, max) = values.fold((0f64, 0f64), |(min, max), v| (min.min(v), max.max(v)));
        let bottom = if min < 0.0 { -axis_top(-min) } else { 0.0 };
        let top = if max > 0.0 || min == 0.0 {
            axis_top(max)
        } else {
            0.0
        };
        (bottom, top)
    }

    fn path(&self, line: &Line, (bottom, top): (f64, f64)) -> String {
        let mut path = String::new();
        let mut previous = f64::NEG_INFINITY;
        for (time, value) in &line.points {
            let x = (time - self.start as f64) / (self.end - self.start) as f64 * 1000.0;
            let y = (top - value) / (top - bottom) * 100.0;
            // a gap in the data is a gap in the line
            let is_next = time - previous <= self.step as f64 * 1.5;
            if is_next {
                path.push_str(&format!("L{x:.1} {y:.2}"));
            } else {
                path.push_str(&format!("M{x:.1} {y:.2}h1"));
            }
            previous = *time;
        }
        path
    }
}

#[component]
pub fn LineChart(#[prop(into)] data: Signal<Lines>) -> impl IntoView {
    let hovered = RwSignal::new(None::<f64>);
    let on_move = move |event: PointerEvent| {
        let element = event
            .current_target()
            .and_then(|e| e.dyn_into::<web_sys::Element>().ok());
        let Some(area) = element.map(|element| element.get_bounding_client_rect()) else {
            return;
        };
        let x = (f64::from(event.client_x()) - area.left()) / area.width().max(1.0);
        hovered.set(Some(x.clamp(0.0, 1.0)));
    };
    let tooltip = move || {
        let x = hovered.get()?;
        let data = data.get();
        let (start, step) = (data.start as f64, data.step as f64);
        let time = start + ((data.end as f64 - start) * x / step).round() * step;
        let values = data.lines.iter().enumerate().filter_map(|(index, line)| {
            let distance = |point: &&(f64, f64)| (point.0 - time).abs();
            let nearest = line
                .points
                .iter()
                .min_by(|a, b| distance(a).total_cmp(&distance(b)))?;
            (distance(&nearest) <= step).then_some((index, line.name.clone(), nearest.1))
        });
        let values = values.map(|(index, name, value)| {
            view! { <div><i class=format!("line s{index}")></i><b>{short(value)}</b> " " {name}</div> }
        });
        let percent = ((time - start) / (data.end as f64 - start) * 100.0).clamp(0.0, 100.0);
        Some(view! {
            <div class="crosshair" style=format!("left:{percent}%")></div>
            <div class="tooltip" style=tooltip_style(percent)>
                <div>{time::full(time as i64 * SECOND)}</div>
                {values.collect_view()}
            </div>
        })
    };
    let plot = move || {
        let data = data.get();
        let axis = data.axis();
        let (bottom, top) = axis;
        let lines = data.lines.iter().take(MAX_LINES).enumerate();
        let lines = lines.map(|(index, line)| {
            view! { <path class=format!("s{index}") d=data.path(line, axis) /> }
        });
        view! {
            <Axes top bottom start=data.start end=data.end />
            <svg viewBox="0 0 1000 100" preserveAspectRatio="none" role="img" aria-label="Values over time">
                {lines.collect_view()}
            </svg>
        }
    };
    view! {
        <div class="chart" on:pointermove=on_move on:pointerleave=move |_| hovered.set(None)>
            {plot}
            {tooltip}
        </div>
    }
}
