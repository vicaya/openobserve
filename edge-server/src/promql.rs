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

//! Evaluates PromQL. All steps of a range query are computed at once: a series has one optional
//! value per step.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    time::{Duration, SystemTime},
};

use promql_parser::{
    label::{Labels as Names, Matchers},
    parser::{
        AggregateExpr, AtModifier, BinaryExpr, Call, Expr, LabelModifier, Offset,
        VectorMatchCardinality, VectorSelector, token,
    },
};

use crate::metrics::{Labels, Metrics, Sample};

const LOOKBACK: i64 = 5 * 60 * 1_000_000;
const NAME: &str = "__name__";
/// The value with which Prometheus ends a series.
const STALE: u64 = 0x7ff0_0000_0000_0002;
const MAX_STEPS: usize = 11_000;

type Result<T> = std::result::Result<T, String>;

#[derive(Clone, Debug, PartialEq)]
pub struct Series {
    pub labels: Labels,
    pub values: Vec<Option<f64>>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Output {
    Scalar(Vec<f64>),
    Vector(Vec<Series>),
    Text(String),
}

type Raw = Vec<(Labels, Vec<Sample>)>;

/// The samples that each selector of a query needs.
#[derive(Default)]
struct Loaded(HashMap<*const VectorSelector, Raw>);

// SAFETY: the addresses are only compared, never followed
unsafe impl Send for Loaded {}
unsafe impl Sync for Loaded {}

fn micros(duration: Duration) -> i64 {
    duration.as_micros() as i64
}

pub fn steps(start: i64, end: i64, step: i64) -> Result<Vec<i64>> {
    if step <= 0 || end < start {
        return Err("The end must be after the start, and the step greater than 0".to_string());
    }
    if (end - start) / step >= MAX_STEPS as i64 {
        return Err(format!("More than {MAX_STEPS} steps. Choose a longer step"));
    }
    Ok((0..=(end - start) / step)
        .map(|n| start + n * step)
        .collect())
}

/// The times at which a selector or subquery is evaluated.
fn shift(times: &[i64], offset: &Option<Offset>, at: &Option<AtModifier>) -> Vec<i64> {
    let since_epoch = |time: &SystemTime| {
        time.duration_since(SystemTime::UNIX_EPOCH)
            .map_or_else(|before| -micros(before.duration()), micros)
    };
    let fixed = at.as_ref().map(|at| match at {
        AtModifier::Start => times[0],
        AtModifier::End => times[times.len() - 1],
        AtModifier::At(time) => since_epoch(time),
    });
    let offset = match offset {
        Some(Offset::Pos(offset)) => -micros(*offset),
        Some(Offset::Neg(offset)) => micros(*offset),
        None => 0,
    };
    let times = times.iter();
    times.map(|time| fixed.unwrap_or(*time) + offset).collect()
}

/// The times of a subquery, which are multiples of its step, for all of `times` together.
fn subquery_times(times: &[i64], range: Duration, step: Option<Duration>) -> Result<Vec<i64>> {
    let step = step.map_or(60_000_000, micros).max(1000);
    let start = times.iter().min().unwrap_or(&0) - micros(range);
    let end = *times.iter().max().unwrap_or(&0);
    let start = (start.div_euclid(step) + 1) * step;
    match end < start {
        true => Ok(vec![]),
        false => steps(start, end, step),
    }
}

type Needed<'a> = Vec<(&'a VectorSelector, i64, i64)>;

fn collect<'a>(expr: &'a Expr, times: &[i64], needed: &mut Needed<'a>) -> Result<()> {
    if times.is_empty() {
        return Ok(());
    }
    let mut select = |selector: &'a VectorSelector, range: i64| {
        let times = shift(times, &selector.offset, &selector.at);
        let start = times.iter().min().unwrap_or(&0) - range;
        needed.push((selector, start + 1, *times.iter().max().unwrap_or(&0)));
    };
    match expr {
        Expr::VectorSelector(selector) => select(selector, LOOKBACK),
        Expr::MatrixSelector(matrix) => select(&matrix.vs, micros(matrix.range)),
        Expr::Subquery(subquery) => {
            let times = shift(times, &subquery.offset, &subquery.at);
            let times = subquery_times(&times, subquery.range, subquery.step)?;
            collect(&subquery.expr, &times, needed)?;
        }
        Expr::Paren(paren) => collect(&paren.expr, times, needed)?,
        Expr::Unary(unary) => collect(&unary.expr, times, needed)?,
        Expr::Binary(binary) => {
            collect(&binary.lhs, times, needed)?;
            collect(&binary.rhs, times, needed)?;
        }
        Expr::Aggregate(aggregate) => {
            collect(&aggregate.expr, times, needed)?;
            if let Some(param) = &aggregate.param {
                collect(param, times, needed)?;
            }
        }
        Expr::Call(call) => {
            for argument in &call.args.args {
                collect(argument, times, needed)?;
            }
        }
        _ => {}
    }
    Ok(())
}

pub async fn query(metrics: Option<&Metrics>, query: &str, times: &[i64]) -> Result<Output> {
    let expr = promql_parser::parser::parse(query)?;
    let mut loaded = Loaded::default();
    let mut needed = vec![];
    collect(&expr, times, &mut needed)?;
    if let Some(metrics) = metrics {
        for (selector, start, end) in needed {
            let matchers = with_name(selector);
            let series = metrics.select(&matchers, start, end).await;
            loaded
                .0
                .insert(selector, series.map_err(|e| e.to_string())?);
        }
    }
    match eval(&expr, times, &loaded)? {
        // several series can end up with the same labels, such as for `rate({job="a"}[5m])`
        Output::Vector(series) => Ok(Output::Vector(unique(series)?)),
        output => Ok(output),
    }
}

/// The parser keeps the name of the metric apart from the other matchers.
fn with_name(selector: &VectorSelector) -> Matchers {
    use promql_parser::label::{MatchOp, Matcher};
    let mut matchers = selector.matchers.clone();
    if let Some(name) = &selector.name {
        matchers
            .matchers
            .push(Matcher::new(MatchOp::Equal, NAME, name));
    }
    matchers
}

pub fn parse_selector(text: &str) -> Result<Matchers> {
    match promql_parser::parser::parse(text)? {
        Expr::VectorSelector(selector) => Ok(with_name(&selector)),
        _ => Err(format!("{text} does not select series")),
    }
}

fn unique(series: Vec<Series>) -> Result<Vec<Series>> {
    let mut merged: BTreeMap<Labels, Vec<Option<f64>>> = BTreeMap::new();
    let mut order = vec![];
    for Series { labels, values } in series {
        let Some(known) = merged.get_mut(&labels) else {
            order.push(labels.clone());
            merged.insert(labels, values);
            continue;
        };
        for (known, value) in known.iter_mut().zip(values) {
            if known.is_some() && value.is_some() {
                return Err("The result has several series with the same labels".to_string());
            }
            *known = known.or(value);
        }
    }
    let series = order.into_iter().filter_map(|labels| {
        let values = merged.remove(&labels)?;
        values
            .iter()
            .any(Option::is_some)
            .then_some(Series { labels, values })
    });
    Ok(series.collect())
}

fn eval(expr: &Expr, times: &[i64], loaded: &Loaded) -> Result<Output> {
    match expr {
        Expr::NumberLiteral(number) => Ok(Output::Scalar(vec![number.val; times.len()])),
        Expr::StringLiteral(text) => Ok(Output::Text(text.val.clone())),
        Expr::Paren(paren) => eval(&paren.expr, times, loaded),
        Expr::Unary(unary) => Ok(match eval(&unary.expr, times, loaded)? {
            Output::Scalar(values) => Output::Scalar(values.iter().map(|value| -value).collect()),
            Output::Vector(series) => Output::Vector(map(series, |value| -value)),
            Output::Text(_) => return Err("A text cannot be negative".to_string()),
        }),
        Expr::VectorSelector(selector) => Ok(Output::Vector(instant(selector, times, loaded))),
        Expr::Binary(binary) => eval_binary(binary, times, loaded),
        Expr::Aggregate(aggregate) => eval_aggregate(aggregate, times, loaded),
        Expr::Call(call) => eval_call(call, times, loaded),
        Expr::MatrixSelector(_) | Expr::Subquery(_) => {
            Err("A range such as [5m] is only allowed inside a function".to_string())
        }
        Expr::Extension(_) => Err("This expression is not supported".to_string()),
    }
}

fn vector(expr: &Expr, times: &[i64], loaded: &Loaded) -> Result<Vec<Series>> {
    match eval(expr, times, loaded)? {
        Output::Vector(series) => Ok(series),
        _ => Err("Series are expected here, not a number or text".to_string()),
    }
}

fn scalar(expr: &Expr, times: &[i64], loaded: &Loaded) -> Result<Vec<f64>> {
    match eval(expr, times, loaded)? {
        Output::Scalar(values) => Ok(values),
        _ => Err("A number is expected here".to_string()),
    }
}

fn text(expr: &Expr) -> Result<String> {
    match eval(expr, &[], &Loaded::default())? {
        Output::Text(text) => Ok(text),
        _ => Err("A text is expected here".to_string()),
    }
}

fn is_stale(value: f64) -> bool {
    value.to_bits() == STALE
}

/// The newest sample that is not older than the lookback, for each time.
fn newest(samples: &[Sample], times: &[i64]) -> Vec<Option<Sample>> {
    let newest = times.iter().map(|time| {
        let end = samples.partition_point(|(t, _)| t <= time);
        let sample = *samples.get(end.checked_sub(1)?)?;
        (sample.0 > time - LOOKBACK && !is_stale(sample.1)).then_some(sample)
    });
    newest.collect()
}

fn instant(selector: &VectorSelector, times: &[i64], loaded: &Loaded) -> Vec<Series> {
    let times = shift(times, &selector.offset, &selector.at);
    let raw = loaded.0.get(&std::ptr::from_ref(selector));
    let series = raw.into_iter().flatten().map(|(labels, samples)| {
        let newest = newest(samples, &times).into_iter();
        Series {
            labels: labels.clone(),
            values: newest
                .map(|sample| sample.map(|(_, value)| value))
                .collect(),
        }
    });
    series.collect()
}

fn map(mut series: Vec<Series>, f: impl Fn(f64) -> f64) -> Vec<Series> {
    for series in &mut series {
        series.labels.remove(NAME);
        series
            .values
            .iter_mut()
            .for_each(|value| *value = value.map(&f));
    }
    series
}

/// The start of a range, its end, and the samples after the start.
struct Window<'a> {
    start: i64,
    end: i64,
    samples: &'a [Sample],
}

/// Applies a function to the samples of a range before each time.
fn over_ranges(
    expr: &Expr,
    times: &[i64],
    loaded: &Loaded,
    f: impl Fn(&Window) -> Option<f64>,
) -> Result<Vec<Series>> {
    let empty = vec![];
    let evaluated: Raw;
    let (raw, range, times) = match expr {
        Expr::Paren(paren) => return over_ranges(&paren.expr, times, loaded, f),
        Expr::MatrixSelector(matrix) => {
            let raw = loaded
                .0
                .get(&std::ptr::from_ref(&matrix.vs))
                .unwrap_or(&empty);
            let times = shift(times, &matrix.vs.offset, &matrix.vs.at);
            (raw, micros(matrix.range), times)
        }
        Expr::Subquery(subquery) => {
            let times = shift(times, &subquery.offset, &subquery.at);
            let inner = subquery_times(&times, subquery.range, subquery.step)?;
            let series = vector(&subquery.expr, &inner, loaded)?;
            let series = series.into_iter().map(|Series { labels, values }| {
                let samples = inner.iter().zip(values);
                let samples = samples.filter_map(|(time, value)| Some((*time, value?)));
                (labels, samples.collect())
            });
            evaluated = series.collect();
            (&evaluated, micros(subquery.range), times)
        }
        _ => return Err("A range such as [5m] is expected here".to_string()),
    };
    let series = raw.iter().map(|(labels, samples)| {
        let samples: Vec<Sample> = samples.iter().copied().filter(|s| !is_stale(s.1)).collect();
        let values = times.iter().map(|time| {
            let first = samples.partition_point(|(t, _)| *t <= time - range);
            let last = samples.partition_point(|(t, _)| t <= time);
            f(&Window {
                start: time - range,
                end: *time,
                samples: &samples[first.min(last)..last],
            })
        });
        let mut labels = labels.clone();
        labels.remove(NAME);
        Series {
            values: values.collect(),
            labels,
        }
    });
    Ok(series.collect())
}

/// What `increase` and `delta` return: the change over the whole range, although the samples
/// do not reach up to its ends. This follows Prometheus.
fn extrapolated(window: &Window, is_counter: bool) -> Option<f64> {
    let [first, .., last] = window.samples else {
        return None;
    };
    let mut change = last.1 - first.1;
    if is_counter {
        let resets = window
            .samples
            .windows(2)
            .filter(|pair| pair[1].1 < pair[0].1);
        change += resets.map(|pair| pair[0].1).sum::<f64>();
    }
    let seconds = |micros: i64| micros as f64 / 1e6;
    let sampled = seconds(last.0 - first.0);
    let average = sampled / (window.samples.len() - 1) as f64;
    let mut to_start = seconds(first.0 - window.start);
    let mut to_end = seconds(window.end - last.0);
    if to_start >= average * 1.1 {
        to_start = average / 2.0;
    }
    if is_counter && change > 0.0 && first.1 >= 0.0 {
        // a counter does not start below zero
        to_start = to_start.min(sampled * (first.1 / change));
    }
    if to_end >= average * 1.1 {
        to_end = average / 2.0;
    }
    Some(change * ((sampled + to_start + to_end) / sampled))
}

/// The slope per second and the value at `at` of the line that fits best.
fn fit_line(samples: &[Sample], at: i64) -> Option<(f64, f64)> {
    if samples.len() < 2 {
        return None;
    }
    let count = samples.len() as f64;
    let points = || samples.iter().map(|(t, v)| ((t - at) as f64 / 1e6, *v));
    let mean_x = points().map(|(x, _)| x).sum::<f64>() / count;
    let mean_y = points().map(|(_, y)| y).sum::<f64>() / count;
    let covariance: f64 = points().map(|(x, y)| (x - mean_x) * (y - mean_y)).sum();
    let variance: f64 = points().map(|(x, _)| (x - mean_x).powi(2)).sum();
    let slope = covariance / variance;
    Some((slope, mean_y - slope * mean_x))
}

fn variance(values: &[f64]) -> f64 {
    let mean = values.iter().sum::<f64>() / values.len() as f64;
    values.iter().map(|v| (v - mean).powi(2)).sum::<f64>() / values.len() as f64
}

fn quantile(q: f64, values: &[f64]) -> f64 {
    if values.is_empty() || q.is_nan() {
        return f64::NAN;
    }
    if !(0.0..=1.0).contains(&q) {
        return if q < 0.0 {
            f64::NEG_INFINITY
        } else {
            f64::INFINITY
        };
    }
    let mut values = values.to_vec();
    values.sort_by(f64::total_cmp);
    let rank = q * (values.len() - 1) as f64;
    let (low, high) = (rank.floor() as usize, rank.ceil() as usize);
    let weight = rank - rank.floor();
    values[low] * (1.0 - weight) + values[high] * weight
}

/// Like the maximum in Prometheus, which a NaN only wins without other values.
fn extreme(values: &[f64], is_better: fn(&f64, &f64) -> bool) -> f64 {
    let values = values.iter().copied();
    let best = values.reduce(|a, b| {
        if a.is_nan() || is_better(&b, &a) {
            b
        } else {
            a
        }
    });
    best.unwrap_or(f64::NAN)
}

fn summarize(name: &str, values: &[f64]) -> Option<f64> {
    let count = values.len() as f64;
    if values.is_empty() {
        return None;
    }
    Some(match name {
        "sum" => values.iter().sum(),
        "avg" => values.iter().sum::<f64>() / count,
        "count" => count,
        "min" => extreme(values, f64::lt),
        "max" => extreme(values, f64::gt),
        "stddev" => variance(values).sqrt(),
        "stdvar" => variance(values),
        "group" | "present" => 1.0,
        "last" => values[values.len() - 1],
        _ => return None,
    })
}

fn range_function(name: &str, window: &Window, number: f64) -> Option<f64> {
    let samples = window.samples;
    let pairs = || samples.windows(2);
    let values = || {
        samples
            .iter()
            .map(|(_, value)| *value)
            .collect::<Vec<f64>>()
    };
    let range = (window.end - window.start) as f64 / 1e6;
    match name {
        "increase" => extrapolated(window, true),
        "rate" => extrapolated(window, true).map(|change| change / range),
        "delta" => extrapolated(window, false),
        "irate" | "idelta" => {
            let [.., (t1, v1), (t2, v2)] = samples else {
                return None;
            };
            let change = if name == "irate" && v2 < v1 {
                *v2
            } else {
                v2 - v1
            };
            Some(match name {
                "irate" => change / ((t2 - t1) as f64 / 1e6),
                _ => change,
            })
        }
        "resets" if !samples.is_empty() => {
            Some(pairs().filter(|pair| pair[1].1 < pair[0].1).count() as f64)
        }
        "changes" if !samples.is_empty() => {
            let is_change = |pair: &&[Sample]| {
                pair[1].1 != pair[0].1 && !(pair[1].1.is_nan() && pair[0].1.is_nan())
            };
            Some(pairs().filter(is_change).count() as f64)
        }
        "deriv" => fit_line(samples, window.end).map(|(slope, _)| slope),
        "predict_linear" => {
            fit_line(samples, window.end).map(|(slope, value)| value + slope * number)
        }
        "quantile_over_time" if !samples.is_empty() => Some(quantile(number, &values())),
        name => summarize(name.strip_suffix("_over_time")?, &values()),
    }
}

fn math_function(name: &str) -> Option<fn(f64) -> f64> {
    Some(match name {
        "abs" => f64::abs,
        "ceil" => f64::ceil,
        "floor" => f64::floor,
        "exp" => f64::exp,
        "ln" => f64::ln,
        "log2" => f64::log2,
        "log10" => f64::log10,
        "sqrt" => f64::sqrt,
        "sgn" => |value| {
            if value == 0.0 || value.is_nan() {
                value
            } else {
                value.signum()
            }
        },
        _ => return None,
    })
}

/// Applies a function to each value and the numbers of its step.
fn with_numbers(
    call: &Call,
    times: &[i64],
    loaded: &Loaded,
    f: impl Fn(f64, &[f64]) -> f64,
) -> Result<Output> {
    let arguments = &call.args.args;
    let mut series = vector(&arguments[0], times, loaded)?;
    let numbers: Result<Vec<Vec<f64>>> = arguments[1..]
        .iter()
        .map(|argument| scalar(argument, times, loaded))
        .collect();
    let numbers = numbers?;
    for series in &mut series {
        series.labels.remove(NAME);
        for (step, value) in series.values.iter_mut().enumerate() {
            let numbers: Vec<f64> = numbers.iter().map(|numbers| numbers[step]).collect();
            *value = value.map(|value| f(value, &numbers));
        }
    }
    Ok(Output::Vector(series))
}

fn eval_call(call: &Call, times: &[i64], loaded: &Loaded) -> Result<Output> {
    let name = call.func.name;
    let arguments = &call.args.args;
    if let Some(f) = math_function(name) {
        return Ok(Output::Vector(map(
            vector(&arguments[0], times, loaded)?,
            f,
        )));
    }
    let seconds = || times.iter().map(|time| *time as f64 / 1e6);
    match name {
        "time" => Ok(Output::Scalar(seconds().collect())),
        "vector" => {
            let values = scalar(&arguments[0], times, loaded)?;
            Ok(Output::Vector(vec![Series {
                labels: Labels::new(),
                values: values.into_iter().map(Some).collect(),
            }]))
        }
        "scalar" => {
            let series = vector(&arguments[0], times, loaded)?;
            let values = (0..times.len()).map(|step| {
                let mut values = series.iter().filter_map(|series| series.values[step]);
                values
                    .next()
                    .filter(|_| values.next().is_none())
                    .unwrap_or(f64::NAN)
            });
            Ok(Output::Scalar(values.collect()))
        }
        "timestamp" => timestamp(&arguments[0], times, loaded),
        "round" => with_numbers(call, times, loaded, |value, numbers| {
            let unit = numbers.first().unwrap_or(&1.0);
            (value / unit + 0.5).floor() * unit
        }),
        "clamp" => with_numbers(call, times, loaded, |value, n| value.max(n[0]).min(n[1])),
        "clamp_min" => with_numbers(call, times, loaded, |value, n| value.max(n[0])),
        "clamp_max" => with_numbers(call, times, loaded, |value, n| value.min(n[0])),
        "absent" => {
            let series = vector(&arguments[0], times, loaded)?;
            Ok(absent(&arguments[0], &series, times.len()))
        }
        "absent_over_time" => {
            let series = over_ranges(&arguments[0], times, loaded, |window| {
                window.samples.first().map(|(_, value)| *value)
            })?;
            Ok(absent(&arguments[0], &series, times.len()))
        }
        "sort" | "sort_desc" => {
            let mut series = vector(&arguments[0], times, loaded)?;
            series.sort_by(|a, b| {
                let last = |series: &Series| series.values.last().copied().flatten();
                let (a, b) = (last(a).unwrap_or(f64::NAN), last(b).unwrap_or(f64::NAN));
                if name == "sort" {
                    a.total_cmp(&b)
                } else {
                    b.total_cmp(&a)
                }
            });
            Ok(Output::Vector(series))
        }
        "histogram_quantile" => {
            let q = scalar(&arguments[0], times, loaded)?;
            Ok(Output::Vector(histogram_quantile(
                &q,
                vector(&arguments[1], times, loaded)?,
            )))
        }
        "label_replace" => label_replace(arguments, times, loaded),
        "label_join" => {
            let mut series = vector(&arguments[0], times, loaded)?;
            let (target, separator) = (text(&arguments[1])?, text(&arguments[2])?);
            let sources: Result<Vec<String>> = arguments[3..].iter().map(|a| text(a)).collect();
            let sources = sources?;
            for series in &mut series {
                let values = sources
                    .iter()
                    .map(|source| series.labels.get(source).map_or("", String::as_str));
                let joined = values.collect::<Vec<_>>().join(&separator);
                set_label(&mut series.labels, &target, joined);
            }
            Ok(Output::Vector(series))
        }
        _ => eval_range_call(call, times, loaded),
    }
}

fn eval_range_call(call: &Call, times: &[i64], loaded: &Loaded) -> Result<Output> {
    let name = call.func.name;
    let supported = [
        "increase",
        "rate",
        "delta",
        "irate",
        "idelta",
        "resets",
        "changes",
        "deriv",
        "predict_linear",
        "quantile_over_time",
        "sum_over_time",
        "avg_over_time",
        "count_over_time",
        "min_over_time",
        "max_over_time",
        "stddev_over_time",
        "stdvar_over_time",
        "present_over_time",
        "last_over_time",
    ];
    if !supported.contains(&name) {
        return Err(format!("The function {name} is not supported"));
    }
    let arguments = &call.args.args;
    let (range, number) = match (name, arguments.as_slice()) {
        ("quantile_over_time", [number, range]) => (range, Some(number)),
        (_, [range, number]) => (range, Some(number)),
        (_, [range]) => (range, None),
        _ => {
            return Err(format!(
                "The function {name} has a wrong number of arguments"
            ));
        }
    };
    let number = match number {
        Some(number) => scalar(number, times, loaded)?.first().copied(),
        None => None,
    };
    let number = number.unwrap_or(f64::NAN);
    let series = over_ranges(range, times, loaded, |window| {
        range_function(name, window, number)
    })?;
    Ok(Output::Vector(series))
}

fn timestamp(argument: &Expr, times: &[i64], loaded: &Loaded) -> Result<Output> {
    let Expr::VectorSelector(selector) = argument else {
        let mut series = vector(argument, times, loaded)?;
        for series in &mut series {
            series.labels.remove(NAME);
            for (value, time) in series.values.iter_mut().zip(times) {
                *value = value.map(|_| *time as f64 / 1e6);
            }
        }
        return Ok(Output::Vector(series));
    };
    let times = shift(times, &selector.offset, &selector.at);
    let raw = loaded.0.get(&std::ptr::from_ref(selector));
    let series = raw.into_iter().flatten().map(|(labels, samples)| {
        let mut labels = labels.clone();
        labels.remove(NAME);
        let newest = newest(samples, &times).into_iter();
        Series {
            labels,
            values: newest.map(|sample| Some(sample?.0 as f64 / 1e6)).collect(),
        }
    });
    Ok(Output::Vector(series.collect()))
}

fn absent(argument: &Expr, series: &[Series], steps: usize) -> Output {
    use promql_parser::label::MatchOp;
    let selector = match argument {
        Expr::VectorSelector(selector) => Some(selector),
        Expr::MatrixSelector(matrix) => Some(&matrix.vs),
        _ => None,
    };
    let matchers = selector
        .iter()
        .flat_map(|selector| &selector.matchers.matchers);
    let equal = matchers.filter(|m| matches!(m.op, MatchOp::Equal) && m.name != NAME);
    let labels = equal.map(|m| (m.name.clone(), m.value.clone())).collect();
    let values = (0..steps).map(|step| {
        let is_absent = series.iter().all(|series| series.values[step].is_none());
        is_absent.then_some(1.0)
    });
    Output::Vector(vec![Series {
        labels,
        values: values.collect(),
    }])
}

fn set_label(labels: &mut Labels, name: &str, value: String) {
    match value.is_empty() {
        true => labels.remove(name),
        false => labels.insert(name.to_string(), value),
    };
}

fn label_replace(arguments: &[Box<Expr>], times: &[i64], loaded: &Loaded) -> Result<Output> {
    let mut series = vector(&arguments[0], times, loaded)?;
    let (target, replacement) = (text(&arguments[1])?, text(&arguments[2])?);
    let (source, pattern) = (text(&arguments[3])?, text(&arguments[4])?);
    let pattern = regex::Regex::new(&format!("^(?s:{pattern})$")).map_err(|e| e.to_string())?;
    for series in &mut series {
        let value = series.labels.get(&source).cloned().unwrap_or_default();
        if let Some(captures) = pattern.captures(&value) {
            let mut replaced = String::new();
            captures.expand(&replacement, &mut replaced);
            set_label(&mut series.labels, &target, replaced);
        }
    }
    Ok(Output::Vector(series))
}

fn histogram_quantile(q: &[f64], series: Vec<Series>) -> Vec<Series> {
    type Buckets = Vec<(f64, Vec<Option<f64>>)>;
    let mut histograms: BTreeMap<Labels, Buckets> = BTreeMap::new();
    for Series { mut labels, values } in series {
        labels.remove(NAME);
        let bound = labels.remove("le").and_then(|le| le.parse::<f64>().ok());
        if let Some(bound) = bound {
            histograms.entry(labels).or_default().push((bound, values));
        }
    }
    let series = histograms.into_iter().map(|(labels, mut buckets)| {
        buckets.sort_by(|a, b| a.0.total_cmp(&b.0));
        let values = q.iter().enumerate().map(|(step, q)| {
            let buckets = buckets.iter();
            let buckets = buckets.filter_map(|(bound, values)| Some((*bound, values[step]?)));
            bucket_quantile(*q, &buckets.collect::<Vec<_>>())
        });
        Series {
            values: values.collect(),
            labels,
        }
    });
    series.collect()
}

fn bucket_quantile(q: f64, buckets: &[(f64, f64)]) -> Option<f64> {
    let (last, total) = *buckets.last()?;
    if last != f64::INFINITY || buckets.len() < 2 || total == 0.0 || q.is_nan() {
        return Some(f64::NAN);
    }
    if !(0.0..=1.0).contains(&q) {
        return Some(if q < 0.0 {
            f64::NEG_INFINITY
        } else {
            f64::INFINITY
        });
    }
    let rank = q * total;
    let index = buckets.iter().position(|(_, count)| *count >= rank)?;
    if index == buckets.len() - 1 {
        return Some(buckets[index - 1].0);
    }
    let (bound, count) = buckets[index];
    let (start, before) = match index {
        0 if bound <= 0.0 => return Some(bound),
        0 => (0.0, 0.0),
        _ => buckets[index - 1],
    };
    Some(start + (bound - start) * ((rank - before) / (count - before)))
}

/// The labels by which series are grouped or matched.
fn key(labels: &Labels, names: &Names, include: bool) -> Labels {
    let is_listed = |name: &String| names.labels.iter().any(|listed| listed == name);
    let labels = labels.iter();
    let labels = labels.filter(|(name, _)| match include {
        true => is_listed(name),
        false => !is_listed(name) && *name != NAME,
    });
    labels
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect()
}

fn modifier_key(labels: &Labels, modifier: Option<&LabelModifier>, default: bool) -> Labels {
    match modifier {
        Some(LabelModifier::Include(names)) => key(labels, names, true),
        Some(LabelModifier::Exclude(names)) => key(labels, names, false),
        None => key(labels, &Names::new(vec![]), !default),
    }
}

fn eval_aggregate(aggregate: &AggregateExpr, times: &[i64], loaded: &Loaded) -> Result<Output> {
    let series = vector(&aggregate.expr, times, loaded)?;
    let mut groups: BTreeMap<Labels, Vec<Series>> = BTreeMap::new();
    for series in series {
        let key = modifier_key(&series.labels, aggregate.modifier.as_ref(), false);
        groups.entry(key).or_default().push(series);
    }
    let name = aggregate.op.to_string();
    let number = |step: usize, numbers: &Option<Vec<f64>>| {
        numbers.as_ref().map_or(f64::NAN, |numbers| numbers[step])
    };
    let numbers = match (&aggregate.param, name.as_str()) {
        (Some(param), "topk" | "bottomk" | "quantile") => Some(scalar(param, times, loaded)?),
        _ => None,
    };
    let mut result = vec![];
    for (labels, mut group) in groups {
        if matches!(name.as_str(), "topk" | "bottomk") {
            for step in 0..times.len() {
                keep_best(&mut group, step, number(step, &numbers), name == "topk");
            }
            result.extend(group);
            continue;
        }
        let values = (0..times.len()).map(|step| {
            let values = group.iter().filter_map(|series| series.values[step]);
            let values: Vec<f64> = values.collect();
            match name.as_str() {
                "quantile" if values.is_empty() => None,
                "quantile" => Some(quantile(number(step, &numbers), &values)),
                name => summarize(name, &values),
            }
        });
        result.push(Series {
            values: values.collect(),
            labels,
        });
    }
    let supported = [
        "sum", "avg", "count", "min", "max", "stddev", "stdvar", "group", "topk", "bottomk",
        "quantile",
    ];
    match supported.contains(&name.as_str()) {
        true => Ok(Output::Vector(result)),
        false => Err(format!("The aggregation {name} is not supported")),
    }
}

fn keep_best(group: &mut [Series], step: usize, count: f64, largest: bool) {
    let values = group.iter().enumerate();
    let mut values: Vec<(usize, f64)> = values
        .filter_map(|(index, series)| Some((index, series.values[step]?)))
        .collect();
    values.sort_by(|(_, a), (_, b)| {
        let order = if largest {
            b.partial_cmp(a)
        } else {
            a.partial_cmp(b)
        };
        order.unwrap_or_else(|| a.is_nan().cmp(&b.is_nan()))
    });
    for (index, _) in values.iter().skip(count.max(0.0) as usize) {
        group[*index].values[step] = None;
    }
}

fn calculate(op: token::TokenId, a: f64, b: f64) -> Option<f64> {
    Some(match op {
        token::T_ADD => a + b,
        token::T_SUB => a - b,
        token::T_MUL => a * b,
        token::T_DIV => a / b,
        token::T_MOD => a % b,
        token::T_POW => a.powf(b),
        token::T_ATAN2 => a.atan2(b),
        _ => return None,
    })
}

fn is_true(op: token::TokenId, a: f64, b: f64) -> Option<bool> {
    Some(match op {
        token::T_EQLC => a == b,
        token::T_NEQ => a != b,
        token::T_LSS => a < b,
        token::T_LTE => a <= b,
        token::T_GTR => a > b,
        token::T_GTE => a >= b,
        _ => return None,
    })
}

/// The result of an operator, or None if a comparison without `bool` drops the value `kept`.
fn apply(op: token::TokenId, a: f64, b: f64, is_bool: bool, kept: f64) -> Option<f64> {
    match is_true(op, a, b) {
        Some(holds) if is_bool => Some(f64::from(u8::from(holds))),
        Some(holds) => holds.then_some(kept),
        None => calculate(op, a, b),
    }
}

fn eval_binary(binary: &BinaryExpr, times: &[i64], loaded: &Loaded) -> Result<Output> {
    let op = binary.op.id();
    let is_bool = binary.modifier.as_ref().is_some_and(|m| m.return_bool);
    let is_comparison = is_true(op, 0.0, 0.0).is_some();
    let left = eval(&binary.lhs, times, loaded)?;
    let right = eval(&binary.rhs, times, loaded)?;
    let with_scalar = |mut series: Vec<Series>, numbers: &[f64], is_left: bool| {
        for series in &mut series {
            if !is_comparison || is_bool {
                series.labels.remove(NAME);
            }
            for (value, number) in series.values.iter_mut().zip(numbers) {
                *value = value.and_then(|value| match is_left {
                    true => apply(op, *number, value, is_bool, value),
                    false => apply(op, value, *number, is_bool, value),
                });
            }
        }
        Output::Vector(series)
    };
    match (left, right) {
        (Output::Scalar(a), Output::Scalar(b)) => {
            let values = a.into_iter().zip(b);
            let values = values.map(|(a, b)| apply(op, a, b, true, a).unwrap_or(f64::NAN));
            Ok(Output::Scalar(values.collect()))
        }
        (Output::Scalar(a), Output::Vector(b)) => Ok(with_scalar(b, &a, true)),
        (Output::Vector(a), Output::Scalar(b)) => Ok(with_scalar(a, &b, false)),
        (Output::Vector(a), Output::Vector(b)) => match op {
            token::T_LAND | token::T_LOR | token::T_LUNLESS => {
                Ok(Output::Vector(combine_sets(binary, a, b)))
            }
            _ => join(binary, a, b).map(Output::Vector),
        },
        _ => Err("A text cannot be used with an operator".to_string()),
    }
}

fn match_key(binary: &BinaryExpr, labels: &Labels) -> Labels {
    let matching = binary.modifier.as_ref().and_then(|m| m.matching.as_ref());
    modifier_key(labels, matching, true)
}

/// Computes `and`, `or` and `unless`.
fn combine_sets(binary: &BinaryExpr, left: Vec<Series>, right: Vec<Series>) -> Vec<Series> {
    let op = binary.op.id();
    let present = |all: &[Series]| {
        let mut present: HashSet<(Labels, usize)> = HashSet::new();
        for series in all {
            let key = match_key(binary, &series.labels);
            let steps = series.values.iter().enumerate();
            present.extend(
                steps
                    .filter(|(_, v)| v.is_some())
                    .map(|(step, _)| (key.clone(), step)),
            );
        }
        present
    };
    let filter = |mut all: Vec<Series>, others: &HashSet<(Labels, usize)>, keep: bool| {
        for series in &mut all {
            let key = match_key(binary, &series.labels);
            for (step, value) in series.values.iter_mut().enumerate() {
                if others.contains(&(key.clone(), step)) != keep {
                    *value = None;
                }
            }
        }
        all
    };
    if op == token::T_LOR {
        let present = present(&left);
        return left
            .into_iter()
            .chain(filter(right, &present, false))
            .collect();
    }
    filter(left, &present(&right), op == token::T_LAND)
}

/// Combines the series of both sides that have the same labels.
fn join(binary: &BinaryExpr, left: Vec<Series>, right: Vec<Series>) -> Result<Vec<Series>> {
    let op = binary.op.id();
    let modifier = binary.modifier.as_ref();
    let is_bool = modifier.is_some_and(|m| m.return_bool);
    let card = modifier.map(|m| &m.card);
    let (many, one, is_swapped, extra) = match card {
        Some(VectorMatchCardinality::ManyToOne(extra)) => (left, right, false, Some(extra)),
        Some(VectorMatchCardinality::OneToMany(extra)) => (right, left, true, Some(extra)),
        _ => (left, right, false, None),
    };
    let mut ones: BTreeMap<Labels, Vec<Series>> = BTreeMap::new();
    for series in one {
        ones.entry(match_key(binary, &series.labels))
            .or_default()
            .push(series);
    }
    let duplicate = || "Several series match the same one. Use on() with group_left()".to_string();
    let mut result = vec![];
    let mut used: HashSet<(Labels, usize)> = HashSet::new();
    for series in many {
        let key = match_key(binary, &series.labels);
        for other in ones.get(&key).into_iter().flatten() {
            let mut values = vec![None; series.values.len()];
            for (step, value) in values.iter_mut().enumerate() {
                let (Some(a), Some(b)) = (series.values[step], other.values[step]) else {
                    continue;
                };
                if extra.is_none() && !used.insert((key.clone(), step)) {
                    return Err(duplicate());
                }
                *value = match is_swapped {
                    true => apply(op, b, a, is_bool, b),
                    false => apply(op, a, b, is_bool, a),
                };
            }
            let mut labels = match extra {
                Some(_) => series.labels.clone(),
                None => key.clone(),
            };
            let is_filter = is_true(op, 0.0, 0.0).is_some() && !is_bool;
            if is_filter && extra.is_none() {
                labels.clone_from(&series.labels);
            }
            if !is_filter {
                labels.remove(NAME);
            }
            for name in extra.iter().flat_map(|extra| &extra.labels) {
                let value = other.labels.get(name).cloned().unwrap_or_default();
                set_label(&mut labels, name, value);
            }
            result.push(Series { labels, values });
        }
    }
    unique(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    const MINUTE: i64 = 60_000_000;

    fn labels(name: &str, more: &[(&str, &str)]) -> Labels {
        let labels = more.iter().copied().chain([(NAME, name)]);
        labels
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect()
    }

    fn data() -> Raw {
        let samples = |f: fn(i64) -> f64| (0..=60).map(|m| (m * MINUTE, f(m))).collect::<Vec<_>>();
        let mut ended = samples(|_| 7.0);
        ended.truncate(5);
        ended.push((5 * MINUTE, f64::from_bits(STALE)));
        vec![
            (
                labels("c_total", &[("job", "a"), ("i", "1")]),
                samples(|m| (m * 60) as f64),
            ),
            (
                labels("c_total", &[("job", "a"), ("i", "2")]),
                samples(|m| ((m % 10) * 60) as f64),
            ),
            (
                labels("c_total", &[("job", "b"), ("i", "3")]),
                samples(|m| (m * 120) as f64),
            ),
            (labels("g", &[("job", "a")]), samples(|m| m as f64)),
            (labels("g", &[("job", "b")]), samples(|m| -m as f64)),
            (labels("ended", &[]), ended),
            (labels("h_bucket", &[("le", "1")]), samples(|_| 50.0)),
            (labels("h_bucket", &[("le", "2")]), samples(|_| 100.0)),
            (labels("h_bucket", &[("le", "+Inf")]), samples(|_| 100.0)),
        ]
    }

    fn run(query: &str, times: &[i64]) -> Result<Output> {
        let expr = promql_parser::parser::parse(query)?;
        let mut needed = vec![];
        collect(&expr, times, &mut needed)?;
        let mut loaded = Loaded::default();
        for (selector, start, end) in needed {
            let matchers = with_name(selector);
            let raw = data().into_iter().filter_map(|(labels, mut samples)| {
                samples.retain(|(time, _)| (start..=end).contains(time));
                let mut rest = labels.clone();
                let name = rest.remove(NAME)?;
                crate::metrics::matches(&matchers, &name, &rest).then_some((labels, samples))
            });
            loaded.0.insert(selector, raw.collect());
        }
        match eval(&expr, times, &loaded)? {
            Output::Vector(series) => Ok(Output::Vector(unique(series)?)),
            output => Ok(output),
        }
    }

    /// The values at 30 minutes, with the labels other than the name.
    fn at_30(query: &str) -> Vec<(String, f64)> {
        let series = match run(query, &[30 * MINUTE]).unwrap() {
            Output::Vector(series) => series,
            Output::Scalar(values) => return vec![(String::new(), values[0])],
            Output::Text(text) => panic!("{text}"),
        };
        let series = series.into_iter().map(|series| {
            let labels: Vec<String> = series
                .labels
                .into_iter()
                .map(|(n, v)| format!("{n}={v}"))
                .collect();
            (
                labels.join(","),
                (series.values[0].unwrap() * 1000.0).round() / 1000.0,
            )
        });
        series.collect()
    }

    #[test]
    fn queries_have_the_results_of_prometheus() {
        for (query, expected) in [
            ("1 + 2 * 3 ^ 2", vec![("", 19.0)]),
            ("g{job=\"a\"}", vec![("__name__=g,job=a", 30.0)]),
            (
                "g offset 10m",
                vec![("__name__=g,job=a", 20.0), ("__name__=g,job=b", -20.0)],
            ),
            ("g{job=\"a\"} @ 600", vec![("__name__=g,job=a", 10.0)]),
            ("ended", vec![]),
            (
                "rate(c_total{job=\"a\"}[5m])",
                vec![("i=1,job=a", 1.0), ("i=2,job=a", 0.75)],
            ),
            (
                "increase(c_total{i=\"3\"}[10m])",
                vec![("i=3,job=b", 1200.0)],
            ),
            ("sum(rate(c_total[5m]))", vec![("", 3.75)]),
            (
                "sum by (job) (rate(c_total[5m]))",
                vec![("job=a", 1.75), ("job=b", 2.0)],
            ),
            (
                "sum without (i) (irate(c_total[5m]))",
                vec![("job=a", 1.0), ("job=b", 2.0)],
            ),
            ("max_over_time(g{job=\"a\"}[10m])", vec![("job=a", 30.0)]),
            ("sum_over_time(g{job=\"a\"}[3m])", vec![("job=a", 87.0)]),
            (
                "max_over_time(rate(c_total{i=\"1\"}[5m])[10m:1m])",
                vec![("i=1,job=a", 1.0)],
            ),
            ("delta(g[10m])", vec![("job=a", 10.0), ("job=b", -10.0)]),
            ("deriv(g{job=\"a\"}[10m]) * 60", vec![("job=a", 1.0)]),
            ("g > 0", vec![("__name__=g,job=a", 30.0)]),
            ("g > bool 0", vec![("job=a", 1.0), ("job=b", 0.0)]),
            ("10 < g", vec![("__name__=g,job=a", 30.0)]),
            ("-g", vec![("job=a", -30.0), ("job=b", 30.0)]),
            ("g + g", vec![("job=a", 60.0), ("job=b", -60.0)]),
            (
                "g / on(job) group_left() g",
                vec![("job=a", 1.0), ("job=b", 1.0)],
            ),
            (
                "c_total * on(job) group_left() g{job=\"b\"}",
                vec![("i=3,job=b", -108_000.0)],
            ),
            ("g and g{job=\"b\"}", vec![("__name__=g,job=b", -30.0)]),
            ("g unless g{job=\"b\"}", vec![("__name__=g,job=a", 30.0)]),
            (
                "g{job=\"a\"} or g",
                vec![("__name__=g,job=a", 30.0), ("__name__=g,job=b", -30.0)],
            ),
            ("topk(1, g)", vec![("__name__=g,job=a", 30.0)]),
            ("histogram_quantile(0.75, h_bucket)", vec![("", 1.5)]),
            ("histogram_quantile(0.25, h_bucket)", vec![("", 0.5)]),
            ("absent(nothing{x=\"y\"})", vec![("x=y", 1.0)]),
            ("absent(g)", vec![]),
            ("clamp(g, -5, 5)", vec![("job=a", 5.0), ("job=b", -5.0)]),
            ("count(g)", vec![("", 2.0)]),
            ("quantile(0.5, g)", vec![("", 0.0)]),
            ("scalar(g{job=\"a\"}) + 1", vec![("", 31.0)]),
            ("time()", vec![("", 1800.0)]),
            (
                "label_replace(g{job=\"a\"}, \"x\", \"$1!\", \"job\", \"(.*)\")",
                vec![("__name__=g,job=a,x=a!", 30.0)],
            ),
        ] {
            let expected: Vec<_> = expected
                .into_iter()
                .map(|(l, v)| (l.to_string(), v))
                .collect();
            assert_eq!(at_30(query), expected, "{query}");
        }
    }

    #[test]
    fn a_series_has_gaps_where_it_ended() {
        let times = steps(0, 8 * MINUTE, 2 * MINUTE).unwrap();
        let Output::Vector(series) = run("ended", &times).unwrap() else {
            panic!("no series");
        };
        assert_eq!(
            series[0].values,
            [Some(7.0), Some(7.0), Some(7.0), None, None]
        );
    }

    #[test]
    fn mistakes_are_explained() {
        for query in [
            "g + ",
            "g[5m]",
            "c_total + on(job) g",
            "holt_winters(g[5m], 1, 1)",
        ] {
            assert!(run(query, &[30 * MINUTE]).is_err(), "{query}");
        }
        assert!(steps(0, MINUTE, 1).is_err());
    }
}
