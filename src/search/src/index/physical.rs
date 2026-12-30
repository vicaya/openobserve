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

use std::sync::Arc;

use config::{get_config, meta::inverted_index::UNKNOWN_NAME};
use datafusion::{
    arrow::datatypes::DataType,
    config::ConfigOptions,
    logical_expr::Operator,
    physical_expr::ScalarFunctionExpr,
    physical_plan::{
        PhysicalExpr,
        expressions::{BinaryExpr, CastExpr, Column, IsNotNullExpr, LikeExpr, Literal},
    },
    scalar::ScalarValue,
};

use super::match_terms::{MatchTerm, match_terms};
use crate::datafusion::udf::fulltext::{match_words, str_match};

// TODO: duplication with datafusion/physical_optimizer/utils.rs
pub(super) fn is_physical_column(expr: &Arc<dyn PhysicalExpr>) -> bool {
    if expr.downcast_ref::<Column>().is_some() {
        true
    } else if let Some(expr) = expr.downcast_ref::<CastExpr>() {
        is_physical_column(expr.expr())
    } else {
        false
    }
}

// TODO: duplication with datafusion/physical_optimizer/utils.rs
pub(super) fn get_physical_column_name(expr: &Arc<dyn PhysicalExpr>) -> &str {
    if let Some(expr) = expr.downcast_ref::<Column>() {
        expr.name()
    } else if let Some(expr) = expr.downcast_ref::<CastExpr>() {
        get_physical_column_name(expr.expr())
    } else {
        UNKNOWN_NAME
    }
}

pub(super) fn is_physical_value(expr: &Arc<dyn PhysicalExpr>) -> bool {
    expr.downcast_ref::<Literal>().is_some()
}

pub(super) fn get_physical_value(expr: &Arc<dyn PhysicalExpr>) -> String {
    if let Some(literal) = expr.downcast_ref::<Literal>() {
        match literal.value() {
            ScalarValue::Boolean(Some(b)) => b.to_string(),
            ScalarValue::Int64(Some(i)) => i.to_string(),
            ScalarValue::UInt64(Some(i)) => i.to_string(),
            ScalarValue::Float64(Some(f)) => f.to_string(),
            ScalarValue::Utf8(Some(s)) => s.clone(),
            ScalarValue::LargeUtf8(Some(s)) => s.clone(),
            ScalarValue::Utf8View(Some(s)) => s.clone(),
            ScalarValue::Binary(Some(b)) => String::from_utf8_lossy(b).to_string(),
            _ => unimplemented!("get_physical_value not support {:?}", literal),
        }
    } else {
        unreachable!()
    }
}

// combine all exprs with OR operator
pub(super) fn conjunction(exprs: Vec<Arc<dyn PhysicalExpr>>) -> Arc<dyn PhysicalExpr> {
    if exprs.is_empty() {
        Arc::new(Literal::new(ScalarValue::Boolean(Some(true))))
    } else {
        balanced_binary(exprs, Operator::And)
    }
}

pub(super) fn disjunction(exprs: Vec<Arc<dyn PhysicalExpr>>) -> Arc<dyn PhysicalExpr> {
    balanced_binary(exprs, Operator::Or)
}

// pairwise merge keeps evaluate/display/drop of a long chain at O(log n) depth
fn balanced_binary(mut exprs: Vec<Arc<dyn PhysicalExpr>>, op: Operator) -> Arc<dyn PhysicalExpr> {
    while exprs.len() > 1 {
        let mut merged = Vec::with_capacity(exprs.len().div_ceil(2));
        let mut iter = exprs.into_iter();
        while let Some(left) = iter.next() {
            merged.push(match iter.next() {
                Some(right) => Arc::new(BinaryExpr::new(left, op, right)) as _,
                None => left,
            });
        }
        exprs = merged;
    }
    exprs
        .pop()
        .expect("balanced_binary needs at least one expression")
}

pub(super) fn get_scalar_value(
    value: &str,
    data_type: &DataType,
) -> Result<Arc<Literal>, anyhow::Error> {
    Ok(match data_type {
        DataType::Boolean => Arc::new(Literal::new(ScalarValue::Boolean(Some(value.parse()?)))),
        DataType::Int64 => Arc::new(Literal::new(ScalarValue::Int64(Some(value.parse()?)))),
        DataType::UInt64 => Arc::new(Literal::new(ScalarValue::UInt64(Some(value.parse()?)))),
        DataType::Float64 => Arc::new(Literal::new(ScalarValue::Float64(Some(value.parse()?)))),
        DataType::Utf8 => Arc::new(Literal::new(ScalarValue::Utf8(Some(value.to_string())))),
        DataType::LargeUtf8 => Arc::new(Literal::new(ScalarValue::LargeUtf8(Some(
            value.to_string(),
        )))),
        DataType::Utf8View => {
            Arc::new(Literal::new(ScalarValue::Utf8View(Some(value.to_string()))))
        }
        DataType::Binary => Arc::new(Literal::new(ScalarValue::Binary(Some(
            value.as_bytes().to_vec(),
        )))),
        _ => unimplemented!(),
    })
}

fn create_like_expr_with_not_null(
    field: &str,
    term: Arc<dyn PhysicalExpr>,
    schema: &arrow_schema::Schema,
) -> Arc<dyn PhysicalExpr> {
    let column = Arc::new(Column::new(field, schema.index_of(field).unwrap()));
    Arc::new(BinaryExpr::new(
        Arc::new(IsNotNullExpr::new(column.clone())),
        Operator::And,
        Arc::new(LikeExpr::new(false, true, column, term.clone())),
    ))
}

pub(super) fn create_str_match_expr(
    schema: &arrow_schema::Schema,
    name: &str,
    value: &str,
    case_sensitive: bool,
) -> Result<Arc<dyn PhysicalExpr>, anyhow::Error> {
    let index = schema.index_of(name).unwrap();
    let left = Arc::new(Column::new(name, index));
    let right = get_scalar_value(value, schema.field(index).data_type())?;
    let udf = if case_sensitive {
        Arc::new(str_match::STR_MATCH_UDF.clone())
    } else {
        Arc::new(str_match::STR_MATCH_IGNORE_CASE_UDF.clone())
    };

    let udf_expr = Arc::new(ScalarFunctionExpr::try_new(
        udf.clone(),
        vec![left, right],
        schema,
        Arc::new(ConfigOptions::default()),
    )?);
    Ok(udf_expr)
}

/// Builds the scan filter of `match_all(value)`, which keeps the rows an index search returns.
pub(crate) fn create_match_all_expr<'a>(
    schema: &arrow_schema::Schema,
    fields: impl Iterator<Item = &'a str> + Clone,
    value: &str,
) -> Result<Arc<dyn PhysicalExpr>, anyhow::Error> {
    let terms = match_terms(value);
    // an index search only checks the phrase when its filter stays in the plan
    let phrase_matters = !get_config().search.feature_query_remove_filter_with_index;
    let mut exprs = Vec::with_capacity(terms.len() + 1);
    if terms.is_empty() || phrase_matters {
        let phrase = value
            .trim_start_matches("re:") // regex
            .trim_start_matches('*') // contains
            .trim_end_matches('*'); // prefix or contains
        exprs.push(create_any_field_like_expr(schema, fields.clone(), phrase));
    } else {
        // cheap checks that let AND skip the slower word match; ILIKE folds case like the
        // tokenizer only for ASCII
        exprs.extend(
            terms
                .iter()
                .map(MatchTerm::text)
                .filter(|text| text.is_ascii())
                .map(|text| create_any_field_like_expr(schema, fields.clone(), text)),
        );
    }
    if !terms.is_empty() {
        exprs.push(create_match_words_expr(schema, fields, value)?);
    }
    Ok(left_deep_and(exprs))
}

// unlike `conjunction`, keeps the word match on the right side of the last AND
fn left_deep_and(exprs: Vec<Arc<dyn PhysicalExpr>>) -> Arc<dyn PhysicalExpr> {
    exprs
        .into_iter()
        .reduce(|left, right| Arc::new(BinaryExpr::new(left, Operator::And, right)))
        .unwrap_or_else(|| conjunction(Vec::new()))
}

fn create_any_field_like_expr<'a>(
    schema: &arrow_schema::Schema,
    fields: impl Iterator<Item = &'a str>,
    text: &str,
) -> Arc<dyn PhysicalExpr> {
    let utf8_view = get_config().common.utf8_view_enabled;
    let pattern = like_contains_pattern(text);
    let exprs = fields.map(|field| {
        let data_type = schema.field_with_name(field).map(|field| field.data_type());
        let pattern = match data_type {
            _ if utf8_view => ScalarValue::Utf8View(Some(pattern.clone())),
            Ok(DataType::LargeUtf8) => ScalarValue::LargeUtf8(Some(pattern.clone())),
            _ => ScalarValue::Utf8(Some(pattern.clone())),
        };
        create_like_expr_with_not_null(field, Arc::new(Literal::new(pattern)), schema)
    });
    disjunction(exprs.collect())
}

fn create_match_words_expr<'a>(
    schema: &arrow_schema::Schema,
    fields: impl Iterator<Item = &'a str>,
    value: &str,
) -> Result<Arc<dyn PhysicalExpr>, anyhow::Error> {
    let value = ScalarValue::Utf8(Some(value.to_string()));
    let mut args: Vec<Arc<dyn PhysicalExpr>> = vec![Arc::new(Literal::new(value))];
    for field in fields {
        args.push(Arc::new(Column::new(field, schema.index_of(field)?)));
    }
    Ok(Arc::new(ScalarFunctionExpr::try_new(
        Arc::new(match_words::MATCH_WORDS_UDF.clone()),
        args,
        schema,
        Arc::new(ConfigOptions::default()),
    )?))
}

/// Builds a `%term%` LIKE pattern matching `term` literally: `%`, `_` and `\` are escaped.
fn like_contains_pattern(term: &str) -> String {
    let mut pattern = String::with_capacity(term.len() + 2);
    pattern.push('%');
    for c in term.chars() {
        if matches!(c, '%' | '_' | '\\') {
            pattern.push('\\');
        }
        pattern.push(c);
    }
    pattern.push('%');
    pattern
}

fn _is_blank_or_alphanumeric(s: &str) -> bool {
    s.chars()
        .all(|c| c.is_ascii_whitespace() || c.is_ascii_alphanumeric())
}

#[cfg(test)]
mod tests {
    use config::meta::inverted_index::like_substring;

    use super::*;

    #[test]
    fn test_like_contains_pattern_escapes_wildcards() {
        assert_eq!(like_contains_pattern("plain"), "%plain%");
        assert_eq!(like_contains_pattern("100% done"), r"%100\% done%");
        assert_eq!(like_contains_pattern("task_1"), r"%task\_1%");
        assert_eq!(like_contains_pattern(r"a\b"), r"%a\\b%");
        assert_eq!(like_substring(&like_contains_pattern("a_b")), None);
    }

    #[test]
    fn test_like_contains_pattern_matches_only_literal_rows() {
        use datafusion::arrow::{
            array::{BooleanArray, Scalar, StringArray},
            compute::kernels::comparison::ilike,
        };
        let rows = StringArray::from(vec![
            "Progress 100% done for task_7",
            "Progress 100x done for taskA7",
            "progress 100% DONE for TASK_7 x",
        ]);
        let pattern = StringArray::from(vec![like_contains_pattern("100% done for task_")]);
        let got: BooleanArray = ilike(&rows, &Scalar::new(pattern)).unwrap();
        assert_eq!(
            (0..got.len()).map(|i| got.value(i)).collect::<Vec<_>>(),
            vec![true, false, true]
        );
    }

    #[test]
    fn test_is_blank_or_alphanumeric() {
        assert!(_is_blank_or_alphanumeric("123"));
        assert!(_is_blank_or_alphanumeric("123abc"));
        assert!(_is_blank_or_alphanumeric("123 abc"));
        assert!(_is_blank_or_alphanumeric("123 abc 123"));
    }

    #[test]
    fn test_disjunction_single() {
        let expr = Arc::new(Literal::new(ScalarValue::Boolean(Some(true))));
        let result = disjunction(vec![expr.clone()]);
        assert_eq!(result.as_ref() as *const _, expr.as_ref() as *const _);
    }

    fn binary_depth(expr: &Arc<dyn PhysicalExpr>) -> usize {
        match expr.downcast_ref::<BinaryExpr>() {
            Some(bin) => 1 + binary_depth(bin.left()).max(binary_depth(bin.right())),
            None => 0,
        }
    }

    #[test]
    fn test_balanced_binary_is_logarithmic_and_ordered() {
        let exprs = (0..1000)
            .map(|i| Arc::new(Literal::new(ScalarValue::Int64(Some(i)))) as Arc<dyn PhysicalExpr>)
            .collect::<Vec<_>>();
        let result = disjunction(exprs);
        assert_eq!(binary_depth(&result), 10);
        // leaves come out in the original left-to-right order
        let mut leaves = Vec::new();
        let mut stack = vec![result];
        while let Some(expr) = stack.pop() {
            match expr.downcast_ref::<BinaryExpr>() {
                Some(bin) => {
                    stack.push(bin.right().clone());
                    stack.push(bin.left().clone());
                }
                None => leaves.push(expr.downcast_ref::<Literal>().unwrap().value().clone()),
            }
        }
        assert_eq!(leaves.len(), 1000);
        assert_eq!(leaves[0], ScalarValue::Int64(Some(0)));
        assert_eq!(leaves[999], ScalarValue::Int64(Some(999)));
    }

    #[test]
    fn test_conjunction_empty_is_true() {
        let result = conjunction(vec![]);
        let lit = result.downcast_ref::<Literal>().unwrap();
        assert_eq!(*lit.value(), ScalarValue::Boolean(Some(true)));
    }

    #[test]
    fn test_get_scalar_value_boolean() {
        let result = get_scalar_value("true", &DataType::Boolean);
        assert!(result.is_ok());
    }

    #[test]
    fn test_get_scalar_value_int64() {
        let result = get_scalar_value("123", &DataType::Int64);
        assert!(result.is_ok());
    }

    #[test]
    fn test_get_scalar_value_utf8() {
        let result = get_scalar_value("test", &DataType::Utf8);
        assert!(result.is_ok());
    }

    #[test]
    fn test_get_scalar_value_error() {
        let result = get_scalar_value("not_a_number", &DataType::Int64);
        assert!(result.is_err());
    }
}
