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

use std::sync::{Arc, LazyLock as Lazy};

use config::tantivy::tokenizer::{CollectType, o2_tokenizer_build};
use datafusion::{
    arrow::{
        array::{Array, ArrayRef, AsArray, BooleanArray},
        compute::cast,
        datatypes::DataType,
    },
    common::exec_err,
    error::Result,
    logical_expr::{
        ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
    },
};
use tantivy::tokenizer::{TextAnalyzer, TokenStream};

use crate::{
    datafusion::udf::MATCH_WORDS_UDF_NAME,
    index::{MatchTerm, match_terms},
};

/// `match_words(value, field, ...)`: whether the fields together hold every word of a
/// `match_all` value, split the way the index splits them.
pub static MATCH_WORDS_UDF: Lazy<ScalarUDF> = Lazy::new(|| ScalarUDF::from(MatchWordsUdf::new()));

#[derive(Debug, Clone, Hash, Eq, PartialEq)]
struct MatchWordsUdf {
    signature: Signature,
}

impl MatchWordsUdf {
    fn new() -> Self {
        Self {
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for MatchWordsUdf {
    fn name(&self) -> &str {
        MATCH_WORDS_UDF_NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let Some((ColumnarValue::Scalar(value), fields)) = args.args.split_first() else {
            return exec_err!("{MATCH_WORDS_UDF_NAME} expects a constant value and fields");
        };
        let Some(value) = value.try_as_str().flatten() else {
            return exec_err!("{MATCH_WORDS_UDF_NAME} expects a string value");
        };
        let fields = fields
            .iter()
            .map(|field| field.to_array(args.number_rows))
            .map(|field| StringColumn::try_new(field?))
            .collect::<Result<Vec<_>>>()?;

        let mut matcher = RowMatcher::new(match_terms(value));
        let rows = (0..args.number_rows)
            .map(|row| Some(matcher.matches(fields.iter().filter_map(|field| field.value(row)))))
            .collect::<BooleanArray>();
        Ok(ColumnarValue::Array(Arc::new(rows)))
    }
}

struct StringColumn(ArrayRef);

impl StringColumn {
    fn try_new(array: ArrayRef) -> Result<Self> {
        Ok(Self(match array.data_type() {
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => array,
            _ => cast(&array, &DataType::Utf8)?,
        }))
    }

    fn value(&self, row: usize) -> Option<&str> {
        if self.0.is_null(row) {
            return None;
        }
        Some(match self.0.data_type() {
            DataType::LargeUtf8 => self.0.as_string::<i64>().value(row),
            DataType::Utf8View => self.0.as_string_view().value(row),
            _ => self.0.as_string::<i32>().value(row),
        })
    }
}

struct RowMatcher {
    analyzer: TextAnalyzer,
    terms: Vec<MatchTerm>,
    found: Vec<bool>,
}

impl RowMatcher {
    fn new(terms: Vec<MatchTerm>) -> Self {
        Self {
            analyzer: o2_tokenizer_build(CollectType::Ingest),
            found: vec![false; terms.len()],
            terms,
        }
    }

    fn matches<'a>(&mut self, mut texts: impl Iterator<Item = &'a str>) -> bool {
        self.found.fill(false);
        texts.any(|text| self.finds_the_rest_in(text))
    }

    /// Looks for the terms not found yet, and returns whether none is left.
    fn finds_the_rest_in(&mut self, text: &str) -> bool {
        let mut stream = self.analyzer.token_stream(text);
        while stream.advance() {
            let token = &stream.token().text;
            for (term, found) in self.terms.iter().zip(&mut self.found) {
                *found = *found || term.matches(token);
            }
            if self.found.iter().all(|found| *found) {
                return true;
            }
        }
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn matches(value: &str, texts: &[&str]) -> bool {
        RowMatcher::new(match_terms(value)).matches(texts.iter().copied())
    }

    #[test]
    fn test_words_may_come_from_different_fields() {
        assert!(matches("request timeout", &["a timeout", "one request"]));
        assert!(!matches("request timeout", &["a timeout", "requests"]));
        assert!(!matches("request", &[]));
    }

    #[test]
    fn test_matcher_forgets_the_previous_row() {
        let mut matcher = RowMatcher::new(match_terms("request timeout"));
        assert!(!matcher.matches(["request"].into_iter()));
        assert!(!matcher.matches(["timeout"].into_iter()));
        assert!(matcher.matches(["timeout request"].into_iter()));
    }

    #[test]
    fn test_camel_case_parts_are_words() {
        assert!(matches("error", &["upstreamErrorCode"]));
        assert!(!matches("streamError", &["upstreamErrorCode"]));
    }
}
