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

use config::tantivy::{query::contains_query::ContainsQuery, tokenizer::o2_collect_search_tokens};
use tantivy::{
    Term,
    query::{PhrasePrefixQuery, Query, RegexQuery, TermQuery},
    schema::{Field, IndexRecordOption},
};

/// One lower-cased word of `match_all`, and the part of an indexed word it has to match.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum MatchTerm {
    Whole(String),
    Prefix(String),
    Suffix(String),
    Contains(String),
}

impl MatchTerm {
    pub(crate) fn matches(&self, token: &str) -> bool {
        match self {
            MatchTerm::Whole(word) => token == word,
            MatchTerm::Prefix(word) => token.starts_with(word.as_str()),
            MatchTerm::Suffix(word) => token.ends_with(word.as_str()),
            MatchTerm::Contains(word) => token.contains(word.as_str()),
        }
    }

    pub(super) fn text(&self) -> &str {
        match self {
            MatchTerm::Whole(word)
            | MatchTerm::Prefix(word)
            | MatchTerm::Suffix(word)
            | MatchTerm::Contains(word) => word,
        }
    }

    /// Whether the index has to walk its terms instead of looking one up.
    pub(super) fn enumerates_terms(&self) -> bool {
        !matches!(self, MatchTerm::Whole(_))
    }

    pub(super) fn to_tantivy_query(&self, field: Field) -> anyhow::Result<Box<dyn Query>> {
        let term = |word: &str| Term::from_field_text(field, word);
        Ok(match self {
            MatchTerm::Whole(word) => {
                Box::new(TermQuery::new(term(word), IndexRecordOption::Basic))
            }
            MatchTerm::Prefix(word) => {
                Box::new(PhrasePrefixQuery::new_with_offset(vec![(0, term(word))]))
            }
            MatchTerm::Suffix(word) => {
                Box::new(RegexQuery::from_pattern(&format!(".*{word}"), field)?)
            }
            MatchTerm::Contains(word) => {
                Box::new(ContainsQuery::new_case_insensitive(word, field)?)
            }
        })
    }
}

/// The words a row needs, in any order. Index searches and scans both use this, so that a row
/// matches the same way before and after it is indexed.
pub(crate) fn match_terms(value: &str) -> Vec<MatchTerm> {
    let value = value.trim_start_matches("re:");
    let (starts, ends) = (value.starts_with('*'), value.ends_with('*'));
    let mut words = o2_collect_search_tokens(value);
    if starts && ends && words.len() == 1 {
        return vec![MatchTerm::Contains(words.remove(0))];
    }
    let first = (starts && !words.is_empty()).then(|| MatchTerm::Suffix(words.remove(0)));
    let last = ends.then(|| words.pop()).flatten().map(MatchTerm::Prefix);
    words
        .into_iter()
        .map(MatchTerm::Whole)
        .chain(first)
        .chain(last)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::{MatchTerm::*, *};

    #[test]
    fn test_match_terms() {
        let word = |s: &str| s.to_string();
        let cases = [
            ("Timeout", vec![Whole(word("timeout"))]),
            ("order*", vec![Prefix(word("order"))]),
            ("*out", vec![Suffix(word("out"))]),
            ("*meo*", vec![Contains(word("meo"))]),
            ("re:*out", vec![Suffix(word("out"))]),
            (
                "*a1 b2 c3*",
                vec![Whole(word("b2")), Suffix(word("a1")), Prefix(word("c3"))],
            ),
            ("", vec![]),
            ("*", vec![]),
            ("x", vec![]),
            ("!?", vec![]),
        ];
        for (value, expected) in cases {
            assert_eq!(match_terms(value), expected, "{value}");
        }
    }
}
