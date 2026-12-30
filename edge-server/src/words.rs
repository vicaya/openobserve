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

//! What counts as a word in a full text search. The index is built from the same words that a
//! search looks for in rows without an index, so that both find the same rows.

/// The index has only the start of a longer word.
pub const MAX_INDEXED: usize = 128;

/// Calls `f` with each word in lower case: runs of ASCII letters and digits, also the parts of
/// a name in camel case, and each other letter on its own, as Chinese has no spaces.
pub fn each_word(text: &str, mut f: impl FnMut(&str)) {
    let mut lower = String::new();
    let mut emit = |word: &str| {
        lower.clear();
        lower.extend(word.chars().flat_map(char::to_lowercase));
        f(&lower);
    };
    let mut rest = text;
    while let Some(start) = rest.find(char::is_alphanumeric) {
        rest = &rest[start..];
        let end = rest.find(|c: char| !c.is_ascii_alphanumeric());
        let end = end.unwrap_or(rest.len());
        if end == 0 {
            let end = rest.chars().next().map_or(0, char::len_utf8);
            emit(&rest[..end]);
            rest = &rest[end..];
            continue;
        }
        let word = &rest[..end];
        emit(word);
        let parts = camel_case_starts(word);
        if !parts.is_empty() && end <= MAX_INDEXED {
            let ends = parts.iter().copied().chain([end]);
            let starts = [0].into_iter().chain(parts.iter().copied());
            starts
                .zip(ends)
                .for_each(|(from, to)| emit(&word[from..to]));
        }
        rest = &rest[end..];
    }
}

/// Where the parts after the first one start, as in `HTTPServerError`.
fn camel_case_starts(word: &str) -> Vec<usize> {
    let bytes = word.as_bytes();
    let is_start = |&i: &usize| {
        let before_lower = bytes.get(i + 1).is_some_and(u8::is_ascii_lowercase);
        bytes[i].is_ascii_uppercase() && (!bytes[i - 1].is_ascii_uppercase() || before_lower)
    };
    (1..bytes.len()).filter(is_start).collect()
}

/// One word of `match_all`, and the part of a word in the text that it has to match.
#[derive(Clone, Debug, PartialEq)]
pub enum Term {
    Whole(String),
    Prefix(String),
    Suffix(String),
    Contains(String),
}

impl Term {
    pub fn matches(&self, word: &str) -> bool {
        match self {
            Self::Whole(term) => word == term,
            Self::Prefix(term) => word.starts_with(term.as_str()),
            Self::Suffix(term) => word.ends_with(term.as_str()),
            Self::Contains(term) => word.contains(term.as_str()),
        }
    }
}

/// The words a row needs, in any order. `*` stands for the rest of the first or last word.
pub fn terms(search: &str) -> Vec<Term> {
    let mut words = vec![];
    // only whole names: whoever searches for `HTTPError` does not want any `error`
    let mut rest = search;
    while let Some(start) = rest.find(char::is_alphanumeric) {
        rest = &rest[start..];
        let first = rest.chars().next().map_or(0, char::len_utf8);
        let end = rest.find(|c: char| !c.is_ascii_alphanumeric());
        let end = end.unwrap_or(rest.len()).max(first);
        words.push(rest[..end].to_lowercase());
        rest = &rest[end..];
    }
    let (starts, ends) = (search.starts_with('*'), search.ends_with('*'));
    if starts && ends && words.len() == 1 {
        return words.into_iter().map(Term::Contains).collect();
    }
    let first = (starts && !words.is_empty()).then(|| Term::Suffix(words.remove(0)));
    let last = if ends { words.pop() } else { None }.map(Term::Prefix);
    let whole = words.into_iter().map(Term::Whole);
    whole.chain(first).chain(last).collect()
}

/// Whether the texts together have all words.
pub fn match_all<'a>(terms: &[Term], texts: impl IntoIterator<Item = &'a str>) -> bool {
    let mut found = vec![false; terms.len()];
    for text in texts {
        each_word(text, |word| {
            for (term, found) in terms.iter().zip(&mut found) {
                *found = *found || term.matches(word);
            }
        });
    }
    found.into_iter().all(|found| found)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn words(text: &str) -> Vec<String> {
        let mut words = vec![];
        each_word(text, |word| words.push(word.to_string()));
        words
    }

    #[test]
    fn splits_text() {
        assert_eq!(words("GET /api_v1 5xx!"), ["get", "api", "v1", "5xx"]);
        assert_eq!(words("数据x"), ["数", "据", "x"]);
        assert_eq!(
            words("HTTPServerError7"),
            ["httpservererror7", "http", "server", "error7"]
        );
        assert!(words(" -\"").is_empty());
    }

    #[test]
    fn matches_whole_words_and_wildcards() {
        let text = "Request to orders timeout 7, upstreamErrorCode";
        for (search, expected) in [
            ("timeout", true),
            ("TIMEOUT request", true),
            ("timeou", false),
            ("timeou*", true),
            ("*meout", true),
            ("*meo*", true),
            ("*meo", false),
            ("7", true),
            ("error", true),
            ("upstreamErrorCode", true),
            ("streamError", false),
            ("*quest orders tim*", true),
            ("orders-gone", false),
        ] {
            assert_eq!(match_all(&terms(search), [text]), expected, "{search}");
        }
        assert!(match_all(&terms("a b"), ["a", "b"]));
    }
}
