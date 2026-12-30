//! `fuzzy(field, query [, max_edits])` as a predicate on one stored value.
//!
//! A value matches when one of its terms is within `max_edits` of one of the
//! query's terms. The full-text index's analyzer gives both term lists. The
//! verdict reads the value alone, so it is the same whether an index covers
//! the row, and Lance's own fuzzy search is not used: it splits the query
//! without the analyzer, keeps 50 expanded terms per query and does not expand
//! over rows no index covers. [`FtsFilterDemand`] knows the predicate by name,
//! so its scan still refuses an index another analyzer built.
//!
//! [`FtsFilterDemand`]: crate::dataset_index::FtsFilterDemand

use std::sync::Arc;

use datafusion::arrow::array::{Array, AsArray, BooleanArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::prelude::{Expr, ident};
use lance_index::scalar::inverted::document_tokenizer::LanceTokenizer;
use lance_tokenizer::TokenStream;

use crate::error::{OmniError, Result};
use crate::fts_compat;

/// The predicate's function name. Its first argument is the field.
pub const FUNCTION_NAME: &str = "omnigraph_fuzzy_match";

/// The most distinct terms one `fuzzy` query may hold: each is compared with
/// every term of every value the scan reads.
const MAX_QUERY_TERMS: usize = 256;

/// The predicate `fuzzy(property, query, max_edits)`.
pub fn predicate(property: &str, query: &str, max_edits: u32) -> Result<Expr> {
    let mut tokenizer = analyzer()?;
    let mut terms: Vec<Term> = Vec::new();
    let mut stream = tokenizer.token_stream_for_search(query);
    while let Some(token) = stream.next() {
        let term = Term::of(&token.text);
        if let Err(at) = terms.binary_search(&term) {
            if terms.len() == MAX_QUERY_TERMS {
                return Err(OmniError::resource_limit(
                    "fuzzy_query_terms",
                    MAX_QUERY_TERMS as u64,
                    MAX_QUERY_TERMS as u64 + 1,
                ));
            }
            terms.insert(at, term);
        }
    }
    Ok(ScalarUDF::new_from_impl(FuzzyMatch {
        terms,
        max_edits: usize::try_from(max_edits).unwrap_or(usize::MAX),
        signature: Signature::exact(vec![DataType::Utf8], Volatility::Immutable),
    })
    .call(vec![ident(property)]))
}

fn analyzer() -> Result<Box<dyn LanceTokenizer>> {
    fts_compat::index_params()
        .build()
        .map_err(|error| OmniError::storage_context("full-text analyzer", error))
}

// ScanPlanKey compares filters across planning and execution, so equality is
// the analyzed query, never an address.
#[derive(Debug, PartialEq, Eq, Hash)]
struct FuzzyMatch {
    /// Distinct.
    terms: Vec<Term>,
    max_edits: usize,
    signature: Signature,
}

impl FuzzyMatch {
    /// `row` is a scratch buffer.
    fn matches(
        &self,
        tokenizer: &mut dyn LanceTokenizer,
        value: &str,
        row: &mut Vec<usize>,
    ) -> bool {
        let mut stream = tokenizer.token_stream_for_doc(value);
        while let Some(token) = stream.next() {
            let term = Term::of(&token.text);
            if self
                .terms
                .iter()
                .any(|query| query.within_edits(&term, self.max_edits, row))
            {
                return true;
            }
        }
        false
    }
}

impl ScalarUDFImpl for FuzzyMatch {
    fn name(&self) -> &str {
        FUNCTION_NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> DfResult<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let [values] = args.args.as_slice() else {
            return Err(DataFusionError::Internal(format!(
                "{FUNCTION_NAME} takes one argument"
            )));
        };
        let values = values.to_array(args.number_rows)?;
        let values = values.as_string_opt::<i32>().ok_or_else(|| {
            DataFusionError::Internal(format!(
                "{FUNCTION_NAME} reads a Utf8 column, got {}",
                values.data_type()
            ))
        })?;
        let mut tokenizer = analyzer().map_err(OmniError::into_datafusion_external)?;
        let mut row = Vec::new();
        let matched: BooleanArray = (0..values.len())
            .map(|at| {
                Some(
                    !self.terms.is_empty()
                        && values.is_valid(at)
                        && self.matches(tokenizer.as_mut(), values.value(at), &mut row),
                )
            })
            .collect();
        Ok(ColumnarValue::Array(Arc::new(matched)))
    }
}

/// One analyzed term.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct Term {
    /// Its Unicode scalar values.
    chars: Vec<char>,
    /// The scalar values it holds, as bits by their value modulo 64.
    letters: u64,
}

impl Term {
    fn of(text: &str) -> Self {
        let chars: Vec<char> = text.chars().collect();
        let letters = chars
            .iter()
            .fold(0, |letters, c| letters | 1 << (u32::from(*c) % 64));
        Self { chars, letters }
    }

    /// Whether `self` becomes `other` in at most `max_edits` insertions,
    /// deletions and substitutions of one Unicode scalar value each. The
    /// analyzer drops words over 40 bytes, which bounds the table. `row` is a
    /// scratch buffer.
    fn within_edits(&self, other: &Self, max_edits: usize, row: &mut Vec<usize>) -> bool {
        let (a, b) = (&self.chars, &other.chars);
        if a.len().max(b.len()) <= max_edits {
            return true;
        }
        // One edit removes at most one letter `other` lacks, and changes the
        // length by at most one.
        if (self.letters & !other.letters).count_ones() as usize > max_edits
            || a.len().abs_diff(b.len()) > max_edits
        {
            return false;
        }
        row.clear();
        row.extend(0..=b.len());
        for (i, left) in a.iter().enumerate() {
            let mut diagonal = row[0];
            row[0] = i + 1;
            let mut least = row[0];
            for (j, right) in b.iter().enumerate() {
                let edits = (diagonal + usize::from(left != right))
                    .min(row[j] + 1)
                    .min(row[j + 1] + 1);
                diagonal = std::mem::replace(&mut row[j + 1], edits);
                least = least.min(edits);
            }
            if least > max_edits {
                return false;
            }
        }
        row[b.len()] <= max_edits
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn edits(a: &str, b: &str, max_edits: usize) -> bool {
        Term::of(a).within_edits(&Term::of(b), max_edits, &mut Vec::new())
    }

    #[test]
    fn an_edit_is_one_scalar_value_and_a_swap_is_two() {
        for (a, b, distance) in [
            ("beta", "beta", 0),
            ("beta", "beto", 1),
            ("abcd", "acbd", 2),
            ("abcd", "ab", 2),
            ("kitten", "sitting", 3),
            ("café", "cafe", 1),
            ("東京都", "東京", 1),
            ("", "ab", 2),
        ] {
            for max_edits in 0..5 {
                let expected = distance <= max_edits;
                assert_eq!(edits(a, b, max_edits), expected, "{a} {b} {max_edits}");
                assert_eq!(edits(b, a, max_edits), expected, "{b} {a} {max_edits}");
            }
            assert!(edits(a, b, usize::MAX));
        }
    }

    /// Against the plain recursive definition, over every pair of short words.
    #[test]
    fn the_table_and_its_shortcuts_agree_with_the_definition() {
        fn distance(a: &[char], b: &[char]) -> usize {
            match (a, b) {
                ([], rest) | (rest, []) => rest.len(),
                ([x, a @ ..], [y, b @ ..]) if x == y => distance(a, b),
                ([_, a_rest @ ..], [_, b_rest @ ..]) => {
                    1 + distance(a_rest, b_rest)
                        .min(distance(a_rest, b))
                        .min(distance(a, b_rest))
                }
            }
        }
        // `a` and U+00A1 share a bit of `letters`.
        let mut words = vec![String::new()];
        for at in 0..40 {
            for c in ['a', 'b', '\u{a1}'] {
                words.push(format!("{}{c}", words[at]));
            }
        }
        for a in &words {
            for b in &words {
                let (left, right) = (Term::of(a), Term::of(b));
                let expected = distance(&left.chars, &right.chars);
                for max_edits in 0..5 {
                    assert_eq!(
                        edits(a, b, max_edits),
                        expected <= max_edits,
                        "{a:?} {b:?} {max_edits}"
                    );
                }
            }
        }
    }

    #[test]
    fn a_query_is_its_distinct_analyzed_terms_and_too_many_are_refused() {
        let called = |query: &str| predicate("body", query, 1).unwrap();
        assert_eq!(called("Running the engines"), called("engine RUN run"));
        assert_ne!(called("run"), called("ran"));
        assert_ne!(called("run"), predicate("body", "run", 2).unwrap());

        let many = |count: usize| (0..count).map(|at| format!("t{at} ")).collect::<String>();
        predicate("body", &many(MAX_QUERY_TERMS), 1).unwrap();
        let error = predicate("body", &many(MAX_QUERY_TERMS + 1), 1).unwrap_err();
        assert!(
            matches!(
                &error,
                OmniError::ResourceLimitExceeded { resource, limit, .. }
                    if resource == "fuzzy_query_terms" && *limit == MAX_QUERY_TERMS as u64
            ),
            "{error}"
        );
    }

    /// Every path that analyzes full text emits the terms recorded for the
    /// analyzer generation in `fixtures/fts_analyzer_terms.json`, in order and
    /// with repeats: the index writer's documents, the tokenizer a reader
    /// rebuilds from the parameters an index stores (its queries and the rows
    /// it does not cover), and both sides of `fuzzy`. A changed term can leave
    /// every query's rows unchanged here and still miss postings an earlier
    /// build wrote, so a difference needs the ADR 0043 audit. The examples pin
    /// the analyzer only, not the postings or scores Lance builds from it.
    #[test]
    fn index_and_fuzzy_analyzers_emit_the_recorded_terms() {
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Recorded {
            generation: String,
            cases: Vec<(String, Vec<String>)>,
        }

        fn terms(mut stream: impl TokenStream) -> Vec<String> {
            let mut terms = Vec::new();
            while let Some(token) = stream.next() {
                terms.push(token.text.clone());
            }
            terms
        }

        let recorded: Recorded =
            serde_json::from_str(include_str!("../fixtures/fts_analyzer_terms.json")).unwrap();
        assert_eq!(recorded.generation, fts_compat::ANALYZER_GENERATION);
        assert!(!recorded.cases.is_empty());

        let params = fts_compat::index_params();
        // Lance stores the parameters as JSON beside the postings and builds
        // a reader's tokenizer from that copy.
        let stored: lance_index::scalar::InvertedIndexParams =
            serde_json::from_str(&serde_json::to_string(&params).unwrap()).unwrap();
        let mut paths = [
            ("index writer", params.build().unwrap()),
            ("index reader", stored.build().unwrap()),
            ("fuzzy", analyzer().unwrap()),
        ];
        let mut inputs = std::collections::HashSet::new();
        let mut differences = Vec::new();
        for (text, expected) in &recorded.cases {
            assert!(inputs.insert(text), "{text:?} is recorded twice");
            for (path, tokenizer) in &mut paths {
                let sides = [
                    ("document", terms(tokenizer.token_stream_for_doc(text))),
                    ("query", terms(tokenizer.token_stream_for_search(text))),
                ];
                for (side, actual) in sides {
                    if actual != *expected {
                        let row = serde_json::to_string(&(text, &actual)).unwrap();
                        differences.push(format!("{path} {side}: {row}"));
                    }
                }
            }
        }
        assert!(
            differences.is_empty(),
            "the analyzer no longer emits the recorded terms:\n{}",
            differences.join("\n")
        );
    }
}
