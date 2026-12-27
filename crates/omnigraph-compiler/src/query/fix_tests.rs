use super::*;
use crate::build_catalog;
use crate::query::codes::{Q014, Q015};
use crate::query::diagnostic::Suggestion;
use crate::schema::parser::parse_schema;

fn catalog() -> Catalog {
    let schema = "node Person { name: String @key\n age: I32? }\nedge Knows: Person -> Person\n";
    build_catalog(&parse_schema(schema).unwrap()).unwrap()
}

fn codes(report: &FixReport) -> Vec<(&str, usize)> {
    report
        .applied
        .iter()
        .map(|(code, n)| (code.as_str(), *n))
        .collect()
}

/// A GQ 2 source respelled over two passes: the refusals' fixes
/// first (one pass, several codes), then the canonical form the compiling
/// text names; the result compiles and names no canonical form.
#[test]
fn printed_fixes_converge_then_canonical_forms_apply() {
    let catalog = catalog();
    let source = "mutation m($n: String) { insert Person { name: $n } }\nquery q() { match { $p: Person  $p.age > 30 } return { $p.name  $p.age } order { $p.age asc } }";
    let out = fix_source(&catalog, source, FixOptions::default());
    assert_eq!(out.report.status, FixStatus::Fixed, "{:?}", out.report);
    assert_eq!(out.report.passes, 2);
    assert_eq!(codes(&out.report), [("L208", 1), ("Q009", 1), ("Q016", 2)]);
    assert!(out.report.applied_for_review.is_empty());
    let fixed = out.fixed.unwrap();
    assert_eq!(
        fixed,
        "query m($n: String) { insert Person { name: $n } }\nquery q() { match { $p: Person, $p.age > 30 } return { $p.name,  $p.age } order { $p.age } }"
    );
    assert!(check_source_all(&catalog, &fixed).is_empty());
    // A fixed text is a fixed point.
    let again = fix_source(&catalog, &fixed, FixOptions::default());
    assert_eq!(again.report.status, FixStatus::Unchanged);
    assert_eq!((again.fixed, again.report.passes), (None, 0));
}

/// A refusal with no fix writes nothing, also when an earlier pass's fix
/// revealed it; the report lists it, positioned in the text of the pass
/// that found it, and keeps what the earlier passes applied.
#[test]
fn a_refusal_without_a_fix_writes_nothing() {
    let catalog = catalog();
    let out = fix_source(
        &catalog,
        "query g() { match { $p: Person } return { $p.nope } }",
        FixOptions::default(),
    );
    assert_eq!(out.report.status, FixStatus::Unfixed);
    assert_eq!(out.fixed, None);
    assert_eq!(out.report.stopped_at_pass, Some(0));
    assert_eq!(out.report.unfixed.len(), 1);
    assert_eq!(out.report.unfixed[0].code.as_str(), "T6");
    assert!(out.report.failed());

    let source = "mutation m() { insert Person { name: \"a\" } }\nquery g() { match { $p: Person } return { $p.nope } }";
    let out = fix_source(&catalog, source, FixOptions::default());
    assert_eq!(out.report.status, FixStatus::Unfixed);
    assert_eq!(out.fixed, None);
    assert_eq!(out.report.stopped_at_pass, Some(1));
    assert_eq!(codes(&out.report), [("Q009", 1)]);
    let unfixed = &out.report.unfixed[0];
    assert_eq!(unfixed.code.as_str(), "T6");
    // `mutation` became `query`: two bytes shorter than the original.
    let original = source.find("$p.nope").unwrap();
    assert_eq!(unfixed.position.unwrap().byte as usize, original - 3);
}

/// A fix printed for review stops the loop unless review fixes are asked
/// for; then it applies and is counted apart.
#[test]
fn a_fix_for_review_applies_only_when_asked() {
    let catalog = catalog();
    let source = "query q() { match { $p: Person } return { $p.name } offset 3 }";
    let out = fix_source(&catalog, source, FixOptions::default());
    assert_eq!(out.report.status, FixStatus::Unfixed);
    let unfixed = &out.report.unfixed[0];
    assert_eq!(unfixed.code, Q015);
    assert_eq!(
        unfixed.suggestion.as_ref().unwrap().applicability,
        Applicability::NeedsReview,
        "the report keeps the fix it did not apply"
    );

    let out = fix_source(&catalog, source, FixOptions { review: true });
    assert_eq!(out.report.status, FixStatus::Fixed);
    assert_eq!(
        out.fixed.as_deref(),
        Some("query q() { match { $p: Person } return { $p.name } }")
    );
    assert_eq!(codes(&out.report), [("Q015", 1)]);
    assert_eq!(out.report.applied_for_review.get("Q015"), Some(&1));
}

/// Canonical forms apply only to a compiling text, and the rows-equal
/// rewrites (`L204`, `L205`) never: they are the author's choice.
#[test]
fn canonical_forms_apply_once_nothing_is_refused() {
    let catalog = catalog();
    let out = fix_source(
        &catalog,
        "query q() { match { $p: Person, $p.name == \"A\" } return { $p.name } order { $p.age asc } }",
        FixOptions::default(),
    );
    // Pass 1 fixes the refusal alone, though the `asc` was there already.
    assert_eq!(out.report.passes, 2);
    assert_eq!(codes(&out.report), [("L208", 1), ("Q014", 1)]);

    for chosen in [
        "query q() { match { $p: Person, count { $f: Person, $p knows $f } >= 1 } return { $p.name } }",
        "query q() { match { $p: Person, count { $f: Person, $p knows $f } = 0 } return { $p.name } }",
    ] {
        assert!(check_source_all(&catalog, chosen).is_empty(), "{chosen}");
        let lint = crate::query::canonical::source_canonical_forms(chosen);
        assert!(
            lint.iter().any(|(_, f)| !f.same_ir),
            "lint names it: {chosen}"
        );
        let out = fix_source(&catalog, chosen, FixOptions::default());
        assert_eq!(out.report.status, FixStatus::Unchanged, "{chosen}");
        assert_eq!(out.fixed, None);
    }
}

fn edit(start: usize, end: usize, replacement: &str) -> TextEdit {
    TextEdit {
        start,
        end,
        replacement: replacement.to_string(),
    }
}

fn candidate(code: &str, edits: Vec<TextEdit>) -> Candidate {
    Candidate {
        code: code.to_string(),
        review: false,
        edits,
    }
}

/// Of two suggestions whose edits overlap, the first in source order
/// applies whole and the other not at all; two inserts at one point
/// conflict, an insert where a replaced range starts or ends does not, and
/// an edit two suggestions share applies once.
#[test]
fn a_pass_applies_whole_suggestions_that_do_not_overlap() {
    let text = "abcdefgh";
    let (out, applied) = apply_candidates(
        text,
        vec![
            // Second in source order; its second edit overlaps the first's.
            candidate("B", vec![edit(6, 7, "G"), edit(2, 4, "")]),
            candidate("A", vec![edit(1, 3, "BC")]),
            candidate("C", vec![edit(5, 5, "+"), edit(5, 6, "F")]),
            candidate("D", vec![edit(5, 5, "*")]),
            candidate("E", vec![edit(6, 6, "!"), edit(1, 3, "BC")]),
            // Outside the text: never applied.
            candidate("F", vec![edit(7, 99, "")]),
        ],
    );
    let codes: Vec<&str> = applied.iter().map(|(c, _)| c.as_str()).collect();
    assert_eq!(codes, ["A", "E", "C"]);
    assert_eq!(out, "aBCde+F!gh");
}

/// The suggestion a pass left out applies in the next pass, which compiles
/// the text the earlier pass wrote.
#[test]
fn an_overlapping_fix_applies_in_a_later_pass() {
    let refusal = |code, start, end, replacement: &str| {
        QueryDiagnostic::parse(code, "m", None).with_suggestion(Suggestion {
            applicability: Applicability::MachineApplicable,
            edits: vec![edit(start, end, replacement)],
        })
    };
    // `ab` → `x` and `bc` → `y` overlap; once `ab` is `x`, `xc` → `z`.
    let out = fix_loop(
        "abc",
        FixOptions::default(),
        |text| match text {
            "abc" => vec![refusal(Q014, 0, 2, "x"), refusal(Q015, 1, 3, "y")],
            "xc" => vec![refusal(Q015, 0, 2, "z")],
            _ => Vec::new(),
        },
        |_| Vec::new(),
    );
    assert_eq!(out.fixed.as_deref(), Some("z"));
    assert_eq!(out.report.passes, 2);
    assert_eq!(codes(&out.report), [("Q014", 1), ("Q015", 1)]);
}

/// Fixes that write a text seen before, or never settle, do not converge,
/// and nothing is written.
#[test]
fn fixes_that_loop_or_never_settle_do_not_converge() {
    let swap = |text: &str| {
        let to = if text == "a" { "b" } else { "a" };
        vec![
            QueryDiagnostic::parse(Q014, "m", None).with_suggestion(Suggestion {
                applicability: Applicability::MachineApplicable,
                edits: vec![edit(0, 1, to)],
            }),
        ]
    };
    let out = fix_loop("a", FixOptions::default(), swap, |_| Vec::new());
    assert_eq!(out.report.status, FixStatus::DoesNotConverge);
    assert_eq!(out.fixed, None);
    assert_eq!(out.report.stopped_at_pass, Some(1));
    assert_eq!(
        out.report.unfixed.len(),
        1,
        "the standing refusal is listed"
    );

    // A canonical form whose fix keeps growing the text.
    let grow = |text: &str| vec![candidate("L208", vec![edit(text.len(), text.len(), "+")])];
    let out = fix_loop("a", FixOptions::default(), |_| Vec::new(), grow);
    assert_eq!(out.report.status, FixStatus::DoesNotConverge);
    assert_eq!(out.report.passes, MAX_FIX_PASSES);
    assert_eq!(out.report.stopped_at_pass, Some(MAX_FIX_PASSES));
    assert_eq!(out.fixed, None);
}

/// The GQ 2 spellings of a name and of its reads are fixed in one pass: an
/// alias written bare, as a string or as SQL's or GraphQL's `name = value`,
/// and an `order` key naming it, and a key naming any other name the
/// declaration binds (a triple's end, an edge binding, a `let`).
#[test]
fn an_order_key_naming_a_name_the_query_binds_is_fixed_to_it() {
    let catalog = catalog();
    for (source, fixed, passes) in [
        (
            "query q() { match { $p: Person } return { $p.name as n } order { n } }",
            "query q() { match { $p: Person } return { $p.name as $n } order { $n } }",
            1,
        ),
        (
            "query q() { match { $p: Person } return { $p.name as n, $p.age as a } order { a desc, n } }",
            "query q() { match { $p: Person } return { $p.name as $n, $p.age as $a } order { $a desc, $n } }",
            1,
        ),
        (
            "query q() { match { $p: Person } return { $p.name as \"Full Name\" } order { full_name } }",
            "query q() { match { $p: Person } return { $p.name as $full_name } order { $full_name } }",
            1,
        ),
        (
            "query q() { match { $p: Person } return { n: $p.name } order { n } }",
            "query q() { match { $p: Person } return { $p.name as $n } order { $n } }",
            1,
        ),
        (
            "query q() { match { $p: Person, $p knows $f } return { $f.name } order { f } }",
            "query q() { match { $p: Person, $p knows $f } return { $f.name } order { $f } }",
            1,
        ),
        (
            "query q() { match { $p: Person, $p $k:knows $f } return { $p.name } order { k } }",
            "query q() { match { $p: Person, $p $k:knows $f } return { $p.name } order { $k } }",
            1,
        ),
        (
            "query q() { match { $p: Person, let $a = $p.age } return { $p.name, $a } order { a } }",
            "query q() { match { $p: Person, let $a = $p.age } return { $p.name, $a } order { $a } }",
            1,
        ),
    ] {
        for review in [false, true] {
            let out = fix_source(&catalog, source, FixOptions { review });
            assert_eq!(
                out.report.status,
                FixStatus::Fixed,
                "{source}\n{:?}",
                out.report
            );
            assert_eq!(out.report.passes, passes, "{source}");
            assert!(out.report.applied_for_review.is_empty(), "{source}");
            assert_eq!(out.fixed.as_deref(), Some(fixed), "{source}");
        }
    }
}

/// A refusal whose suggestion has no edits is a refusal with no fix.
#[test]
fn a_suggestion_without_edits_is_no_fix() {
    let out = fix_loop(
        "a",
        FixOptions { review: true },
        |_| {
            vec![
                QueryDiagnostic::parse(Q014, "m", None).with_suggestion(Suggestion {
                    applicability: Applicability::MachineApplicable,
                    edits: Vec::new(),
                }),
            ]
        },
        |_| Vec::new(),
    );
    assert_eq!(out.report.status, FixStatus::Unfixed);
    assert_eq!(out.report.unfixed.len(), 1);
}

/// GQ 2 texts whose printed fixes once looped, multiplied a statement
/// or stopped: each converges to a compiling text, and the fixed text is a
/// fixed point (replaying the suggestions changes nothing).
#[test]
fn a_predicate_rewrite_requires_one_target_for_each_statement_issue_921() {
    use crate::query::lint::{QueryLintSchemaSource, lint_query_file};
    let schema = "node Doc { n: I32 }\nnode Link { n: I32 }\nedge Link: Doc -> Doc";
    let catalog = build_catalog(&parse_schema(schema).unwrap()).unwrap();
    for body in [
        "delete Link",
        "delete Link where n = 1",
        "update Link set { n: 2 } where n = 1",
        "delete Doc where n = 1 delete Link where n = 2",
        "delete Link where n == 1",
    ] {
        let source = format!("query q() {{ {body} }}");
        let out = fix_source(&catalog, &source, FixOptions { review: true });
        assert_eq!(out.report.status, FixStatus::Unfixed, "{source}");
        assert!(out.fixed.is_none());
        let lint = lint_query_file(
            &catalog,
            &source,
            "q.gq",
            QueryLintSchemaSource::file("s.pg"),
        );
        assert!(
            lint.findings
                .iter()
                .any(|f| f.code == "Q008" && f.suggestion.is_none()),
            "{source}: {lint:?}"
        );
    }
}

#[test]
fn gq_2_shapes_converge_to_a_fixed_point() {
    let schema = "node Doc { name: String @key\n n: I32? }\nnode Note { text: String }\nedge Cites: Doc -> Note\n";
    let catalog = build_catalog(&parse_schema(schema).unwrap()).unwrap();
    for (source, fixed) in [
        // A block of tests alone is a test of the row it is written on:
        // the comma is the one edit, which no rule moves back.
        (
            "query q() {\n  match {\n    $d: Doc\n    count { $d.n > 2 } != 0\n  }\n  return { max($d.n) as $a0 }\n}\n",
            "query q() {\n  match { $d: Doc, count { $d.n > 2 } != 0 }\n  return { max($d.n) as $a0 }\n}\n",
        ),
        // The `insert` after `update … where` runs once, not once per
        // updated row.
        (
            "mutation m() {\n  update Doc set { n: 5 } where n = 1\n  insert Note { text: \"once\" }\n}\n",
            "query m() {\n  insert Note { text: \"once\" }\n  match { $x: Doc, $x.n = 1 }  update $x set { n: 5 }\n}\n",
        ),
    ] {
        let out = fix_source(&catalog, source, FixOptions::default());
        assert_eq!(
            out.report.status,
            FixStatus::Fixed,
            "{source}\n{:?}",
            out.report
        );
        let text = out.fixed.unwrap();
        assert_eq!(text, fixed);
        assert!(check_source_all(&catalog, &text).is_empty(), "{text}");
        let again = fix_source(&catalog, &text, FixOptions::default());
        assert_eq!(again.report.status, FixStatus::Unchanged, "{text}");
    }
}

/// A comment is trivia: the printed fixes keep every comment where it was
/// written, never drop one, and never write code after a `//` on its line.
/// A comment on the lines before a statement or an element moves with it,
/// and one after a statement on its last line stays after it; the fixed
/// text means what the same source without its comments fixes to.
#[test]
fn printed_fixes_keep_comments_where_they_were_written() {
    let schema = "node Doc { name: String @key\n n: I32? }\nnode Note { text: String }\nedge Cites: Doc -> Note\n";
    let catalog = build_catalog(&parse_schema(schema).unwrap()).unwrap();
    for (source, fixed) in [
        (
            "query m() {\n  update Doc set { n: 5 } where n = 1\n  // keep me\n  insert Note { text: \"once\" }\n}\n",
            "query m() {\n  // keep me\n  insert Note { text: \"once\" }\n  match { $x: Doc, $x.n = 1 }  update $x set { n: 5 }\n}\n",
        ),
        (
            "query m() {\n  update Doc set { n: 5 } where n = 1 // after update\n  insert Note { text: \"once\" }\n}\n",
            "query m() {\n  insert Note { text: \"once\" }\n  match { $x: Doc, $x.n = 1 }  update $x set { n: 5 } // after update\n}\n",
        ),
        (
            "query m() {\n  update Doc set { n: 5 } where n = 1\n  // keep me\n  update Note set { text: \"b\" } where text = \"a\"\n}\n",
            "query m() {\n  match { $x: Doc, $x.n = 1 }  update $x set { n: 5 }\n  // keep me\n  match { $n: Note, $n.text = \"a\" }  update $n set { text: \"b\" }\n}\n",
        ),
        (
            "query m() {\n  // first\n  update Doc set { n: 5 } where n = 1\n  insert Note { text: \"once\" }\n  // last\n}\n",
            "query m() {\n  // first\n  insert Note { text: \"once\" }\n  match { $x: Doc, $x.n = 1 }  update $x set { n: 5 }\n  // last\n}\n",
        ),
        (
            "query q() {\n  match {\n    $d: Doc // the doc\n    $d.n > 2 /* small */\n  }\n  return { $d.name }\n}\n",
            "query q() {\n  match { $d: Doc, // the doc\n    $d.n > 2 /* small */  }\n  return { $d.name }\n}\n",
        ),
    ] {
        let out = fix_source(&catalog, source, FixOptions::default());
        assert_eq!(
            out.report.status,
            FixStatus::Fixed,
            "{source}\n{:?}",
            out.report
        );
        let text = out.fixed.unwrap();
        assert_eq!(text, fixed);
        let plain = fix_source(
            &catalog,
            &crate::query::syntax::trivia::without_comments(source),
            FixOptions::default(),
        );
        assert_eq!(
            crate::query::syntax::parse::parse_source(&text).unwrap(),
            crate::query::syntax::parse::parse_source(&plain.fixed.unwrap()).unwrap(),
            "{text}"
        );
        assert_eq!(
            fix_source(&catalog, &text, FixOptions::default())
                .report
                .status,
            FixStatus::Unchanged
        );
    }
}

/// The group rule writes a statement that selects nothing ahead of the
/// group a `T … where` opens. Where that statement changes the type the
/// group selects (`update Doc … where …` then `insert Doc { … }`), the
/// rewrite is refused (`T91`, no fix): every group selects on the write's
/// one snapshot. Two writes keep the order.
#[test]
fn a_moved_insert_of_the_selected_type_stops_at_t91() {
    let schema = "node Doc { name: String @key\n n: I32? }\nnode Note { text: String }\n";
    let catalog = build_catalog(&parse_schema(schema).unwrap()).unwrap();
    let out = fix_source(
        &catalog,
        "query m() { update Doc set { n: 5 } where n = 1  insert Doc { name: \"c\", n: 1 } }",
        FixOptions { review: true },
    );
    assert_eq!(out.report.status, FixStatus::Unfixed, "{:?}", out.report);
    assert_eq!(out.report.unfixed[0].code.as_str(), "T91");
    assert_eq!(codes(&out.report), [("Q008", 1)]);
}

#[test]
fn changing_an_assignment_target_or_a_shared_selection_needs_review() {
    let catalog = catalog();
    for body in [
        r#"match { $p: Person, $p $k:Knows $q } update $p set { $q.age: 9 }"#,
        r#"match { $p: Person, $p $k:Knows $q } update $p set { $k.age: 9 }"#,
        r#"match { $p: Person } update $p set { age: 9 } where name = "a" insert Person { name: "x" }"#,
        r#"match { $p: Person } update $p set { age: 9 } update $p set { age: 10 } where name = "a""#,
    ] {
        let source = format!("query q() {{ {body} }}");
        let out = fix_source(&catalog, &source, FixOptions::default());
        assert_eq!(
            out.report.status,
            FixStatus::Unfixed,
            "{body}: {:?}",
            out.report
        );
        assert!(out.fixed.is_none());
        let reviewed = fix_source(&catalog, &source, FixOptions { review: true });
        assert_eq!(
            reviewed.report.status,
            FixStatus::Fixed,
            "{body}: {:?}",
            reviewed.report
        );
        assert!(!reviewed.report.applied_for_review.is_empty());
    }
}

/// The repair is a change of notation. Check the same typed selection for
/// reads and deletes, including calls repaired over more than one pass.
#[test]
fn keyword_call_fixes_preserve_operand_and_result_boundaries() {
    let catalog = catalog();
    let core = |text: &str| {
        crate::query::check::check_source(&catalog, text)
            .unwrap()
            .remove(0)
            .1
            .unwrap()
            .core
    };
    for sink in ["return { $p.name }", "delete $p"] {
        let q = |test: &str| format!("query q() {{ match {{ $p: Person, {test} }} {sink} }}");
        for (input, intended) in [
            (
                r#"and($p.name = "A" or $p.name = "B", $p.age > 1)"#,
                r#"($p.name = "A" or $p.name = "B") and $p.age > 1"#,
            ),
            ("not and(false, false)", "not (false and false)"),
            (
                "exists($p.age > 0 or false)",
                "($p.age > 0 or false) is not null",
            ),
            (
                r#"not or(in($p.name, ["A", "B"]), false)"#,
                r#"not ($p.name in ["A", "B"] or false)"#,
            ),
        ] {
            let out = fix_source(&catalog, &q(input), FixOptions::default());
            let fixed = out
                .fixed
                .unwrap_or_else(|| panic!("{input}: {:?}", out.report));
            assert_eq!(core(&fixed), core(&q(intended)), "{input} became {fixed}");
        }
    }
}
