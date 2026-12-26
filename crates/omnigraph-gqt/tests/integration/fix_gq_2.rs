//! Replay compiler suggestions on the GQ 2 corpus. The printed fixes alone
//! respell GQ 2 text into GQ 3 (the GQ 3 RFC, section 6, "The
//! respelling map" and "Stored sources at upgrade"), and the respelled text
//! means what the hand rewrite in this tree means.
//!
//! It reads the tree of the pinned GQ 2 commit
//! (`.github/gq-2-commit`) under `OMNIGRAPH_GQ_2_TREE`:
//! every `.gqt` case of the GQT corpus and of the benchmark catalog (a
//! workload with the schema of the fixture `benchmarks.yaml` pairs it with)
//! and every `.gq` file beside a `.pg` of the same stem. Each query step
//! with a success expectation is one text, including its settings, given to
//! [`fix_source`] with its case's schema and review fixes applied
//! in memory. A text whose refusals all print fixes
//! must converge to a compiling text; one stuck at a refusal with no fix is
//! counted by code. For these manual migrations, require a compiling
//! counterpart in a successful step. GQT checks its expected behavior.
//! A counterpart alone does not establish equivalence or count as a fix.
//!
//! Every declaration of a text that compiles, as written or fixed, is then
//! paired with the hand-rewritten counterpart in this tree: the case of the
//! same path, or of the same file name when the path moved (`cases/v2/` was
//! folded into `cases/`), and the step declaring the same name at the same
//! occurrence, counting the steps each side ran. Their typed IR, each
//! compiled against its own case's schema, must be equal, or the difference
//! must be a row of `lint-fix-gq-2.tsv` naming one of [`REASONS`]; a
//! row that matches no difference fails too. A row naming [`PLAN_EQUAL`]
//! is held to its claim: both texts are explained on an empty graph of the
//! case's schema, and their plans must be equal.
//!
//! GQ 2 text written after the pinned commit lives in this tree under
//! [`GQ_2_DIR`] (a repro of a respelling defect), each case paired with
//! the case of the same path under `cases/`, its hand rewrite. Those cases
//! run on every run. Without the pinned tree the test skips the pinned
//! corpus and says so; with `OMNIGRAPH_REQUIRE_GQ_2=1`, as the
//! `Cross-Version Comparison` job sets, it fails instead.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use omnigraph_compiler::catalog::{Catalog, build_catalog};
use omnigraph_compiler::ir::core::CoreDecl;
use omnigraph_compiler::query::check::{check_source, check_source_all};
use omnigraph_compiler::query::fix::{FixOptions, FixOutcome, FixStatus, fix_source};
use omnigraph_compiler::query::syntax::recover::declaration_units;
use omnigraph_compiler::schema::parser::parse_schema;

/// Why a respelled declaration may compile to another typed IR than its
/// hand rewrite, each naming the RFC rule or the edit behind it. A key
/// starting `open:` names a difference no RFC rule sanctions: the test
/// prints it as a warning rather than failing, and it leaves this list when
/// the fix or the RFC changes.
const REASONS: &[(&str, &str)] = &[
    (
        "map.not-coalesce",
        "Section 6's map writes a filter-only negated block as `not coalesce(φ, false)`, or `not (φ)` where φ cannot be null; the printed fix writes the first, the hand rewrite the second, with the same rows.",
    ),
    (
        "map.ranking-normalized",
        "Section 6's ranking rows hold after its normalisation: N7 makes `rank_constant: 60` on `rrf` the default, and the printed fix and the hand rewrite differ only in a rank key that a leading equal key decides.",
    ),
    (
        "hand.renamed-variables",
        "The hand rewrite of a body of several statements reused one variable name in each group, where the group rule's fix binds a fresh one per group; the typed IR differs in the names only.",
    ),
    (
        "map.statement-ahead-of-the-group",
        "The fix of a statement `where` keeps each later statement's own rows: a statement that selects nothing stays ahead of the group the fix opens. The hand rewrite wrote it inside that group, where it runs once per selected row; a key equality selects one row there, so the rows are the same.",
    ),
    (
        "hand.block-kept-as-a-let",
        "A block among the elements naming a name only a later element binds stays in place as a `let` in both texts; the fix names it `$block` and keeps a `not` inside it, the hand rewrite named it for what it tests and renamed the block's own names. The case's expectations hold for both.",
    ),
    (
        PLAN_EQUAL,
        "Section 6's respelling rows keep each filter where GQ 2 wrote it, a brace's tests right after its binding, where the hand rewrite wrote the test later in the list. No GQ 2 filter can fail, and a test that cannot fail is placed by the planner wherever it is written, so the two reads plan alike: the test checks that both texts have the same logical and physical plans on an empty graph of the case's schema.",
    ),
];

/// The reason whose rows the test holds to plan equality as well
/// ([`plans_agree`]).
const PLAN_EQUAL: &str = "map.test-kept-where-written";

const TABLE: &str = "lint-fix-gq-2.tsv";

/// GQ 2 text kept in this tree, each case the GQ 2 side of the
/// case of the same path under `cases/`.
const GQ_2_DIR: &str = "crates/omnigraph-gqt/gq-2";

fn files(dir: &Path, ext: &str, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            files(&path, ext, out);
        } else if path.extension().is_some_and(|e| e == ext) {
            out.push(path);
        }
    }
}

/// One `.gqt` file's sections, `(header, body)`, in order.
fn sections(text: &str) -> Vec<(String, String)> {
    let mut sections: Vec<(String, String)> = Vec::new();
    for line in text.lines() {
        if let Some(header) = line.strip_prefix("--- ") {
            sections.push((header.trim().to_string(), String::new()));
        } else if let Some((_, body)) = sections.last_mut() {
            body.push_str(line);
            body.push('\n');
        }
    }
    sections
}

#[test]
fn replay_keeps_settings_with_declarations_and_excludes_control_and_refused_steps() {
    let input = "set read_work_limit = 50; /* query fake() */ reset plan_budget_limit;\n\
                 query q() { match { $p: Person } return { $p.age } }\n";
    let case = format!(
        "--- query\n{input}--- expect unordered\n\
         --- mutate\nset read_work_limit = 50; branch create work\n--- expect ok\n\
         --- query\n{input}--- params\n{{}}\n--- expect error: budget\n"
    );
    let unit = Unit::case(String::new(), &sections(&case), None);
    assert_eq!(unit.steps, [input]);
    assert_eq!(unit.expected_errors, 1);
    assert_eq!(declared_names(input), ["q"]);
}

/// `None` when `step`, with a comment written at three gaps between its
/// tokens (on a line of its own, at the end of a line, and as a block
/// comment), fixes as `plain`, its fix without them, does: the same status,
/// each declaration's typed IR, and every comment kept unchanged.
fn commented_fix_holds(
    catalog: &Catalog,
    step: &str,
    plain: &FixOutcome,
    n: usize,
) -> Option<String> {
    use crate::law_refusals::{comment_gaps, with_comment};
    use omnigraph_compiler::query::syntax::trivia::comment_spans;
    let gaps = comment_gaps(step);
    if gaps.len() < 3 {
        return None;
    }
    let mut written = step.to_string();
    // From the last gap down, so the earlier offsets hold.
    for (style, at) in [gaps.len() * 3 / 4, gaps.len() / 2, gaps.len() / 4]
        .into_iter()
        .enumerate()
    {
        written = with_comment(&written, gaps[at], style, n * 3 + style);
    }
    let out = fix_source(catalog, &written, FixOptions { review: true });
    if out.report.status != plain.report.status {
        return Some(format!(
            "status {:?}, without the comments {:?}\n{written}",
            out.report.status, plain.report.status
        ));
    }
    let text = out.fixed.clone().unwrap_or_else(|| written.clone());
    // Kept, not reordered: a comment inside a construct a fix rebuilds is
    // written at the construct's start, before one the fix copies.
    let comments = |t: &str| -> Vec<String> {
        let mut c: Vec<String> = comment_spans(t)
            .into_iter()
            .map(|(s, e)| t[s..e].to_string())
            .collect();
        c.sort();
        c
    };
    if comments(&text) != comments(&written) {
        return Some(format!(
            "comments {:?} became {:?}\n{text}",
            comments(&written),
            comments(&text)
        ));
    }
    if let Some(want) = &plain.fixed {
        let got: Vec<_> = typed(catalog, &text)
            .into_iter()
            .map(|(n, r)| (n, r.map_err(|_| ())))
            .collect();
        let want: Vec<_> = typed(catalog, want)
            .into_iter()
            .map(|(n, r)| (n, r.map_err(|_| ())))
            .collect();
        if got != want {
            return Some(format!(
                "another typed IR than without the comments\n{text}"
            ));
        }
    }
    None
}

/// One file of text: its path relative to its tree, its schema and the
/// sources of the steps it ran.
struct Unit {
    path: String,
    schema: Option<String>,
    steps: Vec<String>,
    expected_errors: usize,
}

impl Unit {
    fn case(path: String, sections: &[(String, String)], schema: Option<String>) -> Self {
        let mut steps = Vec::new();
        let mut expected_errors = 0;
        for (i, (header, body)) in sections.iter().enumerate() {
            if !matches!(header.split_whitespace().next(), Some("query" | "mutate"))
                || !declaration_units(body)
                    .iter()
                    .any(|unit| unit.name.is_some())
            {
                continue;
            }
            if sections[i + 1..]
                .iter()
                .find(|(h, _)| h != "params")
                .is_some_and(|(h, _)| h.starts_with("expect error"))
            {
                expected_errors += 1;
            } else {
                steps.push(body.clone());
            }
        }
        Self {
            path,
            schema,
            steps,
            expected_errors,
        }
    }
}

fn schema_of(sections: &[(String, String)]) -> Option<String> {
    sections
        .iter()
        .find(|(h, _)| h == "schema")
        .map(|(_, b)| b.clone())
}

/// Every unit of a tree: GQT cases, benchmark workloads with their
/// fixture's schema and fixtures themselves, and `.gq` files beside a `.pg`.
fn units(root: &Path) -> Vec<Unit> {
    let relative = |p: &Path| {
        p.strip_prefix(root)
            .unwrap_or(p)
            .to_string_lossy()
            .into_owned()
    };
    let mut out = Vec::new();
    let mut cases = Vec::new();
    for dir in [
        "crates/omnigraph-gqt/cases",
        "crates/omnigraph-gqt/cases_slow",
        "benchmarks/fixtures",
    ] {
        files(&root.join(dir), "gqt", &mut cases);
    }
    cases.sort();
    for path in cases {
        let text = std::fs::read_to_string(&path).unwrap_or_default();
        let sections = sections(&text);
        out.push(Unit::case(relative(&path), &sections, schema_of(&sections)));
    }
    // A workload has no schema; `benchmarks.yaml` pairs it with a fixture.
    let catalog =
        std::fs::read_to_string(root.join("benchmarks/benchmarks.yaml")).unwrap_or_default();
    let mut fixture_of: BTreeMap<String, String> = BTreeMap::new();
    let mut fixture = None;
    for line in catalog.lines() {
        let line = line.trim().trim_start_matches("- ");
        if line.starts_with("id:") {
            fixture = None;
        } else if let Some(f) = line.strip_prefix("fixture:") {
            // A registered fixture is a mapping with no schema in the tree.
            fixture = Some(f.trim().to_string()).filter(|f| !f.is_empty());
        } else if let (Some(w), Some(f)) = (line.strip_prefix("workload: "), &fixture) {
            fixture_of.entry(w.trim().to_string()).or_insert(f.clone());
        }
    }
    let mut workloads = Vec::new();
    files(&root.join("benchmarks/workloads"), "gqt", &mut workloads);
    workloads.sort();
    for path in workloads {
        let name = format!("workloads/{}", path.file_name().unwrap().to_string_lossy());
        let schema = fixture_of.get(&name).and_then(|f| {
            let text = std::fs::read_to_string(root.join("benchmarks").join(f)).ok()?;
            schema_of(&sections(&text))
        });
        let text = std::fs::read_to_string(&path).unwrap_or_default();
        out.push(Unit::case(relative(&path), &sections(&text), schema));
    }
    let mut stored = Vec::new();
    for dir in ["crates/omnigraph/tests/fixtures", "docs/user"] {
        files(&root.join(dir), "gq", &mut stored);
    }
    stored.sort();
    for path in stored {
        let Ok(schema) = std::fs::read_to_string(path.with_extension("pg")) else {
            continue;
        };
        out.push(Unit {
            path: relative(&path),
            schema: Some(schema),
            expected_errors: 0,
            steps: vec![std::fs::read_to_string(&path).unwrap_or_default()],
        });
    }
    out
}

fn catalog_of(schema: &str) -> Option<Catalog> {
    build_catalog(&parse_schema(schema).ok()?).ok()
}

/// Each declaration of `source` that compiles, by name, in source order.
fn typed(catalog: &Catalog, source: &str) -> Vec<(String, Result<CoreDecl, String>)> {
    match check_source(catalog, source) {
        Ok(checked) => checked
            .into_iter()
            .map(|(name, r)| {
                (
                    name,
                    r.map(|c| c.core)
                        .map_err(|d| format!("{}: {}", d.code, d.message)),
                )
            })
            .collect(),
        Err(d) => vec![(String::new(), Err(format!("{}: {}", d.code, d.message)))],
    }
}

/// Recover names even when a GQ 2 declaration cannot yet parse as GQ 3.
/// A stuck occurrence still has to occupy its place in the comparison.
fn declared_names(source: &str) -> Vec<String> {
    declaration_units(source)
        .into_iter()
        .filter_map(|unit| unit.name)
        .collect()
}

/// One step's declarations: their names, read from the step's text, and
/// the typed IR of each in the text that was compiled (the respelled one;
/// empty when the fix was stuck).
type Declarations = BTreeMap<(String, usize), (Result<CoreDecl, String>, String)>;

/// The declarations of a unit's steps keyed by `(name, occurrence)`, each
/// with its typed IR against the unit's schema and the text it came from.
fn declarations(catalog: &Catalog, steps: &[(String, String)]) -> Declarations {
    let mut seen: BTreeMap<String, usize> = BTreeMap::new();
    let mut out = BTreeMap::new();
    for (written, compiled) in steps {
        let typed: BTreeMap<String, Result<CoreDecl, String>> =
            typed(catalog, compiled).into_iter().collect();
        for name in declared_names(written) {
            let n = seen.entry(name.clone()).or_default();
            *n += 1;
            let ir = typed
                .get(&name)
                .cloned()
                .unwrap_or_else(|| Err("not compiled".to_string()));
            out.insert((name, *n), (ir, compiled.clone()));
        }
    }
    out
}

/// The cases under [`GQ_2_DIR`] of the tree at `root`.
fn in_tree_gq_2(root: &Path) -> Vec<Unit> {
    let mut cases = Vec::new();
    files(&root.join(GQ_2_DIR), "gqt", &mut cases);
    cases.sort();
    cases
        .into_iter()
        .map(|path| {
            let text = std::fs::read_to_string(&path).unwrap_or_default();
            let sections = sections(&text);
            Unit::case(
                path.strip_prefix(root)
                    .unwrap_or(&path)
                    .to_string_lossy()
                    .into_owned(),
                &sections,
                schema_of(&sections),
            )
        })
        .collect()
}

/// The counterpart in this tree of a GQ 2 path: for a case under
/// [`GQ_2_DIR`], the case of the same path under `cases/`; else the same
/// path, else the one file of the same name (preferring the path less a
/// `v2/` part).
fn counterpart<'a>(path: &str, current: &'a BTreeMap<String, Unit>) -> Option<&'a Unit> {
    if let Some(rest) = path.strip_prefix(GQ_2_DIR) {
        return current.get(&format!("crates/omnigraph-gqt/cases{rest}"));
    }
    if let Some(unit) = current.get(path) {
        return Some(unit);
    }
    let unversioned = path.replace("/v2/", "/");
    if let Some(unit) = current.get(&unversioned) {
        return Some(unit);
    }
    let name = Path::new(path).file_name()?;
    let mut same: Vec<&Unit> = current
        .values()
        .filter(|u| Path::new(&u.path).file_name() == Some(name))
        .collect();
    (same.len() == 1).then(|| same.remove(0))
}

/// Where a successful GQ 2 declaration became a refusal, the case keeps
/// that name for the refusal and shows the supported form alongside it.
const MANUAL_RENAMES: &[(&str, &str, &str)] = &[
    (
        "issue_1277_composed_and_wide_predicates_keep_null_rows_out.gqt",
        "delete_after_disjoint_negated_statements",
        "delete_disjoint_negated_disjuncts",
    ),
    (
        "overlapping_delete_predicates_count_the_union.gqt",
        "delete_three_overlapping",
        "delete_overlapping",
    ),
    (
        "issue_925_multi_update_reads_latest_pending_version.gqt",
        "stale_pending_version_must_not_match_later_where",
        "age_twice",
    ),
    (
        "issue_955_aggregate_comparison.gqt",
        "aggregate_metadata_name_still_orders",
        "aggregate_metadata_without_order",
    ),
    (
        "issue_955_aggregate_comparison.gqt",
        "constant_edge_type_still_orders_groups",
        "groups_without_constant_order",
    ),
    (
        "meta_fields_resolve_by_role.gqt",
        "aggregate_identity_order",
        "aggregate_identity_without_order",
    ),
    (
        "projection_returns_a_bare_node_and_typed_literals.gqt",
        "empty_list_literal",
        "typed_empty_list",
    ),
];

/// A table row: case, declaration, occurrence, aspect, reason, why.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Key {
    case: String,
    declaration: String,
    occurrence: usize,
    aspect: String,
}

fn table() -> BTreeMap<Key, String> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(TABLE);
    let text = std::fs::read_to_string(&path).unwrap_or_default();
    let mut rows = BTreeMap::new();
    for (n, line) in text.lines().enumerate() {
        if line.starts_with('#') || line.trim().is_empty() {
            continue;
        }
        let fields: Vec<&str> = line.split('\t').collect();
        assert_eq!(fields.len(), 6, "{TABLE}:{}: six fields: {line}", n + 1);
        let reason = fields[4];
        assert!(
            REASONS.iter().any(|(key, _)| *key == reason),
            "{TABLE}:{}: unknown reason `{reason}`",
            n + 1
        );
        assert!(!fields[5].trim().is_empty(), "{TABLE}:{}: no why", n + 1);
        let key = Key {
            case: fields[0].to_string(),
            declaration: fields[1].to_string(),
            occurrence: fields[2].parse().expect("occurrence is a number"),
            aspect: fields[3].to_string(),
        };
        assert!(
            rows.insert(key, reason.to_string()).is_none(),
            "{TABLE}:{}: repeated row",
            n + 1
        );
    }
    rows
}

#[derive(Default)]
struct Counts {
    texts: usize,
    no_schema: usize,
    expected_errors: usize,
    compiled_as_written: usize,
    canonical_only: usize,
    fixed: usize,
    fixed_without_review: usize,
    stuck: BTreeMap<String, usize>,
    stuck_texts: BTreeSet<String>,
    stuck_files: BTreeSet<String>,
    stuck_without_review: BTreeMap<String, usize>,
    does_not_converge: Vec<String>,
    declarations: usize,
    no_counterpart: usize,
    ir_equal: usize,
    listed: usize,
    commented: usize,
}

#[test]
fn printed_fixes_respell_the_gq_2_corpus_into_its_hand_rewrite() {
    let here = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let current: BTreeMap<String, Unit> = units(&here)
        .into_iter()
        .map(|u| (u.path.clone(), u))
        .collect();
    let mut gq_2 = in_tree_gq_2(&here);
    assert!(!gq_2.is_empty(), "{GQ_2_DIR} holds no GQ 2 case");
    let pinned = std::env::var_os("OMNIGRAPH_GQ_2_TREE").map(PathBuf::from);
    match &pinned {
        Some(tree) => {
            let pinned = units(tree);
            assert!(
                pinned.len() > 100,
                "{} holds {} units: not the GQ 2 tree",
                tree.display(),
                pinned.len()
            );
            gq_2.extend(pinned);
        }
        None => {
            assert!(
                std::env::var("OMNIGRAPH_REQUIRE_GQ_2").as_deref() != Ok("1"),
                "OMNIGRAPH_REQUIRE_GQ_2=1 needs OMNIGRAPH_GQ_2_TREE, the GQ 2 checkout"
            );
            println!(
                "skipped the pinned corpus: OMNIGRAPH_GQ_2_TREE names no GQ 2 tree; {} in-tree cases run",
                gq_2.len()
            );
        }
    }
    let rows = table();
    let mut matched: BTreeSet<Key> = BTreeSet::new();
    let mut unlisted: Vec<String> = Vec::new();
    let mut warnings: Vec<String> = Vec::new();
    let mut counts = Counts::default();
    let mut manual = 0;
    let mut renamed = BTreeSet::new();
    let mut missing = Vec::new();
    let mut paired_in_tree = 0;
    let mut comment_violations: Vec<String> = Vec::new();
    let mut plan_checks: Vec<PlanCheck> = Vec::new();
    for unit in gq_2 {
        counts.expected_errors += unit.expected_errors;
        let catalog = unit.schema.as_deref().and_then(catalog_of);
        let Some(catalog) = catalog else {
            counts.no_schema += unit.steps.len();
            continue;
        };
        let mut respelled = Vec::new();
        for step in &unit.steps {
            counts.texts += 1;
            let as_written = check_source_all(&catalog, step).is_empty();
            let machine = fix_source(&catalog, step, FixOptions::default());
            match machine.report.status {
                FixStatus::Unfixed => {
                    let code = machine.report.unfixed[0].code.to_string();
                    *counts.stuck_without_review.entry(code).or_default() += 1;
                }
                FixStatus::Fixed if !as_written => counts.fixed_without_review += 1,
                _ => {}
            }
            let out = fix_source(&catalog, step, FixOptions { review: true });
            // Every fourth text, with three comments written between its
            // tokens, fixes as it does without them.
            if counts.texts % 4 == 0
                && let Some(violation) = commented_fix_holds(&catalog, step, &out, counts.texts)
            {
                comment_violations.push(format!("{}: {violation}", unit.path));
            }
            counts.commented += usize::from(counts.texts % 4 == 0);
            match out.report.status {
                FixStatus::Unchanged => {
                    counts.compiled_as_written += 1;
                    respelled.push(step.clone());
                }
                FixStatus::Fixed => {
                    if as_written {
                        counts.compiled_as_written += 1;
                        counts.canonical_only += 1;
                    } else {
                        counts.fixed += 1;
                    }
                    respelled.push(out.fixed.unwrap());
                }
                FixStatus::Unfixed => {
                    let code = out.report.unfixed[0].code.to_string();
                    if std::env::var("OMNIGRAPH_FIX_GQ_2_SHOW").as_deref() == Ok("1") {
                        println!(
                            "--- stuck {} at {code}: {}\n{step}",
                            unit.path, out.report.unfixed[0].message
                        );
                    }
                    *counts.stuck.entry(code).or_default() += 1;
                    counts.stuck_texts.insert(step.clone());
                    counts.stuck_files.insert(unit.path.clone());
                    assert!(
                        !declared_names(step).is_empty(),
                        "{}: unnamed manual migration",
                        unit.path
                    );
                    // Keep the occurrences of later steps aligned.
                    respelled.push(String::new());
                }
                FixStatus::DoesNotConverge => {
                    counts.does_not_converge.push(format!(
                        "{}: does not converge at pass {:?}",
                        unit.path, out.report.stopped_at_pass
                    ));
                    respelled.push(String::new());
                }
            }
        }
        let in_tree = unit.path.starts_with(GQ_2_DIR);
        let needs_rewrite = respelled.iter().any(String::is_empty);
        let Some(other) = counterpart(&unit.path, &current) else {
            assert!(
                !needs_rewrite,
                "{}: missing manual migration case",
                unit.path
            );
            assert!(!in_tree, "{}: no hand rewrite under cases/", unit.path);
            counts.no_counterpart += respelled.iter().filter(|s| !s.is_empty()).count();
            continue;
        };
        paired_in_tree += usize::from(in_tree);
        let Some(other_catalog) = other.schema.as_deref().and_then(catalog_of) else {
            assert!(
                !needs_rewrite,
                "{}: no schema for manual migration",
                unit.path
            );
            continue;
        };
        let theirs = declarations(
            &other_catalog,
            &other
                .steps
                .iter()
                .map(|s| (s.clone(), s.clone()))
                .collect::<Vec<_>>(),
        );
        let ours = declarations(
            &catalog,
            &unit
                .steps
                .iter()
                .cloned()
                .zip(respelled)
                .collect::<Vec<_>>(),
        );
        for ((name, occurrence), (ir, text)) in ours {
            if text.is_empty() {
                let replacement = MANUAL_RENAMES
                    .iter()
                    .find(|(case, old, _)| Path::new(&unit.path).ends_with(case) && *old == name)
                    .map_or(name.as_str(), |row| {
                        renamed.insert(row);
                        row.2
                    });
                match theirs.get(&(replacement.to_owned(), occurrence)) {
                    Some((Ok(_), source)) => {
                        manual += 1;
                        if std::env::var("OMNIGRAPH_FIX_GQ_2_SHOW").as_deref() == Ok("1") {
                            println!(
                                "--- manual {} {name} #{occurrence} -> {}\n{source}",
                                unit.path, other.path
                            );
                        }
                    }
                    _ => missing.push(format!("{}: {name} #{occurrence}", unit.path)),
                }
                continue;
            }
            let Ok(ir) = ir else { continue };
            counts.declarations += 1;
            let Some(hand) = theirs.get(&(name.clone(), occurrence)) else {
                counts.no_counterpart += 1;
                continue;
            };
            let (hand, hand_text) = hand;
            let aspect = match hand {
                Ok(hand) if *hand == ir => {
                    counts.ir_equal += 1;
                    continue;
                }
                Ok(_) => "ir",
                Err(_) => "counterpart-refused",
            };
            let key = Key {
                case: unit.path.clone(),
                declaration: name.clone(),
                occurrence,
                aspect: aspect.to_string(),
            };
            if let Some(reason) = rows.get(&key) {
                counts.listed += 1;
                if reason == PLAN_EQUAL {
                    plan_checks.push(PlanCheck {
                        case: unit.path.clone(),
                        declaration: name.clone(),
                        schema: other.schema.clone().unwrap_or_default(),
                        respelled: text.clone(),
                        hand: hand_text.clone(),
                    });
                }
                if reason.starts_with("open:") {
                    warnings.push(format!(
                        "{}\t{name}\t{occurrence}\t{aspect}\t{reason}",
                        unit.path
                    ));
                }
                matched.insert(key);
            } else {
                // `OMNIGRAPH_FIX_GQ_2_SHOW=1` prints both texts.
                if std::env::var("OMNIGRAPH_FIX_GQ_2_SHOW").as_deref() == Ok("1") {
                    println!(
                        "--- {}\t{name}\t{occurrence}\t{aspect}\n{text}\n--- hand rewrite\n{hand_text}",
                        unit.path
                    );
                }
                unlisted.push(format!("{}\t{name}\t{occurrence}\t{aspect}", unit.path));
            }
        }
    }
    // Without the pinned tree, its rows match nothing and are not stale.
    let stale: Vec<&Key> = rows
        .keys()
        .filter(|k| !matched.contains(k))
        .filter(|k| pinned.is_some() || k.case.starts_with(GQ_2_DIR))
        .collect();
    println!(
        "GQ 2 declaration steps excluded because they expect errors: {}",
        counts.expected_errors
    );
    println!("in-tree GQ 2 cases paired with their hand rewrite: {paired_in_tree}");
    let stuck: usize = counts.stuck.values().sum();
    let stuck_without_review: usize = counts.stuck_without_review.values().sum();
    println!(
        "GQ 2 texts: {}; schema refused: {}; compiled as written: {} (of which canonical forms respelled: {}); fixed and compiled: {} ({} without review fixes); stuck: {stuck} {:?} (without review fixes: {stuck_without_review} {:?}); does not converge: {}",
        counts.texts,
        counts.no_schema,
        counts.compiled_as_written,
        counts.canonical_only,
        counts.fixed,
        counts.fixed_without_review,
        counts.stuck,
        counts.stuck_without_review,
        counts.does_not_converge.len(),
    );
    println!(
        "Unfixed GQ 2 occurrences: {stuck} across {} files, {} distinct source texts (before edits, ignoring schema)",
        counts.stuck_files.len(),
        counts.stuck_texts.len(),
    );
    println!(
        "declarations compiled: {}; IR equal to the hand rewrite: {}; listed differences: {}; no counterpart: {}",
        counts.declarations, counts.ir_equal, counts.listed, counts.no_counterpart
    );
    for warning in &warnings {
        println!("warning: a difference no RFC rule sanctions: {warning}");
    }
    println!(
        "texts fixed again with comments written between their tokens: {}",
        counts.commented
    );
    assert!(
        comment_violations.is_empty(),
        "texts whose fix changes with comments written between their tokens:\n{}",
        comment_violations.join("\n")
    );
    assert!(
        counts.does_not_converge.is_empty(),
        "printed fixes that do not converge:\n{}",
        counts.does_not_converge.join("\n")
    );
    if pinned.is_some() {
        for row in MANUAL_RENAMES {
            assert!(renamed.contains(row), "unused manual migration: {row:?}");
        }
    }
    println!("Manual migrations with a compiling counterpart: {manual}");
    assert!(
        missing.is_empty(),
        "manual migrations without a compiling counterpart in a successful step:\n{}",
        missing.join("\n")
    );
    assert!(
        unlisted.is_empty(),
        "respelled declarations whose typed IR differs from the hand rewrite, not in {TABLE}:\n{}",
        unlisted.join("\n")
    );
    assert!(
        stale.is_empty(),
        "{TABLE} rows that match no difference: {stale:?}"
    );
    let disagreeing = plans_agree(&plan_checks);
    println!(
        "rows held to plan equality ({PLAN_EQUAL}): {}",
        plan_checks.len()
    );
    assert!(
        disagreeing.is_empty(),
        "{TABLE} rows listed as `{PLAN_EQUAL}` whose two texts plan differently:\n{}",
        disagreeing.join("\n")
    );
}

/// A respelled declaration and its hand rewrite listed as
/// [`PLAN_EQUAL`], with the hand rewrite's schema.
struct PlanCheck {
    case: String,
    declaration: String,
    schema: String,
    respelled: String,
    hand: String,
}

/// The rows of `checks` whose two texts do not plan alike: each pair is
/// explained on an empty graph of its schema, one graph per schema, with
/// the same value for each declared parameter, and the logical plan, the
/// physical plan and the logical hash compared.
fn plans_agree(checks: &[PlanCheck]) -> Vec<String> {
    use omnigraph::Session;
    use omnigraph::db::{Omnigraph, ReadTarget};
    use omnigraph::settings::SessionSettings;
    use omnigraph_compiler::query_input::{
        JsonParamMode, find_named_query, json_params_to_param_map,
    };
    use serde_json::{Value, json};
    use std::sync::Arc;

    // One value of each declared type, the same for both texts.
    fn value_of(type_name: &str) -> Value {
        let t = type_name.trim();
        if t.starts_with('[') {
            return json!([]);
        }
        if let Some(rest) = t.strip_prefix("Vector(") {
            let n = rest
                .split([',', ')'])
                .next()
                .and_then(|n| n.trim().parse::<usize>().ok())
                .unwrap_or(1);
            return json!(vec![0.5; n]);
        }
        match t {
            "String" => json!("x"),
            "Bool" => json!(true),
            "F32" | "F64" => json!(0.5),
            "Date" => json!("2024-01-01"),
            "DateTime" => json!("2024-01-01T00:00:00Z"),
            _ => json!(1),
        }
    }
    let runtime = tokio::runtime::Runtime::new().expect("a runtime");
    let mut by_schema: BTreeMap<&str, Vec<&PlanCheck>> = BTreeMap::new();
    for check in checks {
        by_schema
            .entry(check.schema.as_str())
            .or_default()
            .push(check);
    }
    let mut disagreeing = Vec::new();
    for (schema, checks) in by_schema {
        runtime.block_on(async {
            let dir = tempfile::tempdir().expect("a directory");
            let db = match Omnigraph::init(dir.path().to_str().unwrap(), schema).await {
                Ok(db) => db,
                Err(e) => {
                    for c in &checks {
                        disagreeing.push(format!("{}\t{}: init: {e}", c.case, c.declaration));
                    }
                    return;
                }
            };
            let session = Session::from_defaults(Arc::new(db), SessionSettings::default());
            for c in checks {
                let mut plans = Vec::new();
                for text in [&c.respelled, &c.hand] {
                    let params = find_named_query(text, &c.declaration)
                        .ok()
                        .and_then(|decl| {
                            let values: serde_json::Map<String, Value> = decl
                                .params
                                .iter()
                                .map(|p| (p.name.clone(), value_of(&p.type_name)))
                                .collect();
                            json_params_to_param_map(
                                Some(&Value::Object(values)),
                                &decl.params,
                                JsonParamMode::Standard,
                            )
                            .ok()
                        });
                    let explained = session
                        .explain_query(
                            ReadTarget::branch("main"),
                            text,
                            &c.declaration,
                            &params.unwrap_or_default(),
                        )
                        .await
                        .map(|e| {
                            (
                                e["logical_plan"].clone(),
                                e["physical_plan"].clone(),
                                e["logical_hash"].clone(),
                            )
                        })
                        .map_err(|e| e.to_string());
                    plans.push(explained);
                }
                match (&plans[0], &plans[1]) {
                    (Ok(a), Ok(b)) if a == b => {}
                    (Ok(_), Ok(_)) => {
                        disagreeing.push(format!("{}\t{}: the plans differ", c.case, c.declaration))
                    }
                    (Err(e), _) | (_, Err(e)) => {
                        disagreeing.push(format!("{}\t{}: explain: {e}", c.case, c.declaration))
                    }
                }
            }
        });
    }
    disagreeing
}
