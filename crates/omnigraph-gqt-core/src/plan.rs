//! The `--- expect plan` section: assertions over the plan a query step runs
//! under, checked against the engine's explain document without
//! executing the query. Each line names one fact of one node; nothing is
//! compared as rendered text.
//!
//! ```text
//! scan Doc as $d: columns [__id, slug]
//! scan Doc: not columns [embedding]
//! scan Doc as $d: filter reads [d.state]
//! scan Doc as $b: no filter
//! scan Doc as $d: access id_lookup
//! hash join $d
//! hash join $d ran id_lookup
//! hash join $d ran id_lookup, refused under 131072 bytes
//! score $d: bm25 fallback two_pass ran two_pass
//! anti join $x: key_set
//! anti join $p: key_set ran id_lookup
//! anti join $p: key_set ran id_lookup, from 1 keys
//! scan Doc as $d: ranked nearest fetch 10
//! scan Doc as $d: ranked nearest fetch 10 nprobes 20
//! scan Doc as $d: ranked nearest diagnostics present
//! expand $d Knows $e: mode indexed_scan
//! expand $d Knows $e: mode indexed_scan ran csr
//! expand $d Knows $e: mode indexed_scan ran csr, at hop 2 from 12 rows
//! contains join $p.text contains $m.number
//! cross join $p.text contains $m.number
//! scan Passage as $p: runtime filter text
//! scan Passage as $p: no runtime filter
//! filter reads [a.state, b.state]
//! hydrate $d: columns [body, title]
//! decision access_path $d: hash_join
//! decision expand_mode $s $d: csr, from 4 rows indexed_scan
//! pass projection_pushdown
//! not pass aggregate_pushdown
//! validation scope exact_subset
//! ```
//!
//! A `ran` claim names the side of the node's declared switch that ran,
//! read from the execution report of the same run (the last attempt of the
//! node's row), joined to the explain row by the node's `id`. The tail of a
//! `ran` clause reads the same report's run-time choices of that node: where
//! the run took the side it ended on, and the number it had counted there.
//! A `decision` line's `from <n> rows <choice>` reads the same run's
//! profile: the rows it counted for the node the decision's row estimate
//! stands for, and what the pass's rule chooses from them.

use std::collections::BTreeMap;

use omnigraph_compiler::catalog::Catalog;
use omnigraph_compiler::settings::DecisionPin;
use omnigraph_planner::ValidationScope;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::load_plan::PipelineClaim;
use crate::report::{Attempt, Report};

const FORMS: &str = "forms: `scan <Type>[ as $var]: columns [a, b]`, `scan <Type>[ as $var]: not columns [a, b]`, `scan <Type>[ as $var]: filter reads [v.a]`, `scan <Type>[ as $var]: no filter`, `scan <Type>[ as $var]: access id_lookup`, `scan <Type>[ as $var]: access sequential`, `scan <Type>[ as $var]: access index_probe <column>[ <btree|bitmap|label_list|ngram>]`, `hash join $var[ ran <hash_join|id_lookup>[, refused under <n> bytes]]`, `score $var: <bm25|distance>[ fallback <two_pass|none>][ ran <one_pass|two_pass>]`, `anti join $var: <correlated|key_set>[ ran <sequential|id_lookup>[, from <n> keys]]`, `scan <Type>[ as $var]: ranked <nearest|bm25>[ fetch <n>][ nprobes <n>][ diagnostics present]`, `scan <Type>[ as $var]: runtime filter <column>`, `scan <Type>[ as $var]: no runtime filter`, `scan <Type>[ as $var]: sent <= <n>`, `scan <Type>[ as $var]: rows <n> <exact|at_most|estimate>`, `contains join $h.x contains $n.y`, `cross join $h.x contains $n.y`, `expand $src <Edge> $dst: mode <csr|indexed_scan>[ ran <csr|indexed_scan>[, at <start|hop <n>|batch> from <n> rows]]`, `filter reads [a.x, b.y]`, `sort tiebreak [$a.@id, $e.@type]`, `expand $src <Edge> $dst: rows <n> <exact|at_most|estimate>`, `fuse $var: arms [nearest, bm25, distance, ordered, rrf][ per outer row]`, `expand $a $b: selection alternation [Knows out, Likes in]`, `sort no tiebreak`, `aggregate <column>: <func>([distinct ]<Type>) <accumulator> <overflow> -> <Type>`, `block aggregate <gq>: <func>(<Type>) <accumulator> <overflow> -> <Type>`, `result columns [<name>: <Type>, ...]`, `type <gq>: <Type>`, `cast <gq>: <Type> -> <Type>`, `no cast <gq>`, `no scan <Type> as $var`, `hydrate $var: columns [a, b]`, `decision <pass> $var[ $var]: <choice>[, from <n> rows <choice>]`, `pass <name>`, `not pass <name>`, `validation scope <exact_subset|invariants_only>`, `pipeline <n>: <Source>[ -> <Operator>]* => <sink>[ after <n>[, <m>]]`";

const ID_LOOKUP: &str = "id_lookup";
const JOIN_SIDES: [&str; 2] = ["hash_join", "id_lookup"];
const SCORE_KINDS: [&str; 2] = ["bm25", "distance"];
const SCORE_SIDES: [&str; 2] = ["one_pass", "two_pass"];
const EXPAND_MODES: [&str; 2] = ["csr", "indexed_scan"];
const ANTI_JOIN_STRATEGIES: [&str; 2] = ["correlated", "key_set"];
/// The sides of a block's declared switch: its outer scan read whole, or
/// the inner tree's keys fetched by id.
const ANTI_JOIN_SIDES: [&str; 2] = ["sequential", "id_lookup"];

/// A pass, the keys of its record that hold the decision's bindings, and the
/// choices of its rule.
type DecisionRow = (
    &'static str,
    &'static [&'static str],
    &'static [&'static str],
);

/// The passes whose cost rule records its decision: the record's keys that
/// hold the bindings a `decision` line names, and the rule's choices.
const DECISIONS: [DecisionRow; 4] = [
    ("access_path", &["binding"], &JOIN_SIDES),
    ("expand_mode", &["src", "dst"], &EXPAND_MODES),
    ("anti_join_strategy", &["outer_var"], &ANTI_JOIN_STRATEGIES),
    ("late_materialization", &["binding"], &["early", "late"]),
];
const DECISION_FORM: &str =
    "claims `decision <pass> $var[ $var]: <choice>[, from <n> rows <choice>]`";

/// What a `decision` line claims of the run: the rows it counted for the
/// node the decision's row estimate stands for, and the choice of the pass's
/// rule from them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct FromActualRows {
    rows: u64,
    chosen: String,
}

/// What the tail of an `expand` line's `ran` clause claims: where the run
/// took the mode it ended on, and the rows it had counted there.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub(crate) struct TakenAt {
    site: ExpandSite,
    rows: u64,
}

/// A place an `Expand` asks its cost rule during the run: before its first
/// hop, at the top of a later hop, or before an input batch of one hop.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ExpandSite {
    Start,
    Hop(u64),
    Batch,
}

impl TakenAt {
    /// `at <start|hop <n>|batch> from <n> rows`, its words separated by any
    /// whitespace; `None` for any other text.
    fn parse(tail: &str) -> Option<Self> {
        let (site, rows) = match tail.split_whitespace().collect::<Vec<_>>()[..] {
            ["at", "start", "from", rows, "rows"] => (ExpandSite::Start, rows),
            ["at", "hop", hop, "from", rows, "rows"] => (ExpandSite::Hop(count(hop)?), rows),
            ["at", "batch", "from", rows, "rows"] => (ExpandSite::Batch, rows),
            _ => return None,
        };
        Some(Self {
            site,
            rows: count(rows)?,
        })
    }
}

/// An unsigned integer spelled in digits alone.
fn count(word: &str) -> Option<u64> {
    word.bytes()
        .all(|byte| byte.is_ascii_digit())
        .then(|| word.parse().ok())
        .flatten()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct AggregateClaim {
    column: String,
    func: String,
    #[serde(default)]
    distinct: bool,
    input: String,
    accumulator: omnigraph_planner::Accumulator,
    overflow: omnigraph_planner::Overflow,
    result: String,
}

/// What one `scan` line claims of the selected scans.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum ScanClaim {
    /// The scans project exactly `columns`, or none of them when `negated`.
    Columns { columns: Vec<String>, negated: bool },
    /// The scans carry a pushed filter reading exactly `reads`.
    FilterReads { reads: Vec<String> },
    /// The scans carry no pushed filter.
    NoFilter,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum PlanLine {
    Type {
        gq: String,
        ty: String,
    },
    Cast {
        gq: String,
        from: String,
        to: String,
    },
    NoCast {
        gq: String,
    },
    ResultColumns {
        columns: Vec<String>,
    },
    Aggregate {
        claim: AggregateClaim,
    },
    BlockAggregate {
        claim: AggregateClaim,
    },
    /// No scan of `type_name` binds `binding`: a traversal's end that
    /// nothing reads more of than its identity.
    NoScan {
        type_name: String,
        binding: String,
    },
    /// The scans of `type_name` (all of them, or the one bound to `binding`)
    /// satisfy `claim`.
    Scan {
        type_name: String,
        binding: Option<String>,
        claim: ScanClaim,
    },
    /// A physical scan is a traversal's destination reached by the per-slice
    /// id lookup (`id_restriction` `input`).
    ScanAccess {
        type_name: String,
        binding: Option<String>,
    },
    /// A physical scan is sequential (`column` absent) or probes an index
    /// on `column`, of the `family` when one is claimed.
    ScanIndex {
        type_name: String,
        binding: Option<String>,
        column: Option<String>,
        family: Option<String>,
    },
    /// A physical `HashJoin` reaches `$binding`'s rows through a build of
    /// its table; `ran` claims the side of its declared switch the run took,
    /// and `refused` the pool, in bytes, that refused that build.
    HashJoin {
        binding: String,
        ran: Option<String>,
        refused: Option<u64>,
    },
    /// Every physical exact `Score` of `$binding` is of kind `score`; when claimed,
    /// it declares `fallback` (`None` within: `fallback none`), and the run
    /// took the side `ran` of the switch a `bm25` declares.
    Score {
        binding: String,
        score: String,
        fallback: Option<Option<String>>,
        ran: Option<String>,
    },
    /// Every physical `AntiJoin` correlated on `$outer_var` reaches its
    /// block's matches by `strategy`; `ran` claims the side of its declared
    /// switch, and `keys` the distinct keys it had counted when it took it.
    AntiJoin {
        outer_var: String,
        strategy: String,
        ran: Option<String>,
        keys: Option<u64>,
    },
    /// One of the selected physical scans is ranked by the named index,
    /// asking it for `fetch` candidates and under the probe cap `nprobes`
    /// (`0` no cap) when claimed; a fusion's `nearest` arms each rank their
    /// own scan, and its exact arms scan the target unranked.
    ScanRanked {
        type_name: String,
        binding: Option<String>,
        index: String,
        fetch: Option<u64>,
        nprobes: Option<u64>,
        /// Every selected nearest scan must have a measured attempt.
        diagnostics: bool,
    },
    /// Every selected physical scan is marked with a runtime filter on
    /// `column`, or with none when `column` is `None`.
    ScanRuntimeFilter {
        type_name: String,
        binding: Option<String>,
        column: Option<String>,
    },
    /// Every selected physical scan sent at most `at_most` rows in the run,
    /// summed over its attempts and read from the execution report; the
    /// work a scan did, which no row expectation sees.
    ScanRows {
        type_name: String,
        binding: Option<String>,
        at_most: u64,
    },
    /// Every selected physical scan's `properties.estimate` is `rows` rows of
    /// the kind `claim` (`exact`, `at_most` or `estimate`): the planner's own
    /// statement of what the scan produces, read from the explain document.
    ScanEstimate {
        type_name: String,
        binding: Option<String>,
        rows: u64,
        claim: String,
    },
    /// The physical `Expand` from `$src` over `edge_type` to `$dst` carries
    /// `properties.estimate` of `rows` rows of the kind `claim`.
    ExpandEstimate {
        src: String,
        edge_type: Option<String>,
        dst: String,
        rows: u64,
        claim: String,
    },
    /// A physical `ContainsJoin` pairs `$haystack contains $needle`, each a
    /// `binding.property`.
    ContainsJoin {
        haystack: String,
        needle: String,
    },
    /// A physical `CrossJoin` holds the conjunct `$haystack contains $needle`
    /// among its `filters`: the plain filtered product, no `ContainsJoin`.
    CrossJoin {
        haystack: String,
        needle: String,
    },
    /// The physical `Expand` from `$src` over `edge_type` to `$dst` runs in
    /// `mode` (`csr` or `indexed_scan`), and when `ran` is claimed, the run
    /// ended on that mode; `at` claims where it took it.
    ExpandMode {
        src: String,
        edge_type: Option<String>,
        dst: String,
        mode: String,
        ran: Option<String>,
        at: Option<TakenAt>,
    },
    /// Exact resolved selection, including member order and direction.
    EdgeSelection {
        src: String,
        dst: String,
        selection_kind: String,
        members: Vec<(String, String)>,
    },
    /// A physical `Fuse` of `target` whose arms rank as `arms`, in written
    /// order, partitioned per outer row exactly when `partitioned` (`per
    /// outer row`: an `rrf` whose arms read the enclosing scope).
    Fuse {
        target: String,
        arms: Vec<String>,
        partitioned: bool,
    },
    /// An in-memory `Filter` node stays in the plan reading exactly `reads`.
    Filter {
        reads: Vec<String>,
    },
    /// A physical `Sort` declares exactly the ordered identity keys after its
    /// keys, none when empty.
    Sort {
        tiebreak: Vec<String>,
    },
    /// A physical `HydrateColumns` fetches exactly `columns` of `$binding` by
    /// row address for the rows that reached the output.
    Hydrate {
        binding: String,
        columns: Vec<String>,
    },
    /// Every record of the cost decision `pass` that holds each `keyed`
    /// binding under its record key chose `chosen`; with `again`, the run's
    /// profile made each again from that many drained rows, with that choice.
    Decision {
        pass: String,
        keyed: Vec<(String, String)>,
        chosen: String,
        again: Option<FromActualRows>,
    },
    /// The optimizer pass `name` fired, or did not when `negated`.
    Pass {
        name: String,
        negated: bool,
    },
    /// Acceptance checked the plan to `scope` (`exact_subset` or
    /// `invariants_only`), as the document's `validation` reports it.
    ValidationScope {
        scope: String,
    },
    /// The document's `pipelines` hold `claim` at its position: the physical
    /// plan cut at the operators that hold their whole input.
    Pipeline {
        claim: PipelineClaim,
    },
}

#[derive(Debug, Default)]
pub(crate) struct PlanExpect {
    pub lines: Vec<PlanLine>,
}

const PIN_FORM: &str = "`<pass> $var[ $var]: <choice>`";

/// The [`DECISIONS`] row and the bindings a selector `<pass> $var[ $var]`
/// names, one binding per key of the row; else what the selector must name.
fn decision_selector(selector: &str) -> Result<(DecisionRow, Vec<&str>), &'static str> {
    let mut words = selector.split_whitespace();
    let pass = words.next().unwrap_or_default();
    let Some(row) = DECISIONS.iter().find(|(name, ..)| *name == pass) else {
        return Err(
            "names a pass whose cost rule records its decision: `access_path`, `expand_mode`, `anti_join_strategy` or `late_materialization`",
        );
    };
    let bindings = words
        .map(|word| word.strip_prefix('$').filter(|name| identifier(name)))
        .collect::<Option<Vec<_>>>()
        .filter(|bindings| bindings.len() == row.1.len())
        .ok_or(
            "names the decision's bindings with `$`: one, or the source and destination of an `expand_mode`",
        )?;
    Ok((*row, bindings))
}

/// The pass of a decision's record or fact and its bindings, read by the
/// pass's keys; `None` for a pass that records no decision.
fn decided_at(record: &Value) -> Option<(&str, Vec<&str>)> {
    let pass = record["pass"].as_str()?;
    let (_, keys, _) = DECISIONS.iter().find(|(name, ..)| *name == pass)?;
    let bindings = keys
        .iter()
        .map(|key| record[*key].as_str())
        .collect::<Option<Vec<_>>>()?;
    Some((pass, bindings))
}

/// The pins of a `--- pin` body: per line a cost decision's pass, its
/// bindings and the choice it is fixed to. A line's whole choice may be
/// the enclosing loop's `${var}`, checked against the pass per iteration.
pub(crate) fn parse_pin_body(
    body: &[(usize, &str)],
    loop_var: Option<&str>,
) -> Result<Vec<DecisionPin>, String> {
    let mut pins: Vec<DecisionPin> = Vec::new();
    for (index, raw) in body {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let refused = |what: &str| {
            format!(
                "line {}: `--- pin` {what}: `{line}` ({PIN_FORM})",
                index + 1
            )
        };
        let (selector, choice) = line
            .split_once(':')
            .ok_or_else(|| refused("takes one decision and its choice per line"))?;
        let ((pass, _, choices), bindings) = decision_selector(selector).map_err(refused)?;
        let choice = choice.trim();
        let looped = loop_var.is_some_and(|var| choice == format!("${{{var}}}"));
        if !looped && !choices.contains(&choice) {
            return Err(refused(&format!("names a choice of `{pass}`: {choices:?}")));
        }
        if pins
            .iter()
            .any(|pin| pin.pass == pass && pin.bindings == bindings)
        {
            return Err(refused("pins one decision twice"));
        }
        pins.push(DecisionPin {
            pass: pass.to_string(),
            bindings: bindings.into_iter().map(str::to_string).collect(),
            choice: choice.to_string(),
        });
    }
    if pins.is_empty() {
        return Err(format!("`--- pin` holds no pin ({PIN_FORM})"));
    }
    Ok(pins)
}

/// `pins` for one run: each choice spelled out, a loop value in place of its
/// `${var}`. Refuses a value that is no choice of its line's pass.
pub(crate) fn resolved_pins(
    pins: &[DecisionPin],
    resolve: impl Fn(&str) -> String,
) -> Result<Vec<DecisionPin>, String> {
    pins.iter()
        .map(|pin| {
            let choice = resolve(&pin.choice);
            let known = DECISIONS
                .iter()
                .any(|(pass, _, choices)| *pass == pin.pass && choices.contains(&choice.as_str()));
            if !known {
                return Err(format!(
                    "`--- pin`: `{choice}` is no choice of `{}`",
                    pin.pass
                ));
            }
            Ok(DecisionPin {
                choice,
                ..pin.clone()
            })
        })
        .collect()
}

fn pin_line(pass: &str, bindings: &[&str], choice: &str) -> String {
    let bindings: String = bindings
        .iter()
        .map(|binding| format!(" ${binding}"))
        .collect();
    format!("`{pass}{bindings}: {choice}`")
}

/// The pins the plan did not take, if any: those `taken`, the plan's
/// `assumptions.settings`, does not list, with the decisions `explain` records.
pub(crate) fn untaken_pins(
    pins: &[DecisionPin],
    taken: &BTreeMap<String, String>,
    explain: &Value,
) -> Option<String> {
    let untaken: Vec<String> = pins
        .iter()
        .filter_map(|pin| {
            let bindings: Vec<&str> = pin.bindings.iter().map(String::as_str).collect();
            let key = DecisionPin::setting_key(&pin.pass, &bindings);
            (taken.get(&key) != Some(&pin.choice))
                .then(|| pin_line(&pin.pass, &bindings, &pin.choice))
        })
        .collect();
    if untaken.is_empty() {
        return None;
    }
    let recorded: Vec<String> = explain["decisions"]
        .as_array()
        .map_or(&[][..], Vec::as_slice)
        .iter()
        .filter_map(|record| {
            let (pass, bindings) = decided_at(record)?;
            Some(pin_line(pass, &bindings, record["chosen"].as_str()?))
        })
        .collect();
    Some(format!(
        "pinned {}, but the plan did not take it; a pin names a decision site of this plan, and the plan records {}",
        untaken.join(", "),
        if recorded.is_empty() {
            "none".to_string()
        } else {
            recorded.join(", ")
        }
    ))
}

pub(crate) fn parse_plan_body(body: &[(usize, &str)]) -> Result<Vec<PlanLine>, String> {
    let mut lines = Vec::new();
    for (index, raw) in body {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let refused = |what: &str| {
            format!(
                "line {}: `--- expect plan` {what}: `{line}` ({FORMS})",
                index + 1
            )
        };
        if let Some(name) = line
            .strip_prefix("not pass ")
            .map(|name| (name, true))
            .or_else(|| line.strip_prefix("pass ").map(|name| (name, false)))
        {
            let (name, negated) = name;
            let name = name.trim();
            if omnigraph_planner::PassId::parse(name).is_none() {
                return Err(refused("names a known optimizer pass"));
            }
            lines.push(PlanLine::Pass {
                name: name.to_string(),
                negated,
            });
            continue;
        }
        if let Some(scope) = line.strip_prefix("validation scope ") {
            let scope = scope.trim();
            if ![
                ValidationScope::ExactSubset.as_str(),
                ValidationScope::InvariantsOnly.as_str(),
            ]
            .contains(&scope)
            {
                return Err(refused("names `exact_subset` or `invariants_only`"));
            }
            lines.push(PlanLine::ValidationScope {
                scope: scope.to_string(),
            });
            continue;
        }
        if let Some(pipeline) = line.strip_prefix("pipeline ") {
            let Some(claim) = PipelineClaim::parse(pipeline) else {
                return Err(refused(
                    "is `pipeline <n>: <Source>[ -> <Operator>]* => <sink>[ after <n>[, <m>]]`",
                ));
            };
            lines.push(PlanLine::Pipeline { claim });
            continue;
        }
        if let Some(scan) = line.strip_prefix("no scan ") {
            let Some((type_name, binding)) = scan
                .split_once(" as $")
                .map(|(type_name, binding)| (type_name.trim(), binding.trim()))
                .filter(|(type_name, binding)| identifier(type_name) && identifier(binding))
            else {
                return Err(refused("is `no scan <Type> as $var`"));
            };
            lines.push(PlanLine::NoScan {
                type_name: type_name.to_string(),
                binding: binding.to_string(),
            });
            continue;
        }
        if let Some(gq) = line.strip_prefix("no cast ") {
            let gq = gq.trim();
            if gq.is_empty() {
                return Err(refused("names an expression after `no cast`"));
            }
            lines.push(PlanLine::NoCast { gq: gq.to_string() });
            continue;
        }
        if let Some((claim, cast)) = line
            .strip_prefix("type ")
            .map(|s| (s, false))
            .or_else(|| line.strip_prefix("cast ").map(|s| (s, true)))
        {
            let (gq, types) = claim
                .rsplit_once(':')
                .ok_or_else(|| refused("separates expression and type with `:`"))?;
            let gq = gq.trim();
            if gq.is_empty() {
                return Err(refused("names a nonempty expression"));
            }
            if cast {
                let (from, to) = types
                    .split_once("->")
                    .ok_or_else(|| refused("separates cast types with `->`"))?;
                let from = expression_type(from.trim())
                    .ok_or_else(|| refused("names a valid source type"))?;
                let to = expression_type(to.trim())
                    .ok_or_else(|| refused("names a valid target type"))?;
                lines.push(PlanLine::Cast {
                    gq: gq.to_string(),
                    from,
                    to,
                });
            } else {
                let ty = expression_type(types.trim())
                    .ok_or_else(|| refused("names a valid expression type"))?;
                lines.push(PlanLine::Type {
                    gq: gq.to_string(),
                    ty,
                });
            }
            continue;
        }
        if let Some(list) = line.strip_prefix("filter reads") {
            let reads = column_list(list).ok_or_else(|| refused("lists reads in `[...]`"))?;
            lines.push(PlanLine::Filter { reads });
            continue;
        }
        if let Some(list) = line.strip_prefix("result columns ") {
            let columns = bracket_list(list, |item| {
                let lines = crate::shape::parse_shape_body(&[(0, item)]).ok()?;
                let [line] = lines.as_slice() else {
                    return None;
                };
                Some(crate::shape::spell_shape_line(line))
            })
            .ok_or_else(|| refused("lists result columns as `[name: Type, ...]`"))?;
            lines.push(PlanLine::ResultColumns { columns });
            continue;
        }
        if let Some((claim, block)) = line
            .strip_prefix("aggregate ")
            .map(|claim| (claim, false))
            .or_else(|| {
                line.strip_prefix("block aggregate ")
                    .map(|claim| (claim, true))
            })
        {
            let (column, call) = claim
                .split_once(':')
                .ok_or_else(|| refused("separates the aggregate column with `:`"))?;
            let (func, argument) = call
                .trim()
                .split_once('(')
                .ok_or_else(|| refused("spells an aggregate as `func(Type)`"))?;
            let (argument, result) = argument
                .split_once("->")
                .ok_or_else(|| refused("separates the result type with `->`"))?;
            let (input, arithmetic) = argument
                .rsplit_once(')')
                .ok_or_else(|| refused("closes the aggregate argument with `)`"))?;
            let words: Vec<_> = arithmetic.split_whitespace().collect();
            let [accumulator, overflow] = words.as_slice() else {
                return Err(refused("names an accumulator and an overflow rule"));
            };
            let column = column.trim();
            let valid_column = if block {
                !column.is_empty()
            } else {
                crate::shape::parse_shape_body(&[(0, &format!("{column}: I64"))]).is_ok()
            };
            if !valid_column || !["count", "sum", "avg", "min", "max"].contains(&func) {
                return Err(refused(
                    "names a result column and a known aggregate function",
                ));
            }
            let (distinct, input) = match input.trim().strip_prefix("distinct ") {
                Some(input) => (true, input),
                None => (false, input),
            };
            let input = aggregate_type(input.trim())
                .ok_or_else(|| refused("names a declared input type"))?;
            let result = aggregate_type(result.trim())
                .ok_or_else(|| refused("names a declared result type"))?;
            let accumulator = serde_json::from_value(Value::String((*accumulator).to_string()))
                .map_err(|_| refused("names count, exact_integer, float64 or extremum"))?;
            let overflow = serde_json::from_value(Value::String((*overflow).to_string()))
                .map_err(|_| refused("names round_to_nearest or error"))?;
            let claim = AggregateClaim {
                column: column.to_string(),
                func: func.to_string(),
                distinct,
                input,
                accumulator,
                overflow,
                result,
            };
            lines.push(if block {
                PlanLine::BlockAggregate { claim }
            } else {
                PlanLine::Aggregate { claim }
            });
            continue;
        }
        if let Some(claim) = line.strip_prefix("fuse ") {
            let (claim, partitioned) = match claim.trim_end().strip_suffix(" per outer row") {
                Some(claim) => (claim, true),
                None => (claim, false),
            };
            let (target, arms) = claim
                .split_once(':')
                .and_then(|(target, arms)| {
                    let target = target.trim().strip_prefix('$')?;
                    let arms = arms.trim().strip_prefix("arms")?.trim();
                    let arms = arms.strip_prefix('[')?.strip_suffix(']')?;
                    let arms: Vec<String> = arms
                        .split(',')
                        .map(|arm| arm.trim().to_string())
                        .filter(|arm| !arm.is_empty())
                        .collect();
                    let known = ["nearest", "bm25", "distance", "ordered", "rrf"];
                    arms.iter()
                        .all(|arm| known.contains(&arm.as_str()))
                        .then(|| (target.to_string(), arms))
                })
                .ok_or_else(|| {
                    refused("claims `fuse $var: arms [nearest, bm25, distance, ordered, rrf][ per outer row]`")
                })?;
            lines.push(PlanLine::Fuse {
                target,
                arms,
                partitioned,
            });
            continue;
        }
        if let Some(claim) = line.strip_prefix("sort ") {
            let claim = claim.trim();
            let tiebreak = if claim == "no tiebreak" {
                Vec::new()
            } else {
                claim
                    .strip_prefix("tiebreak")
                    .and_then(identity_key_list)
                    .ok_or_else(|| refused("claims `tiebreak [$a, $b]` or `no tiebreak`"))?
            };
            lines.push(PlanLine::Sort { tiebreak });
            continue;
        }
        if let Some(rest) = line.strip_prefix("hydrate ") {
            let (binding, claim) = rest
                .split_once(':')
                .ok_or_else(|| refused("claims `hydrate $var: columns [a, b]`"))?;
            let binding = binding
                .trim()
                .strip_prefix('$')
                .filter(|binding| identifier(binding))
                .ok_or_else(|| refused("names the hydrated binding with `$`"))?;
            let columns = claim
                .trim()
                .strip_prefix("columns")
                .and_then(column_list)
                .ok_or_else(|| refused("claims `hydrate $var: columns [a, b]`"))?;
            lines.push(PlanLine::Hydrate {
                binding: binding.to_string(),
                columns,
            });
            continue;
        }
        if let Some(rest) = line.strip_prefix("decision ") {
            let (selector, claim) = rest.split_once(':').ok_or_else(|| refused(DECISION_FORM))?;
            let ((pass, keys, choices), bindings) = decision_selector(selector).map_err(refused)?;
            let keyed: Vec<(String, String)> = bindings
                .into_iter()
                .zip(keys.iter())
                .map(|(binding, key)| (key.to_string(), binding.to_string()))
                .collect();
            let (chosen, again) = match claim.split_once(',') {
                None => (claim.trim(), None),
                Some((chosen, again)) => {
                    let again = match again.split_whitespace().collect::<Vec<_>>()[..] {
                        ["from", rows, "rows", choice] => {
                            rows.parse().ok().map(|rows| (rows, choice))
                        }
                        _ => None,
                    };
                    (
                        chosen.trim(),
                        Some(again.ok_or_else(|| refused(DECISION_FORM))?),
                    )
                }
            };
            let known = |choice: &str| choices.contains(&choice);
            if !known(chosen) || again.is_some_and(|(_, choice)| !known(choice)) {
                return Err(refused(&format!("names a choice of `{pass}`: {choices:?}")));
            }
            lines.push(PlanLine::Decision {
                pass: pass.to_string(),
                keyed,
                chosen: chosen.to_string(),
                again: again.map(|(rows, choice)| FromActualRows {
                    rows,
                    chosen: choice.to_string(),
                }),
            });
            continue;
        }
        if let Some(rest) = line.strip_prefix("hash join ") {
            let rest = rest.trim_start();
            let (binding, claim) = rest.split_once(' ').unwrap_or((rest, ""));
            let binding = binding
                .strip_prefix('$')
                .filter(|binding| identifier(binding))
                .ok_or_else(|| refused("names the joined binding with `$`"))?;
            let (clause, tail) = clause_and_tail(claim);
            let claimed = choice_and_ran(&format!("{ID_LOOKUP} {clause}"), &JOIN_SIDES).and_then(
                |(_, ran)| {
                    let refused_at = match tail.as_deref() {
                        None => None,
                        Some(["refused", "under", bytes, "bytes"])
                            if ran.as_deref() == Some(ID_LOOKUP) =>
                        {
                            Some(count(bytes)?)
                        }
                        Some(_) => return None,
                    };
                    Some((ran, refused_at))
                },
            );
            let Some((ran, refused_at)) = claimed else {
                return Err(refused(
                    "claims `hash join $var[ ran <hash_join|id_lookup>]`, and after `ran id_lookup` at most `, refused under <n> bytes`",
                ));
            };
            lines.push(PlanLine::HashJoin {
                binding: binding.to_string(),
                ran,
                refused: refused_at,
            });
            continue;
        }
        if let Some(rest) = line.strip_prefix("score ") {
            let usage = "claims `score $var: <bm25|distance>[ fallback <two_pass|none>][ ran <one_pass|two_pass>]`";
            let (binding, claim) = rest.split_once(':').ok_or_else(|| refused(usage))?;
            let binding = binding
                .trim()
                .strip_prefix('$')
                .filter(|binding| identifier(binding))
                .ok_or_else(|| refused("names the scored binding with `$`"))?;
            let mut words = claim.split_whitespace();
            let kind = words
                .next()
                .filter(|kind| SCORE_KINDS.contains(kind))
                .ok_or_else(|| refused(usage))?;
            let mut fallback = None;
            let mut ran = None;
            let mut next = words.next();
            if next == Some("fallback") {
                fallback = match words.next() {
                    Some("none") => Some(None),
                    Some("two_pass") => Some(Some("two_pass".to_string())),
                    _ => return Err(refused(usage)),
                };
                next = words.next();
            }
            if next == Some("ran") {
                ran = Some(
                    words
                        .next()
                        .filter(|side| SCORE_SIDES.contains(side))
                        .ok_or_else(|| refused(usage))?
                        .to_string(),
                );
                next = words.next();
            }
            if next.is_some() {
                return Err(refused(usage));
            }
            lines.push(PlanLine::Score {
                binding: binding.to_string(),
                score: kind.to_string(),
                fallback,
                ran,
            });
            continue;
        }
        if let Some(rest) = line.strip_prefix("anti join ") {
            let claim = rest.split_once(':').and_then(|(outer_var, strategy)| {
                let outer_var = outer_var
                    .trim()
                    .strip_prefix('$')
                    .filter(|v| identifier(v))?;
                let (clause, tail) = clause_and_tail(strategy);
                let mut words = clause.split_whitespace();
                let strategy = words
                    .next()
                    .filter(|word| ANTI_JOIN_STRATEGIES.contains(word))?;
                let ran = match (words.next(), words.next(), words.next()) {
                    (None, _, _) => None,
                    (Some("ran"), Some(side), None) if ANTI_JOIN_SIDES.contains(&side) => {
                        Some(side.to_string())
                    }
                    _ => return None,
                };
                let keys = match tail.as_deref() {
                    None => None,
                    Some(["from", keys, "keys"]) if ran.is_some() => Some(count(keys)?),
                    Some(_) => return None,
                };
                Some((outer_var.to_string(), strategy.to_string(), ran, keys))
            });
            let Some((outer_var, strategy, ran, keys)) = claim else {
                return Err(refused(
                    "claims `anti join $var: <correlated|key_set>[ ran <sequential|id_lookup>[, from <n> keys]]`",
                ));
            };
            lines.push(PlanLine::AntiJoin {
                outer_var,
                strategy,
                ran,
                keys,
            });
            continue;
        }
        let join = if let Some(rest) = line.strip_prefix("contains join ") {
            Some((rest, "contains join"))
        } else {
            line.strip_prefix("cross join ")
                .map(|rest| (rest, "cross join"))
        };
        if let Some((rest, head)) = join {
            let words: Vec<&str> = rest.split_whitespace().collect();
            let (haystack, needle) = match words[..] {
                [haystack, "contains", needle] => {
                    match (property_ref(haystack), property_ref(needle)) {
                        (Some(haystack), Some(needle)) => (haystack, needle),
                        _ => return Err(refused("names both columns as `$binding.property`")),
                    }
                }
                _ => return Err(refused(&format!("claims `{head} $h.x contains $n.y`"))),
            };
            lines.push(if head == "contains join" {
                PlanLine::ContainsJoin { haystack, needle }
            } else {
                PlanLine::CrossJoin { haystack, needle }
            });
            continue;
        }
        let (rest, expand) = if let Some(rest) = line.strip_prefix("scan ") {
            (rest, false)
        } else if let Some(rest) = line.strip_prefix("expand ") {
            (rest, true)
        } else {
            return Err(refused(
                "knows seventeen line heads: `scan`, `hash join`, `score`, `anti join`, `contains join`, `cross join`, `expand`, `decision`, `filter`, `sort`, `rank fuse`, `aggregate`, `result columns`, `type`, `cast`, `no cast`, `pass`",
            ));
        };
        let Some((selector, claim)) = rest.split_once(':') else {
            return Err(refused("separates the scan from its claim with `:`"));
        };
        if expand {
            let ends: Vec<&str> = selector.split_whitespace().collect();
            let (src, edge_type, dst) = match ends.as_slice() {
                [src, dst] => (*src, None, *dst),
                [src, edge, dst] if identifier(edge) => (*src, Some((*edge).to_string()), *dst),
                _ => return Err(refused("spells `$src [<Edge>] $dst`")),
            };
            let (Some(src), Some(dst)) = (src.strip_prefix('$'), dst.strip_prefix('$')) else {
                return Err(refused("names both bindings with `$`"));
            };
            if !identifier(src) || !identifier(dst) {
                return Err(refused("names nonempty traversal bindings"));
            }
            if let Some(selection) = claim.trim().strip_prefix("selection ") {
                if edge_type.is_some() {
                    return Err(refused("selection names only its endpoint bindings"));
                }
                let (kind, list) = selection
                    .split_once(' ')
                    .ok_or_else(|| refused("lists selection members"))?;
                if !["named", "alternation", "wildcard"].contains(&kind) {
                    return Err(refused("uses named, alternation or wildcard"));
                }
                let inner = list
                    .trim()
                    .strip_prefix('[')
                    .and_then(|list| list.strip_suffix(']'))
                    .ok_or_else(|| refused("lists members in [...]"))?;
                let mut members = Vec::new();
                if !inner.trim().is_empty() {
                    for member in inner.split(',') {
                        let (name, direction) = member
                            .trim()
                            .rsplit_once(' ')
                            .ok_or_else(|| refused("spells each member as `Type out|in|both`"))?;
                        let name = if name.starts_with('"') {
                            serde_json::from_str::<String>(name).ok()
                        } else {
                            identifier(name).then(|| name.to_string())
                        }
                        .ok_or_else(|| refused("names a member type"))?;
                        if !["out", "in", "both"].contains(&direction) {
                            return Err(refused("uses out, in or both"));
                        }
                        members.push((name, direction.to_string()));
                    }
                }
                lines.push(PlanLine::EdgeSelection {
                    src: src.to_string(),
                    dst: dst.to_string(),
                    selection_kind: kind.to_string(),
                    members,
                });
                continue;
            }
            if let Some(estimate) = claim.trim().strip_prefix("rows ") {
                let (rows, kind) = rows_and_kind(estimate).ok_or_else(|| {
                    refused("claims `rows <n> <exact|at_most|estimate>`, one unsigned integer and one kind")
                })?;
                lines.push(PlanLine::ExpandEstimate {
                    src: src.to_string(),
                    edge_type,
                    dst: dst.to_string(),
                    rows,
                    claim: kind,
                });
                continue;
            }
            let (mode, ran, at) = claim
                .trim()
                .strip_prefix("mode ")
                .and_then(|rest| {
                    let (clause, tail) = match rest.split_once(',') {
                        None => (rest, None),
                        Some((clause, tail)) => (clause, Some(tail)),
                    };
                    let (mode, ran) = choice_and_ran(clause, &EXPAND_MODES)?;
                    let at = match tail {
                        None => None,
                        Some(tail) if ran.is_some() => Some(TakenAt::parse(tail)?),
                        Some(_) => return None,
                    };
                    Some((mode, ran, at))
                })
                .ok_or_else(|| {
                    refused("claims `mode <csr|indexed_scan>[ ran <csr|indexed_scan>[, at <start|hop <n>|batch> from <n> rows]]` or `rows <n> <exact|at_most|estimate>`")
                })?;
            lines.push(PlanLine::ExpandMode {
                src: src.to_string(),
                edge_type,
                dst: dst.to_string(),
                mode,
                ran,
                at,
            });
            continue;
        }
        let (type_name, binding) = match selector.trim().split_once(" as ") {
            Some((type_name, binding)) => {
                let Some(binding) = binding.trim().strip_prefix('$') else {
                    return Err(refused("names the binding with `$`"));
                };
                (type_name.trim().to_string(), Some(binding.to_string()))
            }
            None => (selector.trim().to_string(), None),
        };
        if binding.as_ref().is_some_and(|name| !identifier(name)) {
            return Err(refused("names one nonempty binding"));
        }
        if !crate::shape::is_type_name(&type_name) {
            return Err(refused("names one node type"));
        }
        let claim = claim.trim();
        let claim = if claim == "no filter" {
            ScanClaim::NoFilter
        } else if claim == "no runtime filter" {
            lines.push(PlanLine::ScanRuntimeFilter {
                type_name,
                binding,
                column: None,
            });
            continue;
        } else if let Some(column) = claim.strip_prefix("runtime filter ") {
            let column = column.trim();
            if !identifier(column) {
                return Err(refused("claims `runtime filter <column>`, one column name"));
            }
            lines.push(PlanLine::ScanRuntimeFilter {
                type_name,
                binding,
                column: Some(column.to_string()),
            });
            continue;
        } else if let Some(sent) = claim.strip_prefix("sent ") {
            let words: Vec<_> = sent.split_whitespace().collect();
            let at_most = match words.as_slice() {
                ["<=", count] => count.parse::<u64>().ok(),
                _ => None,
            }
            .ok_or_else(|| refused("claims `sent <= <n>`, one unsigned integer"))?;
            lines.push(PlanLine::ScanRows {
                type_name,
                binding,
                at_most,
            });
            continue;
        } else if let Some(estimate) = claim.strip_prefix("rows ") {
            let (rows, kind) = rows_and_kind(estimate).ok_or_else(|| {
                refused(
                    "claims `rows <n> <exact|at_most|estimate>`, one unsigned integer and one kind",
                )
            })?;
            lines.push(PlanLine::ScanEstimate {
                type_name,
                binding,
                rows,
                claim: kind,
            });
            continue;
        } else if let Some(ranked) = claim.strip_prefix("ranked ") {
            let mut words = ranked.split_whitespace();
            let kind = words
                .next()
                .filter(|kind| *kind == "nearest")
                .ok_or_else(|| refused("claims `ranked nearest`"))?;
            let mut fetch = None;
            let mut nprobes = None;
            let mut diagnostics = false;
            while let Some(key) = words.next() {
                let value = words.next();
                let count = value.and_then(|count| count.parse::<u64>().ok());
                match (key, count, value) {
                    ("fetch", Some(count), _)
                        if fetch.is_none() && nprobes.is_none() && !diagnostics =>
                    {
                        fetch = Some(count);
                    }
                    ("nprobes", Some(count), _) if nprobes.is_none() && !diagnostics => {
                        nprobes = Some(count);
                    }
                    ("diagnostics", _, Some("present")) if !diagnostics => {
                        diagnostics = true;
                    }
                    _ => {
                        return Err(refused(
                            "claims `ranked nearest[ fetch <n>][ nprobes <n>][ diagnostics present]`: each key optional, at most once, in that order",
                        ));
                    }
                }
            }
            lines.push(PlanLine::ScanRanked {
                type_name,
                binding,
                index: kind.to_string(),
                fetch,
                nprobes,
                diagnostics,
            });
            continue;
        } else if let Some(access) = claim.strip_prefix("access ") {
            let words: Vec<_> = access.split_whitespace().collect();
            match words.as_slice() {
                [ID_LOOKUP] => lines.push(PlanLine::ScanAccess { type_name, binding }),
                ["sequential"] => lines.push(PlanLine::ScanIndex {
                    type_name,
                    binding,
                    column: None,
                    family: None,
                }),
                ["index_probe", column] if identifier(column) => lines.push(PlanLine::ScanIndex {
                    type_name,
                    binding,
                    column: Some((*column).to_string()),
                    family: None,
                }),
                ["index_probe", column, kind]
                    if identifier(column) && INDEX_KINDS.contains(kind) =>
                {
                    lines.push(PlanLine::ScanIndex {
                        type_name,
                        binding,
                        column: Some((*column).to_string()),
                        family: Some((*kind).to_string()),
                    })
                }
                _ => {
                    return Err(refused(
                        "claims `access id_lookup`, `access sequential` or `access index_probe <column>[ <btree|bitmap|label_list|ngram>]`",
                    ));
                }
            }
            continue;
        } else if let Some(list) = claim.strip_prefix("filter reads") {
            ScanClaim::FilterReads {
                reads: column_list(list).ok_or_else(|| refused("lists reads in `[...]`"))?,
            }
        } else {
            let (negated, list) = match claim.strip_prefix("not columns") {
                Some(list) => (true, list),
                None => match claim.strip_prefix("columns") {
                    Some(list) => (false, list),
                    None => {
                        return Err(refused(
                            "claims `columns`, `not columns`, `filter reads`, `no filter`, `access`, `ranked`, `runtime filter`, `no runtime filter`, `sent <= <n>` or `rows <n> <exact|at_most|estimate>`",
                        ));
                    }
                },
            };
            ScanClaim::Columns {
                columns: column_list(list).ok_or_else(|| refused("lists columns in `[...]`"))?,
                negated,
            }
        };
        lines.push(PlanLine::Scan {
            type_name,
            binding,
            claim,
        });
    }
    if lines.is_empty() {
        return Err("`--- expect plan` carries at least one line".to_string());
    }
    Ok(lines)
}

/// The kinds a row estimate claims, the planner's `EstimateKind` spellings.
const ESTIMATE_KINDS: [&str; 3] = ["exact", "at_most", "estimate"];

/// `<n> <kind>` of a `rows` claim: one unsigned integer and one of
/// `ESTIMATE_KINDS`, nothing else.
fn rows_and_kind(rest: &str) -> Option<(u64, String)> {
    let words: Vec<&str> = rest.split_whitespace().collect();
    match words.as_slice() {
        [rows, kind]
            if ESTIMATE_KINDS.contains(kind) && rows.bytes().all(|byte| byte.is_ascii_digit()) =>
        {
            rows.parse::<u64>()
                .ok()
                .map(|rows| (rows, (*kind).to_string()))
        }
        _ => None,
    }
}

/// The `properties.estimate` of a physical node as `(rows, kind)`, `None`
/// when the node carries none.
fn planned_estimate(node: &Value) -> Option<(u64, String)> {
    let estimate = node.get("properties")?.get("estimate")?;
    Some((
        estimate.get("rows")?.as_u64()?,
        estimate.get("kind")?.as_str()?.to_string(),
    ))
}

/// `binding.property` of a `$binding.property` reference, `None` for any
/// other spelling.
fn property_ref(text: &str) -> Option<String> {
    let (binding, property) = text.strip_prefix('$')?.split_once('.')?;
    (identifier(binding) && identifier(property)).then(|| format!("{binding}.{property}"))
}

fn expression_type(text: &str) -> Option<String> {
    let base = text.strip_suffix('?').unwrap_or(text);
    if base == "exact_integer" || base == "[exact_integer]" {
        return Some(text.to_string());
    }
    // An edge reference, as `count($k)` reads it: `edge` and its selector's
    // types, `?` where an `optional` introduced it.
    if let Some(types) = base.strip_prefix("edge ") {
        return types
            .split('|')
            .all(crate::shape::is_type_name)
            .then(|| text.to_string());
    }
    // A node reference an `optional` introduced.
    if base != text && crate::shape::is_type_name(base) && crate::shape::parse_type(base).is_none()
    {
        return Some(text.to_string());
    }
    aggregate_type(text)
}

fn aggregate_type(text: &str) -> Option<String> {
    if text == "exact_integer" {
        return Some(text.to_string());
    }
    match crate::shape::parse_type(text) {
        Some(prop)
            if prop.enum_values.is_none()
                && prop.scalar != omnigraph_compiler::ScalarType::Blob =>
        {
            Some(prop.display_name())
        }
        Some(_) => None,
        None => crate::shape::is_type_name(text).then(|| text.to_string()),
    }
}

fn identifier(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|ch| ch == '_' || ch.is_ascii_alphabetic())
        && chars.all(|ch| ch == '_' || ch.is_ascii_alphanumeric())
}

/// A non-empty `[$a, $b]` list of bindings, or `None` when the text is not one.
fn identity_key_list(text: &str) -> Option<Vec<String>> {
    bracket_list(text, |part| {
        let text = part.strip_prefix('$')?;
        let (binding, property) = text.split_once('.').unwrap_or((text, "@id"));
        (identifier(binding) && ["@id", "@type"].contains(&property))
            .then(|| format!("${binding}.{property}"))
    })
}

fn declared_keys(node: &Value, key: &str) -> Result<Vec<String>, String> {
    node.get(key)
        .and_then(Value::as_array)
        .and_then(|keys| {
            keys.iter()
                .map(|key| key.as_str().map(str::to_string))
                .collect()
        })
        .ok_or_else(|| {
            let kind = node
                .get("node")
                .and_then(Value::as_str)
                .unwrap_or("unknown");
            let id = node
                .get("id")
                .and_then(Value::as_u64)
                .map(|id| format!(" (node {id})"))
                .unwrap_or_default();
            format!("expect plan: the physical `{kind}`{id} carries no `{key}` key")
        })
}

fn column_list(text: &str) -> Option<Vec<String>> {
    bracket_list(text, |column| {
        column
            .split('.')
            .all(identifier)
            .then(|| column.to_string())
    })
}

/// The items of a non-empty `[a, b]` list, each trimmed and read by `item`;
/// `None` when the text is not such a list or `item` refuses one.
fn bracket_list(text: &str, item: impl Fn(&str) -> Option<String>) -> Option<Vec<String>> {
    let inner = text.trim().strip_prefix('[')?.strip_suffix(']')?;
    inner.split(',').map(|part| item(part.trim())).collect()
}

pub(crate) fn validate_plan_columns(lines: &[PlanLine], catalog: &Catalog) -> Result<(), String> {
    for line in lines {
        let types: Vec<&str> = match line {
            PlanLine::Type { ty, .. } => vec![ty],
            PlanLine::Cast { from, to, .. } => vec![from, to],
            _ => vec![],
        };
        for ty in types {
            if crate::shape::is_type_name(ty)
                && crate::shape::parse_type(ty).is_none()
                && catalog.query_node_type(ty).is_none()
            {
                return Err(format!("expect plan: unknown node type `{ty}`"));
            }
        }
        if let PlanLine::ResultColumns { columns } = line {
            for column in columns {
                let parsed = crate::shape::parse_shape_body(&[(0, column)])?;
                for field in parsed {
                    if let crate::shape::ShapeType::Node {
                        type_name: name, ..
                    } = field.shape_type
                        && match name.strip_prefix("edge ") {
                            Some(types) => catalog.edge_object_fields(types).is_none(),
                            None => catalog.query_node_type(&name).is_none(),
                        }
                    {
                        return Err(format!("expect plan: unknown node type `{name}`"));
                    }
                }
            }
        }
        if let PlanLine::Aggregate { claim } | PlanLine::BlockAggregate { claim } = line {
            for ty in [&claim.input, &claim.result] {
                if ty != "exact_integer"
                    && crate::shape::parse_type(ty).is_none()
                    && catalog.query_node_type(ty).is_none()
                {
                    return Err(format!("expect plan: unknown node type `{ty}`"));
                }
            }
        }
        if let PlanLine::NoScan { type_name, .. } = line
            && catalog.query_node_type(type_name).is_none()
        {
            return Err(format!("expect plan: unknown node type `{type_name}`"));
        }
        let PlanLine::Scan {
            type_name,
            claim: ScanClaim::Columns { columns, .. },
            ..
        } = line
        else {
            continue;
        };
        let node = catalog
            .query_node_type(type_name)
            .ok_or_else(|| format!("expect plan: unknown node type `{type_name}`"))?;
        for column in columns {
            if node.arrow_schema.field_with_name(column).is_err() {
                return Err(format!(
                    "expect plan: unknown column `{column}` on node type `{type_name}`"
                ));
            }
        }
    }
    Ok(())
}

/// One scan of the explain document's logical plan.
#[derive(Debug)]
struct PlannedScan {
    type_key: String,
    binding: Option<String>,
    projection: Option<Vec<String>>,
    /// The reads of the pushed filter; `None` when the scan carries none.
    filter_reads: Option<Vec<String>>,
}

/// One `Expand` of the explain document's physical plan with the mode it
/// recorded.
#[derive(Debug)]
struct PlannedExpandMode {
    id: Option<u64>,
    src: String,
    edge_type: Option<String>,
    dst: String,
    mode: String,
    /// The node's `properties.estimate` as `(rows, kind)`.
    estimate: Option<(u64, String)>,
}

/// One `Scan` of the explain document's physical plan with the access path
/// it recorded (`None` on a table scan), its ranking (`None` unranked) and
/// the column of the runtime filter it is marked with (`None` unmarked).
#[derive(Debug)]
struct PlannedAccess {
    id: Option<u64>,
    type_key: String,
    binding: Option<String>,
    access: Option<String>,
    index_query: Option<omnigraph_planner::IndexQuery>,
    ranked: Option<PlannedRanking>,
    runtime_filter: Option<String>,
    /// The node's `properties.estimate` as `(rows, kind)`.
    estimate: Option<(u64, String)>,
}

/// One `HashJoin` of the explain document's physical plan with its node id.
#[derive(Debug)]
struct PlannedJoin {
    id: Option<u64>,
    binding: String,
}

/// One exact `Score` of the explain document's physical plan: its binding,
/// its kind and the fallback it declares.
#[derive(Debug)]
struct PlannedScore {
    id: Option<u64>,
    binding: String,
    kind: String,
    fallback: Option<String>,
}

/// One `AntiJoin` of the explain document's physical plan: the binding it
/// correlates on and the strategy it declares, with the node's `id` for a
/// `ran` claim.
#[derive(Debug)]
struct PlannedAntiJoin {
    id: Option<u64>,
    outer_var: String,
    strategy: String,
}

/// One `ContainsJoin` of the explain document's physical plan: the two
/// columns it pairs by, each `binding.property`.
#[derive(Debug)]
struct PlannedContainsJoin {
    haystack: String,
    needle: String,
}

/// The `ranked` object of a physical `Scan` row: the index, its fetch and
/// its probe cap (`None` when the row carries no `nprobes` key, `Some(0)`
/// when it is `null`, no cap).
#[derive(Debug)]
struct PlannedRanking {
    kind: String,
    fetch: Option<u64>,
    nprobes: Option<u64>,
}

/// `<choice>[ ran <choice>]` over the words `allowed`: the planned choice
/// and the side claimed to have run.
fn choice_and_ran(rest: &str, allowed: &[&str]) -> Option<(String, Option<String>)> {
    let mut words = rest.split_whitespace();
    let choice = words.next().filter(|word| allowed.contains(word))?;
    let ran = match (words.next(), words.next(), words.next()) {
        (None, _, _) => None,
        (Some("ran"), Some(side), None) if allowed.contains(&side) => Some(side.to_string()),
        _ => return None,
    };
    Some((choice.to_string(), ran))
}

/// The text of a `ran` clause and the words of its tail, split at the first
/// comma; no tail without one.
fn clause_and_tail(claim: &str) -> (&str, Option<Vec<&str>>) {
    match claim.split_once(',') {
        None => (claim, None),
        Some((clause, tail)) => (clause, Some(tail.split_whitespace().collect())),
    }
}

/// The one run-time choice the report lists for node `id` at the site
/// `switch`, in the pass of the node's last attempt, that `selected` holds
/// of. `Err` says what the report lists there instead, for the mismatch.
fn one_choice<'r>(
    report: Option<&'r Report>,
    id: Option<u64>,
    switch: &str,
    selected: impl Fn(&Value) -> bool,
) -> Result<&'r Value, String> {
    let (Some(report), Some(id)) = (report, id) else {
        return Err("the run left no report of the node".to_string());
    };
    let rung = report
        .rows
        .iter()
        .find(|row| row.id as u64 == id)
        .and_then(|row| row.attempts.last())
        .map(|attempt| attempt.rung);
    let listed: Vec<&Value> = report
        .switches
        .iter()
        .filter(|choice| choice["id"] == id && choice["switch"] == switch)
        .filter(|choice| rung.is_some_and(|rung| choice["rung"] == rung))
        .collect();
    let mut held = listed.iter().copied().filter(|choice| selected(choice));
    match (held.next(), held.next()) {
        (Some(choice), None) => Ok(choice),
        _ if listed.is_empty() => Err(format!(
            "the run recorded no `{switch}` choice on node {id}"
        )),
        _ => Err(format!(
            "the run recorded {} on node {id}",
            listed
                .iter()
                .map(|choice| choice.to_string())
                .collect::<Vec<_>>()
                .join(", ")
        )),
    }
}

/// The side of node `id`'s declared switch the run took: the last attempt of
/// the row that recorded one. `Err` names why there is no such side.
fn ran_side(report: Option<&Report>, id: Option<u64>, what: &str) -> Result<String, String> {
    let report = report.ok_or_else(|| {
        format!("expect plan: `ran` on {what} needs the execution report of the run")
    })?;
    let id = id.ok_or_else(|| format!("expect plan: the {what} row carries no `id`"))?;
    let sides: Vec<&str> = report
        .rows
        .iter()
        .filter(|row| row.id as u64 == id)
        .filter_map(|row| row.attempts.last()?.ran.side())
        .collect();
    match sides[..] {
        [side] => Ok(side.to_string()),
        [] => Err(format!(
            "expect plan: the run recorded no side of a declared switch on {what} (node {id})"
        )),
        _ => Err(format!(
            "expect plan: the run recorded {sides:?} on {what} (node {id}), one side expected"
        )),
    }
}

/// The logical plan's scans and in-memory filters, and the physical plan's
/// traversal modes, access paths, hash joins, contains joins, each cross
/// join's `filters` and sort tie-breaks (`Err`: a `Sort` row with no `tiebreak`).
#[derive(Debug, Default)]
struct PlannedNodes {
    typed: Vec<Result<TypedNode, String>>,
    aggregates: Vec<Result<AggregateClaim, String>>,
    block_aggregates: Vec<Result<AggregateClaim, String>>,
    scans: Vec<PlannedScan>,
    filters: Vec<Vec<String>>,
    modes: Vec<PlannedExpandMode>,
    accesses: Vec<PlannedAccess>,
    joins: Vec<PlannedJoin>,
    scores: Vec<PlannedScore>,
    /// Every physical `AntiJoin`.
    anti_joins: Vec<PlannedAntiJoin>,
    contains_joins: Vec<PlannedContainsJoin>,
    cross_joins: Vec<Vec<String>>,
    sorts: Vec<Result<Vec<String>, String>>,
    /// Each `Fuse`: its target, how each arm ranks, and whether it is
    /// partitioned per outer row.
    fusions: Vec<(String, Vec<String>, bool)>,
    selections: Vec<(String, String, Value)>,
    /// `(binding, sorted columns)` of every `HydrateColumns` binding.
    hydrations: Vec<(String, Vec<String>)>,
}

#[derive(Debug)]
struct TypedNode {
    op: String,
    gq: String,
    ty: String,
    cast_from: Option<(String, String)>,
}

fn typed_nodes(nodes: &[Result<TypedNode, String>]) -> Result<Vec<&TypedNode>, String> {
    nodes
        .iter()
        .map(|node| node.as_ref().map_err(Clone::clone))
        .collect()
}

fn typed_node(value: &Value) -> Result<TypedNode, String> {
    let bad = || "expect plan: malformed typed expression tree".to_string();
    let op = value.get("op").and_then(Value::as_str).ok_or_else(bad)?;
    let gq = value
        .get("gq")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(bad)?;
    let ty = value.get("type").and_then(Value::as_str).ok_or_else(bad)?;
    if expression_type(ty).as_deref() != Some(ty) {
        return Err(bad());
    }
    let args = value
        .get("args")
        .and_then(Value::as_array)
        .ok_or_else(bad)?;
    let valid_arity = match op {
        "property" | "variable" | "param" | "literal" | "alias" | "count_rows" => args.is_empty(),
        "nearest" | "not" | "is_null" | "cast" | "neg" => args.len() == 1,
        // The argument, then `percentile`'s fraction.
        "aggregate" => (1..=2).contains(&args.len()),
        "lower" | "upper" | "trim" | "ltrim" | "rtrim" | "length" | "abs" | "floor" | "ceil"
        | "sqrt" | "exp" | "ln" | "log10" | "size" | "cast_value" => args.len() == 1,
        "left" | "right" | "round" | "power" => args.len() == 2,
        "substring" => args.len() == 3,
        "search" | "match_text" | "and" | "or" | "compare" | "arith" => args.len() == 2,
        "fuzzy" => (2..=3).contains(&args.len()),
        "rrf" => (2..=4).contains(&args.len()),
        "if" => args.len() == 3,
        "coalesce" | "concat" | "match_terms" | "list" => !args.is_empty(),
        _ => false,
    };
    if !valid_arity {
        return Err(bad());
    }
    let cast_from = if op == "cast" {
        let child = &args[0];
        let child_gq = child.get("gq").and_then(Value::as_str).ok_or_else(bad)?;
        if child_gq != gq {
            return Err(bad());
        }
        Some((
            child_gq.to_string(),
            child
                .get("type")
                .and_then(Value::as_str)
                .ok_or_else(bad)?
                .to_string(),
        ))
    } else {
        None
    };
    Ok(TypedNode {
        op: op.to_string(),
        gq: gq.to_string(),
        ty: ty.to_string(),
        cast_from,
    })
}

fn collect_typed_tree(value: &Value, out: &mut Vec<Result<TypedNode, String>>) {
    let mut pending = match value {
        Value::Array(items) => items.iter().rev().collect::<Vec<_>>(),
        _ => vec![value],
    };
    while let Some(value) = pending.pop() {
        out.push(typed_node(value));
        if let Some(args) = value.get("args").and_then(Value::as_array) {
            pending.extend(args.iter().rev());
        }
    }
}

fn collect_typed_fields(node: &Value, out: &mut Vec<Result<TypedNode, String>>) {
    let mut pending = vec![node];
    while let Some(value) = pending.pop() {
        match value {
            Value::Object(fields) => {
                for (key, value) in fields {
                    if key.starts_with("typed_") {
                        if !value.is_null()
                            || !matches!(key.as_str(), "typed_filter" | "typed_k" | "typed_weights")
                        {
                            collect_typed_tree(value, out);
                        }
                    } else if key != "inputs" {
                        pending.push(value);
                    }
                }
            }
            Value::Array(items) => pending.extend(items),
            _ => {}
        }
    }
}

fn require_typed_fields(node: &Value) -> Result<(), String> {
    let missing = |key: &str| {
        format!(
            "expect plan: physical {} has missing or incomplete `{key}`",
            node.get("node").and_then(Value::as_str).unwrap_or("node")
        )
    };
    for (plain, typed) in [
        ("exprs", "typed_exprs"),
        ("filters", "typed_filters"),
        ("keys", "typed_keys"),
        ("residual", "typed_residual"),
    ] {
        if plain == "residual" && node.get("node").and_then(Value::as_str) == Some("Scan") {
            continue;
        }
        if let Some(values) = node.get(plain) {
            let count = values.as_array().ok_or_else(|| missing(typed))?.len();
            if node.get(typed).and_then(Value::as_array).map(Vec::len) != Some(count) {
                return Err(missing(typed));
            }
        }
    }
    if let Some(filter) = node.get("filter") {
        let typed = node
            .get("typed_filter")
            .ok_or_else(|| missing("typed_filter"))?;
        if filter.is_null() {
            if !typed.is_null() {
                return Err(missing("typed_filter"));
            }
        } else {
            let mut pending = vec![filter];
            let mut count = 0;
            while let Some(filter) = pending.pop() {
                match filter.get("kind").and_then(Value::as_str) {
                    Some("gq") => count += 1,
                    Some("and") => {
                        pending.push(filter.get("left").ok_or_else(|| missing("typed_filter"))?);
                        pending.push(filter.get("right").ok_or_else(|| missing("typed_filter"))?);
                    }
                    Some("id_after" | "version_window") => {}
                    _ => return Err(missing("typed_filter")),
                }
            }
            if typed.as_array().map(Vec::len) != Some(count) {
                return Err(missing("typed_filter"));
            }
        }
    }
    if node.get("node").and_then(Value::as_str) == Some("AntiJoin")
        || node.get("predicate").is_some()
    {
        for key in ["typed_left", "typed_right"] {
            if !node.get(key).is_some_and(Value::is_object) {
                return Err(missing(key));
            }
        }
        if node.get("node").and_then(Value::as_str) == Some("AntiJoin") {
            let mut leaf = &node["typed_left"];
            while leaf.get("op").and_then(Value::as_str) == Some("cast") {
                leaf = leaf
                    .get("args")
                    .and_then(Value::as_array)
                    .and_then(|args| args.first())
                    .ok_or_else(|| missing("typed_left"))?;
            }
            let aggregate = node.get("aggregate").ok_or_else(|| missing("aggregate"))?;
            match leaf.get("op").and_then(Value::as_str) {
                Some("count_rows") if aggregate.is_null() => {}
                Some("aggregate") if aggregate.is_object() => {}
                _ => return Err(missing("aggregate")),
            }
        }
    }
    if node.get("k").is_some_and(|k| !k.is_null())
        && !node.get("typed_k").is_some_and(Value::is_object)
    {
        return Err(missing("typed_k"));
    }
    if node.get("node").and_then(Value::as_str) == Some("ContainsJoin")
        && !node.get("typed_conjunct").is_some_and(Value::is_object)
    {
        return Err(missing("typed_conjunct"));
    }
    if let Some(ranked) = node.get("ranked").filter(|ranked| !ranked.is_null()) {
        for key in ["typed_query", "typed_score"] {
            if !ranked.get(key).is_some_and(Value::is_object) {
                return Err(missing(key));
            }
        }
    }
    Ok(())
}

pub(crate) fn validate_typed_plan(plan: &Value) -> Result<(), String> {
    let mut pending = vec![plan];
    while let Some(node) = pending.pop() {
        require_typed_fields(node)?;
        if let Some(inputs) = node.get("inputs").and_then(Value::as_array) {
            pending.extend(inputs);
        }
    }
    let mut nodes = PlannedNodes::default();
    planned_physical(plan, &mut nodes);
    typed_nodes(&nodes.typed)?;
    for entry in nodes.aggregates.iter().chain(&nodes.block_aggregates) {
        entry.as_ref().map_err(Clone::clone)?;
    }
    Ok(())
}

fn planned_physical(node: &Value, out: &mut PlannedNodes) {
    collect_typed_fields(node, &mut out.typed);
    let text = |key: &str| {
        node.get(key)
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string()
    };
    let id = node.get("id").and_then(Value::as_u64);
    match node.get("node").and_then(Value::as_str) {
        Some("HydrateColumns") => {
            for binding in node
                .get("bindings")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
            {
                let columns = binding
                    .get("columns")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect();
                out.hydrations.push((
                    binding
                        .get("binding")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string(),
                    sorted_set(columns),
                ));
            }
        }
        Some("Aggregate") => match node.get("aggregates").and_then(Value::as_array) {
            Some(aggregates) => {
                out.aggregates
                    .extend(
                        aggregates
                            .iter()
                            .filter(|entry| !entry.is_null())
                            .map(|entry| {
                                serde_json::from_value(entry.clone()).map_err(|error| {
                                    format!("expect plan: malformed aggregate entry: {error}")
                                })
                            }),
                    )
            }
            None => out.aggregates.push(Err(
                "expect plan: Aggregate has no aggregates list".to_string()
            )),
        },
        Some("AntiJoin") => {
            out.anti_joins.push(PlannedAntiJoin {
                id,
                outer_var: text("outer_var"),
                strategy: text("strategy"),
            });
            match node.get("aggregate") {
                Some(Value::Null) => {}
                Some(entry) => {
                    let mut entry = entry.clone();
                    if let Some(fields) = entry.as_object_mut()
                        && let Some(gq) = fields.remove("gq")
                    {
                        fields.insert("column".into(), gq);
                    }
                    out.block_aggregates
                        .push(serde_json::from_value(entry).map_err(|error| {
                            format!("expect plan: malformed block aggregate entry: {error}")
                        }));
                }
                None => out.block_aggregates.push(Err(
                    "expect plan: AntiJoin has no aggregate declaration".into(),
                )),
            }
        }
        Some("Expand") => {
            out.selections.push((
                text("src"),
                text("dst"),
                node.get("edges").cloned().unwrap_or(Value::Null),
            ));
            out.modes.push(PlannedExpandMode {
                id,
                src: text("src"),
                edge_type: node
                    .get("edges")
                    .filter(|edges| edges.get("kind").and_then(Value::as_str) == Some("named"))
                    .and_then(|edges| edges.get("members"))
                    .and_then(Value::as_array)
                    .and_then(|members| members.first())
                    .and_then(|member| member.get("edge_type"))
                    .and_then(Value::as_str)
                    .map(str::to_string),
                dst: text("dst"),
                mode: text("mode"),
                estimate: planned_estimate(node),
            });
        }
        Some("Scan") => out.accesses.push(PlannedAccess {
            id,
            type_key: text("table"),
            binding: node
                .get("binding")
                .and_then(Value::as_str)
                .map(str::to_string),
            access: node
                .get("access")
                .and_then(Value::as_str)
                .map(str::to_string),
            index_query: node
                .get("index_query")
                .and_then(|query| serde_json::from_value(query.clone()).ok()),
            ranked: node
                .get("ranked")
                .and_then(Value::as_object)
                .map(|ranked| PlannedRanking {
                    kind: ranked
                        .get("kind")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string(),
                    fetch: ranked.get("fetch").and_then(Value::as_u64),
                    nprobes: ranked
                        .get("nprobes")
                        .map(|nprobes| nprobes.as_u64().unwrap_or(0)),
                }),
            runtime_filter: node
                .get("runtime_filter")
                .and_then(|filter| filter.get("column"))
                .and_then(Value::as_str)
                .map(str::to_string),
            estimate: planned_estimate(node),
        }),
        Some("HashJoin") => out.joins.push(PlannedJoin {
            id,
            binding: text("binding"),
        }),
        Some("Score") => out.scores.push(PlannedScore {
            id,
            binding: text("binding"),
            kind: text("kind"),
            fallback: node
                .get("fallback")
                .and_then(Value::as_str)
                .map(str::to_string),
        }),
        Some("ContainsJoin") => out.contains_joins.push(PlannedContainsJoin {
            haystack: text("haystack").trim_start_matches('$').to_string(),
            needle: text("needle").trim_start_matches('$').to_string(),
        }),
        Some("CrossJoin") => out.cross_joins.push(
            node.get("filters")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect(),
        ),
        Some("Sort") => out.sorts.push(declared_keys(node, "tiebreak")),
        Some("Fuse") => out.fusions.push((
            text("target").to_string(),
            node.get("arms")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect(),
            node.get("partition").is_some_and(|p| !p.is_null()),
        )),
        _ => {}
    }
    if let Some(inputs) = node.get("inputs").and_then(Value::as_array) {
        for input in inputs {
            planned_physical(input, out);
        }
    }
}

fn planned_nodes(node: &Value, out: &mut PlannedNodes) -> Result<(), String> {
    match node.get("node").and_then(Value::as_str) {
        Some("TableScan") => out.scans.push(PlannedScan {
            type_key: node
                .get("table")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            binding: node
                .get("binding")
                .and_then(Value::as_str)
                .map(str::to_string),
            projection: node
                .get("projection")
                .and_then(Value::as_array)
                .map(|columns| {
                    columns
                        .iter()
                        .filter_map(Value::as_str)
                        .map(str::to_string)
                        .collect()
                }),
            filter_reads: node
                .get("filter")
                .filter(|filter| !filter.is_null())
                .map(predicate_reads)
                .transpose()?,
        }),
        Some("Filter") => {
            let conjuncts = node
                .get("conjuncts")
                .and_then(Value::as_array)
                .ok_or_else(|| "expect plan: Filter has no conjuncts".to_string())?;
            let mut reads: Vec<String> = Vec::new();
            for conjunct in conjuncts {
                reads.extend(predicate_reads(conjunct)?);
            }
            reads.sort();
            reads.dedup();
            out.filters.push(reads);
        }
        _ => {}
    }
    if let Some(inputs) = node.get("inputs").and_then(Value::as_array) {
        for input in inputs {
            planned_nodes(input, out)?;
        }
    }
    Ok(())
}

/// The columns a serialized `Predicate` reads, rendered `binding.property`
/// (`binding.@id` for a meta-field, `binding` alone for a whole node object),
/// sorted and deduplicated.
fn predicate_reads(predicate: &Value) -> Result<Vec<String>, String> {
    fn walk(predicate: &Value, out: &mut Vec<String>) -> Result<(), String> {
        let malformed = || format!("expect plan: unsupported or malformed predicate {predicate}");
        match predicate.get("kind").and_then(Value::as_str) {
            Some("and") => {
                for side in ["left", "right"] {
                    walk(predicate.get(side).ok_or_else(malformed)?, out)?;
                }
            }
            Some("gq") => {
                for read in predicate
                    .get("reads")
                    .and_then(Value::as_array)
                    .ok_or_else(malformed)?
                {
                    let binding = read
                        .get("binding")
                        .and_then(Value::as_str)
                        .filter(|name| identifier(name))
                        .ok_or_else(malformed)?;
                    out.push(match read.get("property") {
                        // A meta-field read, the identity a lexical
                        // predicate reads among them (`d.@id`).
                        Some(Value::String(property))
                            if identifier(property)
                                || property.strip_prefix('@').is_some_and(identifier) =>
                        {
                            format!("{binding}.{property}")
                        }
                        Some(Value::Null) => binding.to_string(),
                        _ => return Err(malformed()),
                    });
                }
            }
            _ => return Err(malformed()),
        }
        Ok(())
    }
    let mut out = Vec::new();
    walk(predicate, &mut out)?;
    Ok(sorted_set(out))
}

fn sorted_set(mut columns: Vec<String>) -> Vec<String> {
    columns.sort();
    columns.dedup();
    columns
}

/// Follow only wrappers of the declared result, never an inner branch.
fn result_columns(node: &Value) -> Option<&Vec<Value>> {
    match node.get("node")?.as_str()? {
        "Aggregate" | "Projection" | "MetadataCount" => node.get("columns")?.as_array(),
        "Sort" | "Page" | "Limit" => {
            let [input] = node.get("inputs")?.as_array()?.as_slice() else {
                return None;
            };
            result_columns(input)
        }
        _ => None,
    }
}

/// One physical node a cost rule may have decided: the fields its record
/// carries, the node its row estimate stands for (`null` where the record
/// names none), and whether only a decision builds it.
type DecisionNode = (Value, Value, bool);

/// Every [`DecisionNode`] under `node` (an undecided rule also leaves an id
/// lookup or a correlated block), and every scan as `(id, binding)`.
fn decision_nodes(node: &Value, nodes: &mut Vec<DecisionNode>, scans: &mut Vec<(Value, Value)>) {
    let inputs = node.get("inputs").and_then(Value::as_array);
    let input = inputs
        .and_then(|inputs| inputs.first())
        .map_or(Value::Null, |input| input["id"].clone());
    match node["node"].as_str() {
        Some("HashJoin") => nodes.push((
            serde_json::json!({"pass": "access_path", "binding": node["binding"], "chosen": "hash_join"}),
            input,
            true,
        )),
        Some("Scan") => {
            scans.push((node["id"].clone(), node["binding"].clone()));
            if node["id_restriction"] == "input" {
                nodes.push((
                    serde_json::json!({"pass": "access_path", "binding": node["binding"], "chosen": "id_lookup"}),
                    input,
                    false,
                ));
            }
        }
        Some("Expand") if node["alternatives"].as_array().is_some_and(|modes| !modes.is_empty()) => {
            let frontier = match &node["frontier_estimate"] {
                Value::Null => serde_json::json!(u64::MAX),
                estimate => estimate.clone(),
            };
            nodes.push((
                serde_json::json!({"pass": "expand_mode", "src": node["src"], "dst": node["dst"], "chosen": node["mode"], "frontier_rows": frontier}),
                input,
                true,
            ));
        }
        Some("HydrateColumns") => {
            for hydrated in node["bindings"].as_array().into_iter().flatten() {
                nodes.push((
                    serde_json::json!({"pass": "late_materialization", "binding": hydrated["binding"], "chosen": "late"}),
                    Value::Null,
                    true,
                ));
            }
        }
        Some("AntiJoin") => nodes.push((
            serde_json::json!({"pass": "anti_join_strategy", "outer_var": node["outer_var"], "chosen": node["strategy"]}),
            Value::Null,
            node["strategy"] == "key_set",
        )),
        _ => {}
    }
    for input in inputs.into_iter().flatten() {
        decision_nodes(input, nodes, scans);
    }
}

/// The document's `decisions` against its own physical plan: what only a decision
/// builds has a record (one for both arms of an `rrf`), and what `pinned`, the plan's
/// settings, fixes has none; a record has its node, a `rows_of` its report row.
pub(crate) fn validate_decisions(
    explain: &Value,
    report: &Report,
    pinned: &BTreeMap<String, String>,
) -> Result<(), String> {
    let records: Vec<&Value> = explain["decisions"]
        .as_array()
        .into_iter()
        .flatten()
        .collect();
    let (mut nodes, mut scans) = (Vec::new(), Vec::new());
    if let Some(plan) = explain.get("physical_plan") {
        decision_nodes(plan, &mut nodes, &mut scans);
    }
    let holds = |fact: &Value, record: &Value| {
        fact.as_object().is_some_and(|fact| {
            fact.iter()
                .all(|(key, value)| record.get(key) == Some(value))
        })
    };
    let pinned_choice = |fact: &Value| {
        let (pass, bindings) = decided_at(fact)?;
        pinned.get(&DecisionPin::setting_key(pass, &bindings))
    };
    if let Some(record) = records
        .iter()
        .find(|record| pinned_choice(record).is_some())
    {
        return Err(format!(
            "explain decisions: {record} records a decision the plan's settings pin"
        ));
    }
    for (fact, _, decided) in &nodes {
        let shown = nodes.iter().filter(|(other, ..)| other == fact).count();
        let recorded = records.iter().filter(|record| holds(fact, record)).count();
        let fixed = pinned_choice(fact).is_some_and(|choice| fact["chosen"] == choice.as_str());
        if recorded > shown || (*decided && recorded == 0 && !fixed) {
            return Err(format!(
                "explain decisions: {shown} plan node(s) show {fact}, {recorded} record(s) hold it"
            ));
        }
    }
    for record in records {
        let late_materialization = record["pass"] == "late_materialization";
        let early = late_materialization && record["chosen"] == "early";
        let stands = |(fact, node, _): &DecisionNode| {
            holds(fact, record) && (node.is_null() || *node == record["rows_of"])
        };
        if !early && !nodes.iter().any(stands) {
            return Err(format!("explain decisions: no plan node shows {record}"));
        }
        let scanned = (record["rows_of"].clone(), record["binding"].clone());
        if late_materialization && !scans.contains(&scanned) {
            return Err(format!(
                "explain decisions: `rows_of` of {record} is no scan of its binding"
            ));
        }
        if let Some(node) = record["rows_of"].as_u64()
            && !report.rows.iter().any(|row| row.id as u64 == node)
        {
            return Err(format!(
                "explain decisions: `rows_of` of {record} has no row in the execution report"
            ));
        }
    }
    Ok(())
}

/// The document's physical plan against the places a row estimate is left out: a node
/// prints none only over an edge selection, on a type the snapshot holds no count for, in
/// a shaped inline read (`Correlate`), or where a node it is estimated from prints none.
pub(crate) fn validate_estimates(explain: &Value) -> Result<(), String> {
    fn estimated(node: &Value) -> bool {
        !node["properties"]["estimate"].is_null()
    }
    fn uncounted(expand: &Value) -> bool {
        let versions = expand["versions"].as_object();
        versions.is_some_and(|versions| versions.values().any(Value::is_null))
    }
    fn walk(node: &Value, outer_estimated: bool) -> Result<(), String> {
        let inputs = node["inputs"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or_default();
        let kind = node["node"].as_str().unwrap_or_default();
        let left_out = match kind {
            "Expand" => node["edges"]["kind"] != "named" || uncounted(node),
            "Scan" => node["properties"]["rows"] == "unknown",
            "OuterReference" => !outer_estimated,
            // An inline read can group and cut independently per outer row.
            "Correlate" => true,
            _ => false,
        };
        if node["properties"].is_object()
            && !estimated(node)
            && !left_out
            && inputs.iter().all(estimated)
        {
            return Err(format!(
                "explain estimates: the physical `{kind}` (node {}) carries no `properties.estimate` where the planner has a rule for it",
                node["id"]
            ));
        }
        for (index, input) in inputs.iter().enumerate() {
            let second = index == 1;
            let outer = if matches!(kind, "AntiJoin" | "OptionalJoin" | "Correlate") && second {
                estimated(&inputs[0])
            } else {
                outer_estimated
            };
            walk(input, outer)?;
        }
        Ok(())
    }
    explain
        .get("physical_plan")
        .map_or(Ok(()), |plan| walk(plan, true))
}

/// The records among `records` (an explain document's `decisions`, or the
/// `decision` rows of a run's profile) that `pass` made for `keyed`.
fn decisions_of<'r>(
    records: &'r [Value],
    pass: &str,
    keyed: &[(String, String)],
) -> Vec<&'r Value> {
    records
        .iter()
        .filter(|record| record["pass"] == *pass)
        .filter(|record| {
            keyed
                .iter()
                .all(|(key, binding)| record[key.as_str()] == *binding)
        })
        .collect()
}

/// The first line the explain document contradicts, spelled with what the
/// document holds instead; a `ran` claim reads `report`, the same run's
/// execution report, and a `from` its profile's `decision` rows, held there.
pub(crate) fn plan_mismatch(
    lines: &[PlanLine],
    explain: &Value,
    report: Option<&Report>,
) -> Option<String> {
    let mut nodes = PlannedNodes::default();
    if let Some(plan) = explain.get("logical_plan") {
        if let Err(error) = planned_nodes(plan, &mut nodes) {
            return Some(error);
        }
    }
    if let Some(plan) = explain.get("physical_plan") {
        planned_physical(plan, &mut nodes);
    }
    let passes: Vec<&str> = explain
        .get("passes")
        .and_then(Value::as_array)
        .map(|passes| passes.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();
    for line in lines {
        match line {
            PlanLine::Pipeline { claim } => {
                let printed = PipelineClaim::of_document(explain);
                if !printed.contains(claim) {
                    let printed: Vec<String> = printed.iter().map(PipelineClaim::spell).collect();
                    return Some(format!(
                        "expect plan: pipeline {}; the document prints {printed:?}",
                        claim.spell()
                    ));
                }
            }
            PlanLine::ValidationScope { scope } => {
                let reported = explain
                    .get("validation")
                    .and_then(|validation| validation.get("scope"))
                    .and_then(Value::as_str);
                if reported != Some(scope.as_str()) {
                    return Some(format!(
                        "expect plan: validation scope {scope}; the document reports {}",
                        reported.map_or("no validation".to_string(), |reported| format!(
                            "scope {reported}"
                        ))
                    ));
                }
            }
            PlanLine::Type { gq, ty } => {
                let typed = match typed_nodes(&nodes.typed) {
                    Ok(nodes) => nodes,
                    Err(error) => return Some(error),
                };
                let selected: Vec<_> = typed
                    .into_iter()
                    .filter(|node| node.op != "cast" && node.gq == *gq)
                    .collect();
                if selected.is_empty() || selected.iter().any(|node| node.ty != *ty) {
                    return Some(format!(
                        "expect plan: expression `{gq}` expected type {ty}; found {selected:?}"
                    ));
                }
            }
            PlanLine::Cast { gq, from, to } => {
                let typed = match typed_nodes(&nodes.typed) {
                    Ok(nodes) => nodes,
                    Err(error) => return Some(error),
                };
                if !typed.iter().any(|node| {
                    node.ty == *to
                        && node
                            .cast_from
                            .as_ref()
                            .is_some_and(|(child, ty)| child == gq && ty == from)
                }) {
                    return Some(format!(
                        "expect plan: no cast over `{gq}` from {from} to {to}"
                    ));
                }
            }
            PlanLine::NoCast { gq } => {
                let typed = match typed_nodes(&nodes.typed) {
                    Ok(nodes) => nodes,
                    Err(error) => return Some(error),
                };
                if typed.iter().any(|node| {
                    node.cast_from
                        .as_ref()
                        .is_some_and(|(child, _)| child == gq)
                }) {
                    return Some(format!("expect plan: unexpected cast over `{gq}`"));
                }
            }
            PlanLine::ResultColumns { columns } => {
                let declared = explain.get("physical_plan").and_then(result_columns);
                let expected: Vec<Value> = columns.iter().cloned().map(Value::String).collect();
                if declared != Some(&expected) {
                    return Some(format!(
                        "expect plan: result columns expected {columns:?}; found {declared:?}"
                    ));
                }
            }
            PlanLine::Aggregate { claim } | PlanLine::BlockAggregate { claim } => {
                let entries = if matches!(line, PlanLine::BlockAggregate { .. }) {
                    &nodes.block_aggregates
                } else {
                    &nodes.aggregates
                };
                let declared = match entries
                    .iter()
                    .map(|entry| entry.as_ref())
                    .collect::<Result<Vec<_>, _>>()
                {
                    Ok(declared) => declared,
                    Err(error) => return Some(error.clone()),
                };
                let selected: Vec<_> = declared
                    .into_iter()
                    .filter(|entry| entry.column == claim.column)
                    .collect();
                if selected.is_empty() || selected.iter().any(|entry| *entry != claim) {
                    return Some(format!(
                        "expect plan: aggregate `{}` expected {claim:?}; found {selected:?}",
                        claim.column
                    ));
                }
            }
            PlanLine::Pass { name, negated } => {
                let fired = passes.iter().any(|pass| pass == name);
                if fired && *negated {
                    return Some(format!(
                        "expect plan: pass `{name}` fired; the document lists {passes:?}"
                    ));
                }
                if !fired && !*negated {
                    return Some(format!(
                        "expect plan: pass `{name}` did not fire; the document lists {passes:?}"
                    ));
                }
            }
            PlanLine::Filter { reads } => {
                let want = sorted_set(reads.clone());
                if !nodes.filters.contains(&want) {
                    return Some(format!(
                        "expect plan: no in-memory filter reads {want:?}; the plan keeps filters reading {:?}",
                        nodes.filters
                    ));
                }
            }
            PlanLine::EdgeSelection {
                src,
                dst,
                selection_kind,
                members,
            } => {
                let want = serde_json::json!({"kind":selection_kind,"members":members.iter().map(|(name,direction)| serde_json::json!({"edge_type":name,"direction":direction})).collect::<Vec<_>>()});
                let selected: Vec<_> = nodes
                    .selections
                    .iter()
                    .filter(|(from, to, _)| from == src && to == dst)
                    .collect();
                if selected.is_empty() || selected.iter().any(|(_, _, edges)| edges != &want) {
                    return Some(format!(
                        "expect plan: selection `${src} -> ${dst}` is not {want}; found {selected:?}"
                    ));
                }
            }
            PlanLine::Fuse {
                target,
                arms,
                partitioned,
            } => {
                if !nodes.fusions.iter().any(|(fused, ranked, per_row)| {
                    fused == target && ranked == arms && per_row == partitioned
                }) {
                    let per_row = if *partitioned { " per outer row" } else { "" };
                    return Some(format!(
                        "expect plan: no `Fuse` of `${target}` over arms {arms:?}{per_row}; the plan fuses {:?}",
                        nodes.fusions
                    ));
                }
            }
            PlanLine::Hydrate { binding, columns } => {
                let want = sorted_set(columns.clone());
                let found: Vec<&Vec<String>> = nodes
                    .hydrations
                    .iter()
                    .filter(|(hydrated, _)| hydrated == binding)
                    .map(|(_, columns)| columns)
                    .collect();
                if !found.contains(&&want) {
                    return Some(format!(
                        "expect plan: no `HydrateColumns` fetches {want:?} of `${binding}`; the plan hydrates {:?}",
                        nodes.hydrations
                    ));
                }
            }
            PlanLine::Decision {
                pass,
                keyed,
                chosen,
                again,
            } => {
                let bindings: Vec<&str> =
                    keyed.iter().map(|(_, binding)| binding.as_str()).collect();
                let what = format!("`{pass}` decision for `${}`", bindings.join(" $"));
                let planned = explain["decisions"].as_array();
                let planned = decisions_of(planned.map_or(&[][..], Vec::as_slice), pass, keyed);
                if planned.is_empty() {
                    return Some(format!("expect plan: the document records no {what}"));
                }
                if let Some(other) = planned.iter().find(|record| record["chosen"] != *chosen) {
                    return Some(format!(
                        "expect plan: the {what} chose {}, expected `{chosen}`",
                        other["chosen"]
                    ));
                }
                let Some(again) = again else {
                    continue;
                };
                let Some(report) = report else {
                    return Some(format!(
                        "expect plan: `from` on the {what} needs the profile of the run"
                    ));
                };
                let made_again = decisions_of(&report.decisions, pass, keyed);
                if made_again.is_empty() {
                    return Some(format!(
                        "expect plan: the run's profile holds no {what}: no one node's rows made it, or the run did not poll that node"
                    ));
                }
                for row in made_again {
                    let (rows, choice) = (&row["actual_rows"], &row["chosen_from_actual_rows"]);
                    if row["drained"] != true {
                        return Some(format!(
                            "expect plan: the run did not read the node of the {what} to its end: its {rows} rows are a lower bound, which no line claims"
                        ));
                    }
                    if *rows != again.rows || *choice != again.chosen {
                        return Some(format!(
                            "expect plan: from {rows} rows the {what} is {choice}, expected `from {} rows {}`",
                            again.rows, again.chosen
                        ));
                    }
                }
            }
            PlanLine::Sort { tiebreak } => {
                if nodes.sorts.is_empty() {
                    return Some("expect plan: the physical plan has no `Sort`".to_string());
                }
                let declared = match nodes.sorts.iter().cloned().collect::<Result<Vec<_>, _>>() {
                    Ok(declared) => declared,
                    Err(missing) => return Some(missing),
                };
                let want = tiebreak.clone();
                if !declared.contains(&want) {
                    return Some(format!(
                        "expect plan: no sort tie-breaks on {want:?}; the plan's sorts tie-break on {declared:?}"
                    ));
                }
            }
            PlanLine::ExpandMode {
                src,
                edge_type,
                dst,
                mode,
                ran,
                at,
            } => {
                let selected: Vec<_> = nodes
                    .modes
                    .iter()
                    .filter(|expand| {
                        expand.src == *src
                            && edge_type
                                .as_ref()
                                .is_none_or(|wanted| expand.edge_type.as_ref() == Some(wanted))
                            && expand.dst == *dst
                    })
                    .collect();
                let edge_type = edge_type.as_deref().unwrap_or("*");
                if selected.is_empty() {
                    return Some(format!(
                        "expect plan: no expand `${src} {edge_type} ${dst}` in the physical plan"
                    ));
                }
                for expand in selected {
                    if expand.mode != *mode {
                        return Some(format!(
                            "expect plan: the expand `${src} {edge_type} ${dst}` runs `{}`, expected `{mode}`",
                            expand.mode
                        ));
                    }
                    let Some(ran) = ran else {
                        continue;
                    };
                    let what = format!("the expand `${src} {edge_type} ${dst}`");
                    match ran_side(report, expand.id, &what) {
                        Err(mismatch) => return Some(mismatch),
                        Ok(side) if side != *ran => {
                            return Some(format!(
                                "expect plan: {what} ran `{side}`, expected `ran {ran}`"
                            ));
                        }
                        Ok(_) => {}
                    }
                    let Some(at) = at else {
                        continue;
                    };
                    let (switch, counted, spelled) = match at.site {
                        ExpandSite::Start => ("expand_start", "observed_frontier", "start".into()),
                        ExpandSite::Hop(hop) => {
                            ("expand_hop", "observed_frontier", format!("hop {hop}"))
                        }
                        ExpandSite::Batch => ("expand_batch", "observed_rows", "batch".into()),
                    };
                    let taken = one_choice(report, expand.id, switch, |choice| {
                        choice[counted] == at.rows
                            && match at.site {
                                ExpandSite::Start => choice["started"] == ran.as_str(),
                                ExpandSite::Hop(hop) => {
                                    choice["hop"] == hop && choice["switched"] == true
                                }
                                ExpandSite::Batch => true,
                            }
                    });
                    if let Err(recorded) = taken {
                        return Some(format!(
                            "expect plan: {what} did not take `{ran}` at {spelled} from {} rows: {recorded}",
                            at.rows
                        ));
                    }
                }
            }
            PlanLine::ScanRanked {
                type_name,
                binding,
                index: kind,
                fetch,
                nprobes,
                diagnostics,
            } => {
                let selected = match physical_scans(&nodes, type_name, binding.as_deref()) {
                    Ok(selected) => selected,
                    Err(mismatch) => return Some(mismatch),
                };
                // A fusion's exact arms scan the target unranked beside its
                // ranked arms: the claim reads the ranked scans.
                let rankings: Vec<&PlannedRanking> = selected
                    .iter()
                    .filter_map(|scan| scan.ranked.as_ref())
                    .collect();
                if rankings.is_empty() {
                    return Some(format!(
                        "expect plan: the scan of `{type_name}` is not ranked, expected `ranked {kind}`"
                    ));
                }
                let of_kind: Vec<&&PlannedRanking> = rankings
                    .iter()
                    .filter(|ranked| ranked.kind == *kind)
                    .collect();
                if of_kind.is_empty() {
                    let kinds: Vec<&str> = rankings.iter().map(|r| r.kind.as_str()).collect();
                    return Some(format!(
                        "expect plan: the scan of `{type_name}` is ranked by {kinds:?}, expected `{kind}`"
                    ));
                }
                if *diagnostics {
                    let Some(report) = report else {
                        return Some("expect plan: `diagnostics present` needs the execution report of the run".into());
                    };
                    for scan in &selected {
                        if scan
                            .ranked
                            .as_ref()
                            .is_some_and(|ranked| ranked.kind == *kind)
                        {
                            let Some(id) = scan.id else {
                                return Some(format!(
                                    "expect plan: the nearest scan of `{type_name}` carries no `id`"
                                ));
                            };
                            if !report.has_ann(id) {
                                return Some(format!(
                                    "expect plan: the nearest scan of `{type_name}` (node {id}) recorded no ANN diagnostics"
                                ));
                            }
                        }
                    }
                }
                if let Some(fetch) = fetch {
                    let fetches: Vec<Option<u64>> = of_kind.iter().map(|r| r.fetch).collect();
                    if !fetches.contains(&Some(*fetch)) {
                        return Some(match fetches[..] {
                            [None] => format!(
                                "expect plan: the ranked scan of `{type_name}` has no fetch, expected {fetch}"
                            ),
                            [Some(have)] => format!(
                                "expect plan: the ranked scan of `{type_name}` fetches {have}, expected {fetch}"
                            ),
                            _ => format!(
                                "expect plan: the `{kind}` scans of `{type_name}` fetch {fetches:?}, expected {fetch}"
                            ),
                        });
                    }
                }
                if let Some(nprobes) = nprobes {
                    let caps: Vec<Option<u64>> = of_kind.iter().map(|r| r.nprobes).collect();
                    if !caps.contains(&Some(*nprobes)) {
                        return Some(match caps[..] {
                            [None] => format!(
                                "expect plan: the ranked scan of `{type_name}` carries no probe cap, expected nprobes {nprobes}"
                            ),
                            [Some(have)] => format!(
                                "expect plan: the ranked scan of `{type_name}` probes {have}, expected nprobes {nprobes}"
                            ),
                            _ => format!(
                                "expect plan: the `{kind}` scans of `{type_name}` probe {caps:?}, expected nprobes {nprobes}"
                            ),
                        });
                    }
                }
            }
            PlanLine::ScanRows {
                type_name,
                binding,
                at_most,
            } => {
                let selected = match physical_scans(&nodes, type_name, binding.as_deref()) {
                    Ok(selected) => selected,
                    Err(mismatch) => return Some(mismatch),
                };
                let Some(report) = report else {
                    return Some(
                        "expect plan: `sent <=` needs the execution report of the run".into(),
                    );
                };
                for scan in &selected {
                    let Some(id) = scan.id else {
                        return Some(format!(
                            "expect plan: the scan of `{type_name}` carries no `id`"
                        ));
                    };
                    let attempts: Vec<&Attempt> = report
                        .rows
                        .iter()
                        .filter(|row| row.id as u64 == id)
                        .flat_map(|row| row.attempts.iter())
                        .collect();
                    if attempts.is_empty() {
                        return Some(format!(
                            "expect plan: the run recorded no attempt on the scan of `{type_name}` (node {id})"
                        ));
                    }
                    let mut sent = 0u64;
                    for attempt in attempts.iter().filter(|attempt| attempt.ran.polled()) {
                        let Some(rows) = attempt.actual_rows else {
                            return Some(format!(
                                "expect plan: the run recorded no row count on the scan of `{type_name}` (node {id})"
                            ));
                        };
                        match attempt.drained {
                            Some(true) => {}
                            Some(false) => {
                                return Some(format!(
                                    "expect plan: the scan of `{type_name}` (node {id}) was not drained, so its {rows} rows are a floor, not a count"
                                ));
                            }
                            None => {
                                return Some(format!(
                                    "expect plan: the run did not record whether the scan of `{type_name}` (node {id}) was drained, so its {rows} rows are a floor, not a count"
                                ));
                            }
                        }
                        sent = sent.saturating_add(rows);
                    }
                    if sent > *at_most {
                        return Some(format!(
                            "expect plan: the scan of `{type_name}` (node {id}) sent {sent} rows, expected at most {at_most}"
                        ));
                    }
                }
            }
            PlanLine::ScanRuntimeFilter {
                type_name,
                binding,
                column,
            } => {
                let selected = match physical_scans(&nodes, type_name, binding.as_deref()) {
                    Ok(selected) => selected,
                    Err(mismatch) => return Some(mismatch),
                };
                for scan in selected {
                    match (&scan.runtime_filter, column) {
                        (None, Some(column)) => {
                            return Some(format!(
                                "expect plan: the scan of `{type_name}` carries no runtime filter, expected one on `{column}`"
                            ));
                        }
                        (Some(have), None) => {
                            return Some(format!(
                                "expect plan: the scan of `{type_name}` carries a runtime filter on `{have}`, expected none"
                            ));
                        }
                        (Some(have), Some(column)) if have != column => {
                            return Some(format!(
                                "expect plan: the scan of `{type_name}` carries a runtime filter on `{have}`, expected `{column}`"
                            ));
                        }
                        _ => {}
                    }
                }
            }
            PlanLine::ContainsJoin { haystack, needle } => {
                let found = nodes
                    .contains_joins
                    .iter()
                    .any(|join| join.haystack == *haystack && join.needle == *needle);
                if !found {
                    let known: Vec<String> = nodes
                        .contains_joins
                        .iter()
                        .map(|join| format!("${} contains ${}", join.haystack, join.needle))
                        .collect();
                    return Some(format!(
                        "expect plan: no contains join `${haystack} contains ${needle}` in the physical plan; it joins {known:?}"
                    ));
                }
            }
            PlanLine::CrossJoin { haystack, needle } => {
                let conjunct = format!("${haystack} contains ${needle}");
                let found = nodes
                    .cross_joins
                    .iter()
                    .any(|filters| filters.contains(&conjunct));
                if !found {
                    return Some(format!(
                        "expect plan: no cross join holding `{conjunct}` in the physical plan; its cross joins hold {:?}",
                        nodes.cross_joins
                    ));
                }
            }
            PlanLine::ScanIndex {
                type_name,
                binding,
                column,
                family,
            } => {
                let selected = match physical_scans(&nodes, type_name, binding.as_deref()) {
                    Ok(selected) => selected,
                    Err(mismatch) => return Some(mismatch),
                };
                let want = if column.is_some() {
                    "index_probe"
                } else {
                    "sequential"
                };
                for scan in selected {
                    if scan.access.as_deref() != Some(want) {
                        return Some(format!(
                            "expect plan: the scan of `{type_name}` has access {:?}, expected `{want}`",
                            scan.access
                        ));
                    }
                    if let Some(column) = column {
                        if !scan
                            .index_query
                            .as_ref()
                            .is_some_and(|query| probes_column(query, column, family.as_deref()))
                        {
                            return Some(match family {
                                Some(kind) => format!(
                                    "expect plan: the scan of `{type_name}` does not probe column `{column}` through a {kind} index; it probes {:?}",
                                    scan.index_query
                                ),
                                None => format!(
                                    "expect plan: the scan of `{type_name}` does not probe column `{column}`"
                                ),
                            });
                        }
                    }
                }
            }
            PlanLine::ScanEstimate {
                type_name,
                binding,
                rows,
                claim,
            } => {
                let selected = match physical_scans(&nodes, type_name, binding.as_deref()) {
                    Ok(selected) => selected,
                    Err(mismatch) => return Some(mismatch),
                };
                for scan in selected {
                    let what = format!("the scan of `{type_name}`");
                    if let Some(mismatch) =
                        estimate_mismatch(&what, scan.estimate.as_ref(), *rows, claim)
                    {
                        return Some(mismatch);
                    }
                }
            }
            PlanLine::ExpandEstimate {
                src,
                edge_type,
                dst,
                rows,
                claim,
            } => {
                let selected: Vec<_> = nodes
                    .modes
                    .iter()
                    .filter(|expand| {
                        expand.src == *src
                            && edge_type
                                .as_ref()
                                .is_none_or(|wanted| expand.edge_type.as_ref() == Some(wanted))
                            && expand.dst == *dst
                    })
                    .collect();
                let edge_type = edge_type.as_deref().unwrap_or("*");
                if selected.is_empty() {
                    return Some(format!(
                        "expect plan: no expand `${src} {edge_type} ${dst}` in the physical plan"
                    ));
                }
                for expand in selected {
                    let what = format!("the expand `${src} {edge_type} ${dst}`");
                    if let Some(mismatch) =
                        estimate_mismatch(&what, expand.estimate.as_ref(), *rows, claim)
                    {
                        return Some(mismatch);
                    }
                }
            }
            PlanLine::ScanAccess { type_name, binding } => {
                let selected = match physical_scans(&nodes, type_name, binding.as_deref()) {
                    Ok(selected) => selected,
                    Err(mismatch) => return Some(mismatch),
                };
                for scan in selected {
                    match &scan.access {
                        None => {
                            let joined = nodes
                                .joins
                                .iter()
                                .any(|join| Some(&join.binding) == scan.binding.as_ref());
                            return Some(if joined {
                                format!(
                                    "expect plan: the scan of `{type_name}` is the build side of a hash join, expected `access {ID_LOOKUP}`"
                                )
                            } else {
                                format!(
                                    "expect plan: the scan of `{type_name}` is a table scan with no access path, expected `access {ID_LOOKUP}`"
                                )
                            });
                        }
                        Some(have) if have != ID_LOOKUP => {
                            return Some(format!(
                                "expect plan: the scan of `{type_name}` reaches its rows by `{have}`, expected `{ID_LOOKUP}`"
                            ));
                        }
                        Some(_) => {}
                    }
                }
            }
            PlanLine::HashJoin {
                binding,
                ran,
                refused,
            } => {
                let selected: Vec<&PlannedJoin> = nodes
                    .joins
                    .iter()
                    .filter(|join| join.binding == *binding)
                    .collect();
                if selected.is_empty() {
                    let known: Vec<String> = nodes
                        .joins
                        .iter()
                        .map(|join| format!("${}", join.binding))
                        .collect();
                    return Some(format!(
                        "expect plan: no hash join over `${binding}` in the physical plan; it joins {known:?}"
                    ));
                }
                for join in selected {
                    let Some(ran) = ran else {
                        continue;
                    };
                    let what = format!("the hash join over `${binding}`");
                    match ran_side(report, join.id, &what) {
                        Err(mismatch) => return Some(mismatch),
                        Ok(side) if side != *ran => {
                            return Some(format!(
                                "expect plan: {what} ran `{side}`, expected `ran {ran}`"
                            ));
                        }
                        Ok(_) => {}
                    }
                    let Some(bytes) = refused else {
                        continue;
                    };
                    let refusal = one_choice(report, join.id, "build_refused", |choice| {
                        choice["limit_bytes"] == *bytes
                    });
                    if let Err(recorded) = refusal {
                        return Some(format!(
                            "expect plan: the build of {what} was not refused under a pool of {bytes} bytes: {recorded}"
                        ));
                    }
                }
            }
            PlanLine::Score {
                binding,
                score: kind,
                fallback,
                ran,
            } => {
                let selected: Vec<&PlannedScore> = nodes
                    .scores
                    .iter()
                    .filter(|score| score.binding == *binding)
                    .collect();
                if selected.is_empty() {
                    let known: Vec<String> = nodes
                        .scores
                        .iter()
                        .map(|score| format!("${}", score.binding))
                        .collect();
                    return Some(format!(
                        "expect plan: no exact score of `${binding}` in the physical plan; it scores {known:?}"
                    ));
                }
                for score in selected {
                    let what = format!("the {} score of `${binding}`", score.kind);
                    if score.kind != *kind {
                        return Some(format!("expect plan: {what} is not a {kind} score"));
                    }
                    if let Some(fallback) = fallback
                        && score.fallback != *fallback
                    {
                        return Some(format!(
                            "expect plan: {what} declares fallback {}, expected {}",
                            score.fallback.as_deref().unwrap_or("none"),
                            fallback.as_deref().unwrap_or("none")
                        ));
                    }
                    let Some(ran) = ran else {
                        continue;
                    };
                    match ran_side(report, score.id, &what) {
                        Err(mismatch) => return Some(mismatch),
                        Ok(side) if side != *ran => {
                            return Some(format!(
                                "expect plan: {what} ran `{side}`, expected `ran {ran}`"
                            ));
                        }
                        Ok(_) => {}
                    }
                }
            }
            PlanLine::AntiJoin {
                outer_var,
                strategy,
                ran,
                keys,
            } => {
                let selected: Vec<&PlannedAntiJoin> = nodes
                    .anti_joins
                    .iter()
                    .filter(|block| block.outer_var == *outer_var)
                    .collect();
                if selected.is_empty() {
                    let known: Vec<String> = nodes
                        .anti_joins
                        .iter()
                        .map(|block| format!("${}", block.outer_var))
                        .collect();
                    return Some(format!(
                        "expect plan: no anti join correlated on `${outer_var}` in the physical plan; it correlates {known:?}"
                    ));
                }
                if let Some(block) = selected.iter().find(|block| block.strategy != *strategy) {
                    return Some(format!(
                        "expect plan: the anti join on `${outer_var}` is `{}`, expected `{strategy}`",
                        block.strategy
                    ));
                }
                for block in selected {
                    let Some(ran) = ran else {
                        continue;
                    };
                    let what = format!("the anti join on `${outer_var}`");
                    match ran_side(report, block.id, &what) {
                        Err(mismatch) => return Some(mismatch),
                        Ok(side) if side != *ran => {
                            return Some(format!(
                                "expect plan: {what} ran `{side}`, expected `ran {ran}`"
                            ));
                        }
                        Ok(_) => {}
                    }
                    let Some(keys) = keys else {
                        continue;
                    };
                    let weighed = one_choice(report, block.id, "outer_read", |choice| {
                        choice["keys"] == *keys && choice["chosen"] == ran.as_str()
                    });
                    if let Err(recorded) = weighed {
                        return Some(format!(
                            "expect plan: {what} did not take `{ran}` from {keys} keys: {recorded}"
                        ));
                    }
                }
            }
            PlanLine::NoScan { type_name, binding } => {
                let type_key = format!("node:{type_name}");
                if nodes
                    .scans
                    .iter()
                    .any(|scan| scan.type_key == type_key && scan.binding.as_ref() == Some(binding))
                {
                    return Some(format!(
                        "expect plan: no scan of `{type_name}` binds `${binding}`, but the plan scans it"
                    ));
                }
            }
            PlanLine::Scan {
                type_name,
                binding,
                claim,
            } => {
                let type_key = format!("node:{type_name}");
                let selected: Vec<&PlannedScan> = nodes
                    .scans
                    .iter()
                    .filter(|scan| scan.type_key == type_key)
                    .filter(|scan| {
                        binding
                            .as_ref()
                            .is_none_or(|b| scan.binding.as_ref() == Some(b))
                    })
                    .collect();
                if selected.is_empty() {
                    let known: Vec<String> = nodes
                        .scans
                        .iter()
                        .map(|scan| {
                            format!(
                                "{}{}",
                                scan.type_key,
                                scan.binding
                                    .as_ref()
                                    .map(|b| format!(" as ${b}"))
                                    .unwrap_or_default()
                            )
                        })
                        .collect();
                    return Some(format!(
                        "expect plan: no scan of `{type_name}`{} in the plan; the plan scans {known:?}",
                        binding
                            .as_ref()
                            .map(|b| format!(" bound to `${b}`"))
                            .unwrap_or_default()
                    ));
                }
                for scan in selected {
                    if let Some(mismatch) = scan_mismatch(type_name, scan, claim) {
                        return Some(mismatch);
                    }
                }
            }
        }
    }
    None
}

/// The physical scans of `type_name` (bound to `binding` when named), or
/// the mismatch naming what the plan scans instead.
/// The index families an `access index_probe <column> <kind>` claim names.
const INDEX_KINDS: &[&str] = &["btree", "bitmap", "label_list", "ngram"];

/// Whether `query` searches `column`, through an index of `kind` when one is
/// named.
fn probes_column(query: &omnigraph_planner::IndexQuery, column: &str, kind: Option<&str>) -> bool {
    use omnigraph_planner::IndexQuery;
    match query {
        IndexQuery::Search {
            column: found,
            family,
            ..
        } => found == column && kind.is_none_or(|kind| kind == family),
        IndexQuery::And { left, right } | IndexQuery::Or { left, right } => {
            probes_column(left, column, kind) || probes_column(right, column, kind)
        }
        IndexQuery::Not { input } => probes_column(input, column, kind),
    }
}

fn physical_scans<'n>(
    nodes: &'n PlannedNodes,
    type_name: &str,
    binding: Option<&str>,
) -> Result<Vec<&'n PlannedAccess>, String> {
    let type_key = format!("node:{type_name}");
    let selected: Vec<&PlannedAccess> = nodes
        .accesses
        .iter()
        .filter(|scan| scan.type_key == type_key)
        .filter(|scan| binding.is_none_or(|b| scan.binding.as_deref() == Some(b)))
        .collect();
    if selected.is_empty() {
        let known: Vec<String> = nodes
            .accesses
            .iter()
            .map(|scan| {
                format!(
                    "{}{}",
                    scan.type_key,
                    scan.binding
                        .as_ref()
                        .map(|b| format!(" as ${b}"))
                        .unwrap_or_default()
                )
            })
            .collect();
        return Err(format!(
            "expect plan: no scan of `{type_name}`{} in the physical plan; it scans {known:?}",
            binding
                .map(|b| format!(" bound to `${b}`"))
                .unwrap_or_default()
        ));
    }
    Ok(selected)
}

/// A `rows <n> <kind>` claim against a node's `properties.estimate`: the
/// node carries one, with those rows and that kind.
fn estimate_mismatch(
    what: &str,
    estimate: Option<&(u64, String)>,
    rows: u64,
    kind: &str,
) -> Option<String> {
    match estimate {
        None => Some(format!(
            "expect plan: {what} carries no `properties.estimate`, expected `rows {rows} {kind}`"
        )),
        Some((have_rows, have_kind)) if *have_rows != rows || have_kind != kind => Some(format!(
            "expect plan: {what} estimates `rows {have_rows} {have_kind}`, expected `rows {rows} {kind}`"
        )),
        Some(_) => None,
    }
}

fn scan_mismatch(type_name: &str, scan: &PlannedScan, claim: &ScanClaim) -> Option<String> {
    match claim {
        ScanClaim::Columns { columns, negated } => {
            projection_mismatch("scan", type_name, &scan.projection, columns, *negated)
        }
        ScanClaim::FilterReads { reads } => {
            let want = sorted_set(reads.clone());
            match &scan.filter_reads {
                None => Some(format!(
                    "expect plan: the scan of `{type_name}` carries no filter, expected one reading {want:?}"
                )),
                Some(have) if *have != want => Some(format!(
                    "expect plan: the scan of `{type_name}` filters on {have:?}, expected {want:?}"
                )),
                Some(_) => None,
            }
        }
        ScanClaim::NoFilter => scan.filter_reads.as_ref().map(|have| {
            format!("expect plan: the scan of `{type_name}` carries a filter reading {have:?}")
        }),
    }
}

fn projection_mismatch(
    kind: &str,
    type_name: &str,
    projection: &Option<Vec<String>>,
    columns: &[String],
    negated: bool,
) -> Option<String> {
    let Some(projection) = projection else {
        return Some(format!(
            "expect plan: the {kind} of `{type_name}` carries no projection (every column)"
        ));
    };
    let have = sorted_set(projection.clone());
    if negated {
        columns.iter().find(|column| have.contains(column)).map(|present| {
            format!("expect plan: the {kind} of `{type_name}` reads `{present}`; it projects {have:?}")
        })
    } else {
        let want = sorted_set(columns.to_vec());
        (have != want).then(|| {
            format!("expect plan: the {kind} of `{type_name}` projects {have:?}, expected {want:?}")
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// The document alone: no `ran` line in these tests reads a report.
    fn check(lines: &[PlanLine], explain: &Value) -> Option<String> {
        plan_mismatch(lines, explain, None)
    }

    #[test]
    fn typed_claims_parse_lists_vectors_exact_types_and_colons_in_gq() {
        for line in [
            "type $p.age: I64?",
            "type [1, 2.5]: [F64]",
            "type $q: Vector(4)?",
            "type $p: Person",
            "type $n: [exact_integer]?",
            "type \"a:b\": String",
            "cast $p.age: I64? -> F64?",
            "cast $items: [I64]? -> [exact_integer]?",
            "no cast $p.age",
        ] {
            assert!(parse_plan_body(&[(0, line)]).is_ok(), "{line}");
        }
        for line in [
            "type : I64",
            "type $p.age I64",
            "type $p.age: I64??",
            "cast $p.age: I64 F64",
            "cast $p.age: I64 ->",
            "no cast ",
            "type $n: [[exact_integer]]",
        ] {
            assert!(parse_plan_body(&[(0, line)]).is_err(), "{line}");
        }
    }

    fn typed_property() -> Value {
        json!({"op":"property","gq":"$p.age","type":"I64?","args":[]})
    }

    #[test]
    fn typed_claims_walk_all_physical_fields_and_distinguish_transparent_casts() {
        let cast = json!({"op":"cast","gq":"$p.age","type":"F64?","args":[typed_property()]});
        let explain = json!({"physical_plan":{"node":"Projection","typed_exprs":[cast.clone()],"inputs":[
            {"node":"Scan", "ranked":{"typed_query":typed_property()}, "typed_filter":[typed_property()]},
            {"node":"ContainsJoin", "typed_conjunct":typed_property(), "typed_residual":[typed_property()]},
            {"node":"AntiJoin", "typed_left":typed_property(), "typed_right":typed_property()},
            {"node":"Sort", "typed_keys":[typed_property()], "tiebreak":[]},
            {"node":"Fuse", "typed_k":typed_property(), "target":"p", "arms":["bm25", "bm25"]}
        ]}});
        let claims = parse_plan_body(&[
            (0, "type $p.age: I64?"),
            (1, "cast $p.age: I64? -> F64?"),
            (2, "no cast $other"),
        ])
        .unwrap();
        assert_eq!(check(&claims, &explain), None);
        for line in [
            "type $p.age: F64?",
            "type $missing: I64?",
            "cast $p.age: I64 -> F64?",
            "cast $missing: I64? -> F64?",
            "no cast $p.age",
        ] {
            let claims = parse_plan_body(&[(0, line)]).unwrap();
            assert!(check(&claims, &explain).is_some(), "{line}");
        }
        let mut wrong = explain.clone();
        wrong["physical_plan"]["inputs"][0]["ranked"]["typed_query"]["type"] = json!("F64?");
        assert!(check(&claims, &wrong).is_some());
    }

    #[test]
    fn round_trip_guard_requires_every_expression_bearing_root() {
        let tree = typed_property();
        let examples = [
            (
                json!({"node":"Projection", "exprs":["$p.age"], "typed_exprs":[tree.clone()]}),
                "typed_exprs",
            ),
            (
                json!({"node":"Filter", "filters":["$p.age"], "typed_filters":[tree.clone()]}),
                "typed_filters",
            ),
            (
                json!({"node":"Sort", "keys":["$p.age asc"], "typed_keys":[tree.clone()]}),
                "typed_keys",
            ),
            (
                json!({"node":"Scan", "filter":{"kind":"and", "left":{"kind":"gq"}, "right":{"kind":"id_after"}}, "typed_filter":[tree.clone()]}),
                "typed_filter",
            ),
            (
                json!({"node":"ContainsJoin", "residual":["$p.age"], "typed_residual":[tree.clone()], "typed_conjunct":tree.clone()}),
                "typed_conjunct",
            ),
            (
                json!({"node":"AntiJoin", "predicate":"count > 0", "typed_left":{"op":"count_rows","gq":"count","type":"I64","args":[]}, "typed_right":tree.clone(), "aggregate":null}),
                "typed_left",
            ),
            (
                json!({"node":"AntiJoin", "predicate":"count > 0", "typed_left":{"op":"count_rows","gq":"count","type":"I64","args":[]}, "typed_right":tree.clone(), "aggregate":null}),
                "typed_right",
            ),
            (
                json!({"node":"AntiJoin", "predicate":"count > 0", "typed_left":{"op":"count_rows","gq":"count","type":"I64","args":[]}, "typed_right":tree.clone(), "aggregate":null}),
                "aggregate",
            ),
            (
                json!({"node":"Fuse", "k":"$p.age", "typed_k":tree.clone()}),
                "typed_k",
            ),
            (
                json!({"node":"Scan", "ranked":{"query":"$p.age", "typed_query":tree.clone(), "typed_score":tree.clone()}}),
                "ranked",
            ),
        ];
        for (valid, key) in examples {
            assert_eq!(validate_typed_plan(&valid), Ok(()), "{valid}");
            let mut missing = valid.clone();
            if key == "ranked" {
                missing[key].as_object_mut().unwrap().remove("typed_score");
            } else {
                missing.as_object_mut().unwrap().remove(key);
            }
            assert!(validate_typed_plan(&missing).is_err(), "{missing}");
            let mut empty = valid;
            if key == "ranked" {
                empty[key]["typed_query"] = Value::Null;
            } else {
                empty[key] = json!([]);
            }
            assert!(validate_typed_plan(&empty).is_err(), "{empty}");
        }
        assert_eq!(
            validate_typed_plan(&json!({"node":"Fuse","k":null})),
            Ok(())
        );
        assert_eq!(
            validate_typed_plan(&json!({"node":"Scan","filter":null,"typed_filter":null})),
            Ok(())
        );
    }

    #[test]
    fn typed_claims_and_round_trip_guard_refuse_malformed_trees() {
        let claims = parse_plan_body(&[(0, "no cast $other")]).unwrap();
        for tree in [
            json!(null),
            json!([]),
            json!({"op":"property","gq":"$p.age","args":[]}),
            json!({"op":"cast","gq":"$p.age","type":"F64?","args":[]}),
            json!({"op":"unknown","gq":"$p.age","type":"I64?","args":[]}),
            json!({"op":"cast","gq":"$p.age","type":"F64?","args":[null]}),
        ] {
            let plan = json!({"node":"Projection","typed_exprs":[tree]});
            assert!(validate_typed_plan(&plan).is_err());
            assert!(check(&claims, &json!({"physical_plan":plan})).is_some());
        }
    }

    #[test]
    fn result_columns_parse_nested_type_brackets_and_vector_parentheses() {
        for line in [
            "result columns [xs: [String]?, embedding: Vector(4), n: I64?]",
            "result columns [ xs:[String]?, embedding: Vector(4) , n: I64? ]",
        ] {
            let lines = parse_plan_body(&[(0, line)]).expect("result columns parse");
            let explain = json!({"physical_plan": {
                "node":"Projection",
                "columns":["xs: [String]?", "embedding: Vector(4)", "n: I64?"]
            }});
            assert_eq!(check(&lines, &explain), None, "{line}");
        }
        for line in [
            "result columns [xs: [String]?,, n: I64?]",
            "result columns [xs: [String]?, n: I64?,]",
            "result columns [xs: [String], n: I64?",
            "result columns [embedding: Vector(4, n: I64?]",
            "result columns [n I64?]",
            "result columns [n: I64?] trailing",
        ] {
            assert!(parse_plan_body(&[(0, line)]).is_err(), "{line}");
        }
    }

    #[test]
    fn result_columns_match_root_order_types_and_declared_nullability() {
        let lines = parse_plan_body(&[(0, "result columns [n: I64?, p: Person]")])
            .expect("result columns parse");
        let explain = json!({"physical_plan": {
            "node":"Page","inputs":[{"node":"Sort","inputs":[{
                "node":"Aggregate","columns":["n: I64?", "p: Person"],
                "inputs":[{"node":"Projection","columns":["inner: String"]}]
            }]}]
        }});
        assert_eq!(check(&lines, &explain), None);
        for wrong_columns in [
            json!(["p: Person", "n: I64?"]),
            json!(["n: I64", "p: Person"]),
            json!(["n: F64?", "p: Person"]),
            json!(["other: I64?", "p: Person"]),
            json!(["n: I64?"]),
        ] {
            let mut wrong = explain.clone();
            wrong["physical_plan"]["inputs"][0]["inputs"][0]["columns"] = wrong_columns;
            assert!(check(&lines, &wrong).is_some());
        }
        let absent = json!({"physical_plan": {"node":"Projection"}});
        assert!(check(&lines, &absent).is_some());
        let hidden = json!({"physical_plan": {
            "node":"CrossJoin","inputs":[{
                "node":"Projection","columns":["n: I64?", "p: Person"]
            }]
        }});
        assert!(check(&lines, &hidden).is_some());
    }

    #[test]
    fn aggregate_claims_check_every_declared_fact_and_require_the_column() {
        let lines = parse_plan_body(&[(
            0,
            "aggregate total: sum(I64?) exact_integer round_to_nearest -> F64?",
        )])
        .unwrap();
        let explain = json!({"physical_plan": {"node":"Limit","inputs":[{
            "node":"Aggregate","aggregates":[null,{
                "column":"total","func":"sum","input":"I64?",
                "accumulator":"exact_integer","overflow":"round_to_nearest","result":"F64?"
            }]
        }]}});
        assert_eq!(check(&lines, &explain), None);
        for (field, replacement) in [
            ("column", "other"),
            ("func", "avg"),
            ("input", "I64"),
            ("accumulator", "float64"),
            ("overflow", "error"),
            ("result", "F64"),
        ] {
            let mut wrong = explain.clone();
            wrong["physical_plan"]["inputs"][0]["aggregates"][1][field] = json!(replacement);
            assert!(check(&lines, &wrong).is_some(), "{field}");
            let mut missing = explain.clone();
            missing["physical_plan"]["inputs"][0]["aggregates"][1]
                .as_object_mut()
                .unwrap()
                .remove(field);
            assert!(check(&lines, &missing).is_some(), "missing {field}");
        }
        for node in [json!({"node":"Aggregate"}), json!({"node":"MetadataCount"})] {
            assert!(check(&lines, &json!({"physical_plan":node})).is_some());
        }
    }

    #[test]
    fn block_aggregate_claims_read_the_leaf_spec_beneath_left_casts() {
        let lines = parse_plan_body(&[
            (
                0,
                "block aggregate max($c.large): max(U64?) extremum error -> U64?",
            ),
            (1, "type max($c.large): U64?"),
            (2, "cast max($c.large): U64? -> exact_integer?"),
        ])
        .unwrap();
        let leaf = json!({"op":"aggregate","gq":"max($c.large)","type":"U64?","args":[{"op":"property","gq":"$c.large","type":"U64?","args":[]}]});
        let explain = json!({"physical_plan":{"node":"AntiJoin","predicate":"max($c.large) > $bound",
            "aggregate":{"gq":"max($c.large)","func":"max","input":"U64?","accumulator":"extremum","overflow":"error","result":"U64?"},
            "typed_left":{"op":"cast","gq":"max($c.large)","type":"exact_integer?","args":[leaf]},
            "typed_right":{"op":"param","gq":"$bound","type":"exact_integer","args":[]}}});
        assert_eq!(check(&lines, &explain), None);
        assert_eq!(validate_typed_plan(&explain["physical_plan"]), Ok(()));
        for key in ["gq", "func", "input", "accumulator", "overflow", "result"] {
            let mut wrong = explain.clone();
            wrong["physical_plan"]["aggregate"]
                .as_object_mut()
                .unwrap()
                .remove(key);
            assert!(check(&lines, &wrong).is_some(), "{key}");
        }
        for key in ["typed_left", "typed_right", "aggregate"] {
            let mut wrong = explain.clone();
            wrong["physical_plan"].as_object_mut().unwrap().remove(key);
            assert!(
                validate_typed_plan(&wrong["physical_plan"]).is_err(),
                "{key}"
            );
        }
        for line in [
            "block aggregate : max(U64?) extremum error -> U64?",
            "block aggregate max($c.large): max(U64?) bogus error -> U64?",
        ] {
            assert!(parse_plan_body(&[(0, line)]).is_err(), "{line}");
        }
    }

    #[test]
    fn aggregate_claims_parse_node_and_value_types_and_refuse_malformed_lines() {
        for line in [
            "aggregate n: count(Person) count error -> I64?",
            "aggregate p.age: sum(I32) exact_integer round_to_nearest -> F64?",
            "aggregate first: min(Date?) extremum error -> Date?",
            "aggregate n: count([String]?) count error -> I64?",
            "aggregate n: count(Vector(4)) count error -> I64?",
            "aggregate n: count(Vector(4) ) count error -> I64?",
            "aggregate n: count(Vector(4))\tcount error -> I64?",
            "aggregate total: sum(exact_integer) exact_integer round_to_nearest -> F64?",
        ] {
            assert!(parse_plan_body(&[(0, line)]).is_ok(), "{line}");
        }
        for line in [
            "aggregate total sum(I64) exact_integer round_to_nearest -> F64?",
            "aggregate total: total(I64) exact_integer round_to_nearest -> F64?",
            "aggregate total: sum(I64 exact_integer round_to_nearest -> F64?",
            "aggregate total: sum(I64) integer round_to_nearest -> F64?",
            "aggregate total: sum(I64) exact_integer wrap -> F64?",
            "aggregate total: sum(I64) exact_integer -> F64?",
            "aggregate total: sum(I64) exact_integer round_to_nearest F64?",
            "aggregate total: sum(I64) exact_integer round_to_nearest -> F64? extra",
            "aggregate total: sum(Person?) exact_integer round_to_nearest -> F64?",
            "aggregate total: sum(Blob) exact_integer round_to_nearest -> F64?",
            "aggregate total: sum(enum(a, b)) exact_integer round_to_nearest -> F64?",
            "aggregate : sum(I64) exact_integer round_to_nearest -> F64?",
        ] {
            assert!(parse_plan_body(&[(0, line)]).is_err(), "{line}");
        }
        let lines =
            parse_plan_body(&[(0, "aggregate n: count(Missing) count error -> I64?")]).unwrap();
        let schema =
            omnigraph_compiler::schema::parser::parse_schema("node Person { name: String @key }")
                .unwrap();
        let catalog = omnigraph_compiler::catalog::build_catalog(&schema).unwrap();
        assert!(
            validate_plan_columns(&lines, &catalog)
                .unwrap_err()
                .contains("Missing")
        );
    }

    #[test]
    fn selected_members_and_identity_claims_detect_missing_or_reordered_keys() {
        let claims = parse_plan_body(&[
            (
                0,
                "expand $a $b: selection alternation [Knows out, Likes in]",
            ),
            (1, "expand $a $b: mode indexed_scan"),
            (2, "sort tiebreak [$e.@type, $e.@id]"),
            (3, "fuse $a: arms [nearest, bm25]"),
        ])
        .unwrap();
        let doc = json!({"physical_plan":{"node":"Sort","tiebreak":["$e.@type","$e.@id"],"inputs":[
            {"node":"Fuse","target":"a","arms":["nearest","bm25"],"inputs":[
                {"node":"Expand","src":"a","dst":"b","mode":"indexed_scan","edges":{"kind":"alternation","members":[{"edge_type":"Knows","direction":"out"},{"edge_type":"Likes","direction":"in"}]}}
            ]}
        ]}});
        assert_eq!(check(&claims, &doc), None);
        for replacement in [json!(["$e.@id"]), json!(["$e.@id", "$e.@type"])] {
            let mut wrong = doc.clone();
            wrong["physical_plan"]["tiebreak"] = replacement;
            assert!(check(&claims, &wrong).is_some());
        }
        for arms in [
            json!(["bm25", "nearest"]),
            json!(["nearest"]),
            json!(["nearest", "bm25", "distance"]),
        ] {
            let mut wrong = doc.clone();
            wrong["physical_plan"]["inputs"][0]["arms"] = arms;
            assert!(check(&claims, &wrong).is_some());
        }
        assert!(parse_plan_body(&[(0, "fuse $a: arms [nearest, rank]")]).is_err());
        assert!(parse_plan_body(&[(0, "fuse a: arms [nearest]")]).is_err());
        for replacement in [json!("out"), json!("both")] {
            let mut wrong = doc.clone();
            wrong["physical_plan"]["inputs"][0]["inputs"][0]["edges"]["members"][1]["direction"] =
                replacement;
            assert!(check(&claims, &wrong).is_some());
        }
        let empty = parse_plan_body(&[(0, "expand $a $b: selection wildcard []")]).unwrap();
        let empty_doc = json!({"physical_plan":{"node":"Expand","src":"a","dst":"b","edges":{"kind":"wildcard","members":[]}}});
        assert_eq!(check(&empty, &empty_doc), None);
        let mut wrong = empty_doc;
        wrong["physical_plan"]["edges"]["kind"] = json!("alternation");
        assert!(check(&empty, &wrong).is_some());
    }

    fn explain() -> Value {
        json!({
            "logical_plan": {
                "node": "Aggregate",
                "inputs": [{
                    "node": "Filter",
                    "conjuncts": [{
                        "kind": "gq",
                        "reads": [
                            {"binding": "d", "property": "rank"},
                            {"binding": "e", "property": "rank"},
                        ],
                        "text": "d.rank = e.rank",
                    }],
                    "inputs": [{
                        "node": "Join",
                        "kind": "Cross",
                        "inputs": [
                            {
                                "node": "TableScan",
                                "table": "node:Doc",
                                "binding": "d",
                                "projection": ["__id", "slug", "rank", "state"],
                                "filter": {
                                    "kind": "and",
                                    "left": {
                                        "kind": "gq",
                                        "reads": [{"binding": "d", "property": "state"}],
                                        "text": "d.state = 'open'",
                                    },
                                    "right": {
                                        "kind": "gq",
                                        "reads": [{"binding": "d", "property": "slug"}],
                                        "text": "d.slug != 'x'",
                                    },
                                },
                            },
                            {
                                "node": "TableScan",
                                "table": "node:Doc",
                                "binding": "e",
                                "projection": ["__id", "slug", "rank"],
                                "filter": null,
                            },
                        ],
                    }],
                }],
            },
            "passes": ["resolve", "predicate_pushdown", "projection_pushdown"],
        })
    }

    #[test]
    fn parses_every_form() {
        let body = [
            (0, "scan Doc as $d: columns [__id, slug, rank, state]"),
            (1, "scan Doc: not columns [embedding]"),
            (2, "scan Doc as $d: filter reads [d.state, d.slug]"),
            (3, "scan Doc as $e: no filter"),
            (4, "filter reads [e.rank, d.rank]"),
            (5, "pass projection_pushdown"),
            (6, "not pass aggregate_pushdown"),
        ];
        let lines = parse_plan_body(&body).unwrap();
        assert_eq!(lines.len(), 7);
        assert_eq!(check(&lines, &explain()), None);
    }

    /// The scope claim reads the document's `validation`; a different scope
    /// or a document without one fails, and an unknown scope is refused.
    #[test]
    fn validation_scope_claims_read_the_documents_validation() {
        let lines = parse_plan_body(&[(0, "validation scope invariants_only")]).unwrap();
        assert_eq!(
            lines[0],
            PlanLine::ValidationScope {
                scope: "invariants_only".to_string()
            }
        );
        let accepted = json!({"validation": {"scope": "invariants_only"}});
        assert_eq!(check(&lines, &accepted), None);
        let exact = json!({"validation": {"scope": "exact_subset"}});
        let mismatch = check(&lines, &exact).unwrap();
        assert!(
            mismatch.contains("reports scope exact_subset"),
            "{mismatch}"
        );
        let mismatch = check(&lines, &explain()).unwrap();
        assert!(mismatch.contains("reports no validation"), "{mismatch}");
        assert!(parse_plan_body(&[(0, "validation scope everything")]).is_err());
    }

    #[test]
    fn a_read_column_fails_the_negative_form() {
        let lines = parse_plan_body(&[(0, "scan Doc: not columns [slug]")]).unwrap();
        let mismatch = check(&lines, &explain()).unwrap();
        assert!(mismatch.contains("reads `slug`"), "{mismatch}");
    }

    #[test]
    fn filter_claims_read_the_predicates() {
        let lines = parse_plan_body(&[(0, "scan Doc as $e: filter reads [e.rank]")]).unwrap();
        let mismatch = check(&lines, &explain()).unwrap();
        assert!(mismatch.contains("carries no filter"), "{mismatch}");
        let lines = parse_plan_body(&[(0, "scan Doc as $d: no filter")]).unwrap();
        let mismatch = check(&lines, &explain()).unwrap();
        assert!(mismatch.contains("carries a filter reading"), "{mismatch}");
        let lines = parse_plan_body(&[(0, "scan Doc as $d: filter reads [d.state]")]).unwrap();
        let mismatch = check(&lines, &explain()).unwrap();
        assert!(mismatch.contains("filters on"), "{mismatch}");
        let lines = parse_plan_body(&[(0, "filter reads [d.rank]")]).unwrap();
        let mismatch = check(&lines, &explain()).unwrap();
        assert!(mismatch.contains("no in-memory filter reads"), "{mismatch}");
    }

    #[test]
    fn a_fired_pass_fails_the_negated_form() {
        let lines = parse_plan_body(&[(0, "not pass predicate_pushdown")]).unwrap();
        let mismatch = check(&lines, &explain()).unwrap();
        assert!(mismatch.contains("fired"), "{mismatch}");
    }

    #[test]
    fn an_unknown_scan_or_pass_is_named() {
        let lines = parse_plan_body(&[(0, "scan Other: columns [__id]")]).unwrap();
        assert!(
            check(&lines, &explain())
                .unwrap()
                .contains("no scan of `Other`")
        );
        let lines = parse_plan_body(&[(0, "pass late_materialization")]).unwrap();
        assert!(check(&lines, &explain()).unwrap().contains("did not fire"));
    }

    #[test]
    fn refuses_a_line_outside_the_grammar() {
        assert!(parse_plan_body(&[(0, "scan Doc columns [a]")]).is_err());
        assert!(parse_plan_body(&[(0, "scan Doc: filter reads []")]).is_err());
        assert!(parse_plan_body(&[(0, "filter reads d.slug")]).is_err());
        assert!(parse_plan_body(&[(0, "expand knows: mode csr")]).is_err());
        assert!(parse_plan_body(&[]).is_err());
    }

    /// A `sort` line claims the ordered identity keys a physical `Sort` declares after its
    /// keys; a `Sort` row without a `tiebreak` key declares nothing to compare.
    #[test]
    fn sort_claims_read_the_declared_tiebreak() {
        let declared = json!({"physical_plan": {"node": "Sort", "id": 1, "tiebreak": ["$p.@id"]}});
        let bare = json!({"physical_plan": {"node": "Sort", "id": 1, "tiebreak": []}});
        let lines = parse_plan_body(&[(0, "sort tiebreak [$p]")]).unwrap();
        assert_eq!(
            lines[0],
            PlanLine::Sort {
                tiebreak: vec!["$p.@id".to_string()]
            }
        );
        assert_eq!(check(&lines, &declared), None);
        let mismatch = check(&lines, &bare).unwrap();
        assert!(
            mismatch
                .contains("no sort tie-breaks on [\"$p.@id\"]; the plan's sorts tie-break on [[]]"),
            "{mismatch}"
        );
        let lines = parse_plan_body(&[(0, "sort no tiebreak")]).unwrap();
        assert_eq!(check(&lines, &bare), None);
        let mismatch = check(&lines, &declared).unwrap();
        assert!(
            mismatch
                .contains("no sort tie-breaks on []; the plan's sorts tie-break on [[\"$p.@id\"]]"),
            "{mismatch}"
        );
        let missing = json!({"physical_plan": {"node": "Sort", "id": 1}});
        let mismatch = check(&lines, &missing).unwrap();
        assert!(
            mismatch.contains("the physical `Sort` (node 1) carries no `tiebreak` key"),
            "{mismatch}"
        );
        for refused in [
            "sort tiebreak $p",
            "sort tiebreak []",
            "sort tiebreaks [$p]",
            "sort",
        ] {
            assert!(parse_plan_body(&[(0, refused)]).is_err(), "{refused}");
        }
    }

    #[test]
    fn expand_mode_claims_read_the_physical_plan() {
        let explain = json!({
            "logical_plan": {"node": "Expand", "dst_type": "Doc", "dst": "e", "src": "d", "edges": {"kind":"named", "members":[{"edge_type": "Knows", "direction": "out"}]}},
            "physical_plan": {"node": "Projection", "inputs": [
                {"node": "Expand", "src": "d", "edges": {"kind":"named", "members":[{"edge_type": "Knows", "direction": "out"}]}, "dst": "e", "mode": "indexed_scan",
                 "frontier_estimate": 3, "inputs": [{"node": "Scan"}]}
            ]},
            "passes": ["resolve", "expand_mode"],
        });
        let lines = parse_plan_body(&[
            (0, "expand $d Knows $e: mode indexed_scan"),
            (1, "pass expand_mode"),
        ])
        .unwrap();
        assert_eq!(
            lines[0],
            PlanLine::ExpandMode {
                src: "d".to_string(),
                edge_type: Some("Knows".to_string()),
                dst: "e".to_string(),
                mode: "indexed_scan".to_string(),
                ran: None,
                at: None,
            }
        );
        assert_eq!(check(&lines, &explain), None);
        for (claim, message) in [
            ("expand $d Knows $e: mode csr", "runs `indexed_scan`"),
            ("expand $d Likes $e: mode csr", "no expand `$d Likes $e`"),
            ("expand $e Knows $d: mode csr", "no expand"),
        ] {
            let lines = parse_plan_body(&[(0, claim)]).unwrap();
            let mismatch = check(&lines, &explain).unwrap();
            assert!(mismatch.contains(message), "{mismatch}");
        }
        for refused in [
            "expand $d Knows $e: mode fast",
            "expand $d Knows $e: columns [__id]",
            "expand $d Knows: mode csr",
            "expand $d Knows e: mode csr",
            "expand $d Knows $e: mode csr ran",
            "expand $d Knows $e: mode csr ran fast",
            "expand $d Knows $e: mode csr took csr",
            "expand $d Knows $e: mode csr, at start from 1 rows",
            "expand $d Knows $e: mode csr ran csr,",
            "expand $d Knows $e: mode csr ran csr, at start",
            "expand $d Knows $e: mode csr ran csr, at start from rows",
            "expand $d Knows $e: mode csr ran csr, at start from +1 rows",
            "expand $d Knows $e: mode csr ran csr, at start from 1 keys",
            "expand $d Knows $e: mode csr ran csr, at hop from 1 rows",
            "expand $d Knows $e: mode csr ran csr, at hop two from 1 rows",
            "expand $d Knows $e: mode csr ran csr, at batch 2 from 1 rows",
            "expand $d Knows $e: mode csr ran csr, at end from 1 rows",
            "expand $d Knows $e: mode csr ran csr, at start from 1 rows, at batch from 2 rows",
            "expand $d Knows $e: rows 3 estimate, at start from 1 rows",
        ] {
            assert!(parse_plan_body(&[(0, refused)]).is_err(), "{refused}");
        }
    }

    /// A `rows <n> <kind>` claim reads the node's `properties.estimate` of the
    /// explain document: its rows and its kind, both; a node without one is a
    /// mismatch, and a malformed claim is refused.
    #[test]
    fn estimate_claims_read_the_properties_of_the_physical_plan() {
        let explain = json!({
            "physical_plan": {"node": "Projection", "id": 2, "inputs": [
                {"node": "Expand", "id": 1, "src": "d", "edges": {"kind":"named", "members":[{"edge_type": "Knows", "direction": "out"}]}, "dst": "e", "mode": "indexed_scan",
                 "properties": {"rows": {"known": 20}, "estimate": {"rows": 20, "kind": "estimate", "rule": "fanout", "inputs": {"input_rows": 20, "fanout": 1}}},
                 "inputs": [
                    {"node": "Scan", "id": 0, "table": "node:Doc", "binding": "d",
                     "properties": {"rows": {"known": 20}, "estimate": {"rows": 20, "kind": "exact", "rule": "scan", "inputs": {"table_rows": 20}}}},
                 ]},
                {"node": "Scan", "id": 3, "table": "node:Doc", "binding": "x"},
            ]},
        });
        let lines = parse_plan_body(&[
            (0, "scan Doc as $d: rows 20 exact"),
            (1, "expand $d Knows $e: rows 20 estimate"),
        ])
        .unwrap();
        assert_eq!(
            lines[0],
            PlanLine::ScanEstimate {
                type_name: "Doc".to_string(),
                binding: Some("d".to_string()),
                rows: 20,
                claim: "exact".to_string(),
            }
        );
        assert_eq!(
            lines[1],
            PlanLine::ExpandEstimate {
                src: "d".to_string(),
                edge_type: Some("Knows".to_string()),
                dst: "e".to_string(),
                rows: 20,
                claim: "estimate".to_string(),
            }
        );
        assert_eq!(check(&lines, &explain), None);
        for (claim, message) in [
            (
                "scan Doc as $d: rows 19 exact",
                "estimates `rows 20 exact`, expected `rows 19 exact`",
            ),
            (
                "scan Doc as $d: rows 20 at_most",
                "estimates `rows 20 exact`, expected `rows 20 at_most`",
            ),
            (
                "scan Doc as $x: rows 1 exact",
                "carries no `properties.estimate`",
            ),
            (
                "expand $d Knows $e: rows 20 exact",
                "estimates `rows 20 estimate`, expected `rows 20 exact`",
            ),
            (
                "expand $d Likes $e: rows 20 estimate",
                "no expand `$d Likes $e`",
            ),
        ] {
            let lines = parse_plan_body(&[(0, claim)]).unwrap();
            let mismatch = check(&lines, &explain).unwrap();
            assert!(mismatch.contains(message), "{claim}: {mismatch}");
        }
        for refused in [
            "scan Doc as $d: rows 20",
            "scan Doc as $d: rows twenty exact",
            "scan Doc as $d: rows 20 known",
            "scan Doc as $d: rows 20 exact rows",
            "scan Doc as $d: rows +20 exact",
            "scan Doc as $d: rows -20 exact",
            "expand $d Knows $e: rows 20",
            "expand $d Knows $e: rows 20 guess",
        ] {
            assert!(parse_plan_body(&[(0, refused)]).is_err(), "{refused}");
        }
    }

    /// A `sent <=` claim sums the rows every attempt of the scan's row
    /// sent, joined by the explain row's `id`, and refuses a floor.
    #[test]
    fn sent_claims_read_the_scan_rows_sent_from_the_report() {
        let explain = json!({
            "physical_plan": {"node": "Projection", "id": 2, "inputs": [
                {"node": "Scan", "id": 0, "table": "node:Doc", "binding": "d",
                 "ranked": {"kind": "bm25", "property": "body", "query": "$q", "fetch": null, "eligibility": "before_scoring"}},
            ]},
        });
        let report = |attempts: serde_json::Value| -> Report {
            serde_json::from_value(json!({"rows": [
                {"id": 0, "operator": "ScanExec", "status": "executed", "attempts": attempts},
                {"id": 2, "operator": "ProjectionExec", "status": "executed",
                 "attempts": [{"rung": 0, "ran": true, "actual_rows": 3, "drained": true}]}
            ]}))
            .unwrap()
        };
        let whole = report(json!([
            {"rung": 0, "ran": true, "actual_rows": 12, "drained": true},
            {"rung": 1, "ran": true, "actual_rows": 8, "drained": true}
        ]));
        let lines = parse_plan_body(&[(0, "scan Doc as $d: sent <= 20")]).unwrap();
        assert_eq!(
            lines[0],
            PlanLine::ScanRows {
                type_name: "Doc".to_string(),
                binding: Some("d".to_string()),
                at_most: 20,
            }
        );
        assert_eq!(plan_mismatch(&lines, &explain, Some(&whole)), None);
        let lines = parse_plan_body(&[(0, "scan Doc: sent <= 19")]).unwrap();
        let mismatch = plan_mismatch(&lines, &explain, Some(&whole)).unwrap();
        assert!(
            mismatch.contains("sent 20 rows, expected at most 19"),
            "{mismatch}"
        );
        assert!(
            plan_mismatch(&lines, &explain, None)
                .unwrap()
                .contains("needs the execution report")
        );
        let floor = report(json!([{"rung": 0, "ran": true, "actual_rows": 5, "drained": false}]));
        let mismatch = plan_mismatch(&lines, &explain, Some(&floor)).unwrap();
        assert!(mismatch.contains("not drained"), "{mismatch}");
        let unmarked = report(json!([{"rung": 0, "ran": true, "actual_rows": 5}]));
        let mismatch = plan_mismatch(&lines, &explain, Some(&unmarked)).unwrap();
        assert!(
            mismatch.contains("did not record whether the scan"),
            "{mismatch}"
        );
        let skipped = report(json!([
            {"rung": 0, "ran": true, "actual_rows": 19, "drained": true},
            {"rung": 1, "ran": false, "actual_rows": 0}
        ]));
        assert_eq!(plan_mismatch(&lines, &explain, Some(&skipped)), None);
        let uncounted = report(json!([{"rung": 0, "ran": true}]));
        let mismatch = plan_mismatch(&lines, &explain, Some(&uncounted)).unwrap();
        assert!(mismatch.contains("no row count"), "{mismatch}");
        for claim in [
            "scan Doc: sent <=",
            "scan Doc: sent <= -1",
            "scan Doc: sent 20",
            "scan Doc: sent >= 20",
            "scan Doc: sent <=20",
            "scan Doc: rows at most 20",
        ] {
            assert!(
                parse_plan_body(&[(0, claim)]).is_err(),
                "{claim} should be refused"
            );
        }
    }

    /// A `ran` claim reads the last attempt of the node's row, joined by the
    /// explain row's `id`.
    #[test]
    fn ran_claims_read_the_report_by_node_id() {
        let explain = json!({
            "physical_plan": {"node": "Projection", "id": 4, "inputs": [
                {"node": "HashJoin", "id": 3, "binding": "d", "fallback": "id_lookup", "inputs": [
                    {"node": "Expand", "id": 1, "src": "s", "edges": {"kind":"named", "members":[{"edge_type": "Links", "direction": "out"}]}, "dst": "d", "mode": "indexed_scan",
                     "inputs": [{"node": "Scan", "id": 0, "table": "node:Source", "binding": "s"}]},
                    {"node": "Scan", "id": 2, "table": "node:Doc", "binding": "d"}
                ]}
            ]},
        });
        let report: Report = serde_json::from_value(json!({"rows": [
            {"id": 3, "operator": "HashJoinExec", "status": "executed",
             "attempts": [{"rung": 0, "ran": "hash_join", "actual_rows": 3}, {"rung": 1, "ran": "id_lookup", "actual_rows": 3}]},
            {"id": 2, "operator": "ScanExec", "status": "executed",
             "attempts": [{"rung": 0, "ran": true, "actual_rows": 2}]},
            {"id": 1, "operator": "ExpandExec", "status": "executed",
             "attempts": [{"rung": 0, "ran": "csr", "actual_rows": 3}]},
            {"id": 0, "operator": "ScanExec", "status": "executed",
             "attempts": [{"rung": 0, "ran": true, "actual_rows": 1}]}
        ]}))
        .unwrap();
        let lines = parse_plan_body(&[
            (0, "hash join $d ran id_lookup"),
            (1, "expand $s Links $d: mode indexed_scan ran csr"),
        ])
        .unwrap();
        assert_eq!(
            lines[0],
            PlanLine::HashJoin {
                binding: "d".to_string(),
                ran: Some("id_lookup".to_string()),
                refused: None,
            }
        );
        assert_eq!(plan_mismatch(&lines, &explain, Some(&report)), None);
        for (claim, message) in [
            (
                "hash join $d ran hash_join",
                "ran `id_lookup`, expected `ran hash_join`",
            ),
            (
                "expand $s Links $d: mode indexed_scan ran indexed_scan",
                "ran `csr`, expected `ran indexed_scan`",
            ),
        ] {
            let lines = parse_plan_body(&[(0, claim)]).unwrap();
            let mismatch = plan_mismatch(&lines, &explain, Some(&report)).unwrap();
            assert!(mismatch.contains(message), "{claim}: {mismatch}");
        }
        let lines = parse_plan_body(&[(0, "hash join $d ran hash_join")]).unwrap();
        assert!(
            plan_mismatch(&lines, &explain, None)
                .unwrap()
                .contains("needs the execution report")
        );
        let mut no_switch = report;
        no_switch.rows.retain(|row| row.id != 3);
        assert!(
            plan_mismatch(&lines, &explain, Some(&no_switch))
                .unwrap()
                .contains("recorded no side of a declared switch")
        );
    }

    /// A `score` line claims a physical exact `Score`'s kind and declared
    /// fallback, and with `ran` the side of the `bm25` switch the run took.
    #[test]
    fn score_claims_read_the_kind_fallback_and_side() {
        let explain = json!({
            "physical_plan": {"node": "Projection", "id": 3, "inputs": [
                {"node": "Score", "id": 2, "binding": "d", "kind": "bm25", "fallback": "two_pass", "inputs": [
                    {"node": "Scan", "id": 1, "table": "node:Doc", "binding": "d"}
                ]},
                {"node": "Score", "id": 5, "binding": "v", "kind": "distance", "fallback": null, "inputs": [
                    {"node": "Scan", "id": 4, "table": "node:Doc", "binding": "v"}
                ]}
            ]},
        });
        let report: Report = serde_json::from_value(json!({"rows": [
            {"id": 2, "operator": "ScoreExec", "status": "executed",
             "attempts": [{"rung": 0, "ran": "two_pass", "actual_rows": 3}]},
            {"id": 5, "operator": "ScoreExec", "status": "executed",
             "attempts": [{"rung": 0, "ran": true, "actual_rows": 2}]}
        ]}))
        .unwrap();
        let lines = parse_plan_body(&[
            (0, "score $d: bm25 fallback two_pass ran two_pass"),
            (1, "score $v: distance fallback none"),
            (2, "score $d: bm25"),
        ])
        .unwrap();
        assert_eq!(
            lines[0],
            PlanLine::Score {
                binding: "d".to_string(),
                score: "bm25".to_string(),
                fallback: Some(Some("two_pass".to_string())),
                ran: Some("two_pass".to_string()),
            }
        );
        assert_eq!(plan_mismatch(&lines, &explain, Some(&report)), None);
        for (claim, message) in [
            (
                "score $d: bm25 ran one_pass",
                "ran `two_pass`, expected `ran one_pass`",
            ),
            ("score $d: distance", "is not a distance score"),
            (
                "score $d: bm25 fallback none",
                "declares fallback two_pass, expected none",
            ),
            ("score $x: bm25", "no exact score of `$x`"),
            (
                "score $v: distance ran one_pass",
                "recorded no side of a declared switch",
            ),
        ] {
            let lines = parse_plan_body(&[(0, claim)]).unwrap();
            let mismatch = plan_mismatch(&lines, &explain, Some(&report)).unwrap();
            assert!(mismatch.contains(message), "{claim}: {mismatch}");
        }
        for refused in [
            "score $d bm25",
            "score d: bm25",
            "score $d: rank",
            "score $d: bm25 ran",
            "score $d: bm25 ran csr",
            "score $d: bm25 fallback one_pass",
            "score $d: bm25 ran two_pass fallback two_pass",
        ] {
            assert!(parse_plan_body(&[(0, refused)]).is_err(), "{refused}");
        }
    }

    /// A node with no estimate that nothing explains is a step's failure too.
    #[test]
    fn estimates_are_left_out_only_where_no_rule_gives_one() {
        let record = json!({"rows": 2, "kind": "estimate", "rule": "fanout", "inputs": {}});
        let node = |kind: &str, id: u64, estimate: Value, inputs: Vec<Value>| {
            json!({"node": kind, "id": id, "inputs": inputs,
                "properties": {"rows": {"known": 2}, "estimate": estimate}})
        };
        let scan = |id: u64| node("Scan", id, record.clone(), vec![]);
        let bare = |kind: &str, id: u64, inputs: Vec<Value>| node(kind, id, Value::Null, inputs);
        let mut selection = bare("Expand", 1, vec![scan(0)]);
        selection["edges"] = json!({"kind": "alternation"});
        let mut uncounted = bare("Scan", 0, vec![]);
        uncounted["properties"]["rows"] = json!("unknown");
        let mut hop = bare("Expand", 1, vec![scan(0)]);
        hop["edges"] = json!({"kind": "named"});
        hop["versions"] = json!({"Cites": 7});
        let mut absent = hop.clone();
        absent["versions"] = json!({"Cites": null});
        let above = bare("Projection", 2, vec![selection.clone()]);
        let block = bare(
            "AntiJoin",
            4,
            vec![above, bare("OuterReference", 3, vec![])],
        );
        let arms = vec![scan(0), bare("Scan", 1, vec![])];
        let fused = node("Fuse", 2, record.clone(), arms.clone());
        let inline = bare("Correlate", 1, vec![scan(0)]);
        for left_out in [selection, uncounted, absent, block, inline] {
            let explain = json!({"physical_plan": left_out});
            assert_eq!(validate_estimates(&explain), Ok(()), "{explain}");
        }
        let build = node("HashJoin", 2, record.clone(), arms);
        let hydration = bare("HydrateColumns", 1, vec![scan(0)]);
        let leaf = bare("OuterReference", 1, vec![]);
        let inner = |kind| node(kind, 2, record.clone(), vec![scan(0), leaf.clone()]);
        for (unexplained, named) in [
            (build, "`Scan` (node 1)"),
            (fused, "`Scan` (node 1)"),
            (hop, "`Expand` (node 1)"),
            (hydration, "`HydrateColumns` (node 1)"),
            (inner("AntiJoin"), "`OuterReference` (node 1)"),
            (inner("OptionalJoin"), "`OuterReference` (node 1)"),
            (inner("Correlate"), "`OuterReference` (node 1)"),
        ] {
            let refusal = validate_estimates(&json!({"physical_plan": unexplained}))
                .expect_err("a node no place explains");
            assert!(refusal.contains(named), "{refusal}");
        }
    }

    /// A broken record is a step's failure, which no `expect` form pins.
    #[test]
    fn decisions_are_checked_against_the_physical_plan() {
        let plan = json!({"node": "HydrateColumns", "id": 6, "bindings": [{"binding": "d"}], "inputs": [
            {"node": "HashJoin", "id": 4, "binding": "d", "inputs": [
                {"node": "Expand", "id": 1, "src": "s", "dst": "d", "mode": "csr",
                 "alternatives": ["indexed_scan"], "frontier_estimate": 3,
                 "inputs": [{"node": "Scan", "id": 0, "binding": "s"}]},
                {"node": "Scan", "id": 2, "binding": "d"}
            ]}
        ]});
        let decisions = json!([
            {"pass": "expand_mode", "rows_of": 0, "src": "s", "dst": "d", "chosen": "csr", "frontier_rows": 3},
            {"pass": "access_path", "rows_of": 1, "binding": "d", "chosen": "hash_join"},
            {"pass": "late_materialization", "rows_of": 2, "binding": "d", "chosen": "late"},
        ]);
        let explain = |decisions: &Value| json!({"physical_plan": plan, "decisions": decisions});
        let rows: Vec<Value> = [0, 1, 2, 4, 6]
            .iter()
            .map(|id| json!({"id": id, "attempts": []}))
            .collect();
        let report: Report = serde_json::from_value(json!({"rows": rows})).unwrap();
        let unpinned = BTreeMap::new();
        assert_eq!(
            validate_decisions(&explain(&decisions), &report, &unpinned),
            Ok(())
        );
        for (record, key, value, message) in [
            (0, "chosen", json!("indexed_scan"), "1 plan node(s) show"),
            (0, "frontier_rows", json!(4), "1 plan node(s) show"),
            (1, "rows_of", json!(0), "no plan node shows"),
            (1, "chosen", json!("id_lookup"), "1 plan node(s) show"),
            (2, "chosen", json!("early"), "1 plan node(s) show"),
            (2, "rows_of", json!(0), "is no scan of its binding"),
        ] {
            let mut broken = decisions.clone();
            broken[record][key] = value;
            let mismatch = validate_decisions(&explain(&broken), &report, &unpinned).unwrap_err();
            assert!(mismatch.contains(message), "{key}: {mismatch}");
        }
        let mut missing = decisions.clone();
        missing.as_array_mut().unwrap().remove(1);
        assert!(
            validate_decisions(&explain(&missing), &report, &unpinned)
                .unwrap_err()
                .contains("0 record(s) hold it")
        );
        let pinned = BTreeMap::from([("pin.access_path.d".to_string(), "hash_join".to_string())]);
        assert_eq!(
            validate_decisions(&explain(&missing), &report, &pinned),
            Ok(())
        );
        assert!(
            validate_decisions(&explain(&decisions), &report, &pinned)
                .unwrap_err()
                .contains("settings pin")
        );
        let other = BTreeMap::from([("pin.access_path.d".to_string(), "id_lookup".to_string())]);
        assert!(
            validate_decisions(&explain(&missing), &report, &other)
                .unwrap_err()
                .contains("0 record(s) hold it")
        );
        let mut early = decisions.clone();
        early.as_array_mut().unwrap().push(json!(
            {"pass": "late_materialization", "rows_of": 0, "binding": "s", "chosen": "early"}
        ));
        assert_eq!(
            validate_decisions(&explain(&early), &report, &unpinned),
            Ok(())
        );
        let scan = BTreeMap::from([(
            "pin.late_materialization.s".to_string(),
            "early".to_string(),
        )]);
        assert!(
            validate_decisions(&explain(&early), &report, &scan)
                .unwrap_err()
                .contains("settings pin")
        );
        let mut stray = decisions.clone();
        stray.as_array_mut().unwrap().push(json!(
            {"pass": "anti_join_strategy", "outer_var": "s", "chosen": "key_set"}
        ));
        assert!(
            validate_decisions(&explain(&stray), &report, &unpinned)
                .unwrap_err()
                .contains("no plan node shows")
        );
        let unread: Report = serde_json::from_value(json!({"rows": rows[2..]})).unwrap();
        assert!(
            validate_decisions(&explain(&decisions), &unread, &unpinned)
                .unwrap_err()
                .contains("has no row in the execution report")
        );
        let undecided = json!({"physical_plan": {"node": "Scan", "id": 1, "binding": "d",
            "id_restriction": "input", "inputs": [{"node": "Scan", "id": 0, "binding": "s"}]}});
        assert_eq!(validate_decisions(&undecided, &report, &unpinned), Ok(()));
        let arm = |probe: u64| {
            json!({"node": "HashJoin", "id": probe + 2, "binding": "d", "inputs": [
                {"node": "Scan", "id": probe, "binding": "s"},
                {"node": "Scan", "id": probe + 1, "binding": "d"}
            ]})
        };
        let fused = |rows_of: &[u64]| {
            let decisions: Vec<Value> = rows_of
                .iter()
                .map(|node| json!({"pass": "access_path", "rows_of": node, "binding": "d", "chosen": "hash_join"}))
                .collect();
            json!({"physical_plan": {"node": "Fuse", "id": 8, "inputs": [arm(1), arm(5)]},
                "decisions": decisions})
        };
        assert_eq!(validate_decisions(&fused(&[1]), &report, &unpinned), Ok(()));
        let broken: [(&[u64], &str); 3] = [
            (&[9], "no plan node shows"),
            (&[1, 1, 1], "2 plan node(s) show"),
            (&[], "0 record(s) hold it"),
        ];
        for (rows_of, message) in broken {
            let mismatch = validate_decisions(&fused(rows_of), &report, &unpinned).unwrap_err();
            assert!(mismatch.contains(message), "{rows_of:?}: {mismatch}");
        }
    }

    /// An untaken pin is named with the decisions the plan records; a pin the
    /// plan's settings list is taken.
    #[test]
    fn an_untaken_pin_is_named_beside_the_decisions_the_plan_records() {
        let pins = parse_pin_body(
            &[
                (0, "access_path $d: hash_join"),
                (1, "expand_mode $s $d: csr"),
            ],
            None,
        )
        .unwrap();
        let explain = json!({"decisions": [
            {"pass": "access_path", "rows_of": 1, "binding": "e", "chosen": "id_lookup"}
        ]});
        let expand = ("pin.expand_mode.s.d".to_string(), "csr".to_string());
        let access = ("pin.access_path.d".to_string(), "hash_join".to_string());
        let untaken = untaken_pins(&pins, &BTreeMap::from([expand.clone()]), &explain).unwrap();
        assert_eq!(
            untaken,
            "pinned `access_path $d: hash_join`, but the plan did not take it; a pin names a decision site of this plan, and the plan records `access_path $e: id_lookup`"
        );
        let other = ("pin.access_path.d".to_string(), "id_lookup".to_string());
        assert!(untaken_pins(&pins, &BTreeMap::from([expand.clone(), other]), &explain).is_some());
        assert_eq!(
            untaken_pins(&pins, &BTreeMap::from([expand, access]), &explain),
            None
        );
        let looped = parse_pin_body(&[(0, "access_path $d: ${path}")], Some("path")).unwrap();
        let resolved = resolved_pins(&looped, |choice| choice.replace("${path}", "id_lookup"));
        assert_eq!(resolved.unwrap()[0].choice, "id_lookup");
        assert!(resolved_pins(&looped, str::to_string).is_err());
    }

    /// A `decision` line's failing directions are a step's failure, which no
    /// `expect` form pins.
    #[test]
    fn decision_claims_read_the_documents_records() {
        let explain = json!({"decisions": [
            {"pass": "access_path", "rows_of": 1, "binding": "d", "table": "node:Doc",
             "chosen": "hash_join", "input_rows": 4, "table_rows": 40},
            {"pass": "expand_mode", "rows_of": 0, "src": "s", "dst": "d", "chosen": "indexed_scan"},
        ]});
        let lines = parse_plan_body(&[
            (0, "decision access_path $d: hash_join"),
            (1, "decision expand_mode $s $d: indexed_scan"),
        ])
        .unwrap();
        assert_eq!(
            lines[0],
            PlanLine::Decision {
                pass: "access_path".to_string(),
                keyed: vec![("binding".to_string(), "d".to_string())],
                chosen: "hash_join".to_string(),
                again: None,
            }
        );
        assert_eq!(check(&lines, &explain), None);
        for (claim, message) in [
            (
                "decision access_path $d: id_lookup",
                "chose \"hash_join\", expected `id_lookup`",
            ),
            (
                "decision access_path $e: hash_join",
                "records no `access_path` decision for `$e`",
            ),
            (
                "decision expand_mode $d $s: indexed_scan",
                "records no `expand_mode` decision for `$d $s`",
            ),
            (
                "decision late_materialization $d: late",
                "records no `late_materialization` decision for `$d`",
            ),
        ] {
            let lines = parse_plan_body(&[(0, claim)]).unwrap();
            let mismatch = check(&lines, &explain).unwrap();
            assert!(mismatch.contains(message), "{claim}: {mismatch}");
        }
        for refused in [
            "decision access_path $d",
            "decision hash_join $d: hash_join",
            "decision access_path d: hash_join",
            "decision access_path $s $d: hash_join",
            "decision expand_mode $s: csr",
            "decision access_path $d: csr",
            "decision access_path $d: hash_join csr",
            "decision access_path $d: hash_join, from one rows id_lookup",
            "decision access_path $d: hash_join, from 1 id_lookup",
            "decision access_path $d: hash_join, from 1 rows csr",
        ] {
            assert!(parse_plan_body(&[(0, refused)]).is_err(), "{refused}");
        }
    }

    /// A `from` clause's failing directions are a step's failure, which no
    /// `expect` form pins.
    #[test]
    fn decision_from_clauses_read_the_profile_rows() {
        let record = json!({"pass": "access_path", "rows_of": 1, "binding": "d",
            "table": "node:Doc", "chosen": "hash_join", "input_rows": 4, "table_rows": 40});
        let explain = json!({"decisions": [
            record.clone(),
            {"pass": "expand_mode", "rows_of": 0, "src": "s", "dst": "d", "chosen": "indexed_scan"},
        ]});
        let mut made_again = record;
        made_again["actual_rows"] = json!(1);
        made_again["drained"] = json!(true);
        made_again["chosen_from_actual_rows"] = json!("id_lookup");
        let mut report = Report::default();
        report.decisions = vec![made_again.clone()];
        let claim = "decision access_path $d: hash_join, from 1 rows id_lookup";
        let lines = parse_plan_body(&[(0, claim)]).unwrap();
        assert_eq!(
            lines[0],
            PlanLine::Decision {
                pass: "access_path".to_string(),
                keyed: vec![("binding".to_string(), "d".to_string())],
                chosen: "hash_join".to_string(),
                again: Some(FromActualRows {
                    rows: 1,
                    chosen: "id_lookup".to_string(),
                }),
            }
        );
        assert_eq!(
            parse_plan_body(&[(
                0,
                "decision access_path $d: hash_join,  from  1  rows  id_lookup"
            )])
            .unwrap(),
            lines,
            "the words of the clause are separated by any whitespace"
        );
        assert_eq!(plan_mismatch(&lines, &explain, Some(&report)), None);
        assert!(
            check(&lines, &explain)
                .unwrap()
                .contains("needs the profile of the run")
        );
        for (claim, message) in [
            (
                "decision access_path $d: hash_join, from 2 rows id_lookup",
                "from 1 rows the `access_path` decision for `$d` is \"id_lookup\"",
            ),
            (
                "decision access_path $d: hash_join, from 1 rows hash_join",
                "expected `from 1 rows hash_join`",
            ),
            (
                "decision expand_mode $s $d: indexed_scan, from 4 rows csr",
                "profile holds no `expand_mode` decision for `$s $d`",
            ),
        ] {
            let lines = parse_plan_body(&[(0, claim)]).unwrap();
            let mismatch = plan_mismatch(&lines, &explain, Some(&report)).unwrap();
            assert!(mismatch.contains(message), "{claim}: {mismatch}");
        }
        made_again["drained"] = json!(false);
        report.decisions = vec![made_again];
        assert!(
            plan_mismatch(&lines, &explain, Some(&report))
                .unwrap()
                .contains("its 1 rows are a lower bound")
        );
    }

    #[test]
    fn access_and_hash_join_claims_read_the_physical_plan() {
        let explain = json!({
            "logical_plan": {"node": "TableScan", "table": "node:Doc", "binding": "d"},
            "physical_plan": {"node": "Projection", "inputs": [
                {"node": "HashJoin", "binding": "d", "fallback": "id_lookup", "inputs": [
                    {"node": "Expand", "src": "s", "edges": {"kind":"named", "members":[{"edge_type": "Links", "direction": "out"}]}, "dst": "d", "mode": "csr",
                     "inputs": [{"node": "Scan", "table": "node:Source", "binding": "s"}]},
                    {"node": "Scan", "table": "node:Doc", "binding": "d"}
                ]}
            ]},
            "passes": ["resolve", "access_path"],
        });
        let lines = parse_plan_body(&[(0, "hash join $d"), (1, "pass access_path")]).unwrap();
        assert_eq!(
            lines[0],
            PlanLine::HashJoin {
                binding: "d".to_string(),
                ran: None,
                refused: None,
            }
        );
        assert_eq!(check(&lines, &explain), None);
        for (claim, message) in [
            (
                "scan Doc as $d: access id_lookup",
                "is the build side of a hash join",
            ),
            (
                "scan Source as $s: access id_lookup",
                "table scan with no access path",
            ),
            ("hash join $e", "no hash join over `$e`"),
            ("scan Other: access id_lookup", "no scan of `Other`"),
            (
                "no scan Doc as $d",
                "no scan of `Doc` binds `$d`, but the plan scans it",
            ),
        ] {
            let lines = parse_plan_body(&[(0, claim)]).unwrap();
            let mismatch = check(&lines, &explain).unwrap();
            assert!(mismatch.contains(message), "{mismatch}");
        }
        // A traversal's end that nothing reads more of than its identity has
        // no scan of its own.
        let ended =
            parse_plan_body(&[(0, "no scan Source as $d"), (1, "no scan Doc as $e")]).unwrap();
        assert_eq!(check(&ended, &explain), None);
        for refused in ["no scan Doc", "no scan as $d", "no scan Doc as d"] {
            assert!(parse_plan_body(&[(0, refused)]).is_err(), "{refused}");
        }
        let looked_up = json!({
            "physical_plan": {"node": "Projection", "inputs": [
                {"node": "Scan", "table": "node:Doc", "binding": "d", "id_restriction": "input",
                 "access": "id_lookup", "inputs": [
                    {"node": "Expand", "src": "s", "edges": {"kind":"named", "members":[{"edge_type": "Links", "direction": "out"}]}, "dst": "d", "mode": "csr",
                     "inputs": [{"node": "Scan", "table": "node:Source", "binding": "s"}]}
                ]}
            ]},
        });
        let lines = parse_plan_body(&[(0, "scan Doc as $d: access id_lookup")]).unwrap();
        assert_eq!(
            lines[0],
            PlanLine::ScanAccess {
                type_name: "Doc".to_string(),
                binding: Some("d".to_string()),
            }
        );
        assert_eq!(check(&lines, &looked_up), None);
        let lines = parse_plan_body(&[(0, "hash join $d")]).unwrap();
        assert!(
            check(&lines, &looked_up)
                .unwrap()
                .contains("no hash join over `$d`")
        );
        for refused in [
            "scan Doc as $d: access fast",
            "scan Doc as $d: access",
            "scan Doc as $d: access hash_join",
            "scan Doc as $d: access id_lookup ran id_lookup",
            "hash join d",
            "hash join $d ran",
            "hash join $d ran csr",
            "hash join $d took hash_join",
            "hash join $d, refused under 9 bytes",
            "hash join $d ran hash_join, refused under 9 bytes",
            "hash join $d ran id_lookup,",
            "hash join $d ran id_lookup, refused under bytes",
            "hash join $d ran id_lookup, refused under -9 bytes",
            "hash join $d ran id_lookup, refused under 9 rows",
            "hash join $d ran id_lookup, refused at 9 bytes",
            "hash join $d ran id_lookup, refused under 9 bytes, refused under 9 bytes",
        ] {
            assert!(parse_plan_body(&[(0, refused)]).is_err(), "{refused}");
        }
    }

    #[test]
    fn anti_join_claims_read_each_blocks_strategy() {
        let explain = json!({
            "physical_plan": {"node": "Projection", "inputs": [
                {"node": "AntiJoin", "outer_var": "x", "strategy": "key_set", "aggregate": null, "inputs": [
                    {"node": "AntiJoin", "outer_var": "p", "strategy": "correlated", "aggregate": null, "inputs": [
                        {"node": "Scan", "table": "node:Person", "binding": "p"},
                        {"node": "OuterReference", "outer_var": "p"}
                    ]},
                    {"node": "Scan", "table": "node:Source", "binding": "s0"}
                ]}
            ]},
            "passes": ["resolve", "anti_join_strategy"],
        });
        let lines = parse_plan_body(&[
            (0, "anti join $x: key_set"),
            (1, "anti join $p: correlated"),
            (2, "pass anti_join_strategy"),
        ])
        .unwrap();
        assert_eq!(
            lines[0],
            PlanLine::AntiJoin {
                outer_var: "x".to_string(),
                strategy: "key_set".to_string(),
                ran: None,
                keys: None,
            }
        );
        assert_eq!(check(&lines, &explain), None);
        for (claim, message) in [
            (
                "anti join $x: correlated",
                "the anti join on `$x` is `key_set`, expected `correlated`",
            ),
            ("anti join $q: key_set", "no anti join correlated on `$q`"),
        ] {
            let lines = parse_plan_body(&[(0, claim)]).unwrap();
            let mismatch = check(&lines, &explain).unwrap();
            assert!(mismatch.contains(message), "{mismatch}");
        }
        for refused in [
            "anti join x: key_set",
            "anti join $x key_set",
            "anti join $x: hash_join",
            "anti join $x:",
            "anti join $x: key_set ran",
            "anti join $x: key_set ran csr",
            "anti join $x: key_set took id_lookup",
            "anti join $x: key_set, from 2 keys",
            "anti join $x: key_set ran id_lookup,",
            "anti join $x: key_set ran id_lookup, from keys",
            "anti join $x: key_set ran id_lookup, from two keys",
            "anti join $x: key_set ran id_lookup, from 2 rows",
            "anti join $x: key_set ran id_lookup, at 2 keys",
            "anti join $x: key_set ran id_lookup, from 2 keys, from 2 keys",
        ] {
            assert!(parse_plan_body(&[(0, refused)]).is_err(), "{refused}");
        }
    }

    /// A block's `ran` claim reads the side of its declared switch from the
    /// report row of the same node, as the hash join's does.
    #[test]
    fn anti_join_ran_claims_read_the_report_by_node_id() {
        let explain = json!({
            "physical_plan": {"node": "Projection", "id": 3, "inputs": [
                {"node": "AntiJoin", "id": 2, "outer_var": "p", "strategy": "key_set", "fallback": "id_lookup", "aggregate": null, "inputs": [
                    {"node": "Scan", "id": 0, "table": "node:Person", "binding": "p"},
                    {"node": "Scan", "id": 1, "table": "node:Tag", "binding": "t"}
                ]}
            ]},
        });
        let report: Report = serde_json::from_value(json!({"rows": [
            {"id": 2, "operator": "AntiJoinMaskExec", "status": "executed",
             "attempts": [{"rung": 0, "ran": "id_lookup", "actual_rows": 2}]},
            {"id": 0, "operator": "ScanExec", "status": "skipped",
             "attempts": [{"rung": 0, "ran": false, "actual_rows": 0}]},
            {"id": 1, "operator": "ScanExec", "status": "executed",
             "attempts": [{"rung": 0, "ran": true, "actual_rows": 1}]}
        ]}))
        .unwrap();
        let lines = parse_plan_body(&[(0, "anti join $p: key_set ran id_lookup")]).unwrap();
        assert_eq!(
            lines[0],
            PlanLine::AntiJoin {
                outer_var: "p".to_string(),
                strategy: "key_set".to_string(),
                ran: Some("id_lookup".to_string()),
                keys: None,
            }
        );
        assert_eq!(plan_mismatch(&lines, &explain, Some(&report)), None);
        let lines = parse_plan_body(&[(0, "anti join $p: key_set ran sequential")]).unwrap();
        let mismatch = plan_mismatch(&lines, &explain, Some(&report)).unwrap();
        assert!(
            mismatch.contains("ran `id_lookup`, expected `ran sequential`"),
            "{mismatch}"
        );
        assert!(
            plan_mismatch(&lines, &explain, None)
                .unwrap()
                .contains("needs the execution report")
        );
    }

    /// The tail of a `ran` clause reads the run-time choices the report
    /// lists for the node in the pass of its last attempt: the site, the
    /// number counted there, and that the choice took the side claimed.
    #[test]
    fn ran_tails_read_the_run_time_choices_of_the_nodes_last_pass() {
        let explain = json!({
            "physical_plan": {"node": "Projection", "id": 9, "inputs": [
                {"node": "AntiJoin", "id": 8, "outer_var": "p", "strategy": "key_set", "fallback": "id_lookup", "aggregate": null, "inputs": [
                    {"node": "HashJoin", "id": 6, "binding": "d", "fallback": "id_lookup", "inputs": [
                        {"node": "Expand", "id": 4, "src": "b", "edges": {"kind":"named", "members":[{"edge_type": "Refs", "direction": "out"}]}, "dst": "d", "mode": "indexed_scan", "inputs": [
                            {"node": "Expand", "id": 2, "src": "a", "edges": {"kind":"named", "members":[{"edge_type": "Links", "direction": "out"}]}, "dst": "b", "mode": "indexed_scan", "inputs": [
                                {"node": "Expand", "id": 1, "src": "s", "edges": {"kind":"named", "members":[{"edge_type": "Cites", "direction": "out"}]}, "dst": "a", "mode": "csr",
                                 "inputs": [{"node": "Scan", "id": 0, "table": "node:Doc", "binding": "s"}]}
                            ]}
                        ]},
                        {"node": "Scan", "id": 5, "table": "node:Doc", "binding": "d"}
                    ]},
                    {"node": "Scan", "id": 7, "table": "node:Tag", "binding": "t"}
                ]}
            ]},
        });
        let attempts = |ran: &str| json!([{"rung": 0, "ran": "csr"}, {"rung": 2, "ran": ran}]);
        let report: Report = serde_json::from_value(json!({
            "rows": [
                {"id": 1, "attempts": attempts("indexed_scan")},
                {"id": 2, "attempts": attempts("csr")},
                {"id": 4, "attempts": attempts("csr")},
                {"id": 6, "attempts": attempts("id_lookup")},
                {"id": 8, "attempts": attempts("id_lookup")},
            ],
            "switches": [
                {"id": 1, "rung": 0, "switch": "expand_start", "planned": "csr", "started": "csr", "observed_frontier": 7, "csr_ready": false},
                {"id": 1, "rung": 2, "switch": "expand_start", "planned": "csr", "started": "indexed_scan", "observed_frontier": 1, "csr_ready": false},
                {"id": 2, "rung": 2, "switch": "expand_start", "planned": "indexed_scan", "started": "indexed_scan", "observed_frontier": 1, "csr_ready": false},
                {"id": 2, "rung": 2, "switch": "expand_hop", "hop": 2, "observed_frontier": 3, "prev_frontier": 1, "remaining_hops": 3, "csr_ready": false, "switched": false},
                {"id": 2, "rung": 2, "switch": "expand_hop", "hop": 3, "observed_frontier": 12, "prev_frontier": 3, "remaining_hops": 2, "csr_ready": false, "switched": true},
                {"id": 4, "rung": 2, "switch": "expand_start", "planned": "indexed_scan", "started": "indexed_scan", "observed_frontier": 40, "csr_ready": false},
                {"id": 4, "rung": 2, "switch": "expand_batch", "observed_rows": 40, "csr_ready": false},
                {"id": 6, "rung": 2, "switch": "build_refused", "refused_bytes": 180224, "limit_bytes": 131072},
                {"id": 8, "rung": 2, "switch": "outer_read", "keys": 1, "table_rows": 20, "hash_join_ratio": 16, "chosen": "id_lookup"},
            ],
        }))
        .unwrap();
        let held = [
            "expand $s Cites $a: mode csr ran indexed_scan, at start from 1 rows",
            "expand $a Links $b: mode indexed_scan ran csr, at hop 3 from 12 rows",
            "expand $b Refs $d: mode indexed_scan ran csr,  at  batch  from  40  rows",
            "hash join $d ran id_lookup, refused under 131072 bytes",
            "anti join $p: key_set ran id_lookup, from 1 keys",
        ];
        let lines = parse_plan_body(&held.map(|line| (0, line))).unwrap();
        assert_eq!(
            lines[1],
            PlanLine::ExpandMode {
                src: "a".to_string(),
                edge_type: Some("Links".to_string()),
                dst: "b".to_string(),
                mode: "indexed_scan".to_string(),
                ran: Some("csr".to_string()),
                at: Some(TakenAt {
                    site: ExpandSite::Hop(3),
                    rows: 12,
                }),
            }
        );
        assert_eq!(
            lines[3],
            PlanLine::HashJoin {
                binding: "d".to_string(),
                ran: Some("id_lookup".to_string()),
                refused: Some(131_072),
            }
        );
        assert_eq!(
            lines[4],
            PlanLine::AntiJoin {
                outer_var: "p".to_string(),
                strategy: "key_set".to_string(),
                ran: Some("id_lookup".to_string()),
                keys: Some(1),
            }
        );
        assert_eq!(plan_mismatch(&lines, &explain, Some(&report)), None);
        for (claim, message) in [
            (
                "expand $s Cites $a: mode csr ran indexed_scan, at start from 7 rows",
                "did not take `indexed_scan` at start from 7 rows: the run recorded {",
            ),
            (
                "expand $s Cites $a: mode csr ran indexed_scan, at hop 2 from 1 rows",
                "at hop 2 from 1 rows: the run recorded no `expand_hop` choice on node 1",
            ),
            (
                "expand $a Links $b: mode indexed_scan ran csr, at start from 1 rows",
                "did not take `csr` at start from 1 rows",
            ),
            (
                "expand $a Links $b: mode indexed_scan ran csr, at hop 2 from 3 rows",
                "did not take `csr` at hop 2 from 3 rows",
            ),
            (
                "expand $a Links $b: mode indexed_scan ran csr, at hop 3 from 3 rows",
                "did not take `csr` at hop 3 from 3 rows",
            ),
            (
                "expand $a Links $b: mode indexed_scan ran csr, at batch from 12 rows",
                "recorded no `expand_batch` choice on node 2",
            ),
            (
                "expand $b Refs $d: mode indexed_scan ran csr, at batch from 41 rows",
                "did not take `csr` at batch from 41 rows",
            ),
            (
                "hash join $d ran id_lookup, refused under 180224 bytes",
                "was not refused under a pool of 180224 bytes: the run recorded {",
            ),
            (
                "anti join $p: key_set ran id_lookup, from 2 keys",
                "did not take `id_lookup` from 2 keys: the run recorded {",
            ),
        ] {
            let lines = parse_plan_body(&[(0, claim)]).unwrap();
            let mismatch = plan_mismatch(&lines, &explain, Some(&report)).unwrap();
            assert!(mismatch.contains(message), "{claim}: {mismatch}");
        }
        let mut unrecorded = report;
        unrecorded.switches.clear();
        for (line, message) in held.iter().zip([
            "recorded no `expand_start` choice on node 1",
            "recorded no `expand_hop` choice on node 2",
            "recorded no `expand_batch` choice on node 4",
            "recorded no `build_refused` choice on node 6",
            "recorded no `outer_read` choice on node 8",
        ]) {
            let lines = parse_plan_body(&[(0, line)]).unwrap();
            let mismatch = plan_mismatch(&lines, &explain, Some(&unrecorded)).unwrap();
            assert!(mismatch.contains(message), "{line}: {mismatch}");
        }
    }

    #[test]
    fn scalar_access_claims_require_matching_typed_leaves_on_every_scan() {
        let leaf = json!({"kind":"search","index":"by_age","family":"btree","column":"age","search":"age = 1"});
        let scan = json!({"node":"Scan","table":"node:Doc","binding":"d","access":"index_probe",
            "index_query":{"kind":"not","input":{"kind":"or","left":leaf.clone(),"right":leaf}},
            "residual":"(active = true)"});
        let claims = parse_plan_body(&[(0, "scan Doc as $d: access index_probe age")]).unwrap();
        let explain = json!({"physical_plan":scan});
        assert_eq!(check(&claims, &explain), None);
        for bad in [
            json!(null),
            json!({"kind":"unknown"}),
            json!({"kind":"search","index":"by_title","column":"title","search":"title = age"}),
        ] {
            let mut explain = explain.clone();
            explain["physical_plan"]["index_query"] = bad;
            assert!(check(&claims, &explain).is_some());
        }
        let mut sequential = explain["physical_plan"].clone();
        sequential["access"] = json!("sequential");
        sequential.as_object_mut().unwrap().remove("index_query");
        let both = json!({"physical_plan":{"node":"CrossJoin","inputs":[explain["physical_plan"],sequential.clone()]}});
        assert!(check(&claims, &both).is_some());
        let claims = parse_plan_body(&[(0, "scan Doc as $d: access sequential")]).unwrap();
        assert_eq!(check(&claims, &json!({"physical_plan":sequential})), None);
        let claims =
            parse_plan_body(&[(0, "scan Doc as $d: access index_probe age btree")]).unwrap();
        assert_eq!(check(&claims, &explain), None);
        let claims =
            parse_plan_body(&[(0, "scan Doc as $d: access index_probe age ngram")]).unwrap();
        let mismatch = check(&claims, &explain).unwrap();
        assert!(mismatch.contains("through a ngram index"), "{mismatch}");
        for refused in [
            "scan Doc: access index_probe",
            "scan Doc: access sequential age",
            "scan Doc: access index_probe age extra",
            "scan Doc: access index_probe age btree extra",
        ] {
            assert!(parse_plan_body(&[(0, refused)]).is_err());
        }
    }

    /// A `hydrate` line reads the physical `HydrateColumns`: the exact set
    /// of one binding's hydrated columns, in any order.
    #[test]
    fn hydrate_claims_read_the_physical_hydration() {
        let explain = json!({
            "physical_plan": {"node": "HydrateColumns", "id": 4, "bindings": [
                {"binding": "d", "table": "node:Doc", "columns": ["title", "body"]}
            ], "inputs": [{"node": "Page", "id": 3, "inputs": []}]},
            "passes": ["resolve", "late_materialization"],
        });
        let lines = parse_plan_body(&[(0, "hydrate $d: columns [body, title]")]).unwrap();
        assert_eq!(check(&lines, &explain), None);
        for (claim, want) in [
            ("hydrate $d: columns [body]", "no `HydrateColumns` fetches"),
            ("hydrate $e: columns [body, title]", "of `$e`"),
        ] {
            let lines = parse_plan_body(&[(0, claim)]).unwrap();
            let mismatch = check(&lines, &explain).unwrap();
            assert!(mismatch.contains(want), "{claim}: {mismatch}");
        }
        for refused in [
            "hydrate d: columns [body]",
            "hydrate $d columns [body]",
            "hydrate $d: [body]",
            "hydrate $d: columns []",
        ] {
            assert!(parse_plan_body(&[(0, refused)]).is_err(), "{refused}");
        }
    }

    /// A `contains join` line reads the physical `ContainsJoin`'s columns
    /// and a `runtime filter` claim the marked scan's column; the collected
    /// side is unmarked, and a `cross join` line the plain product's filters.
    #[test]
    fn contains_join_and_runtime_filter_claims_read_the_physical_plan() {
        let explain = json!({
            "physical_plan": {"node": "Projection", "inputs": [
                {"node": "ContainsJoin", "id": 3, "haystack": "$p.text", "needle": "$m.number",
                 "residual": [], "inputs": [
                    {"node": "Scan", "id": 1, "table": "node:Matter", "binding": "m"},
                    {"node": "Scan", "id": 2, "table": "node:Passage", "binding": "p",
                     "runtime_filter": {"column": "text", "needle": ["m", "number"],
                                        "kind": "text_contains_any"}}
                ]}
            ]},
            "passes": ["resolve", "join_algorithm"],
        });
        let lines = parse_plan_body(&[
            (0, "contains join $p.text contains $m.number"),
            (1, "scan Passage as $p: runtime filter text"),
            (2, "scan Matter as $m: no runtime filter"),
            (3, "pass join_algorithm"),
        ])
        .unwrap();
        assert_eq!(
            lines[0],
            PlanLine::ContainsJoin {
                haystack: "p.text".to_string(),
                needle: "m.number".to_string(),
            }
        );
        assert_eq!(
            lines[1],
            PlanLine::ScanRuntimeFilter {
                type_name: "Passage".to_string(),
                binding: Some("p".to_string()),
                column: Some("text".to_string()),
            }
        );
        assert_eq!(
            lines[2],
            PlanLine::ScanRuntimeFilter {
                type_name: "Matter".to_string(),
                binding: Some("m".to_string()),
                column: None,
            }
        );
        assert_eq!(check(&lines, &explain), None);
        for (claim, message) in [
            (
                "contains join $m.number contains $p.text",
                "no contains join `$m.number contains $p.text`",
            ),
            (
                "scan Matter as $m: runtime filter number",
                "carries no runtime filter, expected one on `number`",
            ),
            (
                "scan Passage as $p: no runtime filter",
                "carries a runtime filter on `text`, expected none",
            ),
            (
                "scan Passage as $p: runtime filter pid",
                "carries a runtime filter on `text`, expected `pid`",
            ),
            ("scan Other: runtime filter text", "no scan of `Other`"),
            (
                "cross join $p.text contains $m.number",
                "no cross join holding `$p.text contains $m.number` in the physical plan; its cross joins hold []",
            ),
        ] {
            let lines = parse_plan_body(&[(0, claim)]).unwrap();
            let mismatch = check(&lines, &explain).unwrap();
            assert!(mismatch.contains(message), "{claim}: {mismatch}");
        }
        let plain = json!({
            "physical_plan": {"node": "CrossJoin", "filters": ["$p.text contains $m.number"], "inputs": [
                {"node": "Scan", "table": "node:Matter", "binding": "m"},
                {"node": "Scan", "table": "node:Passage", "binding": "p"}
            ]},
        });
        let lines = parse_plan_body(&[(0, "contains join $p.text contains $m.number")]).unwrap();
        assert!(
            check(&lines, &plain)
                .unwrap()
                .contains("in the physical plan; it joins []")
        );
        let lines = parse_plan_body(&[
            (0, "cross join $p.text contains $m.number"),
            (1, "scan Passage as $p: no runtime filter"),
        ])
        .unwrap();
        assert_eq!(
            lines[0],
            PlanLine::CrossJoin {
                haystack: "p.text".to_string(),
                needle: "m.number".to_string(),
            }
        );
        assert_eq!(check(&lines, &plain), None);
        let lines = parse_plan_body(&[(0, "cross join $m.number contains $p.text")]).unwrap();
        assert!(
            check(&lines, &plain)
                .unwrap()
                .contains(r#"its cross joins hold [["$p.text contains $m.number"]]"#)
        );
        for refused in [
            "contains join p.text contains $m.number",
            "contains join $p.text $m.number",
            "contains join $p.text contains $m",
            "contains join $p.text contains $m.number extra",
            "cross join $p.text $m.number",
            "cross join p.text contains $m.number",
            "scan Passage as $p: runtime filter",
            "scan Passage as $p: runtime filter p.text",
            "scan Passage as $p: runtime filter text more",
        ] {
            assert!(parse_plan_body(&[(0, refused)]).is_err(), "{refused}");
        }
    }

    #[test]
    fn scan_ranked_claims_read_the_physical_plan() {
        let explain = json!({
            "physical_plan": {"node": "Page", "inputs": [{"node": "Sort", "inputs": [
                {"node": "Projection", "inputs": [
                    {"node": "Scan", "table": "node:Doc", "binding": "d",
                     "ranked": {"kind": "nearest", "property": "embedding", "query": "$q",
                                "fetch": 10, "nprobes": 20, "scope": "order"}}
                ]}
            ]}]},
        });
        let lines = parse_plan_body(&[
            (0, "scan Doc as $d: ranked nearest fetch 10"),
            (1, "scan Doc: ranked nearest"),
            (2, "scan Doc: ranked nearest fetch 10 nprobes 20"),
        ])
        .unwrap();
        assert_eq!(
            lines[0],
            PlanLine::ScanRanked {
                type_name: "Doc".to_string(),
                binding: Some("d".to_string()),
                index: "nearest".to_string(),
                fetch: Some(10),
                nprobes: None,
                diagnostics: false,
            }
        );
        assert_eq!(lines[2].clone(), {
            let mut capped = lines[0].clone();
            if let PlanLine::ScanRanked {
                binding, nprobes, ..
            } = &mut capped
            {
                *binding = None;
                *nprobes = Some(20);
            }
            capped
        });
        assert_eq!(check(&lines, &explain), None);
        for (claim, message) in [
            (
                "scan Doc as $d: ranked nearest fetch 3",
                "fetches 10, expected 3",
            ),
            (
                "scan Doc as $d: ranked nearest fetch 10 nprobes 1",
                "probes 20, expected nprobes 1",
            ),
            (
                "scan Doc as $e: ranked nearest",
                "no scan of `Doc` bound to `$e`",
            ),
        ] {
            let lines = parse_plan_body(&[(0, claim)]).unwrap();
            let mismatch = check(&lines, &explain).unwrap();
            assert!(mismatch.contains(message), "{claim}: {mismatch}");
        }
        let unranked =
            json!({"physical_plan": {"node": "Scan", "table": "node:Doc", "binding": "d"}});
        let lines = parse_plan_body(&[(0, "scan Doc as $d: ranked nearest")]).unwrap();
        assert!(check(&lines, &unranked).unwrap().contains("is not ranked"));
        let uncapped = json!({"physical_plan": {"node": "Scan", "table": "node:Doc", "binding": "d",
            "ranked": {"kind": "nearest", "fetch": null}}});
        let lines = parse_plan_body(&[(0, "scan Doc as $d: ranked nearest fetch 10")]).unwrap();
        assert!(check(&lines, &uncapped).unwrap().contains("has no fetch"));
        let no_cap = json!({"physical_plan": {"node": "Scan", "table": "node:Doc", "binding": "d",
            "ranked": {"kind": "nearest", "fetch": 10, "nprobes": null}}});
        let lines =
            parse_plan_body(&[(0, "scan Doc as $d: ranked nearest fetch 10 nprobes 0")]).unwrap();
        assert_eq!(check(&lines, &no_cap), None, "0 spells no cap");
        let fused = json!({"physical_plan": {"node": "Fuse", "inputs": [
            {"node": "Scan", "table": "node:Doc", "binding": "d",
             "ranked": {"kind": "nearest", "fetch": 3, "scope": "primary"}},
            {"node": "Scan", "table": "node:Doc", "binding": "d"}
        ]}});
        let lines = parse_plan_body(&[(0, "scan Doc as $d: ranked nearest fetch 3")]).unwrap();
        assert_eq!(
            check(&lines, &fused),
            None,
            "an exact arm's unranked scan beside the ranked one"
        );
        let lines = parse_plan_body(&[(0, "scan Doc as $d: ranked nearest fetch 4")]).unwrap();
        assert!(
            check(&lines, &fused)
                .unwrap()
                .contains("fetches 3, expected 4")
        );
        let lines = parse_plan_body(&[(0, "scan Doc as $d: ranked nearest nprobes 20")]).unwrap();
        assert_eq!(
            lines[0],
            PlanLine::ScanRanked {
                type_name: "Doc".to_string(),
                binding: Some("d".to_string()),
                index: "nearest".to_string(),
                fetch: None,
                nprobes: Some(20),
                diagnostics: false,
            }
        );
        assert_eq!(
            check(&lines, &explain),
            None,
            "`fetch` is optional beside `nprobes`"
        );
        // Each nearest arm needs its own measured attempt. An exact sibling's
        // unranked scan needs none, and the diagnostic can belong to a later
        // probe position.
        let measured = json!({"physical_plan": {"node": "Fuse", "inputs": [
            {"node": "Scan", "id": 2, "table": "node:Doc", "binding": "d",
             "ranked": {"kind": "nearest", "fetch": 3}},
            {"node": "Scan", "id": 5, "table": "node:Doc", "binding": "d",
             "ranked": {"kind": "nearest", "fetch": 3}},
            {"node": "Scan", "id": 7, "table": "node:Doc", "binding": "d"}
        ]}});
        let mut value = json!({"rows": [], "search": [
            {"id": 2, "rung": 0, "decision": "probes", "attempts": [{"maximum_nprobes": 1, "flat": false, "rows": 0}, {"maximum_nprobes": 2, "flat": false, "rows": 3}]},
            {"id": 5, "rung": 3, "decision": "probes", "attempts": [{"maximum_nprobes": null, "flat": true, "rows": 3}]}
        ], "ann_metrics": [
            {"id": 2, "rung": 0, "attempt": 1, "counts": {"partitions_searched": 1},
             "cumulative_times_ns": {"index_search_time": 0}},
            {"id": 5, "rung": 3, "attempt": 0, "counts": {"partitions_searched": 1},
             "cumulative_times_ns": {}}
        ]});
        let claims = parse_plan_body(&[(
            0,
            "scan Doc as $d: ranked nearest fetch 3 nprobes 0 diagnostics present",
        )])
        .unwrap();
        assert!(matches!(
            &claims[0],
            PlanLine::ScanRanked {
                diagnostics: true,
                ..
            }
        ));
        let presence =
            parse_plan_body(&[(0, "scan Doc as $d: ranked nearest diagnostics present")]).unwrap();
        let report = crate::report::read_report(&value).unwrap();
        assert_eq!(plan_mismatch(&presence, &measured, Some(&report)), None);
        assert!(
            plan_mismatch(&presence, &measured, None)
                .unwrap()
                .contains("needs the execution report")
        );
        value["ann_metrics"].as_array_mut().unwrap().pop();
        let missing_arm = crate::report::read_report(&value).unwrap();
        assert!(
            plan_mismatch(&presence, &measured, Some(&missing_arm))
                .unwrap()
                .contains("node 5")
        );
        value["ann_metrics"] = json!([]);
        let dropped = crate::report::read_report(&value).unwrap();
        assert!(
            plan_mismatch(&presence, &measured, Some(&dropped))
                .unwrap()
                .contains("no ANN diagnostics")
        );
        let mut missing_id = measured.clone();
        missing_id["physical_plan"]["inputs"][0]
            .as_object_mut()
            .unwrap()
            .remove("id");
        assert!(
            plan_mismatch(&presence, &missing_id, Some(&report))
                .unwrap()
                .contains("carries no `id`")
        );
        let absent_binding =
            parse_plan_body(&[(0, "scan Doc as $absent: ranked nearest diagnostics present")])
                .unwrap();
        assert!(
            plan_mismatch(&absent_binding, &measured, Some(&report))
                .unwrap()
                .contains("no scan")
        );

        for refused in [
            "scan Doc as $d: ranked nearest diagnostics",
            "scan Doc as $d: ranked nearest diagnostics absent",
            "scan Doc as $d: ranked nearest diagnostics present diagnostics present",
            "scan Doc as $d: ranked nearest diagnostics present fetch 3",
            "scan Doc as $d: ranked nearest diagnostics present nprobes 3",
            "scan Doc as $d: ranked bm25",
            "scan Doc as $d: ranked",
            "scan Doc as $d: ranked fuzzy",
            "scan Doc as $d: ranked nearest fetch",
            "scan Doc as $d: ranked nearest fetch ten",
            "scan Doc as $d: ranked nearest limit 10",
            "scan Doc as $d: ranked nearest nprobes 4 fetch 10",
            "scan Doc as $d: ranked nearest nprobes 4 nprobes 4",
            "scan Doc as $d: ranked nearest fetch 10 nprobes",
        ] {
            assert!(parse_plan_body(&[(0, refused)]).is_err(), "{refused}");
        }
    }

    #[test]
    fn refuses_unknown_passes_and_malformed_selectors() {
        for line in [
            "not pass misspelled",
            "pass misspelled",
            "not pass limit_pushdown",
            "scan Doc as $: columns [slug]",
            "scan Doc: columns [a b]",
            "scan Doc: columns [a,,b]",
            "scan Doc: columns [a,]",
            "expand Doc: not columns [embedding]",
            "expand $ Knows $e: mode csr",
        ] {
            assert!(parse_plan_body(&[(0, line)]).is_err(), "{line}");
        }
    }

    #[test]
    fn negative_columns_require_a_catalog_field() {
        let schema = omnigraph_compiler::schema::parser::parse_schema(
            "node Doc { slug: String @key embedding: Vector(4) }",
        )
        .unwrap();
        let catalog = omnigraph_compiler::catalog::build_catalog(&schema).unwrap();
        for column in ["missing", "Embedding", "d.embedding"] {
            let line = format!("scan Doc: not columns [{column}]");
            let lines = parse_plan_body(&[(0, &line)]).unwrap();
            assert!(validate_plan_columns(&lines, &catalog).is_err(), "{line}");
        }
        let lines = parse_plan_body(&[(0, "scan Doc: not columns [embedding]")]).unwrap();
        assert!(validate_plan_columns(&lines, &catalog).is_ok());
    }

    #[test]
    fn duplicate_expand_selectors_check_every_mode() {
        let lines = parse_plan_body(&[(0, "expand $d Knows $e: mode csr")]).unwrap();
        let explain = json!({"physical_plan": {"node": "AntiJoin", "inputs": [
            {"node":"Expand", "src":"d", "edges":{"kind":"named","members":[{"edge_type":"Knows","direction":"out"}]}, "dst":"e", "mode":"csr"},
            {"node":"Expand", "src":"d", "edges":{"kind":"named","members":[{"edge_type":"Knows","direction":"out"}]}, "dst":"e", "mode":"indexed_scan"}
        ]}});
        assert!(check(&lines, &explain).unwrap().contains("indexed_scan"));
    }

    #[test]
    fn predicates_fail_closed_on_unknown_or_malformed_shapes() {
        let lines = parse_plan_body(&[(0, "scan Doc: no filter")]).unwrap();
        for filter in [
            json!({"kind":"future"}),
            json!({"kind":"gq"}),
            json!({"kind":"and", "left":{"kind":"gq", "reads":[]}}),
            json!({"kind":"gq", "reads":[{"binding":"d"}]}),
        ] {
            let explain =
                json!({"logical_plan": {"node":"TableScan", "table":"node:Doc", "filter":filter}});
            assert!(
                check(&lines, &explain)
                    .unwrap()
                    .contains("malformed predicate")
            );
        }
    }
}
