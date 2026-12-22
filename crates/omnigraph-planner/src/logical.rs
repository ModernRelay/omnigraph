use std::collections::BTreeSet;
use std::fmt;
use std::hash::Hash;

use arrow_schema::SchemaRef;
use omnigraph_compiler::SystemColumns;
use omnigraph_compiler::ir::core::ScoreKind;
use omnigraph_compiler::ir::{
    DeltaClass, IRExpr, IROrdering, IRProjection, SubqueryPredicate, ValidateCheck,
};
use omnigraph_compiler::query::file::LoadStmtMode;
use omnigraph_compiler::traversal::EdgeSelection;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::mirror::EdgeSelectionMirror;
use crate::operation::TableRef;
use crate::optimizer::gq_conjunct;
use crate::source::SideId;

/// The index of a node in a [`LogicalPlan`], distinct from a physical node id.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
pub struct LogicalId(usize);

impl fmt::Display for LogicalId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Bumped when the hashed shape of a node changes; the structural hash
/// covers node kinds and join kinds, not filters or block predicates.
/// Version 2: a `Filter` node holds a conjunct list and every filter is built
/// as a node before placement.
pub const LOGICAL_PLAN_VERSION: u32 = 2;

/// The logical name of the id column; each scan binds it to its own
/// spelling through its [`SystemColumns`].
pub const LOGICAL_ID: &str = "id";

/// Join categories in a plan census, including keyless cross joins.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
pub enum JoinKind {
    FullOuter,
    LeftOuter,
    /// Two `match` bindings with no edge between them: every pair.
    Cross,
}

impl JoinKind {
    pub fn name(self) -> &'static str {
        match self {
            Self::FullOuter => "FullOuter",
            Self::LeftOuter => "LeftOuter",
            Self::Cross => "Cross",
        }
    }
}

/// A keyed outer join; cross joins carry no key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum KeyJoinKind {
    FullOuter,
    LeftOuter,
}

impl From<KeyJoinKind> for JoinKind {
    fn from(kind: KeyJoinKind) -> Self {
        match kind {
            KeyJoinKind::FullOuter => Self::FullOuter,
            KeyJoinKind::LeftOuter => Self::LeftOuter,
        }
    }
}

/// 64-bit FNV-1a, the fixed algorithm behind `structural_hash`.
struct Fnv1a(u64);

impl Default for Fnv1a {
    fn default() -> Self {
        Self(0xcbf2_9ce4_8422_2325)
    }
}

impl Fnv1a {
    fn write(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.0 = (self.0 ^ u64::from(*byte)).wrapping_mul(0x0000_0100_0000_01b3);
        }
    }

    /// A word and its length, so two adjacent words never hash as one.
    fn write_word(&mut self, word: &str) {
        self.write(&(word.len() as u64).to_le_bytes());
        self.write(word.as_bytes());
    }
}

/// A structured scan predicate. The engine lowers it to a DataFusion
/// expression inside its operators; the planner never builds one.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Predicate {
    IdAfter {
        id: String,
    },
    VersionWindow {
        from: u64,
        to: u64,
    },
    And {
        left: Box<Predicate>,
        right: Box<Predicate>,
    },
    /// One GQ conjunct as the query wrote it: the bound values it reads, for
    /// the projection pass, its GQ text, for explain, and the expression
    /// itself, which the engine's scan lowers.
    Gq {
        reads: Vec<ColumnRef>,
        text: String,
        #[serde(skip)]
        filter: GqFilter,
    },
}

/// The Boolean `IRExpr` behind a `Predicate::Gq`, one conjunct.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct GqFilter(pub IRExpr);

impl Predicate {
    /// Every GQ conjunct in the conjunction, in the order the query wrote them.
    pub fn gq_filters(&self) -> Vec<IRExpr> {
        let mut out = Vec::new();
        self.collect_gq_filters(&mut out);
        out
    }

    fn collect_gq_filters(&self, out: &mut Vec<IRExpr>) {
        omnigraph_compiler::stack::deep(|| match self {
            Self::Gq { filter, .. } => out.push(filter.0.clone()),
            Self::And { left, right } => {
                left.collect_gq_filters(out);
                right.collect_gq_filters(out);
            }
            Self::IdAfter { .. } | Self::VersionWindow { .. } => {}
        })
    }

    /// The one GQ conjunct this predicate is, when it is no conjunction.
    pub fn single_gq(&self) -> Option<&IRExpr> {
        match self {
            Self::Gq { filter, .. } => Some(&filter.0),
            _ => None,
        }
    }

    pub fn and(self, other: Predicate) -> Predicate {
        Predicate::And {
            left: Box::new(self),
            right: Box::new(other),
        }
    }
}

/// One projected value a GQ query reads through a binding: `$v.prop` names a
/// property, a bare `$v` (`property: None`) the whole projected node object,
/// and `$v.@id` the identity alone (`count($v)`; `@id` is the object member
/// name of the identity in ADR 0040). Rendered `v.prop` / `v`; GQ
/// identifiers carry no `.`, so the first `.` splits exactly.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ColumnRef {
    pub binding: String,
    pub property: Option<String>,
}

pub const IDENTITY_MEMBER: &str = "@id";
pub use omnigraph_compiler::traversal::EDGE_TYPE_META as EDGE_TYPE_MEMBER;

/// A sort's declared metadata keys, such as `$p.@id` or `$e.@type`.
pub fn tiebreak_text(columns: &[ColumnRef]) -> Vec<String> {
    columns.iter().map(|column| format!("${column}")).collect()
}

impl ColumnRef {
    pub fn entity(binding: &str) -> Self {
        Self {
            binding: binding.to_string(),
            property: None,
        }
    }

    pub fn property(binding: &str, property: &str) -> Self {
        Self {
            binding: binding.to_string(),
            property: Some(property.to_string()),
        }
    }

    pub fn parse(rendered: &str) -> Self {
        match rendered.split_once('.') {
            Some((binding, property)) => Self::property(binding, property),
            None => Self::entity(rendered),
        }
    }
}

impl fmt::Display for ColumnRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.property {
            Some(property) => write!(f, "{}.{}", self.binding, property),
            None => f.write_str(&self.binding),
        }
    }
}

/// Whether a logical node kind may appear in a routed change-feed or merge
/// plan at all. Read queries bypass this: a kind refused by name still
/// plans and runs in a read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Coverage {
    Routable,
    RefusedByName,
}

impl Coverage {
    /// The `@LogicalKind.coverage` spelling.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Routable => "routable",
            Self::RefusedByName => "refused_by_name",
        }
    }
}

/// Declares every logical node kind once, in census order, with its explain
/// name and routing coverage: the enum, `ALL`, `name` and `coverage` come from
/// the one list, so a kind cannot lack a coverage or be enumerated twice.
macro_rules! logical_kinds {
    ( $( $variant:ident => $name:literal, $coverage:ident; )* ) => {
        /// Every logical node kind, declared in the order the census sorts them.
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
        pub enum LogicalKind {
            $( $variant, )*
        }

        impl LogicalKind {
            pub const ALL: &'static [LogicalKind] = &[ $( LogicalKind::$variant, )* ];

            pub const fn name(self) -> &'static str {
                match self { $( Self::$variant => $name, )* }
            }

            /// The kind's change-feed and merge routing coverage.
            pub const fn coverage(self) -> Coverage {
                match self { $( Self::$variant => Coverage::$coverage, )* }
            }
        }
    };
}

logical_kinds! {
    Aggregate => "Aggregate", RefusedByName;
    AntiJoin => "AntiJoin", RefusedByName;
    Correlate => "Correlate", RefusedByName;
    CsvSource => "CsvSource", RefusedByName;
    DeltaSource => "DeltaSource", RefusedByName;
    Expand => "Expand", RefusedByName;
    Filter => "Filter", Routable;
    FragmentWrite => "FragmentWrite", RefusedByName;
    Fuse => "Fuse", RefusedByName;
    Join => "Join", Routable;
    Let => "Let", RefusedByName;
    Limit => "Limit", Routable;
    MergeClassify => "MergeClassify", Routable;
    MetadataCount => "MetadataCount", RefusedByName;
    Nearest => "Nearest", RefusedByName;
    OptionalJoin => "OptionalJoin", RefusedByName;
    OuterReference => "OuterReference", RefusedByName;
    Projection => "Projection", Routable;
    RowDiff => "RowDiff", Routable;
    Score => "Score", RefusedByName;
    Sort => "Sort", Routable;
    TableScan => "TableScan", Routable;
    TargetCut => "TargetCut", RefusedByName;
    Union => "Union", RefusedByName;
    Unit => "Unit", RefusedByName;
    Validate => "Validate", RefusedByName;
}

/// The scalar-index query Lance's scanner built for a scan's pushed filter,
/// mirrored leaf for leaf so a saved plan can replay the same access.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum IndexQuery {
    /// One index search: the index, its family (`btree`, `bitmap`,
    /// `label_list`, `ngram`, or Lance's own name for another), the column
    /// and the search Lance runs.
    Search {
        index: String,
        family: String,
        column: String,
        search: String,
    },
    And {
        left: Box<Self>,
        right: Box<Self>,
    },
    Or {
        left: Box<Self>,
        right: Box<Self>,
    },
    Not {
        input: Box<Self>,
    },
}

impl IndexQuery {
    fn index_names(&self, names: &mut BTreeSet<String>) {
        match self {
            Self::Search { index, .. } => {
                names.insert(index.clone());
            }
            Self::And { left, right } | Self::Or { left, right } => {
                left.index_names(names);
                right.index_names(names);
            }
            Self::Not { input } => input.index_names(names),
        }
    }
}

/// Why a scan's access is decided at run time rather than at planning.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeInput {
    Nearest,
    EligibleIds,
    JoinFilter,
    DynamicExpression,
}

/// How one scan reads its table, decided once at planning from the index
/// facts and the scanner's own plan; execution replays it without a probe.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "access", rename_all = "snake_case")]
pub enum ScanAccess {
    Sequential,
    IndexProbe {
        query: IndexQuery,
        residual: Option<String>,
    },
    Runtime {
        input: RuntimeInput,
    },
    IdLookup {
        index: Option<String>,
    },
}

impl ScanAccess {
    pub fn use_scalar_index(&self) -> Option<bool> {
        match self {
            Self::Sequential => Some(false),
            Self::IndexProbe { .. } => Some(true),
            Self::Runtime { .. } | Self::IdLookup { .. } => None,
        }
    }

    pub(crate) fn explain(&self, value: &mut Value) {
        match self {
            Self::Sequential => value["access"] = json!("sequential"),
            Self::IndexProbe { query, residual } => {
                let mut names = BTreeSet::new();
                query.index_names(&mut names);
                value["access"] = json!("index_probe");
                value["index"] = json!(names);
                value["index_query"] = json!(query);
                value["residual"] = json!(residual);
            }
            Self::Runtime { input } => {
                value["access"] = json!("runtime");
                value["reason"] = json!(input);
            }
            Self::IdLookup { index } => {
                value["access"] = json!("id_lookup");
                value["index"] = json!(index);
            }
        }
    }
}

/// Rows of one table at one pinned version, optionally scoped to a fragment
/// set, with a pushed structured filter and a pushed projection.
#[derive(Debug, Clone)]
pub struct ScanSpec {
    pub access: Option<ScanAccess>,
    pub side: SideId,
    pub table: TableRef,
    /// The pinned dataset version, absent when no dataset belongs to this image.
    pub version: Option<u64>,
    pub columns: SystemColumns,
    pub fragments: Option<Vec<u64>>,
    pub projection: Option<Vec<String>>,
    pub filter: Option<Predicate>,
    /// The GQ `match` variable this scan binds; `None` on a diff or merge side.
    pub binding: Option<String>,
    /// The filter the join above this scan fills at run time, when the
    /// physical plan chose one; always `None` on a logical scan.
    pub runtime_filter: Option<RuntimeFilterSpec>,
}

/// A filter on a scan's own `column` whose values come from another binding
/// at run time: the `needle` `(binding, property)` of the join the scan
/// streams into, tested as `kind` says.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeFilterSpec {
    pub column: String,
    pub needle: (String, String),
    pub kind: RuntimeFilterKind,
}

/// How a runtime filter tests a scanned value against the needles.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeFilterKind {
    /// The value holds at least one of the needles as a substring.
    TextContainsAny,
}

/// The CSV object a load reads and the typed delta it becomes: the target
/// table at the version the transaction's base pins (`None` when the base
/// predates the table), the source's size, and the row bound derived from
/// it, an upper bound never a promised count.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CsvSourceSpec {
    pub source: String,
    pub source_bytes: u64,
    /// `source_bytes / (2 × mapped columns)`: every field holds at least one
    /// byte and a delimiter follows all but the last.
    pub estimated_rows: u64,
    /// One ASCII byte.
    pub delimiter: u8,
    pub header: bool,
    /// Property names by column position, `None` when the header names them.
    pub columns: Option<Vec<String>>,
    pub table: String,
    pub version: Option<u64>,
}

impl CsvSourceSpec {
    /// Every field holds at least one byte and a delimiter follows all but
    /// the last, so the source cannot hold more rows than this.
    pub fn estimate_rows(source_bytes: u64, mapped_columns: usize) -> u64 {
        let narrowest_row = u64::try_from(mapped_columns)
            .unwrap_or(u64::MAX)
            .saturating_mul(2)
            .max(1);
        source_bytes / narrowest_row
    }
}

/// A write's staged delta of one table, already in memory on the executor:
/// the table at the version the committed side pins, the exact rows, what
/// the write does to them and whether it removes ids.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeltaSourceSpec {
    pub table: String,
    pub version: Option<u64>,
    pub rows: u64,
    pub delta: DeltaClass,
    pub deletes: bool,
}

/// A committed table a validation reads beside the delta, at the version
/// the base pins; `None` when the base predates the table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConsultedImage {
    pub table: String,
    pub version: Option<u64>,
}

/// One check of a load's validation: the committed image it consults (`None`
/// when the delta alone decides it) and, once physical, how that image is
/// read; `None` on a logical node. An `edge_ri` check also says, once
/// physical, where it probes (`probe`); every other check leaves it `None`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ValidateSpec {
    pub check: ValidateCheck,
    pub consults: Option<ConsultedImage>,
    pub access: Option<crate::cost::ValidateAccess>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub probe: Option<crate::cost::EndpointProbe>,
}

/// The write of a load plan: the target table at the version the base pins
/// and the mode.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FragmentWriteSpec {
    pub table: String,
    pub version: Option<u64>,
    pub mode: LoadStmtMode,
}

impl FragmentWriteSpec {
    /// The write adapter the mode runs on: fragments staged as one Lance
    /// overwrite, or the executor's keyed adapters.
    pub fn adapter(&self) -> &'static str {
        match self.mode {
            LoadStmtMode::Overwrite => "fragments",
            LoadStmtMode::Insert => "strict_insert",
            // An `upsert` load fills the cells its records omit before it
            // stages, so both keyed modes run the whole-row upsert adapter.
            LoadStmtMode::Upsert | LoadStmtMode::Replace => "upsert",
        }
    }
}

/// One arm of a [`LogicalNode::Fuse`]: the subtree whose rows it ranks, in
/// the order `rank` states (`ArmRank`), each target at its first row.
#[derive(Debug, Clone)]
pub struct FuseInput {
    pub input: LogicalId,
    pub rank: crate::read_shape::ArmRank,
}

#[derive(Debug, Clone)]
pub enum LogicalNode {
    /// Read one pinned table, optionally restricted by input identities.
    /// Dependent reads preserve surviving input rows, order and multiplicity.
    TableScan {
        input: Option<LogicalId>,
        spec: Box<ScanSpec>,
    },
    MetadataCount {
        spec: Box<ScanSpec>,
        return_exprs: Vec<IRProjection>,
    },
    /// The in-memory arm of GQ filters: the top-level `and` chain as written,
    /// split once into conjuncts when the node is built, each proven `Bool` by
    /// the type checker; the placement pass moves what it can into a scan.
    Filter {
        input: LogicalId,
        conjuncts: Vec<IRExpr>,
        /// A conjunct can fail where it is evaluated (the type checker's
        /// flag, A3): the node keeps its place and nothing moves below it.
        fails: bool,
    },
    /// The query's return expressions and their typed column demand.
    Projection {
        input: LogicalId,
        reads: Vec<ColumnRef>,
        return_exprs: Vec<IRProjection>,
    },
    /// `keys` for the passes; `order_by`, `fetch` and `tiebreak` for the
    /// engine's sort. `tiebreak` declares the tie rule's columns in column
    /// order (`optimizer::tie_rule`); a selected edge's concrete type
    /// precedes its id.
    Sort {
        input: LogicalId,
        keys: Vec<String>,
        order_by: Vec<IROrdering>,
        fetch: Option<usize>,
        tiebreak: Vec<ColumnRef>,
    },
    /// Required input ordering for a diff or change-feed plan.
    Ordered {
        input: LogicalId,
        keys: Vec<String>,
    },
    Limit {
        input: LogicalId,
        rows: usize,
    },
    Page {
        input: LogicalId,
        rows: usize,
        bytes: u64,
        resume: Option<String>,
    },
    Join {
        left: LogicalId,
        right: LogicalId,
        kind: KeyJoinKind,
        on: String,
    },
    CrossJoin {
        left: LogicalId,
        right: LogicalId,
    },
    RowDiff {
        input: LogicalId,
        address_short_circuit: bool,
    },
    MergeClassify {
        base: LogicalId,
        source: LogicalId,
        target: LogicalId,
    },
    /// `$src edge $dst`: topology and bound edge rows only. Destination
    /// properties and filters belong to the following destination scan.
    Expand {
        input: LogicalId,
        src: String,
        dst: String,
        edges: EdgeSelection,
        src_type: String,
        dst_type: String,
        min_hops: u32,
        max_hops: Option<u32>,
        edge_binding: Option<String>,
    },
    /// A correlated block (`not { … }`, `count { … } > 2`): input rows kept
    /// by `predicate` over their matches in the inner tree, whose leaf is an
    /// `OuterReference` to those same rows.
    AntiJoin {
        input: LogicalId,
        inner: LogicalId,
        outer_var: String,
        predicate: SubqueryPredicate,
        /// The block can fail where it is evaluated (A3).
        fails: bool,
    },
    /// `optional { … }`: every input row with each of its matches in the
    /// inner tree, whose leaf is an `OuterReference` to those same rows, and
    /// an input row with none once, the columns the inner tree adds null.
    OptionalJoin {
        input: LogicalId,
        inner: LogicalId,
        outer_var: String,
        /// The pattern can fail where it is evaluated (A3).
        fails: bool,
    },
    /// `from` an inline read with its own aggregate, `distinct`, `order` or
    /// `limit`: the read's pattern is the `inner` tree and `read` what it
    /// returns. With an `input`, the inner tree's leaf is an
    /// `OuterReference` to the input rows on `outer_var`, the read is
    /// evaluated per input row and each input row leaves once per row of
    /// its own read; without one the read runs once and its rows leave.
    /// `tiebreak` breaks equal `order` keys: the identities of the read's
    /// references, then its group's value keys, in column order; `reads`
    /// what the read's expressions read.
    Correlate {
        input: Option<LogicalId>,
        inner: LogicalId,
        outer_var: Option<String>,
        read: Box<crate::read_shape::InnerRead>,
        tiebreak: Vec<ColumnRef>,
        reads: Vec<ColumnRef>,
        /// The read can fail where it is evaluated (A3).
        fails: bool,
    },
    /// `from union(a, b)`: every row of `left` and every row of `right`, a
    /// bag; each arm binds the reference columns `bindings`, and only their
    /// columns leave.
    Union {
        left: LogicalId,
        right: LogicalId,
        bindings: Vec<String>,
    },
    /// One row with no columns, the identity of a cross join.
    Unit,
    /// The leaf of a `not { … }` inner tree: the enclosing pipeline's rows,
    /// correlated on `outer_var`. A node of its own, not the outer node, so
    /// the inner tree stays a tree and no pass folds its filter outward.
    OuterReference {
        outer_var: String,
    },
    /// A leading `order { nearest($v.prop, q) }`: Lance ranks the binding's
    /// scan on the vector column and appends `_distance`. `query` is the
    /// argument as the query wrote it.
    Nearest {
        input: LogicalId,
        binding: String,
        property: String,
        query: IRExpr,
        k: Option<u64>,
        reads: Vec<ColumnRef>,
        /// The score leads the read's final sort (today's ranked read); a
        /// ranking drawn as a pattern step orders nothing by itself.
        leads: bool,
        /// The declared `recall:`; `Some(1.0)` searches every partition, and
        /// any other bound takes the session's probe policy.
        recall: Option<f64>,
    },
    /// `from rrf(arm, …)` (the query language RFC, section 4,
    /// Fusion): each arm's subtree yields rows binding `target` in its
    /// rank order; the node yields one row per target any arm selected, the
    /// target's columns and `Σ weight / (k + rank)` over the arms that
    /// selected it as `target._rrf`. `k` and `weights` as written (`None`:
    /// 60, and every arm `1.0`).
    Fuse {
        arms: Vec<FuseInput>,
        target: String,
        k: Option<IRExpr>,
        weights: Option<IRExpr>,
        reads: Vec<ColumnRef>,
        /// Inside a correlated read's inner tree, the outer name each arm
        /// starts from: the fusion runs per outer row, partitioned by the
        /// outer row each arm row belongs to. `None`: one fusion.
        partition: Option<String>,
    },
    /// The rows of the first `targets` distinct `binding` identities of its
    /// input, which arrives sorted by the ranking's score then that identity:
    /// a `nearest` window's selection, every row of each selected target
    /// kept (fan-out carries the score and adds no vote).
    TargetCut {
        input: LogicalId,
        binding: String,
        targets: u64,
    },
    /// The core's exact `Score`. `Distance` (`distance(rel, $x.f, q)`):
    /// every input row with the exact distance of `binding`'s vector
    /// `property` to `query` appended as the binding's `_distance` column; a
    /// row whose vector is null drops. `Bm25` (`bm25` on a field whose index
    /// declares an analyzer): every input row whose String `property`
    /// matches `query`, a `match_terms` predicate, with `bm25_v1` against the
    /// field corpus of `type_name` appended as the binding's `_score`
    /// column, by the exact lexical scan. `type_name` is the binding's node
    /// type; `reads` the scored column and the query's.
    Score {
        input: LogicalId,
        binding: String,
        type_name: String,
        property: String,
        kind: ScoreKind,
        query: IRExpr,
        reads: Vec<ColumnRef>,
    },
    /// `let $v = value`: `value` computed once on every input row as the
    /// `value` column of the binding `name` the shaper made up, which every
    /// read of `$v` reads; `reads` the columns the value reads. A value that
    /// can fail refuses the read there, and no filter written after it moves
    /// below it (A3).
    Let {
        input: LogicalId,
        name: String,
        value: IRExpr,
        reads: Vec<ColumnRef>,
    },
    /// A `return` with an aggregate: the group keys and aggregate arguments
    /// it reads; `count($v)` reads the identity alone.
    Aggregate {
        input: LogicalId,
        reads: Vec<ColumnRef>,
        return_exprs: Vec<IRProjection>,
    },
    /// A load's leaf: the CSV object parsed into the target table's typed
    /// delta, in source order.
    CsvSource {
        spec: Box<CsvSourceSpec>,
    },
    /// A write's leaf: the staged delta of one table, in memory on the
    /// executor.
    DeltaSource {
        spec: Box<DeltaSourceSpec>,
    },
    /// Every constraint of the write judged over the whole delta in one pass,
    /// in list order (the refusal precedence): the input passes through or the
    /// statement is refused; `replaced` empties the table's committed image.
    Validate {
        input: LogicalId,
        table: String,
        checks: Vec<ValidateSpec>,
        replaced: bool,
    },
    /// The validated delta written as fragments of the target; one row,
    /// `count`. Publication is the driver's epilogue, never a node.
    FragmentWrite {
        input: LogicalId,
        spec: Box<FragmentWriteSpec>,
    },
}

impl LogicalNode {
    pub fn kind(&self) -> LogicalKind {
        match self {
            Self::CsvSource { .. } => LogicalKind::CsvSource,
            Self::DeltaSource { .. } => LogicalKind::DeltaSource,
            Self::Validate { .. } => LogicalKind::Validate,
            Self::FragmentWrite { .. } => LogicalKind::FragmentWrite,
            Self::TableScan { .. } => LogicalKind::TableScan,
            Self::MetadataCount { .. } => LogicalKind::MetadataCount,
            Self::Filter { .. } => LogicalKind::Filter,
            Self::Projection { .. } => LogicalKind::Projection,
            Self::Sort { .. } | Self::Ordered { .. } => LogicalKind::Sort,
            Self::Limit { .. } | Self::Page { .. } => LogicalKind::Limit,
            Self::TargetCut { .. } => LogicalKind::TargetCut,
            Self::Score { .. } => LogicalKind::Score,
            Self::Let { .. } => LogicalKind::Let,
            Self::Join { .. } | Self::CrossJoin { .. } => LogicalKind::Join,
            Self::RowDiff { .. } => LogicalKind::RowDiff,
            Self::MergeClassify { .. } => LogicalKind::MergeClassify,
            Self::Expand { .. } => LogicalKind::Expand,
            Self::AntiJoin { .. } => LogicalKind::AntiJoin,
            Self::OptionalJoin { .. } => LogicalKind::OptionalJoin,
            Self::Correlate { .. } => LogicalKind::Correlate,
            Self::Union { .. } => LogicalKind::Union,
            Self::Unit => LogicalKind::Unit,
            Self::OuterReference { .. } => LogicalKind::OuterReference,
            Self::Nearest { .. } => LogicalKind::Nearest,
            Self::Fuse { .. } => LogicalKind::Fuse,
            Self::Aggregate { .. } => LogicalKind::Aggregate,
        }
    }

    pub fn inputs(&self) -> Vec<LogicalId> {
        match self {
            Self::Filter { input, .. }
            | Self::Projection { input, .. }
            | Self::Sort { input, .. }
            | Self::Ordered { input, .. }
            | Self::Limit { input, .. }
            | Self::Page { input, .. }
            | Self::RowDiff { input, .. }
            | Self::Expand { input, .. }
            | Self::Nearest { input, .. }
            | Self::TargetCut { input, .. }
            | Self::Score { input, .. }
            | Self::Let { input, .. }
            | Self::Aggregate { input, .. }
            | Self::Validate { input, .. }
            | Self::FragmentWrite { input, .. } => vec![*input],
            Self::Join { left, right, .. }
            | Self::CrossJoin { left, right }
            | Self::Union { left, right, .. } => vec![*left, *right],
            Self::AntiJoin { input, inner, .. } | Self::OptionalJoin { input, inner, .. } => {
                vec![*input, *inner]
            }
            Self::Correlate { input, inner, .. } => input.iter().copied().chain([*inner]).collect(),
            Self::Fuse { arms, .. } => arms.iter().map(|arm| arm.input).collect(),
            Self::MergeClassify {
                base,
                source,
                target,
            } => vec![*base, *source, *target],
            Self::TableScan { input, .. } => input.iter().copied().collect(),
            Self::MetadataCount { .. }
            | Self::Unit
            | Self::OuterReference { .. }
            | Self::CsvSource { .. }
            | Self::DeltaSource { .. } => Vec::new(),
        }
    }

    fn inputs_mut(&mut self) -> Vec<&mut LogicalId> {
        match self {
            Self::Filter { input, .. }
            | Self::Projection { input, .. }
            | Self::Sort { input, .. }
            | Self::Ordered { input, .. }
            | Self::Limit { input, .. }
            | Self::Page { input, .. }
            | Self::RowDiff { input, .. }
            | Self::Expand { input, .. }
            | Self::Nearest { input, .. }
            | Self::TargetCut { input, .. }
            | Self::Score { input, .. }
            | Self::Let { input, .. }
            | Self::Aggregate { input, .. }
            | Self::Validate { input, .. }
            | Self::FragmentWrite { input, .. } => vec![input],
            Self::Join { left, right, .. }
            | Self::CrossJoin { left, right }
            | Self::Union { left, right, .. } => vec![left, right],
            Self::AntiJoin { input, inner, .. } | Self::OptionalJoin { input, inner, .. } => {
                vec![input, inner]
            }
            Self::Correlate { input, inner, .. } => input.iter_mut().chain([inner]).collect(),
            Self::Fuse { arms, .. } => arms.iter_mut().map(|arm| &mut arm.input).collect(),
            Self::MergeClassify {
                base,
                source,
                target,
            } => vec![base, source, target],
            Self::TableScan { input, .. } => input.iter_mut().collect(),
            Self::MetadataCount { .. }
            | Self::Unit
            | Self::OuterReference { .. }
            | Self::CsvSource { .. }
            | Self::DeltaSource { .. } => Vec::new(),
        }
    }
}

impl LogicalNode {
    /// What the node declares to the placement law
    /// ([`crate::placement`]): whether it can fail, the group key it
    /// selects rows within, the inputs a conjunct may move into, and the
    /// binding a scan absorbs a conjunct of. Every kind states its own; the
    /// law reads only this, never the kind.
    pub(crate) fn declares(&self) -> crate::placement::Declared<LogicalId> {
        use crate::placement::Declared;
        match self {
            // A scan reads its binding's rows: a conjunct over that binding
            // alone runs in it. A dependent scan finds one row for each of
            // its input's, which a conjunct over the input may filter first.
            Self::TableScan { input, spec } => Declared {
                absorbs: spec.binding.clone(),
                ..Declared::passing(input.iter().copied())
            },
            Self::Filter { input, fails, .. } => Declared {
                fails: *fails,
                ..Declared::passing([*input])
            },
            // A row of the input reaches the output with its columns, once
            // or once per match.
            Self::Expand { input, .. } | Self::Ordered { input, .. } => Declared::passing([*input]),
            Self::CrossJoin { left, right } => Declared::passing([*left, *right]),
            // A semi-join, an outer join and a correlated read each keep
            // every column of an input row; their inner patterns are scopes
            // of their own. One that can fail runs on every input row.
            Self::AntiJoin { input, fails, .. } | Self::OptionalJoin { input, fails, .. } => {
                Declared {
                    fails: *fails,
                    ..Declared::passing([*input])
                }
            }
            Self::Correlate { input, fails, .. } => Declared {
                fails: *fails,
                ..Declared::passing(input.iter().copied())
            },
            // A `let` fails where its value can; nothing that reads its
            // column passes it, which `carries` states.
            Self::Let { input, value, .. } => Declared {
                fails: value.can_fail(),
                ..Declared::passing([*input])
            },
            // A sort only orders its rows; with a fetch it keeps the first
            // ones of the whole relation.
            Self::Sort { input, fetch, .. } => match fetch {
                None => Declared::passing([*input]),
                Some(_) => Declared::selecting_all(*input),
            },
            // Each selects rows over the whole relation: a `limit`, a page,
            // a window's cut, a nearest-neighbour search and a score, whose
            // rows are a ranking's population.
            Self::Limit { input, .. }
            | Self::Page { input, .. }
            | Self::TargetCut { input, .. }
            | Self::Nearest { input, .. }
            | Self::Score { input, .. } => Declared::selecting_all(*input),
            // Each makes rows of its own: groups, a projection, a union's or
            // a fusion's arms, a scope's outer rows, a load's or a diff's
            // rows. No conjunct moves into one.
            Self::Projection { .. }
            | Self::Aggregate { .. }
            | Self::Union { .. }
            | Self::Fuse { .. }
            | Self::Unit
            | Self::OuterReference { .. }
            | Self::MetadataCount { .. }
            | Self::Join { .. }
            | Self::RowDiff { .. }
            | Self::MergeClassify { .. }
            | Self::CsvSource { .. }
            | Self::DeltaSource { .. }
            | Self::Validate { .. }
            | Self::FragmentWrite { .. } => Declared::passing([]),
        }
    }
}

/// The registry key: the sorted multiset of a plan's node kinds plus the kind
/// of every `Join`, computed once on the resolved plan before any rewrite.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Census {
    pub kinds: Vec<LogicalKind>,
    pub joins: Vec<JoinKind>,
}

impl fmt::Display for Census {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[")?;
        let mut joins = self.joins.iter();
        for (index, kind) in self.kinds.iter().enumerate() {
            if index > 0 {
                f.write_str(", ")?;
            }
            match kind {
                LogicalKind::Join => match joins.next() {
                    Some(join) => write!(f, "Join({join:?})")?,
                    None => f.write_str(kind.name())?,
                },
                _ => f.write_str(kind.name())?,
            }
        }
        f.write_str("]")
    }
}

/// Arena of logical nodes referenced by index. A removed node leaves a
/// tombstone so indices stay valid.
#[derive(Debug, Clone, Default)]
pub struct LogicalPlan {
    slots: Vec<Option<LogicalNode>>,
    schemas: Vec<Option<SchemaRef>>,
    root: LogicalId,
    traversal_work_limit: Option<u64>,
    /// The bindings the query declares none of, which the type checker or
    /// the shaper made up (`ReadShape::made_up`): the tie rule orders their
    /// identities after the declared ones.
    made_up: std::collections::BTreeSet<String>,
}

impl LogicalPlan {
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether the query declares no binding `name`.
    pub(crate) fn made_up(&self, name: &str) -> bool {
        self.made_up.contains(name)
    }

    pub(crate) fn set_made_up(&mut self, names: std::collections::BTreeSet<String>) {
        self.made_up = names;
    }

    /// Query-wide policy captured before any rewrite or physical choice.
    pub(crate) fn traversal_work_limit(&self) -> Option<u64> {
        self.traversal_work_limit
    }

    pub(crate) fn set_traversal_work_limit(&mut self, limit: Option<u64>) {
        self.traversal_work_limit = limit;
    }

    pub fn add(&mut self, node: LogicalNode, schema: SchemaRef) -> LogicalId {
        self.slots.push(Some(node));
        self.schemas.push(Some(schema));
        LogicalId(self.slots.len() - 1)
    }

    pub fn set_root(&mut self, root: LogicalId) {
        self.root = root;
    }

    pub fn root(&self) -> LogicalId {
        self.root
    }

    pub fn node(&self, id: LogicalId) -> Option<&LogicalNode> {
        self.slots.get(id.0).and_then(Option::as_ref)
    }

    pub fn node_mut(&mut self, id: LogicalId) -> Option<&mut LogicalNode> {
        self.slots.get_mut(id.0).and_then(Option::as_mut)
    }

    pub fn schema(&self, id: LogicalId) -> Option<&SchemaRef> {
        self.schemas.get(id.0).and_then(Option::as_ref)
    }

    /// Point every reference to `from` at `to`, then tombstone `from`.
    pub fn splice_out(&mut self, from: LogicalId, to: LogicalId) {
        for slot in self.slots.iter_mut().flatten() {
            for input in slot.inputs_mut() {
                if *input == from {
                    *input = to;
                }
            }
        }
        if self.root == from {
            self.root = to;
        }
        if let Some(slot) = self.slots.get_mut(from.0) {
            *slot = None;
        }
        if let Some(schema) = self.schemas.get_mut(from.0) {
            *schema = None;
        }
    }

    /// Point `parent`'s references to `from` at `to`; every other consumer
    /// of `from` keeps it.
    pub(crate) fn redirect_input(&mut self, parent: LogicalId, from: LogicalId, to: LogicalId) {
        let Some(node) = self.node_mut(parent) else {
            return;
        };
        for input in node.inputs_mut() {
            if *input == from {
                *input = to;
            }
        }
    }

    pub fn live(&self) -> impl Iterator<Item = (LogicalId, &LogicalNode)> {
        self.slots
            .iter()
            .enumerate()
            .filter_map(|(id, slot)| slot.as_ref().map(|node| (LogicalId(id), node)))
    }

    /// The parent of `id`, when exactly one live node consumes it.
    pub fn parent_of(&self, id: LogicalId) -> Option<LogicalId> {
        let mut parents = self
            .live()
            .filter(|(_, node)| node.inputs().contains(&id))
            .map(|(parent, _)| parent);
        let first = parents.next()?;
        parents.next().is_none().then_some(first)
    }

    pub fn census(&self) -> Census {
        let mut kinds: Vec<LogicalKind> = self.live().map(|(_, node)| node.kind()).collect();
        kinds.sort();
        let mut joins: Vec<JoinKind> = self
            .live()
            .filter_map(|(_, node)| match node {
                LogicalNode::Join { kind, .. } => Some((*kind).into()),
                LogicalNode::CrossJoin { .. } => Some(JoinKind::Cross),
                _ => None,
            })
            .collect();
        joins.sort();
        Census { kinds, joins }
    }

    /// Hash of the tree's shape: the plan version, then per node its kind
    /// name, a `Join`'s kind and its input count. Explain serves it as
    /// `logical_hash`, so it is FNV-1a over those bytes: one value for one
    /// shape on every toolchain and pointer width.
    pub fn structural_hash(&self) -> u64 {
        let mut hasher = Fnv1a::default();
        hasher.write(&LOGICAL_PLAN_VERSION.to_le_bytes());
        self.hash_subtree(self.root, &mut hasher);
        hasher.0
    }

    fn hash_subtree(&self, id: LogicalId, hasher: &mut Fnv1a) {
        let Some(node) = self.node(id) else {
            hasher.write_word("tombstone");
            return;
        };
        hasher.write_word(node.kind().name());
        if let LogicalNode::Join { kind, .. } = node {
            hasher.write_word(JoinKind::from(*kind).name());
        } else if matches!(node, LogicalNode::CrossJoin { .. }) {
            hasher.write_word(JoinKind::Cross.name());
        }
        let inputs = node.inputs();
        hasher.write(&(inputs.len() as u64).to_le_bytes());
        for input in inputs {
            self.hash_subtree(input, hasher);
        }
    }

    pub fn to_json(&self) -> Value {
        self.node_json(self.root)
    }

    fn node_json(&self, id: LogicalId) -> Value {
        omnigraph_compiler::stack::deep(|| {
            let Some(node) = self.node(id) else {
                return json!({ "node": "tombstone" });
            };
            let mut value = match node {
                LogicalNode::TableScan { input, spec } => {
                    let mut value = scan_json("TableScan", spec);
                    if input.is_some() {
                        value["id_restriction"] = json!("input");
                    }
                    value
                }
                LogicalNode::MetadataCount { spec, return_exprs } => {
                    metadata_count_json(spec, return_exprs)
                }
                LogicalNode::Filter { conjuncts, .. } => json!({
                    "node": "Filter",
                    "conjuncts": conjuncts.iter().map(gq_conjunct).collect::<Vec<_>>(),
                    "typed_filters": crate::typed::exprs(conjuncts),
                }),
                LogicalNode::Projection {
                    reads,
                    return_exprs,
                    ..
                } => json!({
                    "node": "Projection",
                    "columns": rendered(reads),
                    "typed_exprs": crate::typed::returns(return_exprs),
                }),
                LogicalNode::Sort {
                    keys,
                    order_by,
                    fetch,
                    tiebreak,
                    ..
                } => json!({
                    "node": "Sort",
                    "keys": keys,
                    "typed_keys": order_by.iter().map(|key| crate::typed::expr(&key.expr)).collect::<Vec<_>>(),
                    "fetch": fetch,
                    "tiebreak": tiebreak_text(tiebreak),
                }),
                LogicalNode::Ordered { keys, .. } => json!({
                    "node": "Sort", "keys": keys, "fetch": null,
                }),
                LogicalNode::Limit { rows, .. } => json!({
                    "node": "Limit", "rows": rows, "bytes": 0, "resume": null,
                }),
                LogicalNode::TargetCut {
                    binding, targets, ..
                } => json!({
                    "node": "TargetCut", "binding": binding, "targets": targets,
                }),
                LogicalNode::Page {
                    rows,
                    bytes,
                    resume,
                    ..
                } => json!({
                    "node": "Limit",
                    "rows": rows,
                    "bytes": bytes,
                    "resume": resume,
                }),
                LogicalNode::Join { kind, on, .. } => json!({
                    "node": "Join",
                    "kind": kind,
                    "on": on,
                }),
                LogicalNode::CrossJoin { .. } => json!({
                    "node": "Join", "kind": "Cross", "on": LOGICAL_ID,
                }),
                LogicalNode::RowDiff {
                    address_short_circuit,
                    ..
                } => json!({
                    "node": "RowDiff",
                    "address_short_circuit": address_short_circuit,
                }),
                LogicalNode::MergeClassify { .. } => json!({ "node": "MergeClassify" }),
                LogicalNode::Expand {
                    src,
                    dst,
                    edges,
                    src_type,
                    dst_type,
                    min_hops,
                    max_hops,
                    edge_binding,
                    ..
                } => json!({
                    "node": "Expand",
                    "src": src,
                    "dst": dst,
                    "edges": EdgeSelectionMirror::from(edges),
                    "src_type": src_type,
                    "dst_type": dst_type,
                    "min_hops": min_hops,
                    "max_hops": max_hops,
                    "edge_binding": edge_binding,
                }),
                LogicalNode::AntiJoin {
                    outer_var,
                    predicate,
                    ..
                } => json!({
                    "node": "AntiJoin",
                    "outer_var": outer_var,
                    "predicate": predicate.to_string(),
                    "typed_left": crate::typed::block(&predicate.left),
                    "typed_right": crate::typed::expr(&predicate.right),
                }),
                LogicalNode::Union { bindings, .. } => json!({
                    "node": "Union",
                    "bindings": bindings,
                }),
                LogicalNode::OptionalJoin { outer_var, .. } => json!({
                    "node": "OptionalJoin",
                    "outer_var": outer_var,
                }),
                LogicalNode::Correlate {
                    outer_var,
                    read,
                    tiebreak,
                    reads,
                    ..
                } => {
                    let mut value = crate::physical::inner_read_json(read, tiebreak);
                    value["node"] = json!("Correlate");
                    value["outer_var"] = json!(outer_var);
                    value["reads"] = json!(rendered(reads));
                    value
                }
                LogicalNode::Unit => json!({"node":"Unit"}),
                LogicalNode::OuterReference { outer_var } => json!({
                    "node": "OuterReference",
                    "outer_var": outer_var,
                }),
                LogicalNode::Score {
                    binding,
                    type_name,
                    property,
                    kind,
                    query,
                    reads,
                    ..
                } => json!({
                    "node": "Score",
                    "binding": binding,
                    "type_name": type_name,
                    "property": property,
                    "kind": crate::physical::score_kind_name(*kind),
                    "typed_query": crate::typed::expr(query),
                    "reads": rendered(reads),
                }),
                LogicalNode::Let {
                    name, value, reads, ..
                } => json!({
                    "node": "Let",
                    "name": name,
                    "typed_value": crate::typed::expr(value),
                    "reads": rendered(reads),
                }),
                LogicalNode::Nearest {
                    query,
                    binding,
                    property,
                    k,
                    reads,
                    recall,
                    ..
                } => {
                    let mut value = json!({
                        "node": "Nearest",
                        "binding": binding,
                        "property": property,
                        "typed_query": crate::typed::expr(query),
                        "k": k,
                        "reads": rendered(reads),
                    });
                    if let Some(recall) = recall {
                        value["recall"] = json!(recall);
                    }
                    value
                }
                LogicalNode::Fuse {
                    arms,
                    target,
                    k,
                    weights,
                    reads,
                    partition,
                } => {
                    let mut value = json!({
                        "node": "Fuse",
                        "target": target,
                        "arms": arms.iter().map(|arm| arm.rank.name()).collect::<Vec<_>>(),
                        "typed_k": k.as_ref().map(crate::typed::expr),
                        "typed_weights": weights.as_ref().map(crate::typed::expr),
                        "reads": rendered(reads),
                    });
                    if let Some(outer) = partition {
                        value["partition"] = json!(format!("per outer row of ${outer}"));
                    }
                    value
                }
                LogicalNode::Aggregate {
                    reads,
                    return_exprs,
                    ..
                } => json!({
                    "node": "Aggregate",
                    "reads": rendered(reads),
                    "typed_exprs": crate::typed::returns(return_exprs),
                }),
                LogicalNode::CsvSource { spec } => csv_source_json(spec),
                LogicalNode::DeltaSource { spec } => delta_source_json(spec),
                LogicalNode::Validate { table, checks, .. } => validate_json(table, checks),
                LogicalNode::FragmentWrite { spec, .. } => fragment_write_json(spec),
            };
            let inputs: Vec<Value> = node
                .inputs()
                .into_iter()
                .map(|input| self.node_json(input))
                .collect();
            if !inputs.is_empty() {
                value["inputs"] = Value::Array(inputs);
            }
            value
        })
    }
}

/// A query scan (one with a binding) prints what it reads, from which pinned
/// version and under what condition; a change-feed or merge scan prints its
/// side too, which the diff and merge documents are read by.
pub(crate) fn scan_json(name: &str, spec: &ScanSpec) -> Value {
    let mut value = match &spec.binding {
        Some(binding) => json!({
            "node": name,
            "binding": binding,
            "table": spec.table.type_key,
            "source": spec.table.source.name(),
            "version": spec.version,
            "projection": spec.projection,
            "filter": spec.filter,
        }),
        None => json!({
            "node": name,
            "side": spec.side,
            "table": spec.table.type_key,
            "version": spec.version,
            "id_column": spec.columns.id,
            "fragments": spec.fragments,
            "projection": spec.projection,
            "filter": spec.filter,
        }),
    };
    value["typed_filter"] = json!(spec.filter.as_ref().map(crate::typed::predicate));
    if let Some(runtime_filter) = &spec.runtime_filter {
        value["runtime_filter"] = json!(runtime_filter);
    }
    value
}

pub(crate) fn filters_json(filters: &[IRExpr]) -> Vec<String> {
    filters.iter().map(ToString::to_string).collect()
}

pub(crate) fn csv_source_json(spec: &CsvSourceSpec) -> Value {
    json!({
        "node": "CsvSource",
        "format": "csv",
        "source": spec.source,
        "source_bytes": spec.source_bytes,
        "estimated_rows": spec.estimated_rows,
        "delimiter": (spec.delimiter as char).to_string(),
        "header": spec.header,
        "columns": spec.columns,
        "table": spec.table,
        "version": spec.version,
    })
}

pub(crate) fn delta_source_json(spec: &DeltaSourceSpec) -> Value {
    json!({
        "node": "DeltaSource",
        "table": spec.table,
        "version": spec.version,
        "rows": spec.rows,
        "delta": spec.delta,
        "deletes": spec.deletes,
    })
}

/// The judged table, then every check in refusal order: its own fields under
/// the `check` tag, the consulted image and, once physical, the access and,
/// on an `edge_ri` check, where it probes.
pub(crate) fn validate_json(table: &str, checks: &[ValidateSpec]) -> Value {
    let checks: Vec<Value> = checks
        .iter()
        .map(|spec| {
            let mut value = json!(spec.check);
            value["consults"] = json!(spec.consults);
            if let Some(access) = spec.access {
                value["access"] = json!(access);
            }
            if let Some(probe) = spec.probe {
                value["probe"] = json!(probe);
            }
            value
        })
        .collect();
    json!({
        "node": "Validate",
        "table": table,
        "checks": checks,
    })
}

pub(crate) fn fragment_write_json(spec: &FragmentWriteSpec) -> Value {
    json!({
        "node": "FragmentWrite",
        "table": spec.table,
        "version": spec.version,
        "mode": spec.mode,
        "adapter": spec.adapter(),
    })
}

/// One `order` key as GQ text with its direction and its written null
/// placement: `$p.name desc`, `$p.age asc nulls first`.
pub(crate) fn ordering_text(ordering: &IROrdering) -> String {
    let direction = if ordering.descending { "desc" } else { "asc" };
    let placement = match ordering.nulls_first {
        None => "",
        Some(true) => " nulls first",
        Some(false) => " nulls last",
    };
    format!("{} {direction}{placement}", ordering.expr)
}

fn rendered(reads: &[ColumnRef]) -> Vec<String> {
    reads.iter().map(ToString::to_string).collect()
}

pub(crate) fn metadata_count_json(spec: &ScanSpec, return_exprs: &[IRProjection]) -> Value {
    let mut value = scan_json("MetadataCount", spec);
    value["columns"] = json!(crate::output::return_columns(return_exprs));
    value["typed_exprs"] = json!(crate::typed::returns(return_exprs));
    value["exprs"] = json!(
        return_exprs
            .iter()
            .map(|projection| json!({
                "expr": projection.expr.to_string(),
                "alias": projection.alias,
            }))
            .collect::<Vec<_>>()
    );
    value
}
