use std::fmt::Write as _;
use std::num::NonZeroU64;

use crate::settings::{SettingId, SettingValue};
use crate::types::{ExprType, ScalarType};

pub const NOW_PARAM_NAME: &str = "__nanograph_now";

/// A parsed `.gq` source: the `set` and `reset` lines at its head, then its
/// body, which is a list of `query` declarations, one branch statement, one
/// `show` statement, or one `explain` statement wrapping a read declaration
/// or a load statement.
#[derive(Debug, Clone)]
pub struct QueryFile {
    pub settings: Vec<SettingStmt>,
    pub body: FileBody,
}

/// What follows a file's settings prefix. `Queries` is empty for a file that
/// holds no statement at all, prefix or not.
#[derive(Debug, Clone)]
pub enum FileBody {
    Queries(Vec<QueryDecl>),
    Branch(BranchStmt),
    Commit(CommitWrite),
    Load(LoadStmt),
    Show(Option<SettingId>),
    Explain(QueryDecl),
    /// `explain load csv …`: the read doors answer the accepted load plan
    /// as explain rows, reading no payload byte.
    ExplainLoad(LoadStmt),
}

/// A top-level load statement: `load csv "<uri>" into node:Person mode
/// overwrite [delimiter "|"] [header] [columns (a, b)]`. The source is an
/// object the engine reads under the graph's external Blob policy; the
/// statement loads into the request's branch like a mutation declaration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadStmt {
    /// The URI as written, decoded from its string literal.
    pub source: String,
    pub target: LoadTarget,
    pub mode: LoadStmtMode,
    /// One ASCII byte; `,` when unspelled.
    pub delimiter: u8,
    /// Whether the first record names the columns.
    pub header: bool,
    /// Property names by column position, `from`/`to` for an edge file's
    /// endpoints; `None` when the header names the columns.
    pub columns: Option<Vec<String>>,
}

/// The declared type a load statement fills, as spelled: `node:Person` or
/// `edge:Knows`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LoadTarget {
    Node(String),
    Edge(String),
}

impl LoadTarget {
    /// The catalog table key, `node:<name>` or `edge:<name>`.
    pub fn table_key(&self) -> String {
        match self {
            LoadTarget::Node(name) => format!("node:{name}"),
            LoadTarget::Edge(name) => format!("edge:{name}"),
        }
    }

    pub fn type_name(&self) -> &str {
        match self {
            LoadTarget::Node(name) | LoadTarget::Edge(name) => name,
        }
    }
}

/// The modes shared by `load csv` and data ingestion.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case", try_from = "String")]
pub enum LoadStmtMode {
    /// Replace the whole table.
    Overwrite,
    /// Add new rows, refusing an existing identity.
    Append,
    /// Write whole rows, clearing omitted nullable properties.
    Replace,
    /// Preserve omitted properties of existing rows.
    Upsert,
}

impl LoadStmtMode {
    pub fn as_str(self) -> &'static str {
        match self {
            LoadStmtMode::Overwrite => "overwrite",
            LoadStmtMode::Append => "append",
            LoadStmtMode::Replace => "replace",
            LoadStmtMode::Upsert => "upsert",
        }
    }
}

impl std::str::FromStr for LoadStmtMode {
    type Err = String;

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        match name {
            "overwrite" => Ok(Self::Overwrite),
            "append" => Ok(Self::Append),
            "replace" => Ok(Self::Replace),
            "upsert" => Ok(Self::Upsert),
            "merge" => Err(
                "mode merge was removed: use replace for whole rows or upsert to preserve omitted fields".into(),
            ),
            _ => Err("load mode must be overwrite, append, replace or upsert".into()),
        }
    }
}

impl TryFrom<String> for LoadStmtMode {
    type Error = String;

    fn try_from(name: String) -> Result<Self, Self::Error> {
        name.parse()
    }
}

impl LoadStmt {
    /// The statement's two keywords.
    pub fn statement_name(&self) -> &'static str {
        "load csv"
    }

    /// The statement as the grammar reads it back: every spelled option in
    /// its canonical order, the default delimiter left unspelled.
    pub fn render(&self) -> String {
        let mut statement = format!(
            "load csv {} into {} mode {}",
            render_string_literal(&self.source),
            self.target.table_key(),
            self.mode.as_str()
        );
        if self.delimiter != b',' {
            let _ = write!(
                statement,
                " delimiter {}",
                render_string_literal(&(self.delimiter as char).to_string())
            );
        }
        if self.header {
            statement.push_str(" header");
        }
        if let Some(columns) = &self.columns {
            let _ = write!(statement, " columns ({})", columns.join(", "));
        }
        statement
    }

    /// Refusal text for a consumer that expected `query` declarations.
    pub fn not_a_declaration_message(&self) -> String {
        format!(
            "`{}` is a load statement, not a query declaration",
            self.statement_name()
        )
    }
}

/// `text` as a GQ string literal: quoted, with the backslash and the quote
/// escaped.
fn render_string_literal(text: &str) -> String {
    format!("\"{}\"", text.replace('\\', "\\\\").replace('"', "\\\""))
}

/// A top-level control write on an unpublished commit:
/// `commit publish "<id>"` or `commit drop "<id>"`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommitWrite {
    Publish { graph_commit_id: String },
    Drop { graph_commit_id: String },
}

impl CommitWrite {
    /// The write's two keywords, `commit publish` or `commit drop`.
    pub fn statement_name(&self) -> &'static str {
        match self {
            CommitWrite::Publish { .. } => "commit publish",
            CommitWrite::Drop { .. } => "commit drop",
        }
    }

    pub fn graph_commit_id(&self) -> &str {
        match self {
            CommitWrite::Publish { graph_commit_id } | CommitWrite::Drop { graph_commit_id } => {
                graph_commit_id
            }
        }
    }

    /// Refusal text for a consumer that expected `query` declarations.
    pub fn not_a_declaration_message(&self) -> String {
        format!(
            "`{}` is a commit statement, not a query declaration",
            self.statement_name()
        )
    }
}

/// Which empty a source is: no statement at all, or a settings prefix with
/// nothing after it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EmptyFile {
    NoStatement,
    SettingsOnly,
}

/// One line of a file's settings prefix, its name and value already checked
/// against the settings definition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SettingStmt {
    Set { id: SettingId, value: SettingValue },
    Reset { id: Option<SettingId> },
}

impl SettingStmt {
    /// `set` or `reset`, the keyword the line opens with.
    pub fn statement_name(&self) -> &'static str {
        match self {
            SettingStmt::Set { .. } => "set",
            SettingStmt::Reset { .. } => "reset",
        }
    }

    /// The setting a line names; `None` for `reset all`.
    pub fn id(&self) -> Option<SettingId> {
        match self {
            SettingStmt::Set { id, .. } => Some(*id),
            SettingStmt::Reset { id } => *id,
        }
    }
}

/// `show <name>` or `show all`, the spelling refusals quote.
pub fn show_statement_name(id: Option<SettingId>) -> String {
    format!("show {}", id.map_or("all", SettingId::name))
}

/// Refusal text for a consumer that expected `query` declarations and got
/// an `explain` statement; the branch statements carry theirs on
/// [`BranchStmt::not_a_declaration_message`].
const EXPLAIN_NOT_A_DECLARATION: &str = "`explain` is a statement, not a query declaration";

/// Refusal text for a read-declaration consumer that got `explain load csv`:
/// the read doors match the variant before selecting declarations and answer
/// the load plan themselves.
const EXPLAIN_LOAD_NOT_A_READ_DECLARATION: &str =
    "`explain load csv` is answered as a load plan by the read doors, not as a query declaration";

/// The statement name of `explain`, as the door refusals spell it.
pub const EXPLAIN_STATEMENT_NAME: &str = "explain";

impl FileBody {
    /// The declarations of a declaration file.
    ///
    /// # Errors
    ///
    /// The not-a-declaration message of a branch, `show` or `explain`
    /// statement.
    pub fn into_declarations(self) -> Result<Vec<QueryDecl>, String> {
        match self {
            FileBody::Queries(queries) => Ok(queries),
            FileBody::Branch(stmt) => Err(stmt.not_a_declaration_message()),
            FileBody::Commit(write) => Err(write.not_a_declaration_message()),
            FileBody::Load(stmt) => Err(stmt.not_a_declaration_message()),
            FileBody::Show(id) => Err(format!(
                "`{}` is a settings statement, not a query declaration",
                show_statement_name(id)
            )),
            FileBody::Explain(_) => Err(EXPLAIN_NOT_A_DECLARATION.to_string()),
            FileBody::ExplainLoad(_) => Err(EXPLAIN_NOT_A_DECLARATION.to_string()),
        }
    }

    /// The declarations a read door selects from: those of a declaration
    /// file, or the one read declaration under an `explain` statement.
    ///
    /// # Errors
    ///
    /// As [`FileBody::into_declarations`] for a branch or `show` statement,
    /// the `explain` refusal when the wrapped declaration holds mutations,
    /// and the load-plan refusal for `explain load csv`, which a read door
    /// answers itself before it selects declarations.
    pub fn into_read_declarations(self) -> Result<Vec<QueryDecl>, String> {
        match self {
            FileBody::Explain(decl) if !decl.mutations.is_empty() => Err(format!(
                "`explain` applies to a read query; '{}' contains mutations",
                decl.name
            )),
            FileBody::Explain(decl) => Ok(vec![decl]),
            FileBody::ExplainLoad(_) => Err(EXPLAIN_LOAD_NOT_A_READ_DECLARATION.to_string()),
            body => body.into_declarations(),
        }
    }

    /// Whether this body is an `explain` statement wrapping a query
    /// declaration; `explain load csv` answers no declaration's plan.
    pub fn is_explain(&self) -> bool {
        matches!(self, FileBody::Explain(_))
    }
}

impl QueryFile {
    /// Which empty this file is, `None` when its body carries a statement:
    /// the one reading of an empty `Queries` body every door shares.
    pub fn empty_kind(&self) -> Option<EmptyFile> {
        match &self.body {
            FileBody::Queries(queries) if queries.is_empty() => Some(if self.settings.is_empty() {
                EmptyFile::NoStatement
            } else {
                EmptyFile::SettingsOnly
            }),
            _ => None,
        }
    }

    /// [`FileBody::into_declarations`] of this file's body.
    ///
    /// # Errors
    ///
    /// As [`FileBody::into_declarations`].
    pub fn into_declarations(self) -> Result<Vec<QueryDecl>, String> {
        self.body.into_declarations()
    }

    /// The one declaration of a single-query file. Test support: production
    /// code matches `body` instead.
    ///
    /// # Panics
    ///
    /// Panics unless the file holds exactly one `query` declaration.
    #[doc(hidden)]
    #[track_caller]
    pub fn single_decl(&self) -> &QueryDecl {
        match &self.body {
            FileBody::Queries(queries) => match queries.as_slice() {
                [decl] => decl,
                other => panic!(
                    "expected exactly one query declaration, got {}",
                    other.len()
                ),
            },
            FileBody::Branch(stmt) => panic!("{}", stmt.not_a_declaration_message()),
            FileBody::Commit(write) => panic!("{}", write.not_a_declaration_message()),
            FileBody::Load(stmt) => panic!("{}", stmt.not_a_declaration_message()),
            FileBody::Show(id) => panic!("`{}` is not a declaration", show_statement_name(*id)),
            FileBody::Explain(_) | FileBody::ExplainLoad(_) => {
                panic!("{EXPLAIN_NOT_A_DECLARATION}")
            }
        }
    }
}

/// A top-level branch statement: a control write, `branch list`, or a
/// control read that compares or previews branches (ADR 0030). Only a
/// control write changes a branch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BranchStmt {
    Write(BranchWrite),
    List,
    Read(BranchRead),
}

/// A branch control read: it changes no branch and publishes nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BranchRead {
    /// `branch diff <source> [into <target>]` or `branch diff <from> to <to>`,
    /// one page of net entity changes.
    Diff {
        sides: BranchDiffSides,
        page: DiffPageClause,
    },
    /// `branch merge-base <source> [into <target>]`.
    MergeBase {
        source: String,
        into: Option<String>,
    },
    /// `branch merge <source> [into <target>] dry run`: the merge decided,
    /// nothing written.
    MergeDryRun {
        source: String,
        into: Option<String>,
    },
}

/// The two sides of `branch diff`. `into` is `None` when unspelled.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BranchDiffSides {
    /// What `source` changed since its merge base with `into`.
    Branch {
        source: String,
        into: Option<String>,
    },
    /// The net change from `from` to `to`, each a branch or a commit id.
    Between { from: String, to: String },
}

/// The paging clauses of `branch diff`: `after page "<token>"` continues a
/// previous answer, `limit <n>` bounds the page's changes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DiffPageClause {
    pub after_page: Option<String>,
    pub limit: Option<usize>,
}

impl BranchRead {
    /// The read's leading words.
    pub fn statement_name(&self) -> &'static str {
        match self {
            BranchRead::Diff { .. } => "branch diff",
            BranchRead::MergeBase { .. } => "branch merge-base",
            BranchRead::MergeDryRun { .. } => "branch merge dry run",
        }
    }
}

/// A control write: `branch create <name> [from <parent> | from commit "<id>"]`,
/// `branch delete <name>`, or `branch merge <source> [into <target>] [as commit]`.
/// `from` and `into` are `None` when unspelled; no default is filled here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BranchWrite {
    Create {
        name: String,
        from: Option<BranchCreateFrom>,
    },
    Delete {
        name: String,
    },
    Merge {
        source: String,
        into: Option<String>,
        /// `as commit`: the merge result is an unpublished commit.
        as_commit: bool,
    },
}

/// Where `branch create` starts the new branch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BranchCreateFrom {
    /// `from <parent>`: the new branch starts at the parent's head.
    Branch(String),
    /// `from commit "<id>"`: the new branch starts at that published graph
    /// commit.
    Commit(String),
}

impl BranchWrite {
    /// The write's two keywords, `branch create` through `branch merge`.
    pub fn statement_name(&self) -> &'static str {
        match self {
            BranchWrite::Create { .. } => "branch create",
            BranchWrite::Delete { .. } => "branch delete",
            BranchWrite::Merge { .. } => "branch merge",
        }
    }
}

impl BranchStmt {
    /// `true` only for a control write.
    pub fn is_write(&self) -> bool {
        matches!(self, BranchStmt::Write(_))
    }

    /// The statement's leading words, `branch create` through `branch diff`.
    pub fn statement_name(&self) -> &'static str {
        match self {
            BranchStmt::Write(write) => write.statement_name(),
            BranchStmt::List => "branch list",
            BranchStmt::Read(read) => read.statement_name(),
        }
    }

    /// Refusal text for a consumer that expected `query` declarations.
    pub fn not_a_declaration_message(&self) -> String {
        format!(
            "`{}` is a branch statement, not a query declaration",
            self.statement_name()
        )
    }
}

#[derive(Debug, Clone)]
pub struct QueryDecl {
    pub name: String,
    pub description: Option<String>,
    pub instruction: Option<String>,
    pub params: Vec<Param>,
    pub match_clause: Vec<Clause>,
    pub return_clause: Vec<Projection>,
    /// `return distinct { … }`: one row per distinct projected tuple.
    pub distinct: bool,
    pub order_clause: Vec<Ordering>,
    pub limit: Option<u64>,
    pub mutations: Vec<Statement<Mutation>>,
    /// The clause before the body. Only `Publish` on a read declaration (the
    /// parser refuses the other two there).
    pub write_mode: MutationWriteMode,
}

/// Where a mutation's result goes: the branch head (`Publish`), an
/// unpublished commit (`as commit`), or an unattached snapshot
/// (`as unattached branch [on <base>]`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MutationWriteMode {
    Publish,
    AsCommit,
    Unattached { base: Option<UnattachedBase> },
}

/// The `on` operand of `as unattached branch`: the base snapshot's id as a
/// quoted literal, or the name (without `$`) of a `String` parameter that
/// carries it per invocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnattachedBase {
    Literal(String),
    Param(String),
}

#[derive(Debug, Clone)]
pub struct Param {
    pub name: String,
    pub type_name: String,
    pub nullable: bool,
}

#[derive(Debug, Clone)]
pub enum Clause {
    Binding(Binding),
    Traversal(Traversal),
    /// A condition the type checker proves Boolean: a comparison today, any
    /// Boolean expression once the grammar admits one.
    Filter(Expr),
    Subquery(Subquery),
}

/// A correlated block: `not { … }`, `exists { … }`, `count { … } > 2`,
/// `sum($m.size) { … } > 100`. The block's clauses match per outer row; the
/// aggregate over those matches is compared with `right`.
#[derive(Debug, Clone)]
pub struct Subquery {
    /// The surface spelling, for error messages.
    pub keyword: BlockKeyword,
    pub clauses: Vec<Clause>,
    pub func: AggFunc,
    /// `None` counts the matched rows (`not`, `exists`, `count { … }`).
    pub arg: Option<Expr>,
    pub op: CompOp,
    pub right: Expr,
}

impl Subquery {
    /// `not { … }`: `count = 0`.
    pub fn not_block(clauses: Vec<Clause>) -> Self {
        Self::row_count(BlockKeyword::Not, clauses, CompOp::Eq)
    }

    /// `exists { … }`: `count > 0`.
    pub fn exists_block(clauses: Vec<Clause>) -> Self {
        Self::row_count(BlockKeyword::Exists, clauses, CompOp::Gt)
    }

    fn row_count(keyword: BlockKeyword, clauses: Vec<Clause>, op: CompOp) -> Self {
        Self {
            keyword,
            clauses,
            func: AggFunc::Count,
            arg: None,
            op,
            right: Expr::Literal(Literal::Integer(0)),
        }
    }

    /// The block as an error message names it: `negation`, `exists`, `count`, `sum`, …
    pub fn block_name(&self) -> String {
        match self.keyword {
            BlockKeyword::Not => "negation".to_string(),
            BlockKeyword::Exists => "exists".to_string(),
            BlockKeyword::Aggregate => self.func.to_string(),
        }
    }
}

/// How a correlated block was spelled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlockKeyword {
    Not,
    Exists,
    /// `count`, `sum`, `avg`, `min` or `max`, followed by a comparison.
    Aggregate,
}

#[derive(Debug, Clone)]
pub struct Binding {
    pub variable: String,
    pub type_name: String,
    pub prop_matches: Vec<PropMatch>,
}

/// `{ name: "x" }` inside a binding: `value` is a constant, a `Literal`, a
/// `Variable` naming a declared parameter, or `Now`.
#[derive(Debug, Clone)]
pub struct PropMatch {
    pub prop_name: String,
    pub value: Expr,
}

#[derive(Debug, Clone)]
pub struct Traversal {
    pub src: String,
    pub selector: EdgeSelector,
    pub dst: String,
    pub min_hops: u32,
    pub max_hops: Option<u32>,
    /// `$a <edge> $b` — match the edge in either direction (set semantics;
    /// same-endpoint-type edges only, enforced at typecheck).
    pub undirected: bool,
    /// Optional name for the matched edge (`$p $w:knows $f`), making the
    /// edge's own properties addressable as `$w.<prop>`.
    pub edge_binding: Option<String>,
}

/// The source spelling of the edge types a traversal selects.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EdgeSelector {
    Named(String),
    Alternation(Vec<String>),
    Wildcard,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CompOp {
    Eq,
    Ne,
    Gt,
    Lt,
    Ge,
    Le,
    /// The parser emits `Contains` for the `contains` keyword; typecheck
    /// accepts a list left operand (membership) or a scalar String left
    /// operand (substring), and lowering resolves the String form to
    /// `StringContains` so downstream consumers never re-derive types.
    Contains,
    /// Exact, case-sensitive prefix match on a scalar String property.
    StartsWith,
    /// Exact, case-sensitive substring match on a scalar String property.
    /// Never produced by the parser — lowering resolves it from `Contains`.
    StringContains,
}

impl std::fmt::Display for CompOp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Eq => write!(f, "="),
            Self::Ne => write!(f, "!="),
            Self::Gt => write!(f, ">"),
            Self::Lt => write!(f, "<"),
            Self::Ge => write!(f, ">="),
            Self::Le => write!(f, "<="),
            Self::Contains | Self::StringContains => write!(f, "contains"),
            Self::StartsWith => write!(f, "starts_with"),
        }
    }
}

/// The operator of an [`Expr::Binary`] node: a comparison, or a Boolean
/// combination of two Boolean operands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BinaryOp {
    Compare(CompOp),
    And,
    Or,
}

impl std::fmt::Display for BinaryOp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Compare(op) => write!(f, "{op}"),
            Self::And => f.write_str("and"),
            Self::Or => f.write_str("or"),
        }
    }
}

/// One expression type for every clause; the clause's type check decides
/// which node kinds it admits. Two trees are equal node by node, `Literal`
/// by its own rule.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Expr {
    Now,
    PropAccess {
        variable: String,
        property: String,
    },
    Nearest {
        variable: String,
        property: String,
        query: Box<Expr>,
    },
    Search {
        field: Box<Expr>,
        query: Box<Expr>,
    },
    Fuzzy {
        field: Box<Expr>,
        query: Box<Expr>,
        max_edits: Option<Box<Expr>>,
    },
    MatchText {
        field: Box<Expr>,
        query: Box<Expr>,
    },
    Bm25 {
        field: Box<Expr>,
        query: Box<Expr>,
    },
    Rrf {
        primary: Box<Expr>,
        secondary: Box<Expr>,
        k: Option<Box<Expr>>,
    },
    Variable(String),
    Literal(Literal),
    Aggregate {
        func: AggFunc,
        /// `count(distinct …)`: distinct nodes by identity, or distinct
        /// non-null values; only `count` takes it (T57).
        distinct: bool,
        arg: Box<Expr>,
    },
    AliasRef(String),
    Binary {
        left: Box<Expr>,
        op: BinaryOp,
        right: Box<Expr>,
    },
    Not(Box<Expr>),
    IsNull {
        expr: Box<Expr>,
        negated: bool,
    },
    /// `needle in list`: list membership with the list on the right. Lowered
    /// to `list contains needle`, so the IR carries no `in`.
    In {
        needle: Box<Expr>,
        list: Box<Expr>,
    },
}

impl Expr {
    pub fn comparison(left: Expr, op: CompOp, right: Expr) -> Self {
        Expr::Binary {
            left: Box::new(left),
            op: BinaryOp::Compare(op),
            right: Box::new(right),
        }
    }

    /// The operands and operator of a comparison-rooted expression; `None`
    /// for every other node.
    pub fn comparison_parts(&self) -> Option<(&Expr, CompOp, &Expr)> {
        match self {
            Expr::Binary {
                left,
                op: BinaryOp::Compare(op),
                right,
            } => Some((left, *op, right)),
            _ => None,
        }
    }

    /// The top-level `and` chain as its conjuncts, in written order; an
    /// `or`, a `not` or a comparison is one conjunct.
    pub fn conjuncts(&self) -> Vec<&Expr> {
        match self {
            Expr::Binary {
                left,
                op: BinaryOp::And,
                right,
            } => {
                let mut conjuncts = left.conjuncts();
                conjuncts.extend(right.conjuncts());
                conjuncts
            }
            other => vec![other],
        }
    }

    /// Whether `self` is a `search`, `fuzzy` or `match_text` call.
    pub fn is_search_call(&self) -> bool {
        matches!(
            self,
            Expr::Search { .. } | Expr::Fuzzy { .. } | Expr::MatchText { .. }
        )
    }

    /// Whether `self` is a search predicate in the one shape it lowers to:
    /// a bare search call, or that call `= true`.
    pub fn is_search_predicate(&self) -> bool {
        self.is_search_call()
            || matches!(
                self.comparison_parts(),
                Some((call, CompOp::Eq, Expr::Literal(Literal::Bool(true)))) if call.is_search_call()
            )
    }

    /// The filter with every bare search call among its top-level conjuncts
    /// spelled `call = true`, so both spellings reach the type checker and the
    /// lowering as one shape.
    pub fn with_search_predicates_spelled(self) -> Expr {
        match self {
            call if call.is_search_call() => {
                Expr::comparison(call, CompOp::Eq, Expr::Literal(Literal::Bool(true)))
            }
            Expr::Binary {
                left,
                op: BinaryOp::And,
                right,
            } => Expr::Binary {
                left: Box::new(left.with_search_predicates_spelled()),
                op: BinaryOp::And,
                right: Box::new(right.with_search_predicates_spelled()),
            },
            other => other,
        }
    }
}

/// Binding strength of an expression's root, for printing with minimal
/// parentheses: `or` < `and` < `not` < comparison and null test < atom.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Precedence {
    Or,
    And,
    Not,
    Comparison,
    Atom,
}

impl Expr {
    fn precedence(&self) -> Precedence {
        match self {
            Expr::Binary {
                op: BinaryOp::Or, ..
            } => Precedence::Or,
            Expr::Binary {
                op: BinaryOp::And, ..
            } => Precedence::And,
            Expr::Not(_) => Precedence::Not,
            Expr::Binary {
                op: BinaryOp::Compare(_),
                ..
            }
            | Expr::IsNull { .. }
            | Expr::In { .. } => Precedence::Comparison,
            _ => Precedence::Atom,
        }
    }

    /// Print `self` as an operand of a node with `parent` precedence, in
    /// parentheses when it binds looser, when both are comparisons or null tests,
    /// or as the right operand of an `and`/`or` it repeats (left-nested prints bare).
    fn fmt_operand(
        &self,
        f: &mut std::fmt::Formatter<'_>,
        parent: Precedence,
        right_operand: bool,
    ) -> std::fmt::Result {
        let own = self.precedence();
        let parenthesized =
            own < parent || (own == parent && (parent == Precedence::Comparison || right_operand));
        if parenthesized {
            write!(f, "({self})")
        } else {
            write!(f, "{self}")
        }
    }
}

/// The expression as GQ text, the spelling the parser accepts, with a system
/// field as written (`$p.@id`) and the minimal parentheses (`fmt_operand`),
/// never the user's; the text an error quotes back.
impl std::fmt::Display for Expr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Expr::Binary { left, op, right } => {
                let precedence = self.precedence();
                left.fmt_operand(f, precedence, false)?;
                write!(f, " {op} ")?;
                right.fmt_operand(f, precedence, true)
            }
            Expr::Not(operand) => {
                f.write_str("not ")?;
                operand.fmt_operand(f, Precedence::Not, false)
            }
            Expr::IsNull { expr, negated } => {
                expr.fmt_operand(f, Precedence::Comparison, false)?;
                f.write_str(if *negated { " is not null" } else { " is null" })
            }
            Expr::In { needle, list } => {
                needle.fmt_operand(f, Precedence::Comparison, false)?;
                f.write_str(" in ")?;
                list.fmt_operand(f, Precedence::Comparison, true)
            }
            Expr::Now => f.write_str("now()"),
            Expr::PropAccess { variable, property } => write!(f, "${variable}.{property}"),
            Expr::Nearest {
                variable,
                property,
                query,
            } => write!(f, "nearest(${variable}.{property}, {query})"),
            Expr::Search { field, query } => write!(f, "search({field}, {query})"),
            Expr::Fuzzy {
                field,
                query,
                max_edits: None,
            } => write!(f, "fuzzy({field}, {query})"),
            Expr::Fuzzy {
                field,
                query,
                max_edits: Some(max_edits),
            } => write!(f, "fuzzy({field}, {query}, {max_edits})"),
            Expr::MatchText { field, query } => write!(f, "match_text({field}, {query})"),
            Expr::Bm25 { field, query } => write!(f, "bm25({field}, {query})"),
            Expr::Rrf {
                primary,
                secondary,
                k: None,
            } => write!(f, "rrf({primary}, {secondary})"),
            Expr::Rrf {
                primary,
                secondary,
                k: Some(k),
            } => write!(f, "rrf({primary}, {secondary}, {k})"),
            Expr::Variable(name) => write!(f, "${name}"),
            Expr::Literal(literal) => write!(f, "{literal}"),
            Expr::Aggregate {
                func,
                distinct: true,
                arg,
            } => write!(f, "{func}(distinct {arg})"),
            Expr::Aggregate {
                func,
                distinct: false,
                arg,
            } => write!(f, "{func}({arg})"),
            Expr::AliasRef(alias) => f.write_str(alias),
        }
    }
}

/// Lance's search output columns, appended under the target's prefix
/// (`{var}._distance` for `nearest`, `{var}._score` for `bm25`) and reserved
/// by `schema::is_reserved_search_output_column`.
pub const DISTANCE_COLUMN: &str = "_distance";
/// See [`DISTANCE_COLUMN`].
pub const SCORE_COLUMN: &str = "_score";
/// The fused score `RankFuse` appends under the primary arm's binding
/// (`{var}._rrf`, ADR 0047 §One total order), reserved like the two above.
pub const RRF_COLUMN: &str = "_rrf";

impl Expr {
    /// The `(binding, column)` a projected rank expression reads: the score
    /// the executed retrieval wrote for that binding (ADR 0047 §Metric
    /// projection); an `rrf()` reads the fused score under its primary arm's
    /// binding. `None` for every expression that is not a rank expression
    /// over a property.
    pub fn score_column(&self) -> Option<(&str, &'static str)> {
        match self {
            Expr::Nearest { variable, .. } => Some((variable, DISTANCE_COLUMN)),
            Expr::Bm25 { field, .. } => match field.as_ref() {
                Expr::PropAccess { variable, .. } => Some((variable, SCORE_COLUMN)),
                _ => None,
            },
            Expr::Rrf { primary, .. } => primary
                .score_column()
                .map(|(variable, _)| (variable, RRF_COLUMN)),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AggFunc {
    Count,
    Sum,
    Avg,
    Min,
    Max,
}

impl AggFunc {
    /// The result scalar for an accepted argument; position determines nullability.
    pub fn result_type(self, arg: &ExprType) -> Option<ScalarType> {
        if matches!(arg, ExprType::Value { scalar: ScalarType::Vector(dim), .. }
            if *dim == 0 || i32::try_from(*dim).is_err())
        {
            return None;
        }
        match (self, arg) {
            (Self::Count, _) => Some(ScalarType::I64),
            (
                Self::Sum | Self::Avg,
                ExprType::Value {
                    scalar,
                    list: false,
                    nullable: _,
                },
            ) => scalar.is_numeric().then_some(ScalarType::F64),
            (
                Self::Min | Self::Max,
                ExprType::Value {
                    scalar,
                    list: false,
                    nullable: _,
                },
            ) => scalar.is_orderable().then_some(*scalar),
            (
                Self::Sum | Self::Avg | Self::Min | Self::Max,
                ExprType::Value {
                    scalar: _,
                    list: true,
                    nullable: _,
                }
                | ExprType::Node { type_name: _ }
                | ExprType::ExactInteger { .. },
            ) => None,
        }
    }
}

impl std::fmt::Display for AggFunc {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Count => write!(f, "count"),
            Self::Sum => write!(f, "sum"),
            Self::Avg => write!(f, "avg"),
            Self::Min => write!(f, "min"),
            Self::Max => write!(f, "max"),
        }
    }
}

#[derive(Debug, Clone)]
pub enum Literal {
    Null,
    String(String),
    /// An integer value, exact for every declared integer type: `I32`, `I64`,
    /// `U32` and `U64` share the one spelling, and a value is narrowed only at
    /// a typed boundary, from the declared type.
    Integer(i128),
    Float(f64),
    Bool(bool),
    Date(String),
    DateTime(String),
    List(Vec<Literal>),
}

/// Equality and hashing by value, with `Float` compared through
/// `f64::to_bits`: `0.0` and `-0.0` are distinct and `NaN` equals itself, so
/// the derived `Eq` and `Hash` of every expression type hold.
impl PartialEq for Literal {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Literal::Null, Literal::Null) => true,
            (Literal::String(a), Literal::String(b)) => a == b,
            (Literal::Integer(a), Literal::Integer(b)) => a == b,
            (Literal::Float(a), Literal::Float(b)) => a.to_bits() == b.to_bits(),
            (Literal::Bool(a), Literal::Bool(b)) => a == b,
            (Literal::Date(a), Literal::Date(b)) => a == b,
            (Literal::DateTime(a), Literal::DateTime(b)) => a == b,
            (Literal::List(a), Literal::List(b)) => a == b,
            _ => false,
        }
    }
}

impl Eq for Literal {}

impl std::hash::Hash for Literal {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        std::mem::discriminant(self).hash(state);
        match self {
            Literal::Null => {}
            Literal::String(text) | Literal::Date(text) | Literal::DateTime(text) => {
                text.hash(state)
            }
            Literal::Integer(value) => value.hash(state),
            Literal::Float(value) => value.to_bits().hash(state),
            Literal::Bool(value) => value.hash(state),
            Literal::List(items) => items.hash(state),
        }
    }
}

/// The literal as explain text. It is the spelling the parser accepts except
/// for `null` and a non-finite float, which GQ has no literal for. A float
/// prints in fixed notation with a decimal point.
impl std::fmt::Display for Literal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Literal::Null => f.write_str("null"),
            Literal::String(text) => write_gq_string(f, text),
            Literal::Integer(value) => write!(f, "{value}"),
            Literal::Float(value) => {
                let text = value.to_string();
                f.write_str(&text)?;
                if value.is_finite() && !text.contains('.') {
                    f.write_str(".0")?;
                }
                Ok(())
            }
            Literal::Bool(value) => write!(f, "{value}"),
            Literal::Date(text) => {
                f.write_str("date(")?;
                write_gq_string(f, text)?;
                f.write_str(")")
            }
            Literal::DateTime(text) => {
                f.write_str("datetime(")?;
                write_gq_string(f, text)?;
                f.write_str(")")
            }
            Literal::List(items) => {
                f.write_str("[")?;
                for (index, item) in items.iter().enumerate() {
                    if index > 0 {
                        f.write_str(", ")?;
                    }
                    write!(f, "{item}")?;
                }
                f.write_str("]")
            }
        }
    }
}

/// A GQ string literal: double-quoted, with the escapes
/// [`crate::error::decode_string_literal`] decodes (`\"`, `\\`, `\n`, `\r`,
/// `\t`), so the text stays on one line.
fn write_gq_string(f: &mut std::fmt::Formatter<'_>, text: &str) -> std::fmt::Result {
    f.write_char('"')?;
    for character in text.chars() {
        match character {
            '"' => f.write_str("\\\"")?,
            '\\' => f.write_str("\\\\")?,
            '\n' => f.write_str("\\n")?,
            '\r' => f.write_str("\\r")?,
            '\t' => f.write_str("\\t")?,
            other => f.write_char(other)?,
        }
    }
    f.write_char('"')
}

#[derive(Debug, Clone)]
pub struct Projection {
    pub expr: Expr,
    pub alias: Option<String>,
}

#[derive(Debug, Clone)]
pub struct Ordering {
    pub expr: Expr,
    pub descending: bool,
    /// Whether the query wrote `asc` or `desc` after the key; a bare key
    /// reads as ascending, a bare rank key as the rank's own direction.
    pub explicit: bool,
}

#[derive(Debug, Clone)]
pub enum Mutation {
    Insert(InsertMutation),
    Update(UpdateMutation),
    Delete(DeleteMutation),
    Link(LinkMutation),
    Unlink(UnlinkMutation),
    Relink(RelinkMutation),
}

/// One statement of a mutation, as written, checked or lowered, and the number
/// of rows it may address.
#[derive(Debug, Clone)]
pub struct Statement<Op> {
    pub op: Op,
    pub expect: ExpectRows,
}

impl<Op> From<Op> for Statement<Op> {
    fn from(op: Op) -> Self {
        Self {
            op,
            expect: ExpectRows::default(),
        }
    }
}

/// How many distinct rows a statement must address: `count`, and at most
/// `max` of them. No bound contradicts another, so every value can be met.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct ExpectRows {
    pub count: RowCount,
    pub max: Option<NonZeroU64>,
}

/// The named row counts of an [`ExpectRows`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum RowCount {
    /// Exactly one.
    One,
    /// None or one.
    Optional,
    /// At least one.
    Some,
    /// Any number.
    #[default]
    Many,
}

impl ExpectRows {
    pub fn new(count: RowCount) -> Self {
        Self { count, max: None }
    }

    pub fn at_most(self, max: NonZeroU64) -> Self {
        Self {
            max: Some(max),
            ..self
        }
    }

    pub fn admits(self, rows: u64) -> bool {
        let named = match self.count {
            RowCount::One => rows == 1,
            RowCount::Optional => rows <= 1,
            RowCount::Some => rows >= 1,
            RowCount::Many => true,
        };
        named && self.max.is_none_or(|max| rows <= max.get())
    }
}

impl std::fmt::Display for ExpectRows {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self.count {
            RowCount::One => "exactly one row",
            RowCount::Optional => "at most one row",
            RowCount::Some => "at least one row",
            RowCount::Many => "any number of rows",
        })?;
        match self.max {
            Some(max) => write!(f, ", no more than {max}"),
            None => Ok(()),
        }
    }
}

/// The namespace a mutation target names with `node:` or `edge:`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MutationKind {
    Node,
    Edge,
}

/// The intent of a row write. Only `insert` admits an unkeyed target.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum InsertMode {
    /// Refuse an existing key.
    Insert,
    /// Preserve omitted properties on a match, require a complete row on a miss.
    Upsert,
    /// Supply a complete row whether or not the key exists.
    Replace,
}

impl InsertMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Insert => "insert",
            Self::Upsert => "upsert",
            Self::Replace => "replace",
        }
    }
}

#[derive(Debug, Clone)]
pub struct InsertMutation {
    pub mode: InsertMode,
    pub kind: Option<MutationKind>,
    pub type_name: String,
    pub assignments: Vec<MutationAssignment>,
}

/// `update T set { … } where <predicate>`. The predicate names the target's
/// properties as `Expr::PropAccess { variable: <type name>, property }`
/// (the parser spells a bare `name` that way; see [`Expr::mutation_property`]).
#[derive(Debug, Clone)]
pub struct UpdateMutation {
    pub kind: Option<MutationKind>,
    pub type_name: String,
    pub assignments: Vec<MutationAssignment>,
    pub predicate: Expr,
}

/// `delete T where <predicate>`, the predicate shaped as in [`UpdateMutation`].
#[derive(Debug, Clone)]
pub struct DeleteMutation {
    pub kind: Option<MutationKind>,
    pub type_name: String,
    pub predicate: Expr,
}

/// `property: value` in a mutation. As in [`PropMatch`], `value` is a constant.
#[derive(Debug, Clone)]
pub struct MutationAssignment {
    pub property: String,
    pub value: Expr,
}

/// One node an edge statement names: its id, or every property of its type's
/// `@key`, each with a constant.
#[derive(Debug, Clone)]
pub enum NodeRef {
    Id(Expr),
    Key(Vec<MutationAssignment>),
}

/// Ensure one edge of `type_name` from `from` to `to`. An edge that is there
/// keeps its id and properties; otherwise one is created with `key` and
/// `on_create`. More than one match is refused.
///
/// `key` holds the non-endpoint properties of the type's `@key`, all of them.
/// On an unkeyed type it is empty and the directed pair is the match.
#[derive(Debug, Clone)]
pub struct LinkMutation {
    pub type_name: String,
    pub from: NodeRef,
    pub to: NodeRef,
    pub key: Vec<MutationAssignment>,
    pub on_create: Vec<MutationAssignment>,
}

/// Delete the edge a [`LinkMutation`] of the same `from`, `to` and `key`
/// would find. No match deletes nothing; more than one is refused.
#[derive(Debug, Clone)]
pub struct UnlinkMutation {
    pub type_name: String,
    pub from: NodeRef,
    pub to: NodeRef,
    pub key: Vec<MutationAssignment>,
}

/// An endpoint of an edge.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EdgeEnd {
    From,
    To,
}

/// Move the `end` of one edge to `now`, keeping its properties. The edge is
/// the one whose other end is `anchor` and, when given, whose moved end is
/// `was`. No match moves nothing; more than one is refused.
///
/// An unkeyed edge keeps its id. The id of a keyed edge is its `@key`, which
/// holds both endpoints, so a move gives it another.
#[derive(Debug, Clone)]
pub struct RelinkMutation {
    pub type_name: String,
    pub end: EdgeEnd,
    pub anchor: NodeRef,
    pub was: Option<NodeRef>,
    pub now: NodeRef,
    pub key: Vec<MutationAssignment>,
}

impl Expr {
    /// A bare property in a mutation `where`, bound to the mutation's target
    /// type: the type name stands where a read has a binding variable.
    pub fn mutation_property(type_name: &str, property: &str) -> Self {
        Expr::PropAccess {
            variable: type_name.to_string(),
            property: property.to_string(),
        }
    }
}
