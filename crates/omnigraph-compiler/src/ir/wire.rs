//! The core IR's interchange encoding: a checked read as JSON, for a reader
//! outside this process.
//!
//! The one reader today is the Lean specification of the core (`formal/`),
//! which decodes a [`CoreRead`] into its own mirror of [`Term`] and evaluates
//! it. A query is therefore written once, as GQ text, and reaches the
//! specification through this compiler's parser and type checker; nothing
//! transcribes a term by hand.
//!
//! The encoding follows the reader's derived decoders: a constructor without
//! fields is its name, a constructor with fields is `{"name": {field: …}}`, a
//! record is an object, a pair is a two-element array, and an absent optional
//! field is `null`. A float is its binary64 bit pattern, written in decimal
//! digits as a string.
//!
//! Every encoder below matches its type exhaustively, so a variant added to
//! the IR fails to compile here until it has an encoding. Each encoder also
//! declares its constructor and field names as data ([`SCHEMA`]), from the
//! same arms that write them; `formal/wire-schema.json` pins that table, and
//! the Lean side derives its own from its type declarations and is pinned
//! against the same file. A constructor or a field added on one side fails
//! that side's pin until the other side follows.

use serde_json::{Map, Value as Json};

use super::core::{
    Agg, Col, CoreRead, Count, LexicalQuery, RelTy, ScoreKind, ScoreQuery, Term, Ty,
};
use super::expr::{IRExpr, IROrdering, ScalarFunc, TermsMode};
use crate::query::syntax::ArithOp;
use crate::query::value::{AggFunc, BinaryOp, CompOp, Literal};
use crate::traversal::{EdgeMember, EdgeSelection};
use crate::types::{AggSignature, Direction, ExprType, PropType, ScalarType};
use crate::{check_datetime_literal, date_literal_days, datetime_literal_millis};

/// A value the encoding cannot carry: an integer outside 64 bits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unrepresentable(pub String);

impl std::fmt::Display for Unrepresentable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the wire encoding cannot carry {}", self.0)
    }
}

type R = Result<Json, Unrepresentable>;

/// One wire type: its name and each constructor's name and field names, in
/// declaration order. A record has the one constructor `mk`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WireType {
    pub name: &'static str,
    pub constructors: &'static [(&'static str, &'static [&'static str])],
}

/// A wire schema as JSON: `{type: {constructor: [field, …]}}`, the form
/// `formal/wire-schema.json` holds.
pub fn schema_json(types: &[WireType]) -> Json {
    Json::Object(
        types
            .iter()
            .map(|t| {
                let constructors = t
                    .constructors
                    .iter()
                    .map(|(name, fields)| {
                        let fields = fields.iter().map(|f| Json::String((*f).into())).collect();
                        ((*name).to_string(), Json::Array(fields))
                    })
                    .collect::<Map<_, _>>();
                (t.name.to_string(), Json::Object(constructors))
            })
            .collect(),
    )
}

/// A constructor's value: its name alone when it has no field.
pub fn constructor(name: &str, fields: Vec<(&str, Json)>) -> Json {
    if fields.is_empty() {
        return Json::String(name.into());
    }
    let mut outer = Map::new();
    outer.insert(name.into(), record(fields));
    Json::Object(outer)
}

/// A record's value.
pub fn record(fields: Vec<(&str, Json)>) -> Json {
    Json::Object(
        fields
            .into_iter()
            .map(|(k, v)| (k.to_string(), v))
            .collect(),
    )
}

/// An encoder of a sum type and its [`WireType`], from one list of arms:
/// `pattern => constructor { "field": value, … }`. The match has no wildcard
/// arm, so the compiler checks it covers the type.
#[macro_export]
macro_rules! wire_sum {
    (
        $(#[$doc:meta])*
        $vis:vis fn $encode:ident($value:ident: &$ty:ty) as $table:ident = $name:literal {
            $( $pattern:pat => $constructor:literal { $( $field:literal : $encoded:expr ),* $(,)? } ),+ $(,)?
        }
    ) => {
        $(#[$doc])*
        $vis const $table: $crate::ir::wire::WireType = $crate::ir::wire::WireType {
            name: $name,
            constructors: &[ $( ($constructor, &[ $( $field ),* ]) ),+ ],
        };

        $(#[$doc])*
        $vis fn $encode(
            $value: &$ty,
        ) -> Result<serde_json::Value, $crate::ir::wire::Unrepresentable> {
            Ok(match $value {
                $( $pattern => $crate::ir::wire::constructor(
                    $constructor,
                    vec![ $( ($field, $encoded) ),* ],
                ), )+
            })
        }
    };
}

/// An encoder of a record type and its [`WireType`], from one list of
/// fields.
#[macro_export]
macro_rules! wire_record {
    (
        $(#[$doc:meta])*
        $vis:vis fn $encode:ident($value:ident: &$ty:ty) as $table:ident = $name:literal {
            $( $field:literal : $encoded:expr ),+ $(,)?
        }
    ) => {
        $(#[$doc])*
        $vis const $table: $crate::ir::wire::WireType = $crate::ir::wire::WireType {
            name: $name,
            constructors: &[("mk", &[ $( $field ),+ ])],
        };

        $(#[$doc])*
        $vis fn $encode(
            $value: &$ty,
        ) -> Result<serde_json::Value, $crate::ir::wire::Unrepresentable> {
            Ok($crate::ir::wire::record(vec![ $( ($field, $encoded) ),+ ]))
        }
    };
}

/// The wire types this module encodes: everything a [`CoreRead`] holds.
pub const SCHEMA: &[WireType] = &[
    SCALAR_TYPE,
    PROP_TYPE,
    EXPR_TYPE,
    TY,
    COL,
    REL_TY,
    LITERAL,
    COMP_OP,
    ARITH_OP,
    BINARY_OP,
    AGG_FUNC,
    AGG_SIGNATURE,
    TERMS_MODE,
    SCALAR_FUNC,
    EXPR,
    DIRECTION,
    EDGE_MEMBER,
    EDGE_SELECTION,
    AGG,
    COUNT,
    ORDER_KEY,
    SCORE_KIND,
    LEXICAL_QUERY,
    SCORE_QUERY,
    TERM,
    READ,
];

// ------------------------------------------------------------------ leaves

fn string(s: &str) -> Json {
    Json::String(s.into())
}

fn flag(b: bool) -> Json {
    Json::Bool(b)
}

fn natural(n: u64) -> Json {
    Json::Number(n.into())
}

/// A float as its binary64 bit pattern, in decimal digits: a 64-bit pattern
/// as a JSON number would pass through readers that hold numbers as
/// binary64 and lose its low bits.
pub fn float_bits(f: f64) -> Json {
    Json::String(f.to_bits().to_string())
}

/// An exact integer, within 64 bits.
pub fn integer(i: i128) -> R {
    if let Ok(i) = i64::try_from(i) {
        Ok(Json::Number(i.into()))
    } else if let Ok(u) = u64::try_from(i) {
        Ok(Json::Number(u.into()))
    } else {
        Err(Unrepresentable(format!(
            "the integer {i}, which is outside 64 bits"
        )))
    }
}

fn optional<T>(value: Option<&T>, encode: impl FnOnce(&T) -> R) -> R {
    value.map_or(Ok(Json::Null), encode)
}

fn list<T>(items: &[T], encode: impl Fn(&T) -> R) -> R {
    Ok(Json::Array(
        items.iter().map(encode).collect::<Result<_, _>>()?,
    ))
}

fn strings(items: &[String]) -> Json {
    Json::Array(items.iter().map(|s| string(s)).collect())
}

/// `(name, value)` pairs, each a two-element array.
fn named<T>(items: &[(String, T)], encode: impl Fn(&T) -> R) -> R {
    list(items, |(name, value)| {
        Ok(Json::Array(vec![string(name), encode(value)?]))
    })
}

// ------------------------------------------------------------------- types

wire_sum! {
    /// A scalar type.
    pub fn scalar_type(scalar: &ScalarType) as SCALAR_TYPE = "ScalarType" {
        ScalarType::String => "string" {},
        ScalarType::Bool => "bool" {},
        ScalarType::I32 => "i32" {},
        ScalarType::I64 => "i64" {},
        ScalarType::U32 => "u32" {},
        ScalarType::U64 => "u64" {},
        ScalarType::F32 => "f32" {},
        ScalarType::F64 => "f64" {},
        ScalarType::Date => "date" {},
        ScalarType::DateTime => "dateTime" {},
        ScalarType::Vector(dim) => "vector" { "dim": natural(u64::from(*dim)) },
        ScalarType::Blob => "blob" {},
    }
}

wire_record! {
    /// A property's or a parameter's declared type.
    pub fn prop_type(prop: &PropType) as PROP_TYPE = "PropType" {
        "scalar": scalar_type(&prop.scalar)?,
        "nullable": flag(prop.nullable),
        "list": flag(prop.list),
        "enumValues": prop.enum_values.as_deref().map_or(Json::Null, strings),
    }
}

wire_sum! {
    /// An expression's value type.
    pub fn expr_type(ty: &ExprType) as EXPR_TYPE = "ExprType" {
        ExprType::Value { scalar, list, nullable } => "value" {
            "scalar": scalar_type(scalar)?,
            "list": flag(*list),
            "nullable": flag(*nullable),
        },
        ExprType::Node { type_name, nullable } => "node" {
            "typeName": string(type_name),
            "nullable": flag(*nullable),
        },
        ExprType::Edge { type_name, nullable } => "edge" {
            "typeName": string(type_name),
            "nullable": flag(*nullable),
        },
        ExprType::ExactInteger { list, nullable } => "exactInteger" {
            "list": flag(*list),
            "nullable": flag(*nullable),
        },
    }
}

wire_sum! {
    /// A column's type.
    pub fn ty(ty: &Ty) as TY = "Ty" {
        Ty::Value(prop) => "value" { "prop": prop_type(prop)? },
        Ty::Node { type_name, nullable } => "node" {
            "typeName": string(type_name),
            "nullable": flag(*nullable),
        },
        Ty::Edge { type_name, nullable } => "edge" {
            "typeName": string(type_name),
            "nullable": flag(*nullable),
        },
    }
}

wire_record! {
    /// One named column of a relation.
    pub fn col(col: &Col) as COL = "Col" {
        "name": string(&col.name),
        "ty": ty(&col.ty)?,
    }
}

wire_record! {
    /// A relation's columns.
    pub fn rel_ty(rel: &RelTy) as REL_TY = "RelTy" {
        "cols": list(&rel.cols, col)?,
    }
}

// --------------------------------------------------------------- expressions

/// The instant a `DateTime` spelling names, to the millisecond: `None` for
/// one the compiler's parse refuses or that carries a finer precision.
fn instant_millis(text: &str) -> Option<i64> {
    check_datetime_literal(text)
        .and_then(|()| datetime_literal_millis(text))
        .ok()
}

wire_sum! {
    /// A written constant, as written: nothing here judges it against a
    /// type. A `Date` and a `DateTime` are encoded as the instant the
    /// compiler's one parse reads from the spelling, and as no instant
    /// (`null`) where that parse refuses it, which only a caller's argument
    /// can be: the type checker admits no such literal in a term.
    pub fn literal(literal: &Literal) as LITERAL = "Literal" {
        Literal::Null => "null" {},
        Literal::String(value) => "string" { "value": string(value) },
        Literal::Integer(value) => "integer" { "value": integer(*value)? },
        Literal::Float(value) => "float" { "bits": float_bits(*value) },
        Literal::Bool(value) => "bool" { "value": flag(*value) },
        Literal::Date(text) => "date" {
            "days": date_literal_days(text).map_or(Json::Null, |days| Json::Number(days.into())),
        },
        Literal::DateTime(text) => "dateTime" {
            "millis": instant_millis(text).map_or(Json::Null, |millis| Json::Number(millis.into())),
        },
        Literal::List(items) => "list" { "items": list(items, self::literal)? },
    }
}

wire_sum! {
    /// A comparison operator.
    pub fn comp_op(op: &CompOp) as COMP_OP = "CompOp" {
        CompOp::Eq => "eq" {},
        CompOp::Ne => "ne" {},
        CompOp::Gt => "gt" {},
        CompOp::Lt => "lt" {},
        CompOp::Ge => "ge" {},
        CompOp::Le => "le" {},
        CompOp::Contains => "contains" {},
        CompOp::StartsWith => "startsWith" {},
        CompOp::StringContains => "stringContains" {},
    }
}

wire_sum! {
    /// An arithmetic operator.
    pub fn arith_op(op: &ArithOp) as ARITH_OP = "ArithOp" {
        ArithOp::Add => "add" {},
        ArithOp::Sub => "sub" {},
        ArithOp::Mul => "mul" {},
        ArithOp::Div => "div" {},
        ArithOp::Rem => "rem" {},
    }
}

wire_sum! {
    /// A binary expression's operator.
    pub fn binary_op(op: &BinaryOp) as BINARY_OP = "BinaryOp" {
        BinaryOp::Compare(op) => "compare" { "op": comp_op(op)? },
        BinaryOp::And => "and" {},
        BinaryOp::Or => "or" {},
        BinaryOp::Arith(op) => "arith" { "op": arith_op(op)? },
    }
}

wire_sum! {
    /// An aggregate function.
    pub fn agg_func(func: &AggFunc) as AGG_FUNC = "AggFunc" {
        AggFunc::Count => "count" {},
        AggFunc::Sum => "sum" {},
        AggFunc::Avg => "avg" {},
        AggFunc::Min => "min" {},
        AggFunc::Max => "max" {},
        AggFunc::Collect => "collect" {},
        AggFunc::Stddev => "stddev" {},
        AggFunc::Percentile => "percentile" {},
    }
}

wire_record! {
    /// An aggregate call's argument and result types.
    pub fn agg_signature(signature: &AggSignature) as AGG_SIGNATURE = "AggSignature" {
        "arg": expr_type(&signature.arg)?,
        "result": expr_type(&signature.result)?,
    }
}

wire_sum! {
    /// A lexical query's mode.
    pub fn terms_mode(mode: &TermsMode) as TERMS_MODE = "TermsMode" {
        TermsMode::All => "all" {},
        TermsMode::Any => "any" {},
    }
}

wire_sum! {
    /// A scalar registry row.
    pub fn scalar_func(func: &ScalarFunc) as SCALAR_FUNC = "ScalarFunc" {
        ScalarFunc::If => "ifElse" {},
        ScalarFunc::Coalesce => "coalesce" {},
        ScalarFunc::Concat => "concat" {},
        ScalarFunc::MatchTerms { mode } => "matchTerms" { "mode": terms_mode(mode)? },
        ScalarFunc::List => "list" {},
        ScalarFunc::Lower => "lower" {},
        ScalarFunc::Upper => "upper" {},
        ScalarFunc::Trim => "trim" {},
        ScalarFunc::LTrim => "ltrim" {},
        ScalarFunc::RTrim => "rtrim" {},
        ScalarFunc::Length => "length" {},
        ScalarFunc::Left => "left" {},
        ScalarFunc::Right => "right" {},
        ScalarFunc::Substring => "substring" {},
        ScalarFunc::Abs => "abs" {},
        ScalarFunc::Floor => "floor" {},
        ScalarFunc::Ceil => "ceil" {},
        ScalarFunc::Round => "round" {},
        ScalarFunc::Sqrt => "sqrt" {},
        ScalarFunc::Exp => "exp" {},
        ScalarFunc::Ln => "ln" {},
        ScalarFunc::Log10 => "log10" {},
        ScalarFunc::Power => "power" {},
        ScalarFunc::Size => "size" {},
        ScalarFunc::Cast => "cast" {},
    }
}

/// A bound expression. Deep expressions are encoded on a growing stack, as
/// the compiler walks them.
pub fn expr(e: &IRExpr) -> R {
    crate::stack::deep(|| expr_node(e))
}

wire_sum! {
    /// One node of a bound expression.
    fn expr_node(e: &IRExpr) as EXPR = "Expr" {
        IRExpr::PropAccess { variable, property, ty } => "propAccess" {
            "var": string(variable),
            "property": string(property),
            "ty": expr_type(ty)?,
        },
        IRExpr::Nearest { variable, property, query, ty } => "nearest" {
            "var": string(variable),
            "property": string(property),
            "query": expr(query)?,
            "ty": expr_type(ty)?,
        },
        IRExpr::Variable(name, ty) => "varRef" { "name": string(name), "ty": expr_type(ty)? },
        IRExpr::Param(name, ty) => "param" { "name": string(name), "ty": expr_type(ty)? },
        IRExpr::Literal(value, ty) => "literal" {
            "value": literal(value)?,
            "ty": expr_type(ty)?,
        },
        IRExpr::Aggregate { func, distinct, arg, fraction, signature } => "aggregate" {
            "func": agg_func(func)?,
            "distinct": flag(*distinct),
            "arg": expr(arg)?,
            "fraction": optional(fraction.as_deref(), expr)?,
            "signature": agg_signature(signature)?,
        },
        IRExpr::AliasRef(name, ty) => "aliasRef" { "name": string(name), "ty": expr_type(ty)? },
        IRExpr::Binary { left, op, right, ty } => "binary" {
            "left": expr(left)?,
            "op": binary_op(op)?,
            "right": expr(right)?,
            "ty": expr_type(ty)?,
        },
        IRExpr::Not(inner, ty) => "not" { "expr": expr(inner)?, "ty": expr_type(ty)? },
        IRExpr::Cast { expr: inner, ty } => "cast" { "expr": expr(inner)?, "ty": expr_type(ty)? },
        IRExpr::IsNull { expr: inner, negated, ty } => "isNull" {
            "expr": expr(inner)?,
            "negated": flag(*negated),
            "ty": expr_type(ty)?,
        },
        IRExpr::Neg { expr: inner, ty } => "neg" { "expr": expr(inner)?, "ty": expr_type(ty)? },
        IRExpr::Call { func, args, ty } => "call" {
            "func": scalar_func(func)?,
            "args": list(args, expr)?,
            "ty": expr_type(ty)?,
        },
    }
}

// --------------------------------------------------------------------- terms

wire_sum! {
    /// An edge's direction from the row's source column.
    pub fn direction(direction: &Direction) as DIRECTION = "Direction" {
        Direction::Out => "outward" {},
        Direction::In => "inward" {},
        Direction::Both => "both" {},
    }
}

wire_record! {
    /// One member of an edge selector.
    pub fn edge_member(member: &EdgeMember) as EDGE_MEMBER = "EdgeMember" {
        "edgeType": string(&member.edge_type),
        "direction": direction(&member.direction)?,
    }
}

wire_sum! {
    /// An edge selector.
    pub fn edge_selection(selection: &EdgeSelection) as EDGE_SELECTION = "EdgeSelection" {
        EdgeSelection::Named(member) => "named" { "member": edge_member(member)? },
        EdgeSelection::Alternation(members) => "alternation" {
            "members": list(members, edge_member)?,
        },
        EdgeSelection::Wildcard(members) => "wildcard" {
            "members": list(members, edge_member)?,
        },
    }
}

wire_record! {
    /// One aggregate of a `Group`.
    pub fn agg(agg: &Agg) as AGG = "Agg" {
        "func": agg_func(&agg.func)?,
        "distinct": flag(agg.distinct),
        "arg": optional(agg.arg.as_ref(), expr)?,
        "fraction": optional(agg.fraction.as_ref(), expr)?,
        "ty": ty(&agg.ty)?,
    }
}

wire_sum! {
    /// A `Cut`'s or a window's row count.
    pub fn count(count: &Count) as COUNT = "Count" {
        Count::Literal(n) => "literal" { "n": natural(*n) },
        Count::Param(name) => "param" { "name": string(name) },
    }
}

wire_record! {
    /// One order key.
    pub fn order_key(key: &IROrdering) as ORDER_KEY = "OrderKey" {
        "expr": expr(&key.expr)?,
        "descending": flag(key.descending),
        "nullsFirst": key.nulls_first.map_or(Json::Null, flag),
    }
}

wire_sum! {
    /// A `Score`'s kind.
    pub fn score_kind(kind: &ScoreKind) as SCORE_KIND = "ScoreKind" {
        ScoreKind::Distance => "distance" {},
        ScoreKind::Bm25 => "bm25" {},
    }
}

wire_record! {
    /// The lexical query a `bm25` consumes.
    pub fn lexical_query(query: &LexicalQuery) as LEXICAL_QUERY = "LexicalQuery" {
        "text": expr(&query.text)?,
        "modeAll": flag(query.mode_all),
        "maxEdits": expr(&query.max_edits)?,
    }
}

wire_sum! {
    /// A `Score`'s query.
    pub fn score_query(query: &ScoreQuery) as SCORE_QUERY = "ScoreQuery" {
        ScoreQuery::Vector(query) => "vector" { "query": expr(query)? },
        ScoreQuery::Lexical(query) => "lexical" { "query": lexical_query(query)? },
    }
}

/// A core term. Deep terms are encoded on a growing stack, as the compiler
/// walks them; a subterm two parents share is written under each.
pub fn term(t: &Term) -> R {
    crate::stack::deep(|| term_node(t))
}

wire_sum! {
    /// One node of a core term.
    fn term_node(t: &Term) as TERM = "Term" {
        Term::Unit => "unit" {},
        Term::Env(cols) => "env" { "cols": list(cols, col)? },
        Term::Scan { var, ty: scanned } => "scan" { "var": string(var), "ty": ty(scanned)? },
        Term::Expand {
            input, src, dst, src_type, dst_type, edges, min_hops, max_hops, edge_var,
        } => "expand" {
            "input": term(input)?,
            "src": string(src),
            "dst": string(dst),
            "srcType": string(src_type),
            "dstType": string(dst_type),
            "edges": edge_selection(edges)?,
            "minHops": natural(u64::from(*min_hops)),
            "maxHops": max_hops.map_or(Json::Null, |n| natural(u64::from(n))),
            "edgeVar": edge_var.as_deref().map_or(Json::Null, string),
        },
        Term::Filter { input, pred, fails } => "filter" {
            "input": term(input)?,
            "pred": expr(pred)?,
            "fails": flag(*fails),
        },
        Term::Project { input, items, keep, fails } => "project" {
            "input": term(input)?,
            "items": named(items, expr)?,
            "keep": flag(*keep),
            "fails": flag(*fails),
        },
        Term::Group { input, keys, aggs } => "group" {
            "input": term(input)?,
            "keys": named(keys, expr)?,
            "aggs": named(aggs, agg)?,
        },
        Term::Correlate { outer, inner, fails } => "correlate" {
            "outer": term(outer)?,
            "inner": term(inner)?,
            "fails": flag(*fails),
        },
        Term::Union { left, right } => "union" { "left": term(left)?, "right": term(right)? },
        Term::Order { input, keys } => "order" {
            "input": term(input)?,
            "keys": list(keys, order_key)?,
        },
        Term::Cut { input, k } => "cut" { "input": term(input)?, "k": count(k)? },
        Term::Score { input, column, property, kind, query, out } => "score" {
            "input": term(input)?,
            "column": string(column),
            "property": string(property),
            "kind": score_kind(kind)?,
            "query": score_query(query)?,
            "out": string(out),
        },
        Term::ApproxTopK { input, column, property, query, k, recall, out } => "approxTopK" {
            "input": term(input)?,
            "column": string(column),
            "property": string(property),
            "query": expr(query)?,
            "k": count(k)?,
            "declaredRecall": recall.map_or(Json::Null, float_bits),
            "out": string(out),
        },
        Term::Fuse { arms, target, k, weights, out } => "fuse" {
            "arms": list(arms, term)?,
            "target": string(target),
            "k": count(k)?,
            "weights": Json::Array(weights.iter().copied().map(float_bits).collect()),
            "out": string(out),
        },
        Term::Fix { name, body, rounds, lattice } => "fix" {
            "name": string(name),
            "body": term(body)?,
            "rounds": rounds.map_or(Json::Null, natural),
            "lattice": strings(lattice),
        },
        Term::RecRef { name, ty: rel } => "recRef" { "name": string(name), "ty": rel_ty(rel)? },
        Term::Call { name, bindings, body } => "call" {
            "name": string(name),
            "bindings": named(bindings, expr)?,
            "body": term(body)?,
        },
    }
}

wire_record! {
    /// A checked read: what its evaluation depends on. The plan budget, the
    /// work charged so far and the made-up names' roles are the compiler's
    /// and the planner's, and are left out.
    pub fn read(read: &CoreRead) as READ = "Read" {
        "name": string(&read.name),
        "params": named(&read.params, prop_type)?,
        "defaults": named(&read.defaults, literal)?,
        "term": term(&read.term)?,
        "result": rel_ty(&read.result)?,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The pinned schema: every wire type's constructors and fields.
    const PINNED: &str = include_str!("../../../../formal/wire-schema.json");

    /// The constructor and field names this module writes are the ones
    /// `formal/wire-schema.json` pins, which the Lean mirror is pinned
    /// against too. A red pin after an IR change means the Lean `Term` has
    /// not followed: change `formal/GQ/Spec/Term.lean`, then regenerate the
    /// file from the Lean side (`formal/README.md`).
    #[test]
    fn the_core_export_writes_the_pinned_constructor_sets() {
        let pinned: Json = serde_json::from_str(PINNED).expect("wire-schema.json parses");
        let Json::Object(written) = schema_json(SCHEMA) else {
            unreachable!()
        };
        for (name, constructors) in written {
            assert_eq!(
                pinned.get(&name),
                Some(&constructors),
                "wire type `{name}` differs from formal/wire-schema.json"
            );
        }
    }

    #[test]
    fn a_constructor_without_fields_is_its_name() {
        assert_eq!(term(&Term::Unit).unwrap(), Json::String("unit".into()));
        assert_eq!(
            count(&Count::Literal(3)).unwrap().to_string(),
            r#"{"literal":{"n":3}}"#
        );
    }

    #[test]
    fn an_integer_outside_64_bits_is_refused() {
        assert!(integer(i128::from(u64::MAX)).is_ok());
        assert!(integer(i128::from(i64::MIN)).is_ok());
        assert!(integer(i128::from(u64::MAX) + 1).is_err());
    }

    #[test]
    fn a_float_is_its_bit_pattern() {
        assert_eq!(float_bits(-0.0), Json::String("9223372036854775808".into()));
        assert_eq!(float_bits(1.0), Json::String("4607182418800017408".into()));
    }
}
