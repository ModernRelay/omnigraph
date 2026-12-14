use std::collections::{HashMap, HashSet};

use pest::Parser;
use pest::error::InputLocation;
use pest_derive::Parser;

use crate::catalog::schema_ir::{SYSTEM_COLUMNS_LEGACY, SYSTEM_COLUMNS_META, SYSTEM_COLUMNS_V3};
use crate::error::{
    CompilerError, ParseDiagnostic, Result, SourceSpan, decode_string_literal, render_span,
};
use crate::types::{PropType, ScalarType};

use super::ast::*;

#[derive(Parser)]
#[grammar = "schema/schema.pest"]
pub(super) struct SchemaParser;

pub fn parse_schema(input: &str) -> Result<SchemaFile> {
    parse_schema_diagnostic(input).map_err(|e| CompilerError::Parse(e.to_string()))
}

/// Parse source being admitted for a graph of the given system column vintage.
/// Property name rules are keyed on the target graph's vintage (RFC 0040): a
/// legacy graph keeps its historical rules, so a legally persisted name such as
/// `_row_id` can still be restated when its schema evolves.
pub fn parse_schema_for_vintage(
    input: &str,
    system_columns: crate::catalog::schema_ir::SystemColumns,
) -> Result<SchemaFile> {
    let name_rules = if system_columns == crate::catalog::schema_ir::SYSTEM_COLUMNS_V3 {
        PropertyNameRules::CurrentVintage
    } else {
        PropertyNameRules::LegacyVintage
    };
    parse_schema_diagnostic_with_modes(input, ConstraintValidationMode::Admission, name_rules)
        .map_err(|e| CompilerError::Parse(e.to_string()))
}

/// Parse source that is already bound to a persisted accepted schema contract.
///
/// This compatibility seam preserves historical body-level `@unique(Blob)`
/// and integer range bounds that overflowed I64 and were stored as Float. New
/// schema admission must always use [`parse_schema`], which rejects those shapes.
/// Property-level Blob annotations remain rejected in both modes. Historical
/// upper-only range endpoint interpretation is accepted only by the caller's
/// complete source-shape comparison with the already accepted schema IR.
#[doc(hidden)]
pub fn parse_persisted_schema_contract(input: &str) -> Result<SchemaFile> {
    parse_schema_diagnostic_with_mode(input, ConstraintValidationMode::PersistedContract)
        .map_err(|e| CompilerError::Parse(e.to_string()))
}

pub fn parse_schema_diagnostic(input: &str) -> std::result::Result<SchemaFile, ParseDiagnostic> {
    parse_schema_diagnostic_with_mode(input, ConstraintValidationMode::Admission)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ConstraintValidationMode {
    Admission,
    PersistedContract,
}

/// Which vintage's property-name rules apply to this source (RFC 0040).
#[derive(Clone, Copy, PartialEq, Eq)]
enum PropertyNameRules {
    /// New graphs and current-vintage evolution: the whole leading-underscore
    /// namespace is reserved.
    CurrentVintage,
    /// Legacy-vintage evolution: the exact Lance virtual names are rejected,
    /// and the legacy system column spellings collide with the physical
    /// columns those tables still carry.
    LegacyVintage,
    /// Persisted sources read back from existing graphs: only the exact Lance
    /// virtual names, which were never admissible.
    PersistedContract,
}

fn parse_schema_diagnostic_with_mode(
    input: &str,
    constraint_mode: ConstraintValidationMode,
) -> std::result::Result<SchemaFile, ParseDiagnostic> {
    let name_rules = match constraint_mode {
        ConstraintValidationMode::Admission => PropertyNameRules::CurrentVintage,
        ConstraintValidationMode::PersistedContract => PropertyNameRules::PersistedContract,
    };
    parse_schema_diagnostic_with_modes(input, constraint_mode, name_rules)
}

thread_local! {
    /// The old spellings the parse of one schema read, each as written and
    /// as it is spelled now: `name = value`, and a quoted enumerated value
    /// or name. A schema being admitted is refused with them; an accepted
    /// one opens.
    static OLD_SPELLINGS: std::cell::RefCell<Vec<(String, String)>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Record that `written` is spelled `canonical` now.
fn old_spelling(written: &str, canonical: String) {
    OLD_SPELLINGS.with(|o| o.borrow_mut().push((written.trim().to_string(), canonical)));
}

/// The option keys whose value is a member of a closed set the language
/// defines, written as a bare word.
const ENUMERATED_OPTIONS: [&str; 3] = ["analyzer", "scorer", "distance"];

/// The annotations whose positional argument is a name, written bare.
const NAME_ARGUMENTS: [&str; 2] = ["embed", "rename_from"];

/// A word the grammar reads bare: a letter or `_`, then letters, digits and
/// `_`.
fn is_bare_word(s: &str) -> bool {
    s.chars()
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// An annotation as a schema writes it: a name argument (`@embed`'s
/// property, `@rename_from`'s former name) and an enumerated option value
/// bare, every other value a quoted String, a named argument `key: value`.
/// The parser reads the text back to the same annotation.
pub fn annotation_text(annotation: &Annotation) -> String {
    let quoted = |v: &str| format!("\"{}\"", v.replace('\\', "\\\\").replace('"', "\\\""));
    let mut args: Vec<String> = Vec::new();
    if let Some(value) = &annotation.value {
        args.push(
            if NAME_ARGUMENTS.contains(&annotation.name.as_str()) && is_bare_word(value) {
                value.clone()
            } else {
                quoted(value)
            },
        );
    }
    for (key, value) in &annotation.kwargs {
        let value = if ENUMERATED_OPTIONS.contains(&key.as_str()) && is_bare_word(value) {
            value.clone()
        } else {
            quoted(value)
        };
        args.push(format!("{key}: {value}"));
    }
    if args.is_empty() {
        format!("@{}", annotation.name)
    } else {
        format!("@{}({})", annotation.name, args.join(", "))
    }
}

/// One named argument, `key: value` (`kwarg_sep` `=` and a quoted
/// enumerated value recorded as old spellings), as its key and its value.
fn named_argument(pair: pest::iterators::Pair<Rule>) -> Result<(String, String)> {
    let written = pair.as_str();
    let mut kw = pair.into_inner();
    let key = kw.next().unwrap().as_str().to_string();
    let sep = kw.next().unwrap().as_str();
    let raw = kw.next().unwrap();
    let value = decode_string_literal(raw.as_str())?;
    let quoted_word = raw.as_rule() == Rule::literal
        && raw.as_str().starts_with('"')
        && ENUMERATED_OPTIONS.contains(&key.as_str())
        && is_bare_word(&value);
    if sep == "=" || quoted_word {
        let shown = if quoted_word || raw.as_rule() == Rule::bare_word {
            value.clone()
        } else {
            raw.as_str().to_string()
        };
        old_spelling(written, format!("{key}: {shown}"));
    }
    Ok((key, value))
}

fn parse_schema_diagnostic_with_modes(
    input: &str,
    constraint_mode: ConstraintValidationMode,
    name_rules: PropertyNameRules,
) -> std::result::Result<SchemaFile, ParseDiagnostic> {
    OLD_SPELLINGS.with(|o| o.borrow_mut().clear());
    let pairs = SchemaParser::parse(Rule::schema_file, input).map_err(pest_error_to_diagnostic)?;

    let mut declarations = Vec::new();
    for pair in pairs {
        if pair.as_rule() == Rule::schema_file {
            for inner in pair.into_inner() {
                if let Rule::schema_decl = inner.as_rule() {
                    declarations.push(
                        parse_schema_decl(inner, constraint_mode)
                            .map_err(compiler_error_to_diagnostic)?,
                    );
                }
            }
        }
    }

    // Collect interfaces for resolution (clone to avoid borrow conflict)
    let interfaces: Vec<InterfaceDecl> = declarations
        .iter()
        .filter_map(|d| match d {
            SchemaDecl::Interface(i) => Some(i.clone()),
            _ => None,
        })
        .collect();

    // Resolve implements clauses on nodes
    let iface_refs: Vec<&InterfaceDecl> = interfaces.iter().collect();
    for decl in &mut declarations {
        if let SchemaDecl::Node(node) = decl {
            resolve_interfaces(node, &iface_refs).map_err(compiler_error_to_diagnostic)?;
        }
    }

    let schema = SchemaFile { declarations };
    if constraint_mode == ConstraintValidationMode::Admission {
        let old = OLD_SPELLINGS.with(|o| std::mem::take(&mut *o.borrow_mut()));
        if let Some((written, canonical)) = old.first() {
            let more = match old.len() {
                1 => String::new(),
                n => format!(" ({} more like it)", n - 1),
            };
            return Err(ParseDiagnostic::new(
                format!(
                    "`{written}` is written `{canonical}`{more}: a named argument is `name: value`, and an enumerated value or a name is a bare word; a schema already accepted with the old spelling still opens and is respelled at its next apply"
                ),
                None,
            ));
        }
        validate_edge_names(&schema).map_err(compiler_error_to_diagnostic)?;
    }
    validate_property_names(&schema, name_rules).map_err(compiler_error_to_diagnostic)?;
    validate_schema_annotations(&schema).map_err(compiler_error_to_diagnostic)?;
    validate_constraints(&schema, constraint_mode).map_err(compiler_error_to_diagnostic)?;
    Ok(schema)
}

/// The words the query grammar owns between and after operands (the query language
/// RFC, section 3): no edge's triple spelling, its name with the first
/// letter lower-cased, is one, so a query's tokens tell a triple from a
/// test. The set is closed.
pub const RESERVED_WORDS: [&str; 6] = ["and", "or", "not", "is", "null", "in"];

/// An edge's triple spelling: its declared name with the first letter
/// lower-cased, `knows` for `edge Knows`.
pub fn triple_spelling(edge: &str) -> String {
    let mut chars = edge.chars();
    match chars.next() {
        Some(c) => c.to_ascii_lowercase().to_string() + chars.as_str(),
        None => String::new(),
    }
}

/// A schema being admitted declares no edge whose triple spelling is a
/// reserved word; an accepted schema that declares one still opens (it is
/// read as [`parse_persisted_schema_contract`] reads it), and its edge is
/// reached through an edge binding until a rename.
fn validate_edge_names(schema: &SchemaFile) -> Result<()> {
    for decl in &schema.declarations {
        if let SchemaDecl::Edge(edge) = decl
            && RESERVED_WORDS.contains(&triple_spelling(&edge.name).as_str())
        {
            return Err(CompilerError::Parse(format!(
                "edge `{name}` is named with a reserved word: a triple writes it `{word}`, which a query reads as the operator `{word}`; rename it, keeping its identity and data, as `edge <NewName>: {from} -> {to} @rename_from({name})`, for example `edge {name}{to}: …`",
                name = edge.name,
                word = triple_spelling(&edge.name),
                from = edge.from_type,
                to = edge.to_type,
            )));
        }
    }
    Ok(())
}

/// Source is graph-agnostic, so both spelling generations pass here; IR
/// resolution rejects the one the target graph does not own. A declared
/// property wins so its own validation (blob rules) still runs.
fn is_implicit_edge_column_ref(
    col: &str,
    is_edge: bool,
    prop_names: &HashMap<&str, &PropDecl>,
) -> bool {
    is_edge
        && !prop_names.contains_key(col)
        && (col == SYSTEM_COLUMNS_LEGACY.src
            || col == SYSTEM_COLUMNS_LEGACY.dst
            || col == META_SRC
            || col == META_DST)
}

/// Meta-field spellings (RFC 0040): the role-named form a constraint list uses
/// on every vintage, which no user property can collide with.
const META_SRC: &str = SYSTEM_COLUMNS_META.src;
const META_DST: &str = SYSTEM_COLUMNS_META.dst;

/// Rejects property names reserved for system columns. New schema admission
/// reserves the whole leading-underscore namespace (RFC 0040); legacy-vintage
/// evolution keeps its historical per-name rules (see [`PropertyNameRules`]).
fn validate_property_names(schema: &SchemaFile, rules: PropertyNameRules) -> Result<()> {
    let reject_lance_names = |name: &str| -> Result<()> {
        if super::is_reserved_storage_system_column(name) {
            return Err(CompilerError::Parse(format!(
                "property name '{name}' is reserved for a virtual storage system \
                 column; a graph created with a pre-RC Lance binary must be exported \
                 with that binary, renamed, and rebuilt"
            )));
        }
        Ok(())
    };
    let check = |properties: &[PropDecl], is_edge: bool| -> Result<()> {
        for prop in properties {
            let name = prop.name.as_str();
            match rules {
                PropertyNameRules::CurrentVintage => {
                    if super::is_reserved_system_column_name(name) {
                        return Err(CompilerError::Parse(format!(
                            "property name '{name}' is reserved for system columns \
                             (names starting with '_')"
                        )));
                    }
                }
                PropertyNameRules::LegacyVintage => {
                    reject_lance_names(name)?;
                    let legacy = SYSTEM_COLUMNS_LEGACY;
                    let collides = name == legacy.id
                        || (is_edge && (name == legacy.src || name == legacy.dst));
                    if collides {
                        return Err(CompilerError::Parse(format!(
                            "property name '{name}' collides with this graph's physical \
                             column of the same name; only graphs created with the system-columns feature \
                             admit this property"
                        )));
                    }
                    let current = SYSTEM_COLUMNS_V3;
                    let claims_upgrade_target = name == current.id
                        || (is_edge && (name == current.src || name == current.dst));
                    if claims_upgrade_target {
                        return Err(CompilerError::Parse(format!(
                            "property name '{name}' is reserved for the system column \
                             upgrade (RFC 0040)"
                        )));
                    }
                }
                PropertyNameRules::PersistedContract => {
                    reject_lance_names(name)?;
                }
            }
        }
        Ok(())
    };
    for decl in &schema.declarations {
        match decl {
            SchemaDecl::Interface(interface) => check(&interface.properties, false)?,
            SchemaDecl::Node(node) => check(&node.properties, false)?,
            SchemaDecl::Edge(edge) => check(&edge.properties, true)?,
        }
    }
    Ok(())
}

fn pest_error_to_diagnostic(err: pest::error::Error<Rule>) -> ParseDiagnostic {
    let span = match err.location {
        InputLocation::Pos(pos) => Some(render_span(SourceSpan::new(pos, pos))),
        InputLocation::Span((start, end)) => Some(render_span(SourceSpan::new(start, end))),
    };
    ParseDiagnostic::new(err.to_string(), span)
}

fn compiler_error_to_diagnostic(err: CompilerError) -> ParseDiagnostic {
    ParseDiagnostic::new(err.to_string(), None)
}

fn parse_schema_decl(
    pair: pest::iterators::Pair<Rule>,
    mode: ConstraintValidationMode,
) -> Result<SchemaDecl> {
    let inner = pair.into_inner().next().unwrap();
    match inner.as_rule() {
        Rule::interface_decl => Ok(SchemaDecl::Interface(parse_interface_decl(inner)?)),
        Rule::node_decl => Ok(SchemaDecl::Node(parse_node_decl(inner, mode)?)),
        Rule::edge_decl => Ok(SchemaDecl::Edge(parse_edge_decl(inner, mode)?)),
        _ => Err(CompilerError::Parse(format!(
            "unexpected rule: {:?}",
            inner.as_rule()
        ))),
    }
}

fn parse_interface_decl(pair: pest::iterators::Pair<Rule>) -> Result<InterfaceDecl> {
    let mut inner = pair.into_inner();
    let name = inner.next().unwrap().as_str().to_string();

    let mut properties = Vec::new();
    for item in inner {
        if let Rule::prop_decl = item.as_rule() {
            properties.push(parse_prop_decl(item)?);
        }
    }

    Ok(InterfaceDecl { name, properties })
}

fn parse_node_decl(
    pair: pest::iterators::Pair<Rule>,
    mode: ConstraintValidationMode,
) -> Result<NodeDecl> {
    let mut inner = pair.into_inner();
    let name = inner.next().unwrap().as_str().to_string();

    let mut annotations = Vec::new();
    let mut implements = Vec::new();
    let mut properties = Vec::new();
    let mut constraints = Vec::new();

    for item in inner {
        match item.as_rule() {
            Rule::annotation => {
                annotations.push(parse_annotation(item)?);
            }
            Rule::implements_clause => {
                for iface in item.into_inner() {
                    if iface.as_rule() == Rule::type_name {
                        implements.push(iface.as_str().to_string());
                    }
                }
            }
            Rule::prop_decl => {
                properties.push(parse_prop_decl(item)?);
            }
            Rule::body_constraint => {
                constraints.push(parse_body_constraint(item, mode)?);
            }
            _ => {}
        }
    }

    // Desugar property-level @key/@unique/@index annotations into constraints
    desugar_property_constraints(&properties, &mut constraints);

    let source_constraints = constraints.clone();
    let property_origins = properties
        .iter()
        .map(|property| {
            (
                property.name.clone(),
                NodePropertyOrigin {
                    declared_directly: true,
                    interface_properties: Vec::new(),
                },
            )
        })
        .collect();

    Ok(NodeDecl {
        name,
        annotations,
        implements,
        properties,
        constraints,
        source_constraints,
        property_origins,
    })
}

fn parse_edge_decl(
    pair: pest::iterators::Pair<Rule>,
    mode: ConstraintValidationMode,
) -> Result<EdgeDecl> {
    let mut inner = pair.into_inner();
    let name = inner.next().unwrap().as_str().to_string();
    let from_type = inner.next().unwrap().as_str().to_string();
    let to_type = inner.next().unwrap().as_str().to_string();

    let mut cardinality = Cardinality::default();
    let mut annotations = Vec::new();
    let mut properties = Vec::new();
    let mut constraints = Vec::new();

    for item in inner {
        match item.as_rule() {
            Rule::cardinality => {
                cardinality = parse_cardinality(item)?;
            }
            Rule::annotation => annotations.push(parse_annotation(item)?),
            Rule::prop_decl => properties.push(parse_prop_decl(item)?),
            Rule::body_constraint => constraints.push(parse_body_constraint(item, mode)?),
            _ => {}
        }
    }

    // Desugar property-level @unique/@index on edge properties
    desugar_property_constraints(&properties, &mut constraints);

    Ok(EdgeDecl {
        name,
        from_type,
        to_type,
        cardinality,
        annotations,
        properties,
        constraints,
    })
}

fn parse_cardinality(pair: pest::iterators::Pair<Rule>) -> Result<Cardinality> {
    let mut inner = pair.into_inner();
    let min_str = inner.next().unwrap().as_str();
    let min = min_str
        .parse::<u32>()
        .map_err(|_| CompilerError::Parse(format!("invalid cardinality min: {}", min_str)))?;
    let max =
        if let Some(max_pair) = inner.next() {
            let max_str = max_pair.as_str();
            Some(max_str.parse::<u32>().map_err(|_| {
                CompilerError::Parse(format!("invalid cardinality max: {}", max_str))
            })?)
        } else {
            None
        };

    if let Some(max_val) = max {
        if min > max_val {
            return Err(CompilerError::Parse(format!(
                "cardinality min ({}) exceeds max ({})",
                min, max_val
            )));
        }
    }

    Ok(Cardinality { min, max })
}

fn parse_body_constraint(
    pair: pest::iterators::Pair<Rule>,
    mode: ConstraintValidationMode,
) -> Result<Constraint> {
    let mut inner = pair.into_inner();
    let name_pair = inner.next().unwrap();
    let constraint_name = name_pair.as_str();
    let args_pair = inner.next().unwrap();
    let args: Vec<pest::iterators::Pair<Rule>> = args_pair.into_inner().collect();

    match constraint_name {
        "key" => {
            let names: Vec<String> = args
                .into_iter()
                .filter(|a| a.as_rule() == Rule::ident || a.as_rule() == Rule::constraint_arg)
                .map(|a| extract_ident_from_constraint_arg(a))
                .collect::<Result<Vec<_>>>()?;
            if names.is_empty() {
                return Err(CompilerError::Parse(
                    "@key constraint requires at least one property name".to_string(),
                ));
            }
            Ok(Constraint::Key(names))
        }
        "unique" => {
            let names = extract_ident_list_from_args(args)?;
            if names.is_empty() {
                return Err(CompilerError::Parse(
                    "@unique constraint requires at least one property name".to_string(),
                ));
            }
            Ok(Constraint::Unique(names))
        }
        "index" => {
            let names = extract_ident_list_from_args(args)?;
            if names.is_empty() {
                return Err(CompilerError::Parse(
                    "@index constraint requires at least one property name".to_string(),
                ));
            }
            Ok(Constraint::Index(names))
        }
        "range" => {
            // @range(prop, min..max)
            if args.len() < 2 {
                return Err(CompilerError::Parse(
                    "@range requires property name and bounds: @range(prop, min..max)".to_string(),
                ));
            }
            let property = extract_ident_from_constraint_arg(args[0].clone())?;
            // The second arg should be a range_bound
            let (min, max) = extract_range_bounds(&args[1], mode)?;
            Ok(Constraint::Range { property, min, max })
        }
        "check" => {
            // @check(prop, "regex")
            if args.len() < 2 {
                return Err(CompilerError::Parse(
                    "@check requires property name and pattern: @check(prop, \"regex\")"
                        .to_string(),
                ));
            }
            let property = extract_ident_from_constraint_arg(args[0].clone())?;
            let pattern = extract_string_from_constraint_arg(&args[1])?;
            Ok(Constraint::Check { property, pattern })
        }
        other => Err(CompilerError::Parse(format!(
            "unknown constraint: @{}",
            other
        ))),
    }
}

/// Extracts the name a constraint argument gives. A `constraint_arg` wraps an
/// `ident`, a `@role` meta-field, or a literal; only the first two are names.
fn extract_ident_from_constraint_arg(pair: pest::iterators::Pair<Rule>) -> Result<String> {
    if pair.as_rule() == Rule::ident {
        return Ok(pair.as_str().to_string());
    }
    if let Some(inner) = pair.into_inner().next() {
        if inner.as_rule() == Rule::ident || inner.as_rule() == Rule::meta_field {
            return Ok(inner.as_str().to_string());
        }
    }
    Err(CompilerError::Parse(
        "expected property name in constraint".to_string(),
    ))
}

fn extract_ident_list_from_args(args: Vec<pest::iterators::Pair<Rule>>) -> Result<Vec<String>> {
    let mut names = Vec::new();
    for arg in args {
        names.push(extract_ident_from_constraint_arg(arg)?);
    }
    Ok(names)
}

fn extract_string_from_constraint_arg(pair: &pest::iterators::Pair<Rule>) -> Result<String> {
    // Navigate into constraint_arg -> literal -> string_lit
    fn find_string(pair: &pest::iterators::Pair<Rule>) -> Result<Option<String>> {
        if pair.as_rule() == Rule::string_lit {
            return decode_string_literal(pair.as_str()).map(Some);
        }
        for inner in pair.clone().into_inner() {
            if let Some(s) = find_string(&inner)? {
                return Ok(Some(s));
            }
        }
        Ok(None)
    }

    find_string(pair)?
        .ok_or_else(|| CompilerError::Parse("expected string argument in constraint".to_string()))
}

fn extract_range_bounds(
    pair: &pest::iterators::Pair<Rule>,
    mode: ConstraintValidationMode,
) -> Result<(Option<ConstraintBound>, Option<ConstraintBound>)> {
    // Find the range_bound node inside the constraint_arg
    let range_pair = if pair.as_rule() == Rule::range_bound {
        pair.clone()
    } else {
        let mut found = None;
        for inner in pair.clone().into_inner() {
            if inner.as_rule() == Rule::range_bound {
                found = Some(inner);
                break;
            }
        }
        found.ok_or_else(|| {
            CompilerError::Parse(
                "expected range bounds (min..max) in @range constraint".to_string(),
            )
        })?
    };

    let mut min = None;
    let mut max = None;
    for endpoint in range_pair.into_inner() {
        let role = endpoint.as_rule();
        let value = endpoint
            .into_inner()
            .next()
            .ok_or_else(|| CompilerError::Parse("missing value in range bound".to_string()))?;
        let bound = parse_constraint_bound(&value, mode)?;
        match role {
            Rule::range_min => min = Some(bound),
            Rule::range_max => max = Some(bound),
            _ => unreachable!("range endpoints are named by the grammar"),
        }
    }
    Ok((min, max))
}

fn parse_constraint_bound(
    pair: &pest::iterators::Pair<Rule>,
    mode: ConstraintValidationMode,
) -> Result<ConstraintBound> {
    let text = pair.as_str();
    if pair.as_rule() == Rule::signed_integer {
        match text.parse::<i64>() {
            Ok(value) => return Ok(ConstraintBound::Integer(value)),
            Err(_) if mode == ConstraintValidationMode::Admission => {
                return Err(CompilerError::Parse(format!(
                    "integer range bound {text} is outside I64 ({}..{})",
                    i64::MIN,
                    i64::MAX,
                )));
            }
            // Accepted contracts may already contain an overflowed integer as
            // a Float. Keep that value when checking their persisted source.
            Err(_) => {}
        }
    }
    text.parse::<f64>()
        .map(ConstraintBound::Float)
        .map_err(|_| CompilerError::Parse(format!("invalid constraint bound: {text}")))
}

/// Desugar property-level @key/@unique/@index annotations into body-level constraints.
fn desugar_property_constraints(properties: &[PropDecl], constraints: &mut Vec<Constraint>) {
    for prop in properties {
        for ann in &prop.annotations {
            match ann.name.as_str() {
                "key" if ann.value.is_none() => {
                    constraints.push(Constraint::Key(vec![prop.name.clone()]));
                }
                "unique" if ann.value.is_none() => {
                    constraints.push(Constraint::Unique(vec![prop.name.clone()]));
                }
                "index" if super::analysis::is_property_index_annotation(ann) => {
                    constraints.push(Constraint::Index(vec![prop.name.clone()]));
                }
                _ => {}
            }
        }
    }
}

/// Resolve interface implements clauses — verify properties exist or inject them.
fn resolve_interfaces(node: &mut NodeDecl, interfaces: &[&InterfaceDecl]) -> Result<()> {
    let interface_map: HashMap<&str, &InterfaceDecl> =
        interfaces.iter().map(|i| (i.name.as_str(), *i)).collect();

    for iface_name in &node.implements {
        let iface = interface_map.get(iface_name.as_str()).ok_or_else(|| {
            CompilerError::Parse(format!(
                "node {} implements unknown interface '{}'",
                node.name, iface_name
            ))
        })?;

        for iface_prop in &iface.properties {
            let origin = node
                .property_origins
                .entry(iface_prop.name.clone())
                .or_insert_with(|| NodePropertyOrigin {
                    declared_directly: false,
                    interface_properties: Vec::new(),
                });
            origin.interface_properties.push(InterfacePropertyOrigin {
                interface_name: iface.name.clone(),
                property_name: iface_prop.name.clone(),
            });
            if let Some(existing) = node.properties.iter().find(|p| p.name == iface_prop.name) {
                // Property exists — verify type compatibility
                if existing.prop_type != iface_prop.prop_type
                    || existing.distance != iface_prop.distance
                {
                    return Err(CompilerError::Parse(format!(
                        "node {} property '{}' has type {} but interface {} declares it as {}",
                        node.name,
                        iface_prop.name,
                        declared_type_name(existing),
                        iface_name,
                        declared_type_name(iface_prop)
                    )));
                }
            } else {
                // Property missing — inject it from the interface
                node.properties.push(iface_prop.clone());
                // Also desugar any constraint annotations from the injected property
                desugar_property_constraints(
                    std::slice::from_ref(iface_prop),
                    &mut node.constraints,
                );
            }
        }
    }

    for origin in node.property_origins.values_mut() {
        origin.interface_properties.sort();
        origin.interface_properties.dedup();
    }

    Ok(())
}

fn parse_prop_decl(pair: pest::iterators::Pair<Rule>) -> Result<PropDecl> {
    let mut inner = pair.into_inner();
    let name = inner.next().unwrap().as_str().to_string();
    if super::is_reserved_search_output_column(&name) {
        return Err(CompilerError::Parse(format!(
            "property name '{name}' is reserved: search-ordered queries rank results by \
             the '{name}' column Lance appends to search output; choose another property name"
        )));
    }
    let type_ref = inner.next().unwrap();
    let (prop_type, distance) = parse_type_ref(type_ref)?;

    let mut annotations = Vec::new();
    for item in inner {
        match item.as_rule() {
            Rule::annotation => annotations.push(parse_annotation(item)?),
            Rule::index_annotation => annotations.push(parse_index_annotation(item)?),
            _ => {}
        }
    }

    Ok(PropDecl {
        name,
        prop_type,
        annotations,
        distance,
    })
}

/// A property's type and, for a vector, the distance its options declare
/// (`None` for `l2`, written or omitted).
fn parse_type_ref(
    pair: pest::iterators::Pair<Rule>,
) -> Result<(PropType, Option<super::vector::VectorDistance>)> {
    let text = pair.as_str();
    let nullable = text.ends_with('?');

    let mut inner = pair
        .into_inner()
        .next()
        .ok_or_else(|| CompilerError::Parse("type reference is missing core type".to_string()))?;
    if inner.as_rule() == Rule::core_type {
        inner = inner.into_inner().next().ok_or_else(|| {
            CompilerError::Parse("type reference is missing core type".to_string())
        })?;
    }

    match inner.as_rule() {
        Rule::base_type => {
            let scalar = ScalarType::from_str_name(inner.as_str())
                .ok_or_else(|| CompilerError::Parse(format!("unknown type: {}", inner.as_str())))?;
            Ok((PropType::scalar(scalar, nullable), None))
        }
        Rule::vector_type => {
            let mut parts = inner.into_inner();
            let dim_text = parts
                .next()
                .ok_or_else(|| CompilerError::Parse("Vector type missing dimension".to_string()))?
                .as_str();
            let distance = parse_vector_options(dim_text, parts)?;
            let dim = dim_text
                .parse::<u32>()
                .map_err(|e| CompilerError::Parse(format!("invalid Vector dimension: {}", e)))?;
            if dim == 0 {
                return Err(CompilerError::Parse(
                    "Vector dimension must be greater than zero".to_string(),
                ));
            }
            if dim > i32::MAX as u32 {
                return Err(CompilerError::Parse(format!(
                    "Vector dimension {} exceeds maximum supported {}",
                    dim,
                    i32::MAX
                )));
            }
            Ok((
                PropType::scalar(ScalarType::Vector(dim), nullable),
                distance,
            ))
        }
        Rule::list_type => {
            let element = inner.into_inner().next().ok_or_else(|| {
                CompilerError::Parse("list type missing element type".to_string())
            })?;
            let scalar = ScalarType::from_str_name(element.as_str()).ok_or_else(|| {
                CompilerError::Parse(format!("unknown list element type: {}", element.as_str()))
            })?;
            if matches!(scalar, ScalarType::Blob) {
                return Err(CompilerError::Parse(
                    "list of Blob is not supported".to_string(),
                ));
            }
            Ok((PropType::list_of(scalar, nullable), None))
        }
        Rule::enum_type => {
            let mut values = Vec::new();
            for value in inner.into_inner() {
                if value.as_rule() == Rule::enum_value {
                    values.push(value.as_str().to_string());
                }
            }
            if values.is_empty() {
                return Err(CompilerError::Parse(
                    "enum type must include at least one value".to_string(),
                ));
            }
            let mut dedup = values.clone();
            dedup.sort();
            dedup.dedup();
            if dedup.len() != values.len() {
                return Err(CompilerError::Parse(
                    "enum type cannot include duplicate values".to_string(),
                ));
            }
            Ok((PropType::enum_type(values, nullable), None))
        }
        other => Err(CompilerError::Parse(format!(
            "unexpected type rule: {:?}",
            other
        ))),
    }
}

/// A property's type as a refusal names it, its declared distance included.
fn declared_type_name(property: &PropDecl) -> String {
    match property.distance {
        Some(distance) => format!(
            "{} with distance {distance}",
            property.prop_type.display_name()
        ),
        None => property.prop_type.display_name(),
    }
}

/// The options of `Vector(<dim>, ...)`: `distance: l2 | cosine | dot`
/// and nothing else. Returns the declared distance as a shape records it,
/// `None` for `l2`, written or omitted.
fn parse_vector_options(
    dim: &str,
    options: pest::iterators::Pairs<Rule>,
) -> Result<Option<super::vector::VectorDistance>> {
    use super::vector::{DISTANCE_OPTION, VectorDistance};
    let mut distance = None;
    for option in options {
        if option.as_rule() != Rule::annotation_kwarg {
            continue;
        }
        let (key, name) = named_argument(option)?;
        let key = key.as_str();
        if key != DISTANCE_OPTION {
            return Err(CompilerError::Parse(format!(
                "Vector({dim}) has unknown option '{key}'; it admits {DISTANCE_OPTION}"
            )));
        }
        if distance.is_some() {
            return Err(CompilerError::Parse(format!(
                "Vector({dim}) repeats the option '{DISTANCE_OPTION}'"
            )));
        }
        let names = VectorDistance::NAMES.join(", ");
        let parsed = VectorDistance::parse(&name).ok_or_else(|| {
            CompilerError::Parse(format!(
                "Vector({dim}) names the unknown distance `{name}`; the distances are {names}"
            ))
        })?;
        distance = Some(parsed);
    }
    Ok(distance.and_then(VectorDistance::declared))
}

fn parse_annotation(pair: pest::iterators::Pair<Rule>) -> Result<Annotation> {
    let mut inner = pair.into_inner();
    let name = inner.next().unwrap().as_str().to_string();
    let mut value = None;
    let mut kwargs = std::collections::BTreeMap::new();
    if let Some(args) = inner.next() {
        // `annotation_args`: one positional arg followed by zero or more
        // `key: value` kwargs (e.g. `@embed(source, model: "…")`). A name
        // argument (`@embed`'s property, `@rename_from`'s former name) is a
        // bare word; quoted, it is an old spelling.
        for arg in args.into_inner() {
            match arg.as_rule() {
                Rule::annotation_arg => {
                    let raw = arg.as_str();
                    let decoded = decode_string_literal(raw)?;
                    if raw.starts_with('"')
                        && NAME_ARGUMENTS.contains(&name.as_str())
                        && is_bare_word(&decoded)
                    {
                        old_spelling(raw, decoded.clone());
                    }
                    value = Some(decoded);
                }
                Rule::annotation_kwarg => {
                    let (key, value) = named_argument(arg)?;
                    kwargs.insert(key, value);
                }
                _ => {}
            }
        }
    }

    Ok(Annotation {
        name,
        value,
        kwargs,
    })
}

/// `@index(fulltext, key: value, ...)` on a property: an `index` annotation
/// whose value is the index kind, its options as keyword arguments. A repeated
/// option is refused here, before the map would keep the last one.
fn parse_index_annotation(pair: pest::iterators::Pair<Rule>) -> Result<Annotation> {
    let mut value = None;
    let mut kwargs = std::collections::BTreeMap::new();
    for arg in pair.into_inner() {
        match arg.as_rule() {
            Rule::index_kind => value = Some(arg.as_str().to_string()),
            Rule::annotation_kwarg => {
                let (key, value) = named_argument(arg)?;
                if kwargs.insert(key.clone(), value).is_some() {
                    return Err(CompilerError::Parse(format!(
                        "@index(fulltext, ...) repeats the option '{key}'"
                    )));
                }
            }
            _ => {}
        }
    }
    Ok(Annotation {
        name: "index".to_string(),
        value,
        kwargs,
    })
}

fn validate_string_annotation(
    annotations: &[Annotation],
    annotation: &str,
    target: &str,
) -> Result<()> {
    let mut seen = false;
    for ann in annotations {
        if ann.name != annotation {
            continue;
        }
        if seen {
            return Err(CompilerError::Parse(format!(
                "{} declares @{} multiple times",
                target, annotation
            )));
        }
        let value = ann.value.as_deref().ok_or_else(|| {
            CompilerError::Parse(format!(
                "@{} on {} requires a non-empty value",
                annotation, target
            ))
        })?;
        if value.trim().is_empty() {
            return Err(CompilerError::Parse(format!(
                "@{} on {} requires a non-empty value",
                annotation, target
            )));
        }
        seen = true;
    }
    Ok(())
}

// ─── Annotation Validation (metadata only) ───────────────────────────────────

fn validate_schema_annotations(schema: &SchemaFile) -> Result<()> {
    for decl in &schema.declarations {
        match decl {
            SchemaDecl::Interface(interface) => {
                for prop in &interface.properties {
                    rename_from_annotation(
                        &prop.annotations,
                        &format!("property {}.{}", interface.name, prop.name),
                    )?;
                    if prop.annotations.iter().any(|ann| {
                        ann.name == "index"
                            && ann.value.as_deref() == Some(super::analysis::FULL_TEXT_INDEX_KIND)
                    }) {
                        return Err(CompilerError::Parse(format!(
                            "@index(fulltext) on interface property {}.{}: declare the full-text index on the implementing node's property",
                            interface.name, prop.name
                        )));
                    }
                }
            } // Interfaces have no type-level annotations
            SchemaDecl::Node(node) => {
                rename_from_annotation(&node.annotations, &format!("node {}", node.name))?;
                // Reject constraint annotations on node level (must be on properties or as body constraints)
                for ann in &node.annotations {
                    if ann.name == "key"
                        || ann.name == "unique"
                        || ann.name == "index"
                        || ann.name == "embed"
                    {
                        return Err(CompilerError::Parse(format!(
                            "@{} is only supported on node properties or as body constraint (node {})",
                            ann.name, node.name
                        )));
                    }
                }
                validate_string_annotation(
                    &node.annotations,
                    "description",
                    &format!("node {}", node.name),
                )?;
                validate_string_annotation(
                    &node.annotations,
                    "instruction",
                    &format!("node {}", node.name),
                )?;

                // Validate property-level annotations
                for prop in &node.properties {
                    validate_property_annotations(prop, &node.name, &node.properties, false)?;
                }
                refuse_ambiguous_full_text_index(&node.name, &node.properties)?;
            }
            SchemaDecl::Edge(edge) => {
                rename_from_annotation(&edge.annotations, &format!("edge {}", edge.name))?;
                for ann in &edge.annotations {
                    if ann.name == "key"
                        || ann.name == "unique"
                        || ann.name == "index"
                        || ann.name == "embed"
                    {
                        return Err(CompilerError::Parse(format!(
                            "@{} is not supported on edges (edge {})",
                            ann.name, edge.name
                        )));
                    }
                }
                validate_string_annotation(
                    &edge.annotations,
                    "description",
                    &format!("edge {}", edge.name),
                )?;
                validate_string_annotation(
                    &edge.annotations,
                    "instruction",
                    &format!("edge {}", edge.name),
                )?;

                for prop in &edge.properties {
                    validate_property_annotations(prop, &edge.name, &edge.properties, true)?;
                }
                refuse_ambiguous_full_text_index(&edge.name, &edge.properties)?;
            }
        }
    }
    Ok(())
}

fn validate_property_annotations(
    prop: &PropDecl,
    type_name: &str,
    all_properties: &[PropDecl],
    is_edge: bool,
) -> Result<()> {
    if is_edge && matches!(prop.name.as_str(), "from" | "to") {
        return Err(CompilerError::Parse(format!(
            "property name '{}' is reserved on edge types ({}.{})",
            prop.name, type_name, prop.name
        )));
    }

    let is_vector = matches!(prop.prop_type.scalar, ScalarType::Vector(_));
    let is_blob = matches!(prop.prop_type.scalar, ScalarType::Blob);

    validate_string_annotation(
        &prop.annotations,
        "description",
        &format!("property {}.{}", type_name, prop.name),
    )?;
    rename_from_annotation(
        &prop.annotations,
        &format!("property {}.{}", type_name, prop.name),
    )?;

    let mut key_seen = false;
    let mut unique_seen = false;
    let mut index_seen = false;
    let mut embed_seen = false;

    for ann in &prop.annotations {
        // List/vector/blob restrictions on property-level annotations. A
        // list takes a plain `@index` (a LABEL_LIST serving `in`), never a
        // full-text one.
        if prop.prop_type.list
            && (ann.name == "key"
                || ann.name == "unique"
                || (ann.name == "index" && ann.value.is_some())
                || ann.name == "embed")
        {
            return Err(CompilerError::Parse(format!(
                "@{} is not supported on list property {}.{}",
                ann.name, type_name, prop.name
            )));
        }
        if is_vector && (ann.name == "key" || ann.name == "unique") {
            return Err(CompilerError::Parse(format!(
                "@{} is not supported on vector property {}.{}",
                ann.name, type_name, prop.name
            )));
        }
        if is_blob
            && (ann.name == "key"
                || ann.name == "unique"
                || ann.name == "index"
                || ann.name == "embed")
        {
            return Err(CompilerError::Parse(format!(
                "@{} is not supported on blob property {}.{}",
                ann.name, type_name, prop.name
            )));
        }
        if ann.name == "instruction" {
            return Err(CompilerError::Parse(format!(
                "@instruction is only supported on node and edge types (property {}.{})",
                type_name, prop.name
            )));
        }

        // Edge-specific restrictions
        if is_edge && (ann.name == "key" || ann.name == "embed") {
            return Err(CompilerError::Parse(format!(
                "@{} is not supported on edge properties (edge {}.{})",
                ann.name, type_name, prop.name
            )));
        }

        // Arity checks
        match ann.name.as_str() {
            "key" => {
                if ann.value.is_some() {
                    return Err(CompilerError::Parse(format!(
                        "@key on {}.{} does not accept a value",
                        type_name, prop.name
                    )));
                }
                if key_seen {
                    return Err(CompilerError::Parse(format!(
                        "property {}.{} declares @key multiple times",
                        type_name, prop.name
                    )));
                }
                key_seen = true;
            }
            "unique" => {
                if ann.value.is_some() {
                    return Err(CompilerError::Parse(format!(
                        "@unique on {}.{} does not accept a value",
                        type_name, prop.name
                    )));
                }
                if unique_seen {
                    return Err(CompilerError::Parse(format!(
                        "property {}.{} declares @unique multiple times",
                        type_name, prop.name
                    )));
                }
                unique_seen = true;
            }
            "index" => {
                match ann.value.as_deref() {
                    None => {}
                    Some(super::analysis::FULL_TEXT_INDEX_KIND) => {
                        validate_full_text_index(ann, prop, type_name, is_edge)?;
                    }
                    Some(_) => {
                        return Err(CompilerError::Parse(format!(
                            "@index on {}.{} does not accept a value",
                            type_name, prop.name
                        )));
                    }
                }
                if index_seen {
                    return Err(CompilerError::Parse(format!(
                        "property {}.{} declares @index multiple times",
                        type_name, prop.name
                    )));
                }
                index_seen = true;
            }
            "embed" => {
                if embed_seen {
                    return Err(CompilerError::Parse(format!(
                        "property {}.{} declares @embed multiple times",
                        type_name, prop.name
                    )));
                }
                embed_seen = true;

                if !is_vector {
                    return Err(CompilerError::Parse(format!(
                        "@embed is only supported on vector properties ({}.{})",
                        type_name, prop.name
                    )));
                }

                let source_prop = ann.value.as_deref().ok_or_else(|| {
                    CompilerError::Parse(format!(
                        "@embed on {}.{} requires a source property name",
                        type_name, prop.name
                    ))
                })?;
                if source_prop.trim().is_empty() {
                    return Err(CompilerError::Parse(format!(
                        "@embed on {}.{} requires a non-empty source property name",
                        type_name, prop.name
                    )));
                }

                let source_decl = all_properties
                    .iter()
                    .find(|p| p.name == source_prop)
                    .ok_or_else(|| {
                        CompilerError::Parse(format!(
                            "@embed on {}.{} references unknown source property {}",
                            type_name, prop.name, source_prop
                        ))
                    })?;
                if source_decl.prop_type.list || source_decl.prop_type.scalar != ScalarType::String
                {
                    return Err(CompilerError::Parse(format!(
                        "@embed source property {}.{} must be String",
                        type_name, source_prop
                    )));
                }

                // `model` is the only supported kwarg; reject the rest loudly so
                // a typo can't be silently ignored (it would never validate).
                for key in ann.kwargs.keys() {
                    if key != "model" {
                        return Err(CompilerError::Parse(format!(
                            "@embed on {}.{} has unknown argument '{}=' (only 'model' is supported)",
                            type_name, prop.name, key
                        )));
                    }
                }
            }
            _ => {}
        }
    }
    Ok(())
}

/// `@index(fulltext)` after a property is that property's full-text index.
/// On a type that also declares a property named `fulltext`, the same text
/// also reads as a body-level index on that property, so it is refused rather
/// than read either way: the fix is `@index` on the property it means.
fn refuse_ambiguous_full_text_index(type_name: &str, properties: &[PropDecl]) -> Result<()> {
    if !properties
        .iter()
        .any(|prop| prop.name == super::analysis::FULL_TEXT_INDEX_KIND)
    {
        return Ok(());
    }
    for prop in properties {
        if prop.annotations.iter().any(|ann| {
            ann.name == "index"
                && ann.value.as_deref() == Some(super::analysis::FULL_TEXT_INDEX_KIND)
                && ann.kwargs.is_empty()
        }) {
            return Err(CompilerError::Parse(format!(
                "@index(fulltext) after {type_name}.{} is ambiguous because {type_name} declares a property named 'fulltext': write `@index` on the property the index is for",
                prop.name
            )));
        }
    }
    Ok(())
}

/// `@index(fulltext, analyzer: ..., scorer: ...)`: a full-text index on
/// a free-text String property, with options naming a known profile and
/// scorer. Analysis is declared on node properties, the ones whose full-text
/// index the engine builds.
fn validate_full_text_index(
    ann: &Annotation,
    prop: &PropDecl,
    type_name: &str,
    is_edge: bool,
) -> Result<()> {
    use super::analysis::{AnalyzerProfile, FullTextScorer, admitted_profiles, admitted_scorers};
    let target = format!("{}.{}", type_name, prop.name);
    if prop.prop_type.scalar != ScalarType::String
        || prop.prop_type.list
        || prop.prop_type.is_enum()
    {
        let reason = if prop.prop_type.is_enum() {
            "an enum takes a scalar index; write `@index`".to_string()
        } else {
            format!("{target} is not a free-text String")
        };
        return Err(CompilerError::Parse(format!(
            "@index(fulltext) declares a full-text index, which needs a String property: {reason}"
        )));
    }
    for (key, value) in &ann.kwargs {
        match key.as_str() {
            "analyzer" => {
                if AnalyzerProfile::parse(value).is_none() {
                    return Err(CompilerError::Parse(format!(
                        "@index(fulltext) on {target} names the unknown analyzer \"{value}\"; the profiles are {}",
                        admitted_profiles()
                    )));
                }
            }
            "scorer" => {
                if FullTextScorer::parse(value).is_none() {
                    return Err(CompilerError::Parse(format!(
                        "@index(fulltext) on {target} names the unknown scorer \"{value}\"; the scorers are {}",
                        admitted_scorers()
                    )));
                }
            }
            other => {
                return Err(CompilerError::Parse(format!(
                    "@index(fulltext) on {target} has unknown option '{other} ='; it admits analyzer and scorer"
                )));
            }
        }
    }
    if is_edge && !ann.kwargs.is_empty() {
        return Err(CompilerError::Parse(format!(
            "@index(fulltext) on edge property {target} declares analysis; full-text analysis is declared on node properties, whose full-text index the engine builds"
        )));
    }
    Ok(())
}

// ─── Constraint Validation ───────────────────────────────────────────────────

fn validate_constraints(schema: &SchemaFile, mode: ConstraintValidationMode) -> Result<()> {
    for decl in &schema.declarations {
        match decl {
            SchemaDecl::Interface(_) => {}
            SchemaDecl::Node(node) => {
                validate_type_constraints(
                    &node.constraints,
                    &node.properties,
                    &node.name,
                    false,
                    mode,
                )?;
            }
            SchemaDecl::Edge(edge) => {
                validate_type_constraints(
                    &edge.constraints,
                    &edge.properties,
                    &edge.name,
                    true,
                    mode,
                )?;
            }
        }
    }
    Ok(())
}

fn validate_type_constraints(
    constraints: &[Constraint],
    properties: &[PropDecl],
    type_name: &str,
    is_edge: bool,
    mode: ConstraintValidationMode,
) -> Result<()> {
    let prop_names: HashMap<&str, &PropDecl> =
        properties.iter().map(|p| (p.name.as_str(), p)).collect();

    let mut key_count = 0usize;

    for constraint in constraints {
        let members = match constraint {
            Constraint::Key(cols) | Constraint::Unique(cols) | Constraint::Index(cols) => {
                cols.as_slice()
            }
            Constraint::Range { property, .. } | Constraint::Check { property, .. } => {
                std::slice::from_ref(property)
            }
        };
        for member in members {
            if member == SYSTEM_COLUMNS_META.id {
                return Err(CompilerError::Parse(format!(
                    "constraint on {type_name} cannot reference '@id'; the identity is already the row key"
                )));
            }
            if !prop_names.contains_key(member.as_str()) {
                let meta = if member == SYSTEM_COLUMNS_V3.id {
                    Some(SYSTEM_COLUMNS_META.id)
                } else if is_edge && member == SYSTEM_COLUMNS_V3.src {
                    Some(META_SRC)
                } else if is_edge && member == SYSTEM_COLUMNS_V3.dst {
                    Some(META_DST)
                } else {
                    None
                };
                if let Some(meta) = meta {
                    return Err(CompilerError::Parse(format!(
                        "constraint on {type_name} references storage column '{member}'; the system field is '{meta}'"
                    )));
                }
            }
        }
        match constraint {
            Constraint::Key(cols) => {
                key_count += 1;
                if key_count > 1 {
                    return Err(CompilerError::Parse(format!(
                        "{} type {} has multiple @key constraints; only one is supported",
                        if is_edge { "edge" } else { "node" },
                        type_name
                    )));
                }
                let mut seen_columns = HashSet::new();
                for col in cols {
                    if !seen_columns.insert(col.as_str()) {
                        return Err(CompilerError::Parse(format!(
                            "@key on {} repeats member '{}'",
                            type_name, col
                        )));
                    }
                }
                if is_edge {
                    for (meta, bare) in [
                        (META_SRC, SYSTEM_COLUMNS_LEGACY.src),
                        (META_DST, SYSTEM_COLUMNS_LEGACY.dst),
                    ] {
                        if !cols.iter().any(|col| {
                            col == meta || (col == bare && !prop_names.contains_key(col.as_str()))
                        }) {
                            return Err(CompilerError::Parse(format!(
                                "@key on edge {} must include both endpoints (missing '{}')",
                                type_name, meta
                            )));
                        }
                    }
                }
                for col in cols {
                    if is_edge && is_implicit_edge_column_ref(col, is_edge, &prop_names) {
                        continue;
                    }
                    let prop = prop_names.get(col.as_str()).ok_or_else(|| {
                        CompilerError::Parse(format!(
                            "@key on {} references unknown property '{}'",
                            type_name, col
                        ))
                    })?;
                    if prop.prop_type.nullable {
                        return Err(CompilerError::Parse(format!(
                            "@key property {}.{} cannot be nullable",
                            type_name, col
                        )));
                    }
                    if prop.prop_type.list {
                        return Err(CompilerError::Parse(format!(
                            "@key is not supported on list property {}.{}",
                            type_name, col
                        )));
                    }
                    if matches!(prop.prop_type.scalar, ScalarType::Vector(_)) {
                        return Err(CompilerError::Parse(format!(
                            "@key is not supported on vector property {}.{}",
                            type_name, col
                        )));
                    }
                    if matches!(prop.prop_type.scalar, ScalarType::Blob) {
                        return Err(CompilerError::Parse(format!(
                            "@key is not supported on blob property {}.{}",
                            type_name, col
                        )));
                    }
                }
            }
            Constraint::Unique(cols) => {
                for col in cols {
                    if is_implicit_edge_column_ref(col, is_edge, &prop_names) {
                        continue;
                    }
                    let prop = prop_names.get(col.as_str()).ok_or_else(|| {
                        CompilerError::Parse(format!(
                            "@unique on {} references unknown property '{}'",
                            type_name, col
                        ))
                    })?;
                    // The write path enforces uniqueness on scalar values only.
                    // Earlier releases admitted these members in the body form, so
                    // a persisted contract keeps them and its graph still opens.
                    if mode != ConstraintValidationMode::Admission {
                        continue;
                    }
                    let refused = if prop.prop_type.list {
                        Some("list")
                    } else if matches!(prop.prop_type.scalar, ScalarType::Vector(_)) {
                        Some("vector")
                    } else if matches!(prop.prop_type.scalar, ScalarType::Blob) {
                        Some("blob")
                    } else {
                        None
                    };
                    if let Some(kind) = refused {
                        return Err(CompilerError::Parse(format!(
                            "@unique is not supported on {} property {}.{}",
                            kind, type_name, col
                        )));
                    }
                }
            }
            Constraint::Index(cols) => {
                for col in cols {
                    if is_implicit_edge_column_ref(col, is_edge, &prop_names) {
                        continue;
                    }
                    let prop = prop_names.get(col.as_str()).ok_or_else(|| {
                        CompilerError::Parse(format!(
                            "@index on {} references unknown property '{}'",
                            type_name, col
                        ))
                    })?;
                    if matches!(prop.prop_type.scalar, ScalarType::Blob) {
                        return Err(CompilerError::Parse(format!(
                            "@index is not supported on blob property {}.{}",
                            type_name, col
                        )));
                    }
                }
            }
            Constraint::Range { property, .. } => {
                if is_edge {
                    return Err(CompilerError::Parse(format!(
                        "@range constraint is not supported on edges (edge {})",
                        type_name
                    )));
                }
                let prop = prop_names.get(property.as_str()).ok_or_else(|| {
                    CompilerError::Parse(format!(
                        "@range on {} references unknown property '{}'",
                        type_name, property
                    ))
                })?;
                if !prop.prop_type.scalar.is_numeric() {
                    return Err(CompilerError::Parse(format!(
                        "@range on {}.{} requires a numeric type, got {}",
                        type_name,
                        property,
                        prop.prop_type.display_name()
                    )));
                }
            }
            Constraint::Check { property, .. } => {
                if is_edge {
                    return Err(CompilerError::Parse(format!(
                        "@check constraint is not supported on edges (edge {})",
                        type_name
                    )));
                }
                let prop = prop_names.get(property.as_str()).ok_or_else(|| {
                    CompilerError::Parse(format!(
                        "@check on {} references unknown property '{}'",
                        type_name, property
                    ))
                })?;
                if prop.prop_type.scalar != ScalarType::String {
                    return Err(CompilerError::Parse(format!(
                        "@check on {}.{} requires String type, got {}",
                        type_name,
                        property,
                        prop.prop_type.display_name()
                    )));
                }
            }
        }
    }

    Ok(())
}

/// Respell the bare endpoint references a legacy graph's edge constraints may
/// carry (`@unique(src, dst)`) as the meta-fields every vintage accepts
/// (`@unique(@src, @dst)`), byte-for-byte otherwise. A node's `src`/`dst` are
/// user properties and stay; `@src` already spelled stays; bare `id` was never
/// admissible in a constraint, so no `id` arm exists (RFC 0040 upgrade).
pub fn respell_legacy_system_field_references(input: &str) -> Result<String> {
    let pairs = SchemaParser::parse(Rule::schema_file, input)
        .map_err(|error| CompilerError::Parse(pest_error_to_diagnostic(error).to_string()))?;
    let mut insert_at = Vec::new();
    for file in pairs {
        for decl in file.into_inner() {
            if decl.as_rule() != Rule::schema_decl {
                continue;
            }
            for typed in decl.into_inner() {
                let is_edge = match typed.as_rule() {
                    Rule::node_decl => false,
                    Rule::edge_decl => true,
                    _ => continue,
                };
                for item in typed.into_inner() {
                    if item.as_rule() != Rule::body_constraint {
                        continue;
                    }
                    for part in item.into_inner() {
                        if part.as_rule() != Rule::constraint_args {
                            continue;
                        }
                        for arg in part.into_inner() {
                            let Some(inner) = arg.into_inner().next() else {
                                continue;
                            };
                            if inner.as_rule() != Rule::ident {
                                continue;
                            }
                            let name = inner.as_str();
                            let legacy = SYSTEM_COLUMNS_LEGACY;
                            if is_edge && (name == legacy.src || name == legacy.dst) {
                                insert_at.push(inner.as_span().start());
                            }
                        }
                    }
                }
            }
        }
    }
    insert_at.sort_unstable();
    let mut output = String::with_capacity(input.len() + insert_at.len());
    let mut cursor = 0;
    for offset in insert_at {
        output.push_str(&input[cursor..offset]);
        output.push('@');
        cursor = offset;
    }
    output.push_str(&input[cursor..]);
    Ok(output)
}

#[cfg(test)]
mod respell_tests {
    use super::respell_legacy_system_field_references;

    #[test]
    fn respells_edge_endpoints_only() {
        let source = "node Person {\n    src: String\n    name: String\n    @unique(src)\n    @key(name)\n}\nedge Knows: Person -> Person {\n    // endpoints\n    @unique(src, dst)\n    @index(@src)\n    weight: I32\n}\n";
        let respelled = respell_legacy_system_field_references(source).unwrap();
        assert_eq!(
            respelled,
            "node Person {\n    src: String\n    name: String\n    @unique(src)\n    @key(name)\n}\nedge Knows: Person -> Person {\n    // endpoints\n    @unique(@src, @dst)\n    @index(@src)\n    weight: I32\n}\n"
        );
        assert_eq!(
            respell_legacy_system_field_references(&respelled).unwrap(),
            respelled,
            "respelling is idempotent"
        );
        super::parse_schema_for_vintage(&respelled, crate::catalog::schema_ir::SYSTEM_COLUMNS_V3)
            .expect("the respelled source is admissible on the current vintage");
        super::parse_schema_for_vintage(source, crate::catalog::schema_ir::SYSTEM_COLUMNS_LEGACY)
            .expect("the legacy source is admissible on the legacy vintage");
    }

    #[test]
    fn leaves_sources_without_system_references_untouched() {
        let source = "node Person {\n    name: String @key\n}\nedge Knows: Person -> Person\n";
        assert_eq!(
            respell_legacy_system_field_references(source).unwrap(),
            source
        );
    }

    #[test]
    fn refuses_unparseable_source() {
        assert!(respell_legacy_system_field_references("node {").is_err());
    }
}

#[cfg(test)]
#[path = "parser_tests.rs"]
mod tests;
