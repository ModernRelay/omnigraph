//! The Lean specification of the core IR as an oracle (`formal/`, the Lean
//! harness RFC): a checked read, the snapshot it runs on and its arguments
//! are sent to the compiled Lean evaluator, and its answer comes back in the
//! reference interpreter's terms, so one rule judges both.
//!
//! The evaluator is the executable `formal/` builds (`lake build` there
//! writes `.lake/build/bin/gq-oracle`). [`ORACLE_ENV`] names it. It is a
//! child process with an empty environment that answers one request per
//! line: no Lean toolchain variable reaches it and none of its own reaches
//! this process, so neither side can load the other's libraries.
//!
//! The snapshot is read once, by the reference interpreter's reading of the
//! engine's export ([`omnigraph_reference::Graph`]), and rows are rendered
//! once, by its renderer. What the two oracles do not share is everything
//! between: the evaluation of the term.

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::{Mutex, OnceLock};

use omnigraph_compiler::ParamMap;
use omnigraph_compiler::catalog::Catalog;
use omnigraph_compiler::ir::core::CoreRead;
use omnigraph_compiler::ir::wire::{self, Unrepresentable, WireType};
use omnigraph_compiler::query::value::NOW_PARAM_NAME;
use omnigraph_compiler::traversal::EDGE_TYPE_COLUMN;
use omnigraph_compiler::types::{PropType, ScalarType};
use omnigraph_compiler::{date_literal_days, datetime_literal_millis, wire_record, wire_sum};
use omnigraph_gqt_core::ReferenceRefusal;
use omnigraph_reference::{Graph, Interpreter, StoredRow, Value};
use serde_json::{Value as Json, json};

/// Names the built oracle executable. Unset, no read is sent to Lean.
pub const ORACLE_ENV: &str = "OMNIGRAPH_FORMAL_ORACLE";

/// Set (to anything but `0` or the empty string) where the oracle must take
/// part: a law that finds no oracle then fails instead of running without
/// it. The `Formal` CI job sets it.
pub const REQUIRE_ENV: &str = "OMNIGRAPH_FORMAL_REQUIRE";

/// Every wire type's constructors and fields, as the Lean side derives them
/// from its declarations (`gq-oracle --wire-schema`).
pub const PINNED_SCHEMA: &str = include_str!("../../../formal/wire-schema.json");

/// The wire types this module writes and reads beside the compiler's
/// ([`wire::SCHEMA`]): values, the snapshot, the request and the answer.
pub const SCHEMA: &[WireType] = &[
    ATOM,
    VALUE,
    NODE,
    EDGE,
    NODE_TABLE,
    EDGE_TABLE,
    SYSTEM_COLUMNS,
    SNAPSHOT,
    REQUEST,
    ANSWER,
];

/// The answer's constructors, which [`decode_answer`] reads.
pub const ANSWER: WireType = WireType {
    name: "Answer",
    constructors: &[
        ("rows", &["rows", "ordered"]),
        ("runtime", &["code", "what"]),
        ("input", &["what"]),
        ("unsupported", &["what"]),
        ("claims", &["failed"]),
        ("binding", &["accepted", "why"]),
        ("malformed", &["what"]),
    ],
};

/// What the Lean evaluator answered for one read.
#[derive(Debug, Clone, PartialEq)]
pub enum FormalAnswer {
    /// Its rows, rendered as the reference renders its own, and whether
    /// their order is the read's (`Term.ordered`).
    Rows(Vec<Json>, bool),
    /// A run-time refusal or a refusal of the read's arguments.
    Refused(ReferenceRefusal),
    /// The specification, its executable's kernels or the wire encoding do
    /// not carry the read yet. Never agreement: a law counts it apart.
    Unsupported(String),
}

impl FormalAnswer {
    pub fn render(&self) -> String {
        match self {
            Self::Rows(rows, _) => Json::Array(rows.clone()).to_string(),
            Self::Refused(refusal) => format!("refused: {refusal}"),
            Self::Unsupported(what) => format!("unsupported: {what}"),
        }
    }
}

// ------------------------------------------------------------------ values

/// The scalar a float column holds its values at: an integer the export
/// spells in one is that float.
fn float_scalar(scalar: Option<ScalarType>) -> bool {
    matches!(
        scalar,
        Some(ScalarType::F32 | ScalarType::F64 | ScalarType::Vector(_))
    )
}

/// One stored atom at its declared scalar type. A `Date` or `DateTime` is
/// the instant the compiler's one parse reads from its spelling.
fn stored_atom(value: &Value, scalar: Option<ScalarType>) -> Result<Json, Unrepresentable> {
    let instant = |what: &str, parsed: Result<i128, String>, field: &'static str, tag: &str| {
        let parsed = parsed.map_err(|e| Unrepresentable(format!("the {what}: {e}")))?;
        Ok(wire::constructor(
            tag,
            vec![(field, wire::integer(parsed)?)],
        ))
    };
    match (value, scalar) {
        (Value::Null, _) => Ok(json!("null")),
        (Value::Bool(b), _) => Ok(json!({"bool": {"b": b}})),
        #[allow(clippy::cast_precision_loss)]
        (Value::Int(i), scalar) if float_scalar(scalar) => {
            Ok(json!({"float": {"bits": wire::float_bits(*i as f64)}}))
        }
        (Value::Int(i), _) => Ok(json!({"int": {"i": wire::integer(*i)?}})),
        (Value::Float(f), _) => Ok(json!({"float": {"bits": wire::float_bits(*f)}})),
        (Value::Str(s), Some(ScalarType::Date)) => instant(
            &format!("Date `{s}`"),
            date_literal_days(s).map(i128::from),
            "days",
            "date",
        ),
        (Value::Str(s), Some(ScalarType::DateTime)) => instant(
            &format!("DateTime `{s}`"),
            datetime_literal_millis(s).map(i128::from),
            "millis",
            "dateTime",
        ),
        (Value::Str(s), _) => Ok(json!({"str": {"s": s}})),
        (Value::List(_), _) => Err(Unrepresentable("a list inside a list".into())),
        (Value::Ref { .. }, _) => Err(Unrepresentable("a reference as a stored value".into())),
    }
}

/// One stored value at its declared scalar type.
fn stored_value(value: &Value, scalar: Option<ScalarType>) -> Result<Json, Unrepresentable> {
    match value {
        Value::List(items) => {
            let items = items
                .iter()
                .map(|item| stored_atom(item, scalar))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(json!({"list": {"items": items}}))
        }
        atom => Ok(json!({"atom": {"a": stored_atom(atom, scalar)?}})),
    }
}

/// The table of [`stored_atom`] and [`answered_atom`].
pub const ATOM: WireType = WireType {
    name: "Atom",
    constructors: &[
        ("bool", &["b"]),
        ("int", &["i"]),
        ("float", &["bits"]),
        ("str", &["s"]),
        ("date", &["days"]),
        ("dateTime", &["millis"]),
        ("ref", &["edge", "typeId", "type", "id"]),
        ("null", &[]),
    ],
};

/// The table of [`stored_value`] and [`answered_value`].
pub const VALUE: WireType = WireType {
    name: "Value",
    constructors: &[("atom", &["a"]), ("list", &["items"])],
};

fn malformed(what: impl std::fmt::Display) -> String {
    format!("the oracle's answer is malformed: {what}")
}

/// A constructor's fields: none for a constructor that is its name alone.
type Fields<'a> = Option<&'a serde_json::Map<String, Json>>;

/// A constructor value's name and fields.
fn constructor_of(value: &Json) -> Result<(&str, Fields<'_>), String> {
    match value {
        Json::String(name) => Ok((name, None)),
        Json::Object(outer) if outer.len() == 1 => {
            let (name, fields) = outer.iter().next().unwrap();
            let fields = fields
                .as_object()
                .ok_or_else(|| malformed(format!("`{name}` holds no fields")))?;
            Ok((name, Some(fields)))
        }
        other => Err(malformed(format!("{other} is no constructor"))),
    }
}

fn field<'a>(fields: Fields<'a>, name: &str) -> Result<&'a Json, String> {
    fields
        .and_then(|f| f.get(name))
        .ok_or_else(|| malformed(format!("no field `{name}`")))
}

fn text(value: &Json) -> Result<String, String> {
    value
        .as_str()
        .map(str::to_string)
        .ok_or_else(|| malformed(format!("{value} is no string")))
}

fn whole(value: &Json) -> Result<i128, String> {
    value
        .as_i64()
        .map(i128::from)
        .or_else(|| value.as_u64().map(i128::from))
        .ok_or_else(|| malformed(format!("{value} is no integer within 64 bits")))
}

/// An answered atom as the reference interpreter's value.
fn answered_atom(atom: &Json) -> Result<Value, String> {
    let (name, fields) = constructor_of(atom)?;
    let instant = |field_name: &str, render: fn(i64) -> Option<String>| {
        let n = whole(field(fields, field_name)?)?;
        i64::try_from(n)
            .ok()
            .and_then(render)
            .map(Value::Str)
            .ok_or_else(|| malformed(format!("{n} is outside the years 0 to 9999")))
    };
    Ok(match name {
        "null" => Value::Null,
        "bool" => Value::Bool(
            field(fields, "b")?
                .as_bool()
                .ok_or_else(|| malformed("a Bool that is none"))?,
        ),
        "int" => Value::Int(whole(field(fields, "i")?)?),
        "float" => Value::Float(f64::from_bits(
            field(fields, "bits")?
                .as_str()
                .and_then(|digits| digits.parse::<u64>().ok())
                .ok_or_else(|| malformed("float bits that are no 64-bit pattern"))?,
        )),
        "str" => Value::Str(text(field(fields, "s")?)?),
        "date" => instant("days", omnigraph_reference::date_text)?,
        "dateTime" => instant("millis", omnigraph_reference::datetime_text)?,
        "ref" => Value::Ref {
            edge: field(fields, "edge")?
                .as_bool()
                .ok_or_else(|| malformed("a reference's kind"))?,
            type_name: text(field(fields, "type")?)?,
            type_order: field(fields, "typeId")?
                .as_u64()
                .ok_or_else(|| malformed("a reference's type id"))?,
            id: text(field(fields, "id")?)?,
        },
        other => return Err(malformed(format!("no atom `{other}`"))),
    })
}

/// An answered value as the reference interpreter's value.
fn answered_value(value: &Json) -> Result<Value, String> {
    let (name, fields) = constructor_of(value)?;
    match name {
        "atom" => answered_atom(field(fields, "a")?),
        "list" => Ok(Value::List(
            field(fields, "items")?
                .as_array()
                .ok_or_else(|| malformed("a list that is none"))?
                .iter()
                .map(answered_atom)
                .collect::<Result<_, _>>()?,
        )),
        other => Err(malformed(format!("no value `{other}`"))),
    }
}

// ---------------------------------------------------------------- snapshot

type Properties = HashMap<String, PropType>;

fn properties(row: &StoredRow<'_>, declared: Option<&Properties>) -> Result<Json, Unrepresentable> {
    let mut cells = Vec::with_capacity(row.properties.len());
    for (name, value) in &row.properties {
        let scalar = declared.and_then(|p| p.get(*name)).map(|p| p.scalar);
        cells.push(json!([name, stored_value(value, scalar)?]));
    }
    Ok(Json::Array(cells))
}

wire_record! {
    /// One stored node.
    fn node(row: &(&StoredRow<'_>, Option<&Properties>)) as NODE = "Node" {
        "id": json!(row.0.id),
        "props": properties(row.0, row.1)?,
    }
}

wire_record! {
    /// One stored edge.
    fn edge(row: &(&StoredRow<'_>, Option<&Properties>)) as EDGE = "Edge" {
        "id": json!(row.0.id),
        "src": json!(row.0.ends.map_or("", |ends| ends.0)),
        "dst": json!(row.0.ends.map_or("", |ends| ends.1)),
        "props": properties(row.0, row.1)?,
    }
}

/// A snapshot under construction: the catalog, the rows, each type's order.
struct Stored<'a> {
    catalog: &'a Catalog,
    graph: &'a Graph,
    orders: HashMap<(bool, String), u64>,
}

impl<'a> Stored<'a> {
    fn of(catalog: &'a Catalog, graph: &'a Graph) -> Self {
        Self {
            catalog,
            graph,
            orders: omnigraph_reference::type_orders(catalog),
        }
    }

    fn type_id(&self, edge: bool, name: &str) -> Json {
        json!(
            self.orders
                .get(&(edge, name.to_string()))
                .copied()
                .unwrap_or(0)
        )
    }
}

wire_record! {
    /// One node type's rows.
    fn node_table(table: &(&Stored<'_>, &str)) as NODE_TABLE = "NodeTable" {
        "name": json!(table.1),
        "typeId": table.0.type_id(false, table.1),
        "rows": {
            let declared = table.0.catalog.node_types.get(table.1).map(|t| &t.properties);
            let rows = table.0.graph.rows(table.0.catalog, false, table.1);
            Json::Array(
                rows.iter()
                    .map(|row| node(&(row, declared)))
                    .collect::<Result<_, _>>()?,
            )
        },
    }
}

wire_record! {
    /// One edge type's rows and its endpoint types.
    fn edge_table(table: &(&Stored<'_>, &str)) as EDGE_TABLE = "EdgeTable" {
        "name": json!(table.1),
        "typeId": table.0.type_id(true, table.1),
        "srcType": json!(table.0.catalog.edge_types.get(table.1).map_or("", |t| t.from_type.as_str())),
        "dstType": json!(table.0.catalog.edge_types.get(table.1).map_or("", |t| t.to_type.as_str())),
        "rows": {
            let declared = table.0.catalog.edge_types.get(table.1).map(|t| &t.properties);
            let rows = table.0.graph.rows(table.0.catalog, true, table.1);
            Json::Array(
                rows.iter()
                    .map(|row| edge(&(row, declared)))
                    .collect::<Result<_, _>>()?,
            )
        },
    }
}

wire_record! {
    /// The spellings a property access reads identity and endpoints through.
    fn system_columns(catalog: &Catalog) as SYSTEM_COLUMNS = "SystemColumns" {
        "id": json!(catalog.system_columns.id),
        "src": json!(catalog.system_columns.src),
        "dst": json!(catalog.system_columns.dst),
        "edgeType": json!(EDGE_TYPE_COLUMN),
    }
}

wire_record! {
    /// One snapshot: every declared type's rows, types in name order.
    fn snapshot(stored: &Stored<'_>) as SNAPSHOT = "Snapshot" {
        "system": system_columns(stored.catalog)?,
        "nodes": {
            let mut names: Vec<&String> = stored.catalog.node_types.keys().collect();
            names.sort();
            Json::Array(
                names
                    .into_iter()
                    .map(|name| node_table(&(stored, name.as_str())))
                    .collect::<Result<_, _>>()?,
            )
        },
        "edges": {
            let mut names: Vec<&String> = stored.catalog.edge_types.keys().collect();
            names.sort();
            Json::Array(
                names
                    .into_iter()
                    .map(|name| edge_table(&(stored, name.as_str())))
                    .collect::<Result<_, _>>()?,
            )
        },
    }
}

// --------------------------------------------------------------- arguments

/// What the oracle is asked.
enum Asked<'a> {
    /// One read with its caller's arguments.
    Read {
        stored: Stored<'a>,
        read: &'a CoreRead,
        params: &'a ParamMap,
    },
    /// A witness's reads, whose claims the oracle checks over its answers.
    Witness {
        stored: Stored<'a>,
        name: &'a str,
        reads: &'a [CoreRead],
    },
    /// The binding rule alone: whether a read's declarations accept a
    /// caller's arguments.
    Binding {
        read: &'a CoreRead,
        params: &'a ParamMap,
    },
}

/// The caller's arguments, in name order, each as it is written. Nothing
/// here reads a declared type: whether a declaration accepts an argument is
/// the binding rule's to say (`formal/GQ/Spec/Bind.lean`), and it is said
/// there only.
fn arguments(params: &ParamMap) -> Result<Json, Unrepresentable> {
    let mut names: Vec<&String> = params.keys().collect();
    names.sort();
    let mut args = Vec::with_capacity(names.len());
    for name in names {
        args.push(json!([name, wire::literal(&params[name])?]));
    }
    Ok(Json::Array(args))
}

/// A read's declarations and their defaults, as [`wire::read`] writes them.
fn declarations(read: &CoreRead) -> Result<(Json, Json), Unrepresentable> {
    let pairs = |items: Vec<(&String, Json)>| {
        Json::Array(
            items
                .into_iter()
                .map(|(name, value)| json!([name, value]))
                .collect(),
        )
    };
    let mut params = Vec::with_capacity(read.params.len());
    for (name, ty) in &read.params {
        params.push((name, wire::prop_type(ty)?));
    }
    let mut defaults = Vec::with_capacity(read.defaults.len());
    for (name, default) in &read.defaults {
        defaults.push((name, wire::literal(default)?));
    }
    Ok((pairs(params), pairs(defaults)))
}

wire_sum! {
    /// One request. `clock` is the reserved parameter `now()` reads.
    fn request(asked: &Asked<'_>) as REQUEST = "Request" {
        Asked::Read { stored, read, params } => "read" {
            "read": wire::read(read)?,
            "snapshot": snapshot(stored)?,
            "args": arguments(params)?,
            "clock": json!(NOW_PARAM_NAME),
        },
        Asked::Witness { stored, name, reads } => "witness" {
            "name": json!(name),
            "snapshot": snapshot(stored)?,
            "reads": Json::Array(reads.iter().map(wire::read).collect::<Result<_, _>>()?),
            "clock": json!(NOW_PARAM_NAME),
        },
        Asked::Binding { read, params } => "binding" {
            "params": declarations(read)?.0,
            "defaults": declarations(read)?.1,
            "args": arguments(params)?,
            "clock": json!(NOW_PARAM_NAME),
        },
    }
}

// ------------------------------------------------------------------ answer

/// The oracle's answer line as a [`FormalAnswer`], rows rendered by the
/// reference's renderer.
fn decode_answer(
    line: &str,
    catalog: &Catalog,
    graph: &Graph,
    read: &CoreRead,
) -> Result<FormalAnswer, String> {
    let answer: Json = serde_json::from_str(line).map_err(malformed)?;
    let (name, fields) = constructor_of(&answer)?;
    let what = || text(field(fields, "what")?);
    Ok(match name {
        "rows" => {
            let rows = field(fields, "rows")?
                .as_array()
                .ok_or_else(|| malformed("rows that are none"))?
                .iter()
                .map(|row| {
                    row.as_array()
                        .ok_or_else(|| malformed("a row that is none"))?
                        .iter()
                        .map(answered_value)
                        .collect::<Result<Vec<_>, _>>()
                })
                .collect::<Result<Vec<_>, _>>()?;
            let ordered = field(fields, "ordered")?
                .as_bool()
                .ok_or_else(|| malformed("an order flag that is none"))?;
            let renderer = Interpreter::new(catalog, graph, &HashMap::new());
            FormalAnswer::Rows(renderer.render_rows(&rows, &read.result), ordered)
        }
        "runtime" => FormalAnswer::Refused(ReferenceRefusal::Runtime {
            code: text(field(fields, "code")?)?,
            message: what()?,
        }),
        "input" => FormalAnswer::Refused(ReferenceRefusal::Input(what()?)),
        "unsupported" => FormalAnswer::Unsupported(what()?),
        "claims" | "binding" => return Err(malformed(format!("`{name}` in answer to a read"))),
        "malformed" => {
            return Err(format!(
                "the oracle could not decode the request: {}",
                what()?
            ));
        }
        other => return Err(malformed(format!("no answer `{other}`"))),
    })
}

// ------------------------------------------------------------------ oracle

struct Running {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
}

/// The compiled Lean evaluator, one child process answering in turn.
pub struct Oracle {
    path: PathBuf,
    running: Mutex<Option<Running>>,
}

impl Oracle {
    /// The oracle at `path`, once its wire schema is the pinned one: a
    /// binary built from other declarations would decode another format.
    pub fn at(path: PathBuf) -> Result<Self, String> {
        let printed = Self::command(&path)
            .arg("--wire-schema")
            .stdin(Stdio::null())
            .output()
            .map_err(|e| format!("the oracle at {} did not start: {e}", path.display()))?;
        let derived: Json = serde_json::from_slice(&printed.stdout).map_err(|e| {
            format!(
                "the oracle at {} printed no wire schema: {e}",
                path.display()
            )
        })?;
        let pinned: Json = serde_json::from_str(PINNED_SCHEMA).map_err(|e| e.to_string())?;
        if derived != pinned {
            return Err(format!(
                "the oracle at {} was built from other wire types than formal/wire-schema.json \
                 pins; rebuild it (`lake build` in formal/)",
                path.display()
            ));
        }
        Ok(Self {
            path,
            running: Mutex::new(None),
        })
    }

    /// The oracle's command, with an empty environment: the executable needs
    /// none, and nothing of this process's (a toolchain's library path
    /// least of all) reaches it.
    fn command(path: &PathBuf) -> Command {
        let mut command = Command::new(path);
        command.env_clear();
        command
    }

    fn start(&self) -> Result<Running, String> {
        let mut child = Self::command(&self.path)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .map_err(|e| format!("the oracle at {} did not start: {e}", self.path.display()))?;
        let stdin = child.stdin.take().expect("piped");
        let stdout = BufReader::new(child.stdout.take().expect("piped"));
        Ok(Running {
            child,
            stdin,
            stdout,
        })
    }

    /// One request line answered. A process that died (a stack it
    /// exhausted, a panic) fails this request and is replaced at the next.
    fn exchange(&self, line: &str) -> Result<String, String> {
        let mut running = self
            .running
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if running.is_none() {
            *running = Some(self.start()?);
        }
        let process = running.as_mut().expect("started");
        let mut answer = String::new();
        let sent = writeln!(process.stdin, "{line}").and_then(|()| process.stdin.flush());
        let received = sent.and_then(|()| process.stdout.read_line(&mut answer));
        match received {
            Ok(n) if n > 0 => Ok(answer),
            outcome => {
                let status = process.child.wait().ok();
                *running = None;
                Err(format!(
                    "the oracle stopped answering ({outcome:?}, exit {status:?})"
                ))
            }
        }
    }

    /// The Lean evaluator's answer for `read` over `graph`.
    pub fn answer(
        &self,
        catalog: &Catalog,
        graph: &Graph,
        read: &CoreRead,
        params: &ParamMap,
    ) -> Result<FormalAnswer, String> {
        let asked = Asked::Read {
            stored: Stored::of(catalog, graph),
            read,
            params,
        };
        let line = match request(&asked) {
            Ok(request) => request.to_string(),
            Err(unrepresentable) => {
                return Ok(FormalAnswer::Unsupported(unrepresentable.to_string()));
            }
        };
        decode_answer(&self.exchange(&line)?, catalog, graph, read)
    }

    /// The binding rule's verdict on `params` for `read`'s declarations
    /// (`formal/GQ/Spec/Bind.lean`): `Ok(())` where every declaration takes a
    /// value its type accepts, the rule's reason where one does not. The
    /// read's term is not evaluated.
    pub fn binding(&self, read: &CoreRead, params: &ParamMap) -> Result<BindingVerdict, String> {
        let line = match request(&Asked::Binding { read, params }) {
            Ok(request) => request.to_string(),
            Err(unrepresentable) => return Ok(BindingVerdict::NoRow(unrepresentable.to_string())),
        };
        let answer: Json = serde_json::from_str(&self.exchange(&line)?).map_err(malformed)?;
        let (constructor, fields) = constructor_of(&answer)?;
        match constructor {
            "binding" => {
                let accepted = field(fields, "accepted")?
                    .as_bool()
                    .ok_or_else(|| malformed("a verdict that is none"))?;
                Ok(if accepted {
                    BindingVerdict::Accepts
                } else {
                    BindingVerdict::Refuses(text(field(fields, "why")?)?)
                })
            }
            "unsupported" => Ok(BindingVerdict::NoRow(text(field(fields, "what")?)?)),
            other => Err(format!(
                "the oracle answered a binding request with `{other}`: {answer}"
            )),
        }
    }

    /// Every witness the Lean library defines (`gq-oracle --witnesses`).
    pub fn witnesses(&self) -> Result<Vec<Witness>, String> {
        let printed = Self::command(&self.path)
            .arg("--witnesses")
            .stdin(Stdio::null())
            .output()
            .map_err(|e| format!("the oracle did not list its witnesses: {e}"))?;
        serde_json::from_slice(&printed.stdout)
            .map_err(|e| format!("the oracle's witnesses are malformed: {e}"))
    }

    /// The claims of the witness `name` that do not hold over the Lean
    /// evaluator's answers for its compiled `reads` on `graph`.
    pub fn failed_claims(
        &self,
        name: &str,
        catalog: &Catalog,
        graph: &Graph,
        reads: &[CoreRead],
    ) -> Result<Vec<String>, String> {
        let asked = Asked::Witness {
            stored: Stored::of(catalog, graph),
            name,
            reads,
        };
        let line = request(&asked).map_err(|e| e.to_string())?.to_string();
        let answer: Json = serde_json::from_str(&self.exchange(&line)?).map_err(malformed)?;
        let (constructor, fields) = constructor_of(&answer)?;
        match constructor {
            "claims" => field(fields, "failed")?
                .as_array()
                .ok_or_else(|| malformed("claims that are none"))?
                .iter()
                .map(text)
                .collect(),
            other => Err(format!(
                "the oracle answered the witness `{name}` with `{other}`: {answer}"
            )),
        }
    }
}

/// What the binding rule says of a read's declarations and a caller's
/// arguments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BindingVerdict {
    /// Every declaration takes a value its declared type accepts.
    Accepts,
    /// A declaration does not, with the rule's reason.
    Refuses(String),
    /// The rule has no row for a declared type (a list of vectors or of
    /// Blobs), or the wire cannot carry an argument (an integer outside 64
    /// bits).
    NoRow(String),
}

/// One witness of the Lean library: a graph, reads as GQ text, and what the
/// reads show (`formal/GQ/Witness.lean`).
#[derive(Debug, Clone, serde::Deserialize)]
pub struct Witness {
    /// The case's file stem, after `formal_`.
    pub name: String,
    /// The theorems the witness is a case of.
    pub theorems: Vec<String>,
    pub notes: Vec<String>,
    /// The `.pg` schema.
    pub schema: String,
    /// The graph, one load line per node and edge.
    pub seed: Vec<String>,
    /// The reads, each a name and its GQ text.
    pub queries: Vec<(String, String)>,
}

impl Drop for Oracle {
    fn drop(&mut self) {
        if let Ok(mut running) = self.running.lock()
            && let Some(mut process) = running.take()
        {
            drop(process.stdin);
            let _ = process.child.wait();
        }
    }
}

/// Whether the oracle must take part ([`REQUIRE_ENV`]).
pub fn required() -> bool {
    std::env::var(REQUIRE_ENV).is_ok_and(|v| !v.is_empty() && v != "0")
}

/// The configured oracle: `None` where [`ORACLE_ENV`] is unset. An oracle
/// that is named and cannot serve is an error, never a skip.
pub fn oracle() -> Result<Option<&'static Oracle>, String> {
    static ORACLE: OnceLock<Result<Option<Oracle>, String>> = OnceLock::new();
    ORACLE
        .get_or_init(|| match std::env::var_os(ORACLE_ENV) {
            Some(path) if !path.is_empty() => Oracle::at(PathBuf::from(path)).map(Some),
            _ => Ok(None),
        })
        .as_ref()
        .map(Option::as_ref)
        .map_err(Clone::clone)
}

/// How two answers of one read compare, as the reference is compared with
/// the engine: rows as ordered rows or as bags, a run-time refusal by its
/// code, a refusal of the arguments by its kind.
#[derive(Debug, Clone, PartialEq)]
pub enum Agreement {
    Agrees,
    /// Both refused at run time, with different codes. The RFC fixes each
    /// row's refusal, not which one a read reports when its rows fail in
    /// different ways, so the law decides whether the read can raise both.
    RefusedOtherwise {
        formal: String,
        reference: String,
    },
    Disagrees(String),
}

/// The Lean answer against the reference's, each row compared bit for bit
/// ([`omnigraph_gqt_core::exact_row`]): the two apply the same exact float
/// rules, so `-0.0` is not `0.0` and no digit is rounded away.
pub fn compare(
    formal: &Result<Vec<Json>, ReferenceRefusal>,
    reference: &Result<Vec<Json>, ReferenceRefusal>,
    ordered: bool,
) -> Agreement {
    let canonical = |rows: &[Json]| {
        let mut rows: Vec<String> = rows.iter().map(omnigraph_gqt_core::exact_row).collect();
        if !ordered {
            rows.sort();
        }
        rows
    };
    match (formal, reference) {
        (Ok(formal), Ok(reference)) if canonical(formal) == canonical(reference) => {
            Agreement::Agrees
        }
        (Ok(formal), Ok(reference)) => Agreement::Disagrees(format!(
            "the rows differ\nlean: {}\nreference: {}",
            Json::Array(formal.clone()),
            Json::Array(reference.clone())
        )),
        (
            Err(ReferenceRefusal::Runtime { code: formal, .. }),
            Err(ReferenceRefusal::Runtime {
                code: reference, ..
            }),
        ) if formal == reference => Agreement::Agrees,
        (
            Err(ReferenceRefusal::Runtime { code: formal, .. }),
            Err(ReferenceRefusal::Runtime {
                code: reference, ..
            }),
        ) => Agreement::RefusedOtherwise {
            formal: formal.clone(),
            reference: reference.clone(),
        },
        (Err(ReferenceRefusal::Input(_)), Err(ReferenceRefusal::Input(_))) => Agreement::Agrees,
        (formal, reference) => {
            let show = |answer: &Result<Vec<Json>, ReferenceRefusal>| match answer {
                Ok(rows) => Json::Array(rows.clone()).to_string(),
                Err(refusal) => format!("refused: {refusal}"),
            };
            Agreement::Disagrees(format!(
                "one answered rows and the other refused, or they refused in different \
                 ways\nlean: {}\nreference: {}",
                show(formal),
                show(reference)
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Everything Rust writes to or reads from the oracle, the compiler's
    /// export and this module's types together, is exactly what
    /// `formal/wire-schema.json` pins, which the Lean side derives from its
    /// declarations. A red pin after a change on either side means the other
    /// has not followed (`formal/README.md`).
    #[test]
    fn the_bridge_and_the_core_export_cover_the_pinned_wire_schema() {
        let pinned: Json = serde_json::from_str(PINNED_SCHEMA).unwrap();
        let written: Vec<WireType> = wire::SCHEMA.iter().chain(SCHEMA).copied().collect();
        let written = wire::schema_json(&written);
        let names = |schema: &Json| -> std::collections::BTreeSet<String> {
            schema.as_object().unwrap().keys().cloned().collect()
        };
        assert_eq!(names(&written), names(&pinned), "the wire types differ");
        for (name, constructors) in written.as_object().unwrap() {
            assert_eq!(
                Some(constructors),
                pinned.get(name),
                "wire type `{name}` differs from formal/wire-schema.json"
            );
        }
    }

    #[test]
    fn an_answered_instant_renders_as_the_engine_spells_it() {
        let date = answered_atom(&json!({"date": {"days": 19_000}})).unwrap();
        assert_eq!(date, Value::Str("2022-01-08".into()));
        let instant = answered_atom(&json!({"dateTime": {"millis": 1_500}})).unwrap();
        assert_eq!(instant, Value::Str("1970-01-01T00:00:01.500".into()));
        let whole = answered_atom(&json!({"dateTime": {"millis": -1_000}})).unwrap();
        assert_eq!(whole, Value::Str("1969-12-31T23:59:59".into()));
    }

    #[test]
    fn a_stored_value_is_written_at_its_declared_type() {
        let float = stored_value(&Value::Int(2), Some(ScalarType::F64)).unwrap();
        assert_eq!(
            float.to_string(),
            r#"{"atom":{"a":{"float":{"bits":"4611686018427387904"}}}}"#
        );
        let date = stored_value(&Value::Str("1970-01-02".into()), Some(ScalarType::Date)).unwrap();
        assert_eq!(date.to_string(), r#"{"atom":{"a":{"date":{"days":1}}}}"#);
        let text = stored_value(&Value::Str("1970-01-02".into()), Some(ScalarType::String));
        assert_eq!(
            text.unwrap().to_string(),
            r#"{"atom":{"a":{"str":{"s":"1970-01-02"}}}}"#
        );
        assert!(stored_value(&Value::Str("soon".into()), Some(ScalarType::Date)).is_err());
    }

    #[test]
    fn two_answers_agree_on_the_same_rows_or_one_refusal() {
        let rows = |texts: &[&str]| -> Result<Vec<Json>, ReferenceRefusal> {
            Ok(texts.iter().map(|t| json!({"a": t})).collect())
        };
        assert_eq!(
            compare(&rows(&["x", "y"]), &rows(&["y", "x"]), false),
            Agreement::Agrees
        );
        assert!(matches!(
            compare(&rows(&["x", "y"]), &rows(&["y", "x"]), true),
            Agreement::Disagrees(_)
        ));
        // Rows agree exactly: a zero keeps its sign, a float its every bit
        // and a number its kind.
        let one =
            |value: Json| -> Result<Vec<Json>, ReferenceRefusal> { Ok(vec![json!({"a": value})]) };
        assert_eq!(
            compare(&one(json!(-0.0)), &one(json!(-0.0)), false),
            Agreement::Agrees
        );
        for (left, right) in [
            (json!(-0.0), json!(0.0)),
            (json!(0.1), json!(0.1 + 1e-13)),
            (json!(2), json!(2.0)),
        ] {
            assert!(
                matches!(
                    compare(&one(left.clone()), &one(right.clone()), false),
                    Agreement::Disagrees(_)
                ),
                "{left} and {right}"
            );
        }
        let refused = |code: &str| -> Result<Vec<Json>, ReferenceRefusal> {
            Err(ReferenceRefusal::Runtime {
                code: code.into(),
                message: String::new(),
            })
        };
        assert_eq!(
            compare(&refused("E2"), &refused("E2"), false),
            Agreement::Agrees
        );
        assert!(matches!(
            compare(&refused("E1"), &refused("E2"), false),
            Agreement::RefusedOtherwise { .. }
        ));
        assert!(matches!(
            compare(&refused("E1"), &rows(&[]), false),
            Agreement::Disagrees(_)
        ));
    }
}
