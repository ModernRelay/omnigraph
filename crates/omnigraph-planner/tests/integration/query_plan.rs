//! The read-path plan (RFC 0068 milestone 3): a GQ query resolves to a tree
//! and `rewrite` writes each bound scan's projection from what the whole
//! tree reads through its binding. Synthetic sources expose planner states
//! and JSON structure that the GQT plan assertions cannot observe.

use std::collections::BTreeSet;
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, SchemaRef};
use omnigraph_compiler::SYSTEM_COLUMNS_V3;
use omnigraph_compiler::ir::{IRExpr, IROrdering, IRProjection};
use omnigraph_compiler::query::value::{AggFunc, CompOp, Literal};
use omnigraph_compiler::settings::Traversal;
use omnigraph_compiler::traversal::{EdgeMember, EdgeSelection};
use omnigraph_compiler::types::{AggSignature, Direction, ExprType, PropType, ScalarType};
use omnigraph_planner::optimizer::resolve;
use omnigraph_planner::read_shape::{PatternStep, ReadShape};
use omnigraph_planner::{
    AccessPath, AdjacencyProof, Bounds, ExpandMode, ExpandPolicy, ExpandStatistics, FragmentStat,
    LogicalNode, LogicalPlan, MemorySource, NodeTypeSpec, Operation, PhysicalNode, PhysicalPlan,
    PlanError, PlanSource, SideId, TableRef, rewrite,
};

const PROPERTIES: &[&str] = &[
    "slug", "state", "rank", "title", "probe", "edits", "body", "k_ref", "kind", "kind_ref", "x",
    "text",
];

fn schema() -> SchemaRef {
    let mut fields = vec![Field::new(SYSTEM_COLUMNS_V3.id, DataType::Utf8, false)];
    fields.extend(
        PROPERTIES
            .iter()
            .map(|name| Field::new(*name, DataType::Utf8, true)),
    );
    fields.push(Field::new(
        "embedding",
        DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), 4),
        true,
    ));
    Arc::new(Schema::new(fields))
}

/// One node type `T`: key `slug`, every property an object member except the
/// `Vector` column `embedding`.
fn source() -> MemorySource {
    source_with_rows(None)
}

fn source_with_rows(row_count: Option<u64>) -> MemorySource {
    MemorySource::default().with_node_type("T", node_type("T", row_count))
}

/// A node type shaped like `T` (key `slug`, the same properties) under
/// `type_name`, with `row_count` rows.
fn node_type(type_name: &str, row_count: Option<u64>) -> NodeTypeSpec {
    let mut object_columns = vec![SYSTEM_COLUMNS_V3.id.to_string()];
    object_columns.extend(PROPERTIES.iter().map(|name| name.to_string()));
    NodeTypeSpec {
        table: TableRef::dataset(
            format!("node:{type_name}"),
            format!("node/{type_name}"),
            None,
        ),
        version: Some(7),
        columns: SYSTEM_COLUMNS_V3,
        schema: schema(),
        key: vec!["slug".to_string()],
        object_columns,
        object_fields: schema()
            .fields()
            .iter()
            .filter(|field| field.name() != "embedding")
            .map(|field| {
                Field::new(
                    if field.name() == SYSTEM_COLUMNS_V3.id {
                        "@id"
                    } else {
                        field.name()
                    },
                    field.data_type().clone(),
                    field.is_nullable(),
                )
            })
            .collect(),
        row_count,
    }
}

fn scan(variable: &str) -> PatternStep {
    scan_of(variable, "T")
}

fn scan_of(variable: &str, type_name: &str) -> PatternStep {
    PatternStep::NodeScan {
        variable: variable.to_string(),
        type_name: type_name.to_string(),
    }
}

fn property_type(property: &str) -> ExprType {
    let (scalar, nullable) = match property {
        "__id" | "__src" | "__dst" | "~edge_type" => (ScalarType::String, false),
        "_score" | "_distance" => (ScalarType::F32, false),
        "embedding" => (ScalarType::Vector(4), true),
        name if PROPERTIES.contains(&name) => (ScalarType::String, true),
        name => panic!("untyped fixture property {name}"),
    };
    ExprType::from_prop(&PropType::scalar(scalar, nullable))
}

fn value_type(scalar: ScalarType, nullable: bool) -> ExprType {
    ExprType::from_prop(&PropType::scalar(scalar, nullable))
}

fn prop(variable: &str, property: &str) -> IRExpr {
    IRExpr::PropAccess {
        variable: variable.to_string(),
        property: property.to_string(),
        ty: property_type(property),
    }
}

fn projection(expr: IRExpr, pipeline: &[PatternStep]) -> IRProjection {
    let ty = match &expr {
        IRExpr::Aggregate { signature, .. } => signature.result.clone(),
        IRExpr::Literal(Literal::String(_), _) => {
            ExprType::from_prop(&PropType::scalar(ScalarType::String, false))
        }
        IRExpr::Variable(variable, _) => {
            let name = pipeline
                .iter()
                .find_map(|op| match op {
                    PatternStep::NodeScan {
                        variable: bound,
                        type_name,
                        ..
                    } if bound == variable => Some(type_name),
                    PatternStep::Expand {
                        dst_var, dst_type, ..
                    } if dst_var == variable => Some(dst_type),
                    _ => None,
                })
                .expect("fixture return variable is bound");
            ExprType::Node {
                type_name: name.clone(),
                nullable: false,
            }
        }
        IRExpr::PropAccess { property, .. } => property_type(property),
        other => panic!("untyped fixture return {other:?}"),
    };
    fn name(expr: &IRExpr) -> String {
        match expr {
            IRExpr::PropAccess {
                variable,
                property,
                ty: _,
            } => format!("{variable}.{property}"),
            IRExpr::Variable(variable, _) => variable.clone(),
            IRExpr::Literal(Literal::String(_), _) => "literal".into(),
            IRExpr::Aggregate { arg, .. } => name(arg),
            other => panic!("unnamed fixture return {other:?}"),
        }
    }
    IRProjection {
        column: name(&expr),
        expr,
        alias: None,
        ty,
    }
}

/// The explain node below a plan's root cut: its `Limit` (a physical
/// `Page`) and the `Sort` the tie rule (or the query's `order`) puts under
/// it.
fn under_cut(json: &serde_json::Value) -> &serde_json::Value {
    let mut node = json;
    while matches!(node["node"].as_str(), Some("Limit" | "Page" | "Sort")) {
        node = &node["inputs"][0];
    }
    node
}

fn ir(pipeline: Vec<PatternStep>, returns: Vec<IRExpr>, order_by: Vec<IRExpr>) -> Operation {
    Operation::Query(Box::new(ReadShape {
        name: "q".to_string(),
        params: vec![],
        return_exprs: returns
            .into_iter()
            .map(|expr| projection(expr, &pipeline))
            .collect(),
        distinct: false,
        pipeline,
        order_by: order_by
            .into_iter()
            .map(|expr| IROrdering {
                expr,
                descending: false,
                nulls_first: None,
            })
            .collect(),
        limit: Some(10),
        limit_param: None,
        inherited_order: false,
        written_columns: Vec::new(),
        made_up: Default::default(),
        work: Default::default(),
    }))
}

fn planned(op: &Operation) -> (LogicalPlan, Vec<&'static str>) {
    let source = source();
    let mut plan = resolve(op, &source).expect("a query resolves");
    let fired = rewrite(&mut plan, &source).expect("rewrite runs");
    (plan, fired)
}

fn projection_of(plan: &LogicalPlan, binding: &str) -> BTreeSet<String> {
    plan.live()
        .find_map(|(_, node)| match node {
            LogicalNode::TableScan { spec, .. } if spec.binding.as_deref() == Some(binding) => {
                Some(
                    spec.projection
                        .clone()
                        .expect("the pass wrote a projection"),
                )
            }
            _ => None,
        })
        .unwrap_or_else(|| panic!("no scan bound to `{binding}`"))
        .into_iter()
        .collect()
}

fn set(columns: &[&str]) -> BTreeSet<String> {
    columns.iter().map(|column| column.to_string()).collect()
}

fn object_columns() -> BTreeSet<String> {
    let mut columns = set(&[SYSTEM_COLUMNS_V3.id]);
    columns.extend(PROPERTIES.iter().map(|name| name.to_string()));
    columns
}

fn expand(src: &str, dst: &str) -> PatternStep {
    PatternStep::Expand {
        src_var: src.to_string(),
        dst_var: dst.to_string(),
        edges: EdgeSelection::Named(EdgeMember {
            edge_type: "knows".to_string(),
            direction: Direction::Out,
        }),
        src_type: "T".to_string(),
        dst_type: "T".to_string(),
        min_hops: 1,
        max_hops: Some(1),
        edge_binding: None,
    }
}

/// The `where` conjuncts `preds` as filter steps, in order.
fn filters(preds: Vec<IRExpr>) -> Vec<PatternStep> {
    preds
        .into_iter()
        .map(|pred| PatternStep::Filter { pred, fails: false })
        .collect()
}

use crate::fixture_bounds;

fn bounds() -> Bounds {
    fixture_bounds::BOUNDS
}

/// The physical plan and the fired passes of `op` over `source`.
fn physical(op: &Operation, source: &dyn PlanSource) -> (PhysicalPlan, Vec<&'static str>) {
    let mut plan = resolve(op, source).expect("resolve traversal");
    let fired = rewrite(&mut plan, source).expect("rewrite traversal");
    let optimized = omnigraph_planner::physical_plan(&mut plan, source, &bounds(), fired)
        .expect("lower traversal");
    (optimized.physical, optimized.fired)
}

/// Synthetic same-type edges keep the fixture table cardinality consistent.
fn knows_statistics(rows: u64) -> ExpandStatistics {
    ExpandStatistics {
        edge_count: rows * 10,
        src_node_count: rows,
        dst_node_count: rows,
        max_frontier_cap: 1024,
        max_hops_cap: 6,
    }
}

/// Every physical `Expand` of the plan, in post-order, as `(mode, estimate)`.
fn expand_modes(plan: &PhysicalPlan) -> Vec<(ExpandMode, Option<u64>)> {
    plan.post_order()
        .into_iter()
        .filter_map(|id| match plan.node(id) {
            Some(PhysicalNode::Expand {
                mode,
                frontier_estimate,
                ..
            }) => Some((*mode, *frontier_estimate)),
            _ => None,
        })
        .collect()
}

/// The explain JSON of every physical `Expand`, in pre-order.
fn expand_json(node: &serde_json::Value, out: &mut Vec<serde_json::Value>) {
    if node["node"] == "Expand" {
        out.push(node.clone());
    }
    for input in node["inputs"].as_array().into_iter().flatten() {
        expand_json(input, out);
    }
}

/// The access path of every traversal destination in post-order (a dependent
/// scan is `id_lookup`, a `HashJoin` node `hash_join`), and what the explain
/// JSON prints for the one destination.
fn access_paths(plan: &PhysicalPlan) -> (Vec<AccessPath>, serde_json::Value) {
    let paths = plan
        .post_order()
        .into_iter()
        .filter_map(|id| match plan.node(id) {
            Some(PhysicalNode::Scan {
                source: omnigraph_planner::ScanInput::Dependent { .. },
                ..
            }) => Some(AccessPath::IdLookup),
            Some(PhysicalNode::HashJoin { .. }) => Some(AccessPath::HashJoin),
            _ => None,
        })
        .collect();
    let json = plan.to_json();
    let destination = &under_cut(&json)["inputs"][0];
    let access = if destination["node"] == "HashJoin" {
        assert_eq!(destination["fallback"], "id_lookup");
        serde_json::json!("hash_join")
    } else {
        assert_eq!(destination["id_restriction"], "input");
        destination["access"].clone()
    };
    (paths, access)
}

const POOL_BYTES: u64 = 150 * 1024 * 1024;

/// `source` under the 150 MiB pool with 4 MiB of `node:T` data files: a
/// build side that fits one part in four of the pool.
fn pooled(source: MemorySource) -> MemorySource {
    source
        .with_query_memory_pool_bytes(POOL_BYTES)
        .with_table_data_bytes("node:T", 4 * 1024 * 1024)
}

#[path = "../query_plan/cost.rs"]
mod cost;
#[path = "../query_plan/explain.rs"]
mod explain;
#[path = "../query_plan/logical.rs"]
mod logical;

#[path = "../query_plan/edge_selections.rs"]
mod edge_selections;

/// The planner charges the read's plan budget as it plans
/// (`omnigraph_compiler::budget`): one unit per shape step it resolves and
/// per join order it explores, and the shape's size for each pass. A read
/// planned past its budget is refused with `T70` by the charge that passes
/// it, with at most twice the budget's planning done: a shape of more steps
/// than the budget stops in resolution, a smaller one in the pass that
/// passes it.
#[test]
fn a_plan_past_its_budget_stops_within_twice_the_budget() {
    use omnigraph_compiler::budget::WorkRecord;
    use omnigraph_compiler::query::value::BinaryOp;
    use omnigraph_planner::{Unrouted, plan_query};
    for budget in [256usize, 1024, 4096] {
        for steps in [2 * budget, budget / 4] {
            let mut pipeline = vec![scan("a")];
            pipeline.extend((0..steps).map(|i| PatternStep::Filter {
                pred: IRExpr::binary(
                    prop("a", "slug"),
                    BinaryOp::Compare(CompOp::Eq),
                    IRExpr::Literal(Literal::String(i.to_string()), property_type("slug")),
                ),
                fails: false,
            }));
            let Operation::Query(mut query) = ir(pipeline, vec![prop("a", "slug")], vec![]) else {
                unreachable!("a read")
            };
            query.work = WorkRecord::fresh(budget as u64);
            let refused = futures::executor::block_on(plan_query(&query, &source(), &bounds()))
                .expect_err("planned past its budget");
            let Unrouted::UnsupportedQuery { diagnostic } = refused else {
                panic!("{budget}/{steps}: {refused:?}");
            };
            assert_eq!(diagnostic.code.as_str(), "T70", "{}", diagnostic.message);
            let message = &diagnostic.message;
            let total: usize = message
                .split(" work units at ")
                .nth(1)
                .and_then(|rest| rest.split(' ').next())
                .and_then(|n| n.parse().ok())
                .unwrap_or_else(|| panic!("no total in {message}"));
            assert!(
                (budget + 1..=2 * budget).contains(&total),
                "{budget}/{steps}: {message}"
            );
            assert!(
                message.contains(&format!("(planning {total})")),
                "{message}"
            );
            assert!(message.contains("planning `q` grew the most"), "{message}");
        }
    }
}
