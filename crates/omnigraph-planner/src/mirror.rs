//! Serde mirrors of a [`BoundPlan`]: one planner-owned type per embedded
//! type that derives no `Serialize` (the compiler's `IRExpr` family and
//! `Literal`, Arrow's schema), with `From` into the mirror and `TryFrom` out
//! of it. The mirror is the serialized form and the comparable form of a
//! plan; nothing executes from it directly.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, SchemaRef};
use omnigraph_compiler::ir::core::ScoreKind;
use omnigraph_compiler::ir::expr::{ScalarFunc, TermsMode};
use omnigraph_compiler::ir::{
    BlockAggregateExpr, IRExpr, IROrdering, IRProjection, SubqueryPredicate,
};
use omnigraph_compiler::query::syntax::ArithOp;
use omnigraph_compiler::query::value::{AggFunc, BinaryOp, CompOp, Literal};
use omnigraph_compiler::traversal::{EdgeMember, EdgeSelection};
use omnigraph_compiler::types::Direction;
use omnigraph_compiler::{SYSTEM_COLUMNS_META, SYSTEM_COLUMNS_V3, SystemColumns};
use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::aggregate::AggregateSpec;
use crate::bound::{BoundPlan, ValueTable};
use crate::cost::{
    AccessPath, AntiJoinStrategy, EstimateRecord, ExpandMode, ExpandPolicy, ValidateRemoval,
};
use crate::error::PlanError;
use crate::logical::{
    ColumnRef, CsvSourceSpec, DeltaSourceSpec, FragmentWriteSpec, GqFilter, KeyJoinKind, Predicate,
    RuntimeFilterSpec, ScanAccess, ScanSpec, ValidateSpec,
};
use crate::operation::TableRef;
use crate::physical::{
    Assumptions, Estimate, FuseArm, Hop, HydratedBinding, NearestPolicy, NodeId, OrderKey,
    OverfetchRung, PhysicalNode, PhysicalPlan, Prefilter, Properties, RankScope, RankedAccess,
    ScanInput, StatisticSource,
};
use crate::read_shape::{InnerRead, TargetWindow};
use crate::source::SideId;
use omnigraph_compiler::types::{AggSignature, ExprType};

fn internal(detail: impl std::fmt::Display) -> PlanError {
    PlanError::Internal(format!("the plan mirror does not read back: {detail}"))
}

/// Stable selector spelling shared by explain and saved plans, independent
/// of the compiler's Rust enum names.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EdgeSelectionMirror {
    pub kind: EdgeSelectionKind,
    pub members: Vec<EdgeMemberMirror>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EdgeSelectionKind {
    Named,
    Alternation,
    Wildcard,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EdgeMemberMirror {
    pub edge_type: String,
    pub direction: DirectionMirror,
}

impl From<&EdgeSelection> for EdgeSelectionMirror {
    fn from(selection: &EdgeSelection) -> Self {
        Self {
            kind: match selection {
                EdgeSelection::Named(_) => EdgeSelectionKind::Named,
                EdgeSelection::Alternation(_) => EdgeSelectionKind::Alternation,
                EdgeSelection::Wildcard(_) => EdgeSelectionKind::Wildcard,
            },
            members: selection
                .members()
                .iter()
                .map(|member| EdgeMemberMirror {
                    edge_type: member.edge_type.clone(),
                    direction: member.direction.into(),
                })
                .collect(),
        }
    }
}

impl TryFrom<EdgeSelectionMirror> for EdgeSelection {
    type Error = PlanError;

    fn try_from(mirror: EdgeSelectionMirror) -> Result<Self, Self::Error> {
        let valid_count = match mirror.kind {
            EdgeSelectionKind::Named => mirror.members.len() == 1,
            EdgeSelectionKind::Alternation => !mirror.members.is_empty(),
            EdgeSelectionKind::Wildcard => true,
        };
        if !valid_count
            || mirror
                .members
                .iter()
                .any(|member| member.edge_type.is_empty())
            || mirror
                .members
                .windows(2)
                .any(|pair| pair[0].edge_type >= pair[1].edge_type)
        {
            return Err(internal(
                "edge selection requires canonical unique members and valid cardinality",
            ));
        }
        let mut members: Vec<_> = mirror
            .members
            .into_iter()
            .map(|member| EdgeMember {
                edge_type: member.edge_type,
                direction: member.direction.into(),
            })
            .collect();
        Ok(match mirror.kind {
            EdgeSelectionKind::Named => Self::Named(members.remove(0)),
            EdgeSelectionKind::Alternation => Self::Alternation(members),
            EdgeSelectionKind::Wildcard => Self::Wildcard(members),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BoundPlanMirror {
    pub plan: PlanMirror,
    pub values: ValueTableMirror,
}

impl From<&BoundPlan> for BoundPlanMirror {
    fn from(bound: &BoundPlan) -> Self {
        Self {
            plan: PlanMirror::from(&bound.plan),
            values: ValueTableMirror::from(&bound.values),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ValueTableMirror {
    pub params: BTreeMap<String, LiteralMirror>,
    pub vectors: BTreeMap<NodeId, Vec<f32>>,
}

impl From<&ValueTable> for ValueTableMirror {
    fn from(values: &ValueTable) -> Self {
        Self {
            params: values
                .params
                .iter()
                .map(|(name, literal)| (name.clone(), LiteralMirror::from(literal)))
                .collect(),
            vectors: values.vectors.clone(),
        }
    }
}

impl From<ValueTableMirror> for ValueTable {
    fn from(mirror: ValueTableMirror) -> Self {
        Self {
            params: Arc::new(
                mirror
                    .params
                    .into_iter()
                    .map(|(name, literal)| (name, Literal::from(literal)))
                    .collect(),
            ),
            vectors: mirror.vectors,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PlanMirror {
    pub slots: Vec<Option<NodeMirror>>,
    pub properties: Vec<Option<PropertiesMirror>>,
    pub root: NodeId,
    pub assumptions: Assumptions,
}

impl From<&PhysicalPlan> for PlanMirror {
    fn from(plan: &PhysicalPlan) -> Self {
        Self {
            slots: plan
                .slots()
                .iter()
                .map(|slot| slot.as_ref().map(NodeMirror::from))
                .collect(),
            properties: plan
                .property_slots()
                .iter()
                .map(|slot| slot.as_ref().map(PropertiesMirror::from))
                .collect(),
            root: plan.root(),
            assumptions: plan.assumptions().clone(),
        }
    }
}

impl TryFrom<PlanMirror> for PhysicalPlan {
    type Error = PlanError;

    fn try_from(mirror: PlanMirror) -> Result<Self, PlanError> {
        let slots = mirror
            .slots
            .into_iter()
            .map(|slot| slot.map(PhysicalNode::try_from).transpose())
            .collect::<Result<Vec<_>, _>>()?;
        let properties = mirror
            .properties
            .into_iter()
            .map(|slot| slot.map(Properties::try_from).transpose())
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self::from_parts(
            slots,
            properties,
            mirror.root,
            mirror.assumptions,
        ))
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "node")]
pub enum NodeMirror {
    MetadataCount {
        spec: ScanSpecMirror,
        return_exprs: Vec<ProjectionMirror>,
    },
    Scan {
        source: ScanInputMirror,
        spec: ScanSpecMirror,
        ordered: bool,
        keys_only: bool,
        ranked: Option<Box<RankedMirror>>,
    },
    SortMergeJoin {
        left: NodeId,
        right: NodeId,
        kind: KeyJoinKind,
        on: String,
        build: bool,
        drop_equal_addresses: bool,
    },
    HashJoin {
        probe: NodeId,
        build: NodeId,
        binding: String,
        fallback: Option<AccessPath>,
    },
    HydrateByAddress {
        input: NodeId,
        side: SideId,
    },
    HydrateColumns {
        input: NodeId,
        bindings: Vec<HydratedBinding>,
    },
    RowCompare {
        input: NodeId,
    },
    ClassifyThreeWay {
        input: NodeId,
    },
    Limit {
        input: NodeId,
        rows: usize,
    },
    TargetCut {
        input: NodeId,
        binding: String,
        targets: usize,
    },
    Score {
        input: NodeId,
        binding: String,
        type_name: String,
        property: String,
        kind: ScoreKindMirror,
        query: ExprMirror,
        fallback: Option<crate::Bm25Pass>,
    },
    Let {
        input: NodeId,
        name: String,
        value: ExprMirror,
    },
    Page {
        input: NodeId,
        rows: usize,
        bytes: u64,
        resume: Option<String>,
    },
    CrossJoin {
        left: NodeId,
        right: NodeId,
    },
    /// A `CrossJoin` with conjuncts, under its own tag so a reader that knows
    /// only the plain `CrossJoin` refuses it instead of dropping the filters.
    FilteredCrossJoin {
        left: NodeId,
        right: NodeId,
        filters: Vec<ExprMirror>,
    },
    ContainsJoin {
        left: NodeId,
        right: NodeId,
        haystack: (String, String),
        needle: (String, String),
        conjunct: ExprMirror,
        residual: Vec<ExprMirror>,
    },
    Filter {
        input: NodeId,
        filters: Vec<ExprMirror>,
    },
    Expand {
        input: NodeId,
        src: String,
        dst: String,
        edges: EdgeSelectionMirror,
        src_type: String,
        dst_type: String,
        min_hops: u32,
        max_hops: Option<u32>,
        edge_binding: Option<String>,
        mode: ExpandMode,
        frontier_estimate: Option<u64>,
        policy: ExpandPolicy,
        versions: BTreeMap<String, Option<u64>>,
    },
    AntiJoin {
        input: NodeId,
        inner: NodeId,
        outer_var: String,
        predicate: SubqueryPredicateMirror,
        aggregate: Option<AggregateSpec>,
        strategy: AntiJoinStrategy,
        #[serde(default)]
        fallback: Option<AccessPath>,
    },
    OptionalJoin {
        input: NodeId,
        inner: NodeId,
        outer_var: String,
    },
    Union {
        left: NodeId,
        right: NodeId,
        bindings: Vec<String>,
    },
    Unit {},
    OuterReference {
        outer_var: String,
    },
    Correlate {
        input: Option<NodeId>,
        inner: NodeId,
        outer_var: Option<String>,
        read: InnerReadMirror,
        tiebreak: Vec<ColumnRef>,
    },
    Fuse {
        arms: Vec<FuseArm>,
        target: String,
        k: Option<ExprMirror>,
        weights: Option<ExprMirror>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        partition: Option<String>,
    },
    Projection {
        input: NodeId,
        return_exprs: Vec<ProjectionMirror>,
        node_objects: Vec<NodeObjectTypeMirror>,
    },
    Aggregate {
        input: NodeId,
        return_exprs: Vec<ProjectionMirror>,
        aggregates: Vec<Option<AggregateSpec>>,
        node_objects: Vec<NodeObjectTypeMirror>,
    },
    Sort {
        input: NodeId,
        order_by: Vec<OrderingMirror>,
        fetch: Option<usize>,
        tiebreak: Vec<ColumnRef>,
    },
    CsvSource {
        spec: CsvSourceSpec,
        max_partitions: u32,
        max_workers: u32,
    },
    DeltaSource {
        spec: DeltaSourceSpec,
    },
    Validate {
        input: NodeId,
        table: String,
        checks: Vec<ValidateSpec>,
        removal: ValidateRemoval,
        max_workers: u32,
    },
    FragmentWrite {
        input: NodeId,
        spec: FragmentWriteSpec,
        max_input_bytes: u64,
        max_workers: u32,
    },
}

fn projections(exprs: &[IRProjection]) -> Vec<ProjectionMirror> {
    exprs.iter().map(ProjectionMirror::from).collect()
}

fn projections_back(exprs: Vec<ProjectionMirror>) -> Vec<IRProjection> {
    exprs.into_iter().map(IRProjection::from).collect()
}

impl From<&PhysicalNode> for NodeMirror {
    fn from(node: &PhysicalNode) -> Self {
        match node {
            PhysicalNode::MetadataCount { spec, return_exprs } => Self::MetadataCount {
                spec: ScanSpecMirror::from(spec.as_ref()),
                return_exprs: projections(return_exprs),
            },
            PhysicalNode::Scan {
                source,
                spec,
                ordered,
                keys_only,
                ranked,
            } => Self::Scan {
                source: ScanInputMirror::from(source),
                spec: ScanSpecMirror::from(spec.as_ref()),
                ordered: *ordered,
                keys_only: *keys_only,
                ranked: ranked
                    .as_ref()
                    .map(|ranked| Box::new(RankedMirror::from(ranked))),
            },
            PhysicalNode::SortMergeJoin {
                left,
                right,
                kind,
                on,
                build,
                drop_equal_addresses,
            } => Self::SortMergeJoin {
                left: *left,
                right: *right,
                kind: *kind,
                on: on.clone(),
                build: *build,
                drop_equal_addresses: *drop_equal_addresses,
            },
            PhysicalNode::HashJoin {
                probe,
                build,
                binding,
                fallback,
            } => Self::HashJoin {
                probe: *probe,
                build: *build,
                binding: binding.clone(),
                fallback: *fallback,
            },
            PhysicalNode::HydrateByAddress { input, side } => Self::HydrateByAddress {
                input: *input,
                side: *side,
            },
            PhysicalNode::HydrateColumns { input, bindings } => Self::HydrateColumns {
                input: *input,
                bindings: bindings.clone(),
            },
            PhysicalNode::RowCompare { input } => Self::RowCompare { input: *input },
            PhysicalNode::ClassifyThreeWay { input } => Self::ClassifyThreeWay { input: *input },
            PhysicalNode::Limit { input, rows } => Self::Limit {
                input: *input,
                rows: *rows,
            },
            PhysicalNode::TargetCut {
                input,
                binding,
                targets,
            } => Self::TargetCut {
                input: *input,
                binding: binding.clone(),
                targets: *targets,
            },
            PhysicalNode::Score {
                input,
                binding,
                type_name,
                property,
                kind,
                query,
                fallback,
            } => Self::Score {
                input: *input,
                binding: binding.clone(),
                type_name: type_name.clone(),
                property: property.clone(),
                kind: ScoreKindMirror::from(*kind),
                query: ExprMirror::from(query),
                fallback: *fallback,
            },
            PhysicalNode::Let { input, name, value } => Self::Let {
                input: *input,
                name: name.clone(),
                value: ExprMirror::from(value),
            },
            PhysicalNode::Page {
                input,
                rows,
                bytes,
                resume,
            } => Self::Page {
                input: *input,
                rows: *rows,
                bytes: *bytes,
                resume: resume.clone(),
            },
            PhysicalNode::CrossJoin {
                left,
                right,
                filters,
            } if filters.is_empty() => Self::CrossJoin {
                left: *left,
                right: *right,
            },
            PhysicalNode::CrossJoin {
                left,
                right,
                filters,
            } => Self::FilteredCrossJoin {
                left: *left,
                right: *right,
                filters: filters.iter().map(ExprMirror::from).collect(),
            },
            PhysicalNode::ContainsJoin {
                left,
                right,
                haystack,
                needle,
                conjunct,
                residual,
            } => Self::ContainsJoin {
                left: *left,
                right: *right,
                haystack: haystack.clone(),
                needle: needle.clone(),
                conjunct: ExprMirror::from(conjunct),
                residual: residual.iter().map(ExprMirror::from).collect(),
            },
            PhysicalNode::Filter { input, filters } => Self::Filter {
                input: *input,
                filters: filters.iter().map(ExprMirror::from).collect(),
            },
            PhysicalNode::Expand {
                input,
                src,
                dst,
                edges,
                src_type,
                dst_type,
                min_hops,
                max_hops,
                edge_binding,
                mode,
                frontier_estimate,
                policy,
                versions,
            } => Self::Expand {
                input: *input,
                src: src.clone(),
                dst: dst.clone(),
                edges: EdgeSelectionMirror::from(edges),
                src_type: src_type.clone(),
                dst_type: dst_type.clone(),
                min_hops: *min_hops,
                max_hops: *max_hops,
                edge_binding: edge_binding.clone(),
                mode: *mode,
                frontier_estimate: *frontier_estimate,
                policy: policy.clone(),
                versions: versions.clone(),
            },
            PhysicalNode::AntiJoin {
                input,
                inner,
                outer_var,
                predicate,
                aggregate,
                strategy,
                fallback,
            } => Self::AntiJoin {
                input: *input,
                inner: *inner,
                outer_var: outer_var.clone(),
                predicate: SubqueryPredicateMirror::from(predicate),
                aggregate: *aggregate,
                strategy: *strategy,
                fallback: *fallback,
            },
            PhysicalNode::Correlate {
                input,
                inner,
                outer_var,
                read,
                tiebreak,
            } => Self::Correlate {
                input: *input,
                inner: *inner,
                outer_var: outer_var.clone(),
                read: InnerReadMirror::from(read.as_ref()),
                tiebreak: tiebreak.clone(),
            },
            PhysicalNode::OptionalJoin {
                input,
                inner,
                outer_var,
            } => Self::OptionalJoin {
                input: *input,
                inner: *inner,
                outer_var: outer_var.clone(),
            },
            PhysicalNode::Union {
                left,
                right,
                bindings,
            } => Self::Union {
                left: *left,
                right: *right,
                bindings: bindings.clone(),
            },
            PhysicalNode::Unit {} => Self::Unit {},
            PhysicalNode::OuterReference { outer_var } => Self::OuterReference {
                outer_var: outer_var.clone(),
            },
            PhysicalNode::Fuse {
                arms,
                target,
                k,
                weights,
                partition,
            } => Self::Fuse {
                arms: arms.clone(),
                target: target.clone(),
                k: k.as_ref().map(ExprMirror::from),
                weights: weights.as_ref().map(ExprMirror::from),
                partition: partition.clone(),
            },
            PhysicalNode::Projection {
                input,
                return_exprs,
                node_objects,
            } => Self::Projection {
                input: *input,
                return_exprs: projections(return_exprs),
                node_objects: node_objects
                    .iter()
                    .map(NodeObjectTypeMirror::from)
                    .collect(),
            },
            PhysicalNode::Aggregate {
                input,
                return_exprs,
                aggregates,
                node_objects,
            } => Self::Aggregate {
                input: *input,
                return_exprs: projections(return_exprs),
                aggregates: aggregates.clone(),
                node_objects: node_objects
                    .iter()
                    .map(NodeObjectTypeMirror::from)
                    .collect(),
            },
            PhysicalNode::Sort {
                input,
                order_by,
                fetch,
                tiebreak,
            } => Self::Sort {
                input: *input,
                order_by: order_by.iter().map(OrderingMirror::from).collect(),
                fetch: *fetch,
                tiebreak: tiebreak.clone(),
            },
            PhysicalNode::CsvSource {
                spec,
                max_partitions,
                max_workers,
            } => Self::CsvSource {
                spec: spec.as_ref().clone(),
                max_partitions: *max_partitions,
                max_workers: *max_workers,
            },
            PhysicalNode::DeltaSource { spec } => Self::DeltaSource {
                spec: spec.as_ref().clone(),
            },
            PhysicalNode::Validate {
                input,
                table,
                checks,
                removal,
                max_workers,
            } => Self::Validate {
                input: *input,
                table: table.clone(),
                checks: checks.clone(),
                removal: *removal,
                max_workers: *max_workers,
            },
            PhysicalNode::FragmentWrite {
                input,
                spec,
                max_input_bytes,
                max_workers,
            } => Self::FragmentWrite {
                input: *input,
                spec: spec.as_ref().clone(),
                max_input_bytes: *max_input_bytes,
                max_workers: *max_workers,
            },
        }
    }
}

impl TryFrom<NodeMirror> for PhysicalNode {
    type Error = PlanError;

    fn try_from(mirror: NodeMirror) -> Result<Self, PlanError> {
        Ok(match mirror {
            NodeMirror::MetadataCount { spec, return_exprs } => Self::MetadataCount {
                spec: Box::new(ScanSpec::try_from(spec)?),
                return_exprs: projections_back(return_exprs),
            },
            NodeMirror::Scan {
                source,
                spec,
                ordered,
                keys_only,
                ranked,
            } => Self::Scan {
                source: ScanInput::from(source),
                spec: Box::new(ScanSpec::try_from(spec)?),
                ordered,
                keys_only,
                ranked: ranked.map(|ranked| RankedAccess::from(*ranked)),
            },
            NodeMirror::SortMergeJoin {
                left,
                right,
                kind,
                on,
                build,
                drop_equal_addresses,
            } => Self::SortMergeJoin {
                left,
                right,
                kind,
                on,
                build,
                drop_equal_addresses,
            },
            NodeMirror::HashJoin {
                probe,
                build,
                binding,
                fallback,
            } => Self::HashJoin {
                probe,
                build,
                binding,
                fallback,
            },
            NodeMirror::HydrateByAddress { input, side } => Self::HydrateByAddress { input, side },
            NodeMirror::HydrateColumns { input, bindings } => {
                Self::HydrateColumns { input, bindings }
            }
            NodeMirror::RowCompare { input } => Self::RowCompare { input },
            NodeMirror::ClassifyThreeWay { input } => Self::ClassifyThreeWay { input },
            NodeMirror::Limit { input, rows } => Self::Limit { input, rows },
            NodeMirror::TargetCut {
                input,
                binding,
                targets,
            } => Self::TargetCut {
                input,
                binding,
                targets,
            },
            NodeMirror::Score {
                input,
                binding,
                type_name,
                property,
                kind,
                query,
                fallback,
            } => Self::Score {
                input,
                binding,
                type_name,
                property,
                kind: ScoreKind::from(kind),
                query: IRExpr::from(query),
                fallback,
            },
            NodeMirror::Let { input, name, value } => Self::Let {
                input,
                name,
                value: IRExpr::from(value),
            },
            NodeMirror::Page {
                input,
                rows,
                bytes,
                resume,
            } => Self::Page {
                input,
                rows,
                bytes,
                resume,
            },
            NodeMirror::CrossJoin { left, right } => Self::CrossJoin {
                left,
                right,
                filters: Vec::new(),
            },
            NodeMirror::FilteredCrossJoin {
                left,
                right,
                filters,
            } => Self::CrossJoin {
                left,
                right,
                filters: filters.into_iter().map(IRExpr::from).collect(),
            },
            NodeMirror::ContainsJoin {
                left,
                right,
                haystack,
                needle,
                conjunct,
                residual,
            } => Self::ContainsJoin {
                left,
                right,
                haystack,
                needle,
                conjunct: IRExpr::from(conjunct),
                residual: residual.into_iter().map(IRExpr::from).collect(),
            },
            NodeMirror::Filter { input, filters } => Self::Filter {
                input,
                filters: filters.into_iter().map(IRExpr::from).collect(),
            },
            NodeMirror::Expand {
                input,
                src,
                dst,
                edges,
                src_type,
                dst_type,
                min_hops,
                max_hops,
                edge_binding,
                mode,
                frontier_estimate,
                policy,
                versions,
            } => Self::Expand {
                input,
                src,
                dst,
                edges: EdgeSelection::try_from(edges)?,
                src_type,
                dst_type,
                min_hops,
                max_hops,
                edge_binding,
                mode,
                frontier_estimate,
                policy,
                versions,
            },
            NodeMirror::AntiJoin {
                input,
                inner,
                outer_var,
                predicate,
                aggregate,
                strategy,
                fallback,
            } => Self::AntiJoin {
                input,
                inner,
                outer_var,
                predicate: SubqueryPredicate::from(predicate),
                aggregate,
                strategy,
                fallback,
            },
            NodeMirror::Correlate {
                input,
                inner,
                outer_var,
                read,
                tiebreak,
            } => Self::Correlate {
                input,
                inner,
                outer_var,
                read: Box::new(InnerRead::from(read)),
                tiebreak,
            },
            NodeMirror::OptionalJoin {
                input,
                inner,
                outer_var,
            } => Self::OptionalJoin {
                input,
                inner,
                outer_var,
            },
            NodeMirror::Union {
                left,
                right,
                bindings,
            } => Self::Union {
                left,
                right,
                bindings,
            },
            NodeMirror::Unit {} => Self::Unit {},
            NodeMirror::OuterReference { outer_var } => Self::OuterReference { outer_var },
            NodeMirror::Fuse {
                arms,
                target,
                k,
                weights,
                partition,
            } => Self::Fuse {
                arms,
                target,
                k: k.map(IRExpr::from),
                weights: weights.map(IRExpr::from),
                partition,
            },
            NodeMirror::Projection {
                input,
                return_exprs,
                node_objects,
            } => Self::Projection {
                input,
                return_exprs: projections_back(return_exprs),
                node_objects: node_objects
                    .into_iter()
                    .map(crate::NodeObjectType::try_from)
                    .collect::<Result<_, _>>()?,
            },
            NodeMirror::Aggregate {
                input,
                return_exprs,
                aggregates,
                node_objects,
            } => Self::Aggregate {
                input,
                return_exprs: projections_back(return_exprs),
                aggregates,
                node_objects: node_objects
                    .into_iter()
                    .map(crate::NodeObjectType::try_from)
                    .collect::<Result<_, _>>()?,
            },
            NodeMirror::Sort {
                input,
                order_by,
                fetch,
                tiebreak,
            } => Self::Sort {
                input,
                order_by: order_by.into_iter().map(IROrdering::from).collect(),
                fetch,
                tiebreak,
            },
            NodeMirror::CsvSource {
                spec,
                max_partitions,
                max_workers,
            } => Self::CsvSource {
                spec: Box::new(spec),
                max_partitions,
                max_workers,
            },
            NodeMirror::DeltaSource { spec } => Self::DeltaSource {
                spec: Box::new(spec),
            },
            NodeMirror::Validate {
                input,
                table,
                checks,
                removal,
                max_workers,
            } => Self::Validate {
                input,
                table,
                checks,
                removal,
                max_workers,
            },
            NodeMirror::FragmentWrite {
                input,
                spec,
                max_input_bytes,
                max_workers,
            } => Self::FragmentWrite {
                input,
                spec: Box::new(spec),
                max_input_bytes,
                max_workers,
            },
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ScanInputMirror {
    Table,
    Dependent { input: NodeId },
}

impl From<&ScanInput> for ScanInputMirror {
    fn from(source: &ScanInput) -> Self {
        match source {
            ScanInput::Table => Self::Table,
            ScanInput::Dependent { input } => Self::Dependent { input: *input },
        }
    }
}

impl From<ScanInputMirror> for ScanInput {
    fn from(mirror: ScanInputMirror) -> Self {
        match mirror {
            ScanInputMirror::Table => Self::Table,
            ScanInputMirror::Dependent { input } => Self::Dependent { input },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RankedMirror {
    pub property: String,
    pub query: ExprMirror,
    pub score: ExprMirror,
    pub fetch: Option<usize>,
    pub nprobes: Option<usize>,
    pub scope: RankScope,
    pub overfetch: Vec<OverfetchRung>,
    pub prefilter: Option<PrefilterMirror>,
    pub policy: Option<NearestPolicy>,
}

impl From<&RankedAccess> for RankedMirror {
    fn from(ranked: &RankedAccess) -> Self {
        Self {
            property: ranked.property.clone(),
            query: ExprMirror::from(&ranked.query),
            score: ExprMirror::from(&ranked.score),
            fetch: ranked.fetch,
            nprobes: ranked.nprobes,
            scope: ranked.scope,
            overfetch: ranked.overfetch.clone(),
            prefilter: ranked.prefilter.as_ref().map(PrefilterMirror::from),
            policy: ranked.policy,
        }
    }
}

impl From<RankedMirror> for RankedAccess {
    fn from(mirror: RankedMirror) -> Self {
        Self {
            property: mirror.property,
            query: IRExpr::from(mirror.query),
            score: IRExpr::from(mirror.score),
            fetch: mirror.fetch,
            nprobes: mirror.nprobes,
            scope: mirror.scope,
            overfetch: mirror.overfetch,
            prefilter: mirror.prefilter.map(Prefilter::from),
            policy: mirror.policy,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HopMirror {
    pub edge_type: String,
    pub direction: DirectionMirror,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub far: Option<NodeId>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PrefilterMirror {
    pub ranked_type: String,
    pub hops: Vec<HopMirror>,
    pub feeds: Vec<NodeId>,
}

impl From<&Prefilter> for PrefilterMirror {
    fn from(prefilter: &Prefilter) -> Self {
        Self {
            ranked_type: prefilter.ranked_type.clone(),
            hops: prefilter
                .hops
                .iter()
                .map(|hop| HopMirror {
                    edge_type: hop.edge_type.clone(),
                    direction: DirectionMirror::from(hop.direction),
                    far: hop.far,
                })
                .collect(),
            feeds: prefilter.feeds.clone(),
        }
    }
}

impl From<PrefilterMirror> for Prefilter {
    fn from(mirror: PrefilterMirror) -> Self {
        Self {
            ranked_type: mirror.ranked_type,
            hops: mirror
                .hops
                .into_iter()
                .map(|hop| Hop {
                    edge_type: hop.edge_type,
                    direction: Direction::from(hop.direction),
                    far: hop.far,
                })
                .collect(),
            feeds: mirror.feeds,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ScanSpecMirror {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access: Option<ScanAccess>,
    pub side: SideId,
    pub table: TableRef,
    pub version: Option<u64>,
    pub columns: SystemColumnsMirror,
    pub fragments: Option<Vec<u64>>,
    pub projection: Option<Vec<String>>,
    pub filter: Option<PredicateMirror>,
    pub binding: Option<String>,
    #[serde(default)]
    pub runtime_filter: Option<RuntimeFilterSpec>,
}

impl From<&ScanSpec> for ScanSpecMirror {
    fn from(spec: &ScanSpec) -> Self {
        Self {
            access: spec.access.clone(),
            side: spec.side,
            table: spec.table.clone(),
            version: spec.version,
            columns: SystemColumnsMirror::from(spec.columns),
            fragments: spec.fragments.clone(),
            projection: spec.projection.clone(),
            filter: spec.filter.as_ref().map(PredicateMirror::from),
            binding: spec.binding.clone(),
            runtime_filter: spec.runtime_filter.clone(),
        }
    }
}

impl TryFrom<ScanSpecMirror> for ScanSpec {
    type Error = PlanError;

    fn try_from(mirror: ScanSpecMirror) -> Result<Self, PlanError> {
        Ok(Self {
            access: mirror.access,
            side: mirror.side,
            table: mirror.table,
            version: mirror.version,
            columns: SystemColumns::try_from(mirror.columns)?,
            fragments: mirror.fragments,
            projection: mirror.projection,
            filter: mirror.filter.map(Predicate::from),
            binding: mirror.binding,
            runtime_filter: mirror.runtime_filter,
        })
    }
}

/// A scan binds current stored columns or metadata references. Bare names
/// can identify user fields and cannot stand for system columns.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SystemColumnsMirror {
    pub id: String,
    pub src: String,
    pub dst: String,
}

impl From<SystemColumns> for SystemColumnsMirror {
    fn from(columns: SystemColumns) -> Self {
        Self {
            id: columns.id.to_string(),
            src: columns.src.to_string(),
            dst: columns.dst.to_string(),
        }
    }
}

impl TryFrom<SystemColumnsMirror> for SystemColumns {
    type Error = PlanError;

    fn try_from(mirror: SystemColumnsMirror) -> Result<Self, PlanError> {
        [SYSTEM_COLUMNS_V3, SYSTEM_COLUMNS_META]
            .into_iter()
            .find(|known| {
                known.id == mirror.id && known.src == mirror.src && known.dst == mirror.dst
            })
            .ok_or_else(|| internal(format!("unknown system-column spelling {mirror:?}")))
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PredicateMirror {
    IdAfter {
        id: String,
    },
    VersionWindow {
        from: u64,
        to: u64,
    },
    And {
        left: Box<PredicateMirror>,
        right: Box<PredicateMirror>,
    },
    Gq {
        reads: Vec<ColumnRef>,
        text: String,
        filter: ExprMirror,
    },
}

impl From<&Predicate> for PredicateMirror {
    fn from(predicate: &Predicate) -> Self {
        omnigraph_compiler::stack::deep(|| match predicate {
            Predicate::IdAfter { id } => Self::IdAfter { id: id.clone() },
            Predicate::VersionWindow { from, to } => Self::VersionWindow {
                from: *from,
                to: *to,
            },
            Predicate::And { left, right } => Self::And {
                left: Box::new(Self::from(left.as_ref())),
                right: Box::new(Self::from(right.as_ref())),
            },
            Predicate::Gq {
                reads,
                text,
                filter,
            } => Self::Gq {
                reads: reads.clone(),
                text: text.clone(),
                filter: ExprMirror::from(&filter.0),
            },
        })
    }
}

impl From<PredicateMirror> for Predicate {
    fn from(mirror: PredicateMirror) -> Self {
        omnigraph_compiler::stack::deep(|| match mirror {
            PredicateMirror::IdAfter { id } => Self::IdAfter { id },
            PredicateMirror::VersionWindow { from, to } => Self::VersionWindow { from, to },
            PredicateMirror::And { left, right } => Self::And {
                left: Box::new(Self::from(*left)),
                right: Box::new(Self::from(*right)),
            },
            PredicateMirror::Gq {
                reads,
                text,
                filter,
            } => Self::Gq {
                reads,
                text,
                filter: GqFilter(IRExpr::from(filter)),
            },
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BinaryOpMirror {
    Compare(CompOpMirror),
    And,
    Or,
    Arith(ArithOpMirror),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ArithOpMirror {
    Add,
    Sub,
    Mul,
    Div,
    Rem,
}

impl From<ArithOp> for ArithOpMirror {
    fn from(op: ArithOp) -> Self {
        match op {
            ArithOp::Add => Self::Add,
            ArithOp::Sub => Self::Sub,
            ArithOp::Mul => Self::Mul,
            ArithOp::Div => Self::Div,
            ArithOp::Rem => Self::Rem,
        }
    }
}

impl From<ArithOpMirror> for ArithOp {
    fn from(mirror: ArithOpMirror) -> Self {
        match mirror {
            ArithOpMirror::Add => Self::Add,
            ArithOpMirror::Sub => Self::Sub,
            ArithOpMirror::Mul => Self::Mul,
            ArithOpMirror::Div => Self::Div,
            ArithOpMirror::Rem => Self::Rem,
        }
    }
}

/// An exact `Score`'s kind in a saved plan.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScoreKindMirror {
    #[default]
    Distance,
    Bm25,
}

impl From<ScoreKind> for ScoreKindMirror {
    fn from(kind: ScoreKind) -> Self {
        match kind {
            ScoreKind::Distance => Self::Distance,
            ScoreKind::Bm25 => Self::Bm25,
        }
    }
}

impl From<ScoreKindMirror> for ScoreKind {
    fn from(kind: ScoreKindMirror) -> Self {
        match kind {
            ScoreKindMirror::Distance => Self::Distance,
            ScoreKindMirror::Bm25 => Self::Bm25,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "func", rename_all = "snake_case")]
pub enum ScalarFuncMirror {
    If,
    Coalesce,
    Concat,
    MatchTerms { all: bool },
    List,
    Lower,
    Upper,
    Trim,
    LTrim,
    RTrim,
    Length,
    Left,
    Right,
    Substring,
    Abs,
    Floor,
    Ceil,
    Round,
    Sqrt,
    Exp,
    Ln,
    Log10,
    Power,
    Size,
    Cast,
}

impl From<ScalarFunc> for ScalarFuncMirror {
    fn from(func: ScalarFunc) -> Self {
        match func {
            ScalarFunc::If => Self::If,
            ScalarFunc::Coalesce => Self::Coalesce,
            ScalarFunc::Concat => Self::Concat,
            ScalarFunc::MatchTerms { mode } => Self::MatchTerms {
                all: mode == TermsMode::All,
            },
            ScalarFunc::List => Self::List,
            ScalarFunc::Lower => Self::Lower,
            ScalarFunc::Upper => Self::Upper,
            ScalarFunc::Trim => Self::Trim,
            ScalarFunc::LTrim => Self::LTrim,
            ScalarFunc::RTrim => Self::RTrim,
            ScalarFunc::Length => Self::Length,
            ScalarFunc::Left => Self::Left,
            ScalarFunc::Right => Self::Right,
            ScalarFunc::Substring => Self::Substring,
            ScalarFunc::Abs => Self::Abs,
            ScalarFunc::Floor => Self::Floor,
            ScalarFunc::Ceil => Self::Ceil,
            ScalarFunc::Round => Self::Round,
            ScalarFunc::Sqrt => Self::Sqrt,
            ScalarFunc::Exp => Self::Exp,
            ScalarFunc::Ln => Self::Ln,
            ScalarFunc::Log10 => Self::Log10,
            ScalarFunc::Power => Self::Power,
            ScalarFunc::Size => Self::Size,
            ScalarFunc::Cast => Self::Cast,
        }
    }
}

impl From<ScalarFuncMirror> for ScalarFunc {
    fn from(mirror: ScalarFuncMirror) -> Self {
        match mirror {
            ScalarFuncMirror::If => Self::If,
            ScalarFuncMirror::Coalesce => Self::Coalesce,
            ScalarFuncMirror::Concat => Self::Concat,
            ScalarFuncMirror::MatchTerms { all } => Self::MatchTerms {
                mode: if all { TermsMode::All } else { TermsMode::Any },
            },
            ScalarFuncMirror::List => Self::List,
            ScalarFuncMirror::Lower => Self::Lower,
            ScalarFuncMirror::Upper => Self::Upper,
            ScalarFuncMirror::Trim => Self::Trim,
            ScalarFuncMirror::LTrim => Self::LTrim,
            ScalarFuncMirror::RTrim => Self::RTrim,
            ScalarFuncMirror::Length => Self::Length,
            ScalarFuncMirror::Left => Self::Left,
            ScalarFuncMirror::Right => Self::Right,
            ScalarFuncMirror::Substring => Self::Substring,
            ScalarFuncMirror::Abs => Self::Abs,
            ScalarFuncMirror::Floor => Self::Floor,
            ScalarFuncMirror::Ceil => Self::Ceil,
            ScalarFuncMirror::Round => Self::Round,
            ScalarFuncMirror::Sqrt => Self::Sqrt,
            ScalarFuncMirror::Exp => Self::Exp,
            ScalarFuncMirror::Ln => Self::Ln,
            ScalarFuncMirror::Log10 => Self::Log10,
            ScalarFuncMirror::Power => Self::Power,
            ScalarFuncMirror::Size => Self::Size,
            ScalarFuncMirror::Cast => Self::Cast,
        }
    }
}

impl From<BinaryOp> for BinaryOpMirror {
    fn from(op: BinaryOp) -> Self {
        match op {
            BinaryOp::Compare(op) => Self::Compare(CompOpMirror::from(op)),
            BinaryOp::And => Self::And,
            BinaryOp::Or => Self::Or,
            BinaryOp::Arith(op) => Self::Arith(ArithOpMirror::from(op)),
        }
    }
}

impl From<BinaryOpMirror> for BinaryOp {
    fn from(mirror: BinaryOpMirror) -> Self {
        match mirror {
            BinaryOpMirror::Compare(op) => Self::Compare(CompOp::from(op)),
            BinaryOpMirror::And => Self::And,
            BinaryOpMirror::Or => Self::Or,
            BinaryOpMirror::Arith(op) => Self::Arith(ArithOp::from(op)),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum BlockAggregateExprMirror {
    CountRows {
        ty: ExprType,
    },
    Aggregate {
        func: AggFuncMirror,
        arg: Box<ExprMirror>,
        signature: AggSignature,
    },
    Cast {
        expr: Box<BlockAggregateExprMirror>,
        ty: ExprType,
    },
}

impl From<&BlockAggregateExpr> for BlockAggregateExprMirror {
    fn from(expr: &BlockAggregateExpr) -> Self {
        omnigraph_compiler::stack::deep(|| {
            let mut current = expr;
            let mut casts = Vec::new();
            let mut mirror = loop {
                match current {
                    BlockAggregateExpr::CountRows { ty } => {
                        break Self::CountRows { ty: ty.clone() };
                    }
                    BlockAggregateExpr::Aggregate {
                        func,
                        arg,
                        signature,
                    } => {
                        break Self::Aggregate {
                            func: (*func).into(),
                            arg: Box::new(ExprMirror::from(arg.as_ref())),
                            signature: signature.clone(),
                        };
                    }
                    BlockAggregateExpr::Cast { expr, ty } => {
                        casts.push(ty);
                        current = expr;
                    }
                }
            };
            for ty in casts.into_iter().rev() {
                mirror = Self::Cast {
                    expr: Box::new(mirror),
                    ty: ty.clone(),
                };
            }
            mirror
        })
    }
}

impl From<BlockAggregateExprMirror> for BlockAggregateExpr {
    fn from(mirror: BlockAggregateExprMirror) -> Self {
        omnigraph_compiler::stack::deep(|| {
            let mut current = mirror;
            let mut casts = Vec::new();
            let mut expr = loop {
                match current {
                    BlockAggregateExprMirror::CountRows { ty } => break Self::CountRows { ty },
                    BlockAggregateExprMirror::Aggregate {
                        func,
                        arg,
                        signature,
                    } => {
                        break Self::Aggregate {
                            func: func.into(),
                            arg: Box::new(IRExpr::from(*arg)),
                            signature,
                        };
                    }
                    BlockAggregateExprMirror::Cast { expr, ty } => {
                        casts.push(ty);
                        current = *expr;
                    }
                }
            };
            for ty in casts.into_iter().rev() {
                expr = Self::Cast {
                    expr: Box::new(expr),
                    ty,
                };
            }
            expr
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SubqueryPredicateMirror {
    pub left: BlockAggregateExprMirror,
    pub op: CompOpMirror,
    pub right: ExprMirror,
}

impl From<&SubqueryPredicate> for SubqueryPredicateMirror {
    fn from(predicate: &SubqueryPredicate) -> Self {
        omnigraph_compiler::stack::deep(|| Self {
            left: BlockAggregateExprMirror::from(&predicate.left),
            op: CompOpMirror::from(predicate.op),
            right: ExprMirror::from(&predicate.right),
        })
    }
}

impl From<SubqueryPredicateMirror> for SubqueryPredicate {
    fn from(mirror: SubqueryPredicateMirror) -> Self {
        Self {
            left: BlockAggregateExpr::from(mirror.left),
            op: CompOp::from(mirror.op),
            right: IRExpr::from(mirror.right),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CompOpMirror {
    Eq,
    Ne,
    Gt,
    Lt,
    Ge,
    Le,
    Contains,
    StartsWith,
    StringContains,
}

impl From<CompOp> for CompOpMirror {
    fn from(op: CompOp) -> Self {
        match op {
            CompOp::Eq => Self::Eq,
            CompOp::Ne => Self::Ne,
            CompOp::Gt => Self::Gt,
            CompOp::Lt => Self::Lt,
            CompOp::Ge => Self::Ge,
            CompOp::Le => Self::Le,
            CompOp::Contains => Self::Contains,
            CompOp::StartsWith => Self::StartsWith,
            CompOp::StringContains => Self::StringContains,
        }
    }
}

impl From<CompOpMirror> for CompOp {
    fn from(mirror: CompOpMirror) -> Self {
        match mirror {
            CompOpMirror::Eq => Self::Eq,
            CompOpMirror::Ne => Self::Ne,
            CompOpMirror::Gt => Self::Gt,
            CompOpMirror::Lt => Self::Lt,
            CompOpMirror::Ge => Self::Ge,
            CompOpMirror::Le => Self::Le,
            CompOpMirror::Contains => Self::Contains,
            CompOpMirror::StartsWith => Self::StartsWith,
            CompOpMirror::StringContains => Self::StringContains,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AggFuncMirror {
    Count,
    Sum,
    Avg,
    Min,
    Max,
    Collect,
    Stddev,
    Percentile,
}

impl From<AggFunc> for AggFuncMirror {
    fn from(func: AggFunc) -> Self {
        match func {
            AggFunc::Count => Self::Count,
            AggFunc::Sum => Self::Sum,
            AggFunc::Avg => Self::Avg,
            AggFunc::Min => Self::Min,
            AggFunc::Max => Self::Max,
            AggFunc::Collect => Self::Collect,
            AggFunc::Stddev => Self::Stddev,
            AggFunc::Percentile => Self::Percentile,
        }
    }
}

impl From<AggFuncMirror> for AggFunc {
    fn from(mirror: AggFuncMirror) -> Self {
        match mirror {
            AggFuncMirror::Count => Self::Count,
            AggFuncMirror::Sum => Self::Sum,
            AggFuncMirror::Avg => Self::Avg,
            AggFuncMirror::Min => Self::Min,
            AggFuncMirror::Max => Self::Max,
            AggFuncMirror::Collect => Self::Collect,
            AggFuncMirror::Stddev => Self::Stddev,
            AggFuncMirror::Percentile => Self::Percentile,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DirectionMirror {
    Out,
    In,
    Both,
}

impl From<Direction> for DirectionMirror {
    fn from(direction: Direction) -> Self {
        match direction {
            Direction::Out => Self::Out,
            Direction::In => Self::In,
            Direction::Both => Self::Both,
        }
    }
}

impl From<DirectionMirror> for Direction {
    fn from(mirror: DirectionMirror) -> Self {
        match mirror {
            DirectionMirror::Out => Self::Out,
            DirectionMirror::In => Self::In,
            DirectionMirror::Both => Self::Both,
        }
    }
}

/// An integer outside the `i64` range, carried as its decimal text.
///
/// The pinned serde buffers no `i128` value, so a wide integer travels as a
/// string. A text that is not an integer refuses the decode instead of
/// becoming another value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WideInteger(i128);

impl Serialize for WideInteger {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0.to_string())
    }
}

impl<'de> Deserialize<'de> for WideInteger {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        text.parse::<i128>()
            .map(WideInteger)
            .map_err(D::Error::custom)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "literal", content = "value", rename_all = "snake_case")]
pub enum LiteralMirror {
    Null,
    String(String),
    Integer(i64),
    /// An integer outside the `i64` range, as its decimal text.
    WideInteger(WideInteger),
    Float(f64),
    Bool(bool),
    Date(String),
    DateTime(String),
    List(Vec<LiteralMirror>),
}

impl From<&Literal> for LiteralMirror {
    fn from(literal: &Literal) -> Self {
        match literal {
            Literal::Null => Self::Null,
            Literal::String(text) => Self::String(text.clone()),
            Literal::Integer(value) => match i64::try_from(*value) {
                Ok(value) => Self::Integer(value),
                Err(_) => Self::WideInteger(WideInteger(*value)),
            },
            Literal::Float(value) => Self::Float(*value),
            Literal::Bool(value) => Self::Bool(*value),
            Literal::Date(text) => Self::Date(text.clone()),
            Literal::DateTime(text) => Self::DateTime(text.clone()),
            Literal::List(items) => Self::List(items.iter().map(Self::from).collect()),
        }
    }
}

impl From<LiteralMirror> for Literal {
    fn from(mirror: LiteralMirror) -> Self {
        omnigraph_compiler::stack::deep(|| match mirror {
            LiteralMirror::Null => Self::Null,
            LiteralMirror::String(text) => Self::String(text),
            LiteralMirror::Integer(value) => Self::Integer(i128::from(value)),
            LiteralMirror::WideInteger(value) => Self::Integer(value.0),
            LiteralMirror::Float(value) => Self::Float(value),
            LiteralMirror::Bool(value) => Self::Bool(value),
            LiteralMirror::Date(text) => Self::Date(text),
            LiteralMirror::DateTime(text) => Self::DateTime(text),
            LiteralMirror::List(items) => Self::List(items.into_iter().map(Self::from).collect()),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "expr", rename_all = "snake_case")]
pub enum ExprMirror {
    PropAccess {
        variable: String,
        property: String,
        ty: ExprType,
    },
    Nearest {
        variable: String,
        property: String,
        query: Box<ExprMirror>,
        ty: ExprType,
    },
    Variable {
        name: String,
        ty: ExprType,
    },
    Param {
        name: String,
        ty: ExprType,
    },
    Literal {
        value: LiteralMirror,
        ty: ExprType,
    },
    Aggregate {
        func: AggFuncMirror,
        distinct: bool,
        arg: Box<ExprMirror>,
        /// `percentile`'s fraction; absent for every other aggregate, so a
        /// plan without one reads as it was written.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        fraction: Option<Box<ExprMirror>>,
        signature: AggSignature,
    },
    AliasRef {
        alias: String,
        ty: ExprType,
    },
    Binary {
        left: Box<ExprMirror>,
        op: BinaryOpMirror,
        right: Box<ExprMirror>,
        ty: ExprType,
    },
    Not {
        operand: Box<ExprMirror>,
        ty: ExprType,
    },
    IsNull {
        operand: Box<ExprMirror>,
        negated: bool,
        ty: ExprType,
    },
    Cast {
        operand: Box<ExprMirror>,
        ty: ExprType,
    },
    Neg {
        operand: Box<ExprMirror>,
        ty: ExprType,
    },
    Call {
        func: ScalarFuncMirror,
        args: Vec<ExprMirror>,
        ty: ExprType,
    },
}

fn boxed(expr: &IRExpr) -> Box<ExprMirror> {
    Box::new(ExprMirror::from(expr))
}
fn unboxed(mirror: ExprMirror) -> Box<IRExpr> {
    Box::new(IRExpr::from(mirror))
}

impl From<&IRExpr> for ExprMirror {
    fn from(expr: &IRExpr) -> Self {
        omnigraph_compiler::stack::deep(|| match expr {
            IRExpr::PropAccess {
                variable,
                property,
                ty,
            } => Self::PropAccess {
                variable: variable.clone(),
                property: property.clone(),
                ty: ty.clone(),
            },
            IRExpr::Nearest {
                variable,
                property,
                query,
                ty,
            } => Self::Nearest {
                variable: variable.clone(),
                property: property.clone(),
                query: boxed(query),
                ty: ty.clone(),
            },
            IRExpr::Variable(name, ty) => Self::Variable {
                name: name.clone(),
                ty: ty.clone(),
            },
            IRExpr::Param(name, ty) => Self::Param {
                name: name.clone(),
                ty: ty.clone(),
            },
            IRExpr::Literal(value, ty) => Self::Literal {
                value: LiteralMirror::from(value),
                ty: ty.clone(),
            },
            IRExpr::Aggregate {
                func,
                distinct,
                arg,
                fraction,
                signature,
            } => Self::Aggregate {
                func: AggFuncMirror::from(*func),
                distinct: *distinct,
                arg: boxed(arg),
                fraction: fraction.as_deref().map(boxed),
                signature: signature.clone(),
            },
            IRExpr::AliasRef(alias, ty) => Self::AliasRef {
                alias: alias.clone(),
                ty: ty.clone(),
            },
            IRExpr::Binary {
                left,
                op,
                right,
                ty,
            } => Self::Binary {
                left: boxed(left),
                op: BinaryOpMirror::from(*op),
                right: boxed(right),
                ty: ty.clone(),
            },
            IRExpr::Not(operand, ty) => Self::Not {
                operand: boxed(operand),
                ty: ty.clone(),
            },
            IRExpr::IsNull { expr, negated, ty } => Self::IsNull {
                operand: boxed(expr),
                negated: *negated,
                ty: ty.clone(),
            },
            IRExpr::Cast { expr, ty } => Self::Cast {
                operand: boxed(expr),
                ty: ty.clone(),
            },
            IRExpr::Neg { expr, ty } => Self::Neg {
                operand: boxed(expr),
                ty: ty.clone(),
            },
            IRExpr::Call { func, args, ty } => Self::Call {
                func: ScalarFuncMirror::from(*func),
                args: args.iter().map(ExprMirror::from).collect(),
                ty: ty.clone(),
            },
        })
    }
}

impl From<ExprMirror> for IRExpr {
    fn from(mirror: ExprMirror) -> Self {
        omnigraph_compiler::stack::deep(|| match mirror {
            ExprMirror::PropAccess {
                variable,
                property,
                ty,
            } => Self::PropAccess {
                variable,
                property,
                ty,
            },
            ExprMirror::Nearest {
                variable,
                property,
                query,
                ty,
            } => Self::Nearest {
                variable,
                property,
                query: unboxed(*query),
                ty,
            },
            ExprMirror::Variable { name, ty } => Self::Variable(name, ty),
            ExprMirror::Param { name, ty } => Self::Param(name, ty),
            ExprMirror::Literal { value, ty } => Self::Literal(Literal::from(value), ty),
            ExprMirror::Aggregate {
                func,
                distinct,
                arg,
                fraction,
                signature,
            } => Self::Aggregate {
                func: AggFunc::from(func),
                distinct,
                arg: unboxed(*arg),
                fraction: fraction.map(|p| unboxed(*p)),
                signature,
            },
            ExprMirror::AliasRef { alias, ty } => Self::AliasRef(alias, ty),
            ExprMirror::Binary {
                left,
                op,
                right,
                ty,
            } => Self::Binary {
                left: unboxed(*left),
                op: BinaryOp::from(op),
                right: unboxed(*right),
                ty,
            },
            ExprMirror::Not { operand, ty } => Self::Not(unboxed(*operand), ty),
            ExprMirror::IsNull {
                operand,
                negated,
                ty,
            } => Self::IsNull {
                expr: unboxed(*operand),
                negated,
                ty,
            },
            ExprMirror::Cast { operand, ty } => Self::Cast {
                expr: unboxed(*operand),
                ty,
            },
            ExprMirror::Neg { operand, ty } => Self::Neg {
                expr: unboxed(*operand),
                ty,
            },
            ExprMirror::Call { func, args, ty } => Self::Call {
                func: ScalarFunc::from(func),
                args: args.into_iter().map(IRExpr::from).collect(),
                ty,
            },
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NodeObjectTypeMirror {
    pub type_name: String,
    pub fields: Vec<FieldMirror>,
}

impl From<&crate::NodeObjectType> for NodeObjectTypeMirror {
    fn from(object: &crate::NodeObjectType) -> Self {
        Self {
            type_name: object.type_name.clone(),
            fields: object
                .fields
                .iter()
                .map(|field| FieldMirror::from(field.as_ref()))
                .collect(),
        }
    }
}

impl TryFrom<NodeObjectTypeMirror> for crate::NodeObjectType {
    type Error = PlanError;

    fn try_from(mirror: NodeObjectTypeMirror) -> Result<Self, PlanError> {
        Ok(Self {
            type_name: mirror.type_name,
            fields: mirror
                .fields
                .into_iter()
                .map(Field::try_from)
                .collect::<Result<Vec<_>, _>>()?
                .into(),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProjectionMirror {
    pub expr: ExprMirror,
    pub alias: Option<String>,
    pub column: String,
    pub ty: ExprType,
}

impl From<&IRProjection> for ProjectionMirror {
    fn from(projection: &IRProjection) -> Self {
        Self {
            expr: ExprMirror::from(&projection.expr),
            alias: projection.alias.clone(),
            column: projection.column.clone(),
            ty: projection.ty.clone(),
        }
    }
}

impl From<ProjectionMirror> for IRProjection {
    fn from(mirror: ProjectionMirror) -> Self {
        Self {
            expr: IRExpr::from(mirror.expr),
            alias: mirror.alias,
            column: mirror.column,
            ty: mirror.ty,
        }
    }
}

/// A `Correlate`'s read: its group, columns, order and cut.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InnerReadMirror {
    pub values: String,
    pub group: Option<Vec<ProjectionMirror>>,
    pub columns: Vec<ProjectionMirror>,
    pub order_by: Vec<OrderingMirror>,
    pub limit: Option<u64>,
    pub limit_param: Option<String>,
    pub window: Option<TargetWindowMirror>,
    pub limit_expr: Option<ExprMirror>,
}

/// A `Correlate`'s `nearest` window.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TargetWindowMirror {
    pub binding: String,
    pub targets: Option<u64>,
    pub targets_param: Option<String>,
}

impl From<&InnerRead> for InnerReadMirror {
    fn from(read: &InnerRead) -> Self {
        Self {
            values: read.values.clone(),
            group: read.group.as_deref().map(projections),
            columns: projections(&read.columns),
            order_by: read.order_by.iter().map(OrderingMirror::from).collect(),
            limit: read.limit,
            limit_param: read.limit_param.clone(),
            window: read.window.as_ref().map(|w| TargetWindowMirror {
                binding: w.binding.clone(),
                targets: w.targets,
                targets_param: w.targets_param.clone(),
            }),
            limit_expr: read.limit_expr.as_ref().map(ExprMirror::from),
        }
    }
}

impl From<InnerReadMirror> for InnerRead {
    fn from(mirror: InnerReadMirror) -> Self {
        Self {
            values: mirror.values,
            group: mirror.group.map(projections_back),
            columns: projections_back(mirror.columns),
            order_by: mirror.order_by.into_iter().map(IROrdering::from).collect(),
            limit: mirror.limit,
            limit_param: mirror.limit_param,
            window: mirror.window.map(|w| TargetWindow {
                binding: w.binding,
                targets: w.targets,
                targets_param: w.targets_param,
            }),
            limit_expr: mirror.limit_expr.map(IRExpr::from),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OrderingMirror {
    pub expr: ExprMirror,
    pub descending: bool,
    /// The written null placement; absent, the direction's default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nulls_first: Option<bool>,
}

impl From<&IROrdering> for OrderingMirror {
    fn from(ordering: &IROrdering) -> Self {
        Self {
            expr: ExprMirror::from(&ordering.expr),
            descending: ordering.descending,
            nulls_first: ordering.nulls_first,
        }
    }
}

impl From<OrderingMirror> for IROrdering {
    fn from(mirror: OrderingMirror) -> Self {
        Self {
            expr: IRExpr::from(mirror.expr),
            descending: mirror.descending,
            nulls_first: mirror.nulls_first,
        }
    }
}

/// One typed order key of a node's declared output order.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "key", rename_all = "snake_case")]
pub enum OrderKeyMirror {
    Column {
        name: String,
    },
    Expr {
        expr: ExprMirror,
        descending: bool,
        nulls_first: bool,
    },
    Identity {
        column: ColumnRef,
    },
}

impl From<&OrderKey> for OrderKeyMirror {
    fn from(key: &OrderKey) -> Self {
        match key {
            OrderKey::Column(name) => Self::Column { name: name.clone() },
            OrderKey::Expr {
                expr,
                descending,
                nulls_first,
            } => Self::Expr {
                expr: ExprMirror::from(expr),
                descending: *descending,
                nulls_first: *nulls_first,
            },
            OrderKey::Identity(column) => Self::Identity {
                column: column.clone(),
            },
        }
    }
}

impl From<OrderKeyMirror> for OrderKey {
    fn from(mirror: OrderKeyMirror) -> Self {
        match mirror {
            OrderKeyMirror::Column { name } => Self::Column(name),
            OrderKeyMirror::Expr {
                expr,
                descending,
                nulls_first,
            } => Self::Expr {
                expr: IRExpr::from(expr),
                descending,
                nulls_first,
            },
            OrderKeyMirror::Identity { column } => Self::Identity(column),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PropertiesMirror {
    pub schema: Vec<FieldMirror>,
    pub schema_metadata: HashMap<String, String>,
    pub ordering: Option<Vec<OrderKeyMirror>>,
    pub rows: Estimate,
    pub work_bytes: Estimate,
    pub retained_limit: Option<u64>,
    pub sources: Vec<StatisticSourceMirror>,
    pub estimate: Option<EstimateRecord>,
}

impl From<&Properties> for PropertiesMirror {
    fn from(properties: &Properties) -> Self {
        Self {
            schema: properties
                .schema
                .fields()
                .iter()
                .map(|field| FieldMirror::from(field.as_ref()))
                .collect(),
            schema_metadata: properties.schema.metadata().clone(),
            ordering: properties
                .ordering
                .as_ref()
                .map(|keys| keys.iter().map(OrderKeyMirror::from).collect()),
            rows: properties.rows,
            work_bytes: properties.work_bytes,
            retained_limit: properties.retained_limit,
            sources: properties
                .sources
                .iter()
                .map(StatisticSourceMirror::from)
                .collect(),
            estimate: properties.estimate.clone(),
        }
    }
}

impl TryFrom<PropertiesMirror> for Properties {
    type Error = PlanError;

    fn try_from(mirror: PropertiesMirror) -> Result<Self, PlanError> {
        let fields = mirror
            .schema
            .into_iter()
            .map(Field::try_from)
            .collect::<Result<Vec<Field>, _>>()?;
        let schema: SchemaRef = Arc::new(Schema::new_with_metadata(fields, mirror.schema_metadata));
        Ok(Self {
            schema,
            ordering: mirror
                .ordering
                .map(|keys| keys.into_iter().map(OrderKey::from).collect()),
            rows: mirror.rows,
            work_bytes: mirror.work_bytes,
            retained_limit: mirror.retained_limit,
            sources: mirror
                .sources
                .into_iter()
                .map(StatisticSource::from)
                .collect(),
            estimate: mirror.estimate,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StatisticSourceMirror {
    pub statistic: String,
    pub value: String,
    pub origin: String,
}

impl From<&StatisticSource> for StatisticSourceMirror {
    fn from(source: &StatisticSource) -> Self {
        Self {
            statistic: source.statistic.clone(),
            value: source.value.clone(),
            origin: source.origin.clone(),
        }
    }
}

impl From<StatisticSourceMirror> for StatisticSource {
    fn from(mirror: StatisticSourceMirror) -> Self {
        Self {
            statistic: mirror.statistic,
            value: mirror.value,
            origin: mirror.origin,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FieldMirror {
    pub name: String,
    pub data_type: DataTypeMirror,
    pub nullable: bool,
    pub metadata: BTreeMap<String, String>,
}

impl From<&Field> for FieldMirror {
    fn from(field: &Field) -> Self {
        Self {
            name: field.name().clone(),
            data_type: DataTypeMirror::from(field.data_type()),
            nullable: field.is_nullable(),
            metadata: field
                .metadata()
                .iter()
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect(),
        }
    }
}

impl TryFrom<FieldMirror> for Field {
    type Error = PlanError;

    fn try_from(mirror: FieldMirror) -> Result<Self, PlanError> {
        let metadata: HashMap<String, String> = mirror.metadata.into_iter().collect();
        Ok(Field::new(
            mirror.name,
            DataType::try_from(mirror.data_type)?,
            mirror.nullable,
        )
        .with_metadata(metadata))
    }
}

/// The Arrow types the catalog and the planner build; any other type is
/// refused when read back.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum DataTypeMirror {
    Null,
    Boolean,
    Int8,
    Int32,
    Int64,
    UInt32,
    UInt64,
    Float32,
    Float64,
    Utf8,
    LargeUtf8,
    Binary,
    LargeBinary,
    FixedSizeBinary { width: i32 },
    Date32,
    Date64,
    List { item: Box<FieldMirror> },
    LargeList { item: Box<FieldMirror> },
    FixedSizeList { item: Box<FieldMirror>, length: i32 },
    Struct { fields: Vec<FieldMirror> },
    Other { text: String },
}

impl From<&DataType> for DataTypeMirror {
    fn from(data_type: &DataType) -> Self {
        match data_type {
            DataType::Null => Self::Null,
            DataType::Boolean => Self::Boolean,
            DataType::Int8 => Self::Int8,
            DataType::Int32 => Self::Int32,
            DataType::Int64 => Self::Int64,
            DataType::UInt32 => Self::UInt32,
            DataType::UInt64 => Self::UInt64,
            DataType::Float32 => Self::Float32,
            DataType::Float64 => Self::Float64,
            DataType::Utf8 => Self::Utf8,
            DataType::LargeUtf8 => Self::LargeUtf8,
            DataType::Binary => Self::Binary,
            DataType::LargeBinary => Self::LargeBinary,
            DataType::FixedSizeBinary(width) => Self::FixedSizeBinary { width: *width },
            DataType::Date32 => Self::Date32,
            DataType::Date64 => Self::Date64,
            DataType::List(item) => Self::List {
                item: Box::new(FieldMirror::from(item.as_ref())),
            },
            DataType::LargeList(item) => Self::LargeList {
                item: Box::new(FieldMirror::from(item.as_ref())),
            },
            DataType::FixedSizeList(item, length) => Self::FixedSizeList {
                item: Box::new(FieldMirror::from(item.as_ref())),
                length: *length,
            },
            DataType::Struct(fields) => Self::Struct {
                fields: fields
                    .iter()
                    .map(|field| FieldMirror::from(field.as_ref()))
                    .collect(),
            },
            other => Self::Other {
                text: other.to_string(),
            },
        }
    }
}

impl TryFrom<DataTypeMirror> for DataType {
    type Error = PlanError;

    fn try_from(mirror: DataTypeMirror) -> Result<Self, PlanError> {
        let item = |item: Box<FieldMirror>| Field::try_from(*item).map(Arc::new);
        Ok(match mirror {
            DataTypeMirror::Null => Self::Null,
            DataTypeMirror::Boolean => Self::Boolean,
            DataTypeMirror::Int8 => Self::Int8,
            DataTypeMirror::Int32 => Self::Int32,
            DataTypeMirror::Int64 => Self::Int64,
            DataTypeMirror::UInt32 => Self::UInt32,
            DataTypeMirror::UInt64 => Self::UInt64,
            DataTypeMirror::Float32 => Self::Float32,
            DataTypeMirror::Float64 => Self::Float64,
            DataTypeMirror::Utf8 => Self::Utf8,
            DataTypeMirror::LargeUtf8 => Self::LargeUtf8,
            DataTypeMirror::Binary => Self::Binary,
            DataTypeMirror::LargeBinary => Self::LargeBinary,
            DataTypeMirror::FixedSizeBinary { width } => Self::FixedSizeBinary(width),
            DataTypeMirror::Date32 => Self::Date32,
            DataTypeMirror::Date64 => Self::Date64,
            DataTypeMirror::List { item: field } => Self::List(item(field)?),
            DataTypeMirror::LargeList { item: field } => Self::LargeList(item(field)?),
            DataTypeMirror::FixedSizeList {
                item: field,
                length,
            } => Self::FixedSizeList(item(field)?, length),
            DataTypeMirror::Struct { fields } => Self::Struct(
                fields
                    .into_iter()
                    .map(Field::try_from)
                    .collect::<Result<Vec<Field>, _>>()?
                    .into(),
            ),
            DataTypeMirror::Other { text } => {
                return Err(internal(format!("the Arrow type `{text}` has no mirror")));
            }
        })
    }
}
