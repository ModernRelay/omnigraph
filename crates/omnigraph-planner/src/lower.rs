//! Lowering a [`PhysicalPlan`] to an engine's operators. The walk lives
//! here, so an engine writes one method per [`PhysicalNode`] variant and a
//! variant without a method does not compile. A ranked scan is one `scan`
//! call with its [`RankedAccess`]; the arms of a `Fuse` are subtrees, each
//! lowered once.

use std::collections::HashSet;

use omnigraph_compiler::ir::core::ScoreKind;
use omnigraph_compiler::ir::{IRExpr, IROrdering, IRProjection};
use omnigraph_compiler::traversal::EdgeSelection;

use crate::aggregate::AggregateSpec;
use crate::cost::{AccessPath, ExpandMode, ExpandPolicy, ValidateRemoval};
use crate::error::PlanError;
use crate::logical::{
    ColumnRef, CsvSourceSpec, DeltaSourceSpec, FragmentWriteSpec, KeyJoinKind, ScanSpec,
    ValidateSpec,
};
use crate::physical::{
    FuseArm, HydratedBinding, NodeId, PhysicalNode, PhysicalPlan, RankedAccess, ScanInput,
};

use crate::source::SideId;

/// Aggregate expressions and their aligned planner-selected implementations.
#[derive(Debug, Clone, Copy)]
pub struct AggregateFields<'p> {
    pub return_exprs: &'p [IRProjection],
    pub aggregates: &'p [Option<AggregateSpec>],
}

/// The configuration of a [`PhysicalNode::Fuse`] beside its arm inputs.
#[derive(Debug, Clone, Copy)]
pub struct FuseFields<'p> {
    pub arms: &'p [FuseArm],
    pub target: &'p str,
    pub k: Option<&'p IRExpr>,
    pub weights: Option<&'p IRExpr>,
    /// Partitioned per outer row of the enclosing correlated read.
    pub partition: Option<&'p str>,
}

/// The fields of [`PhysicalNode::Correlate`] beside its inputs.
#[derive(Debug, Clone, Copy)]
pub struct CorrelateFields<'p> {
    pub outer_var: Option<&'p str>,
    pub read: &'p crate::read_shape::InnerRead,
    pub tiebreak: &'p [ColumnRef],
}

/// The fields of [`PhysicalNode::Expand`] beside its input.
#[derive(Debug, Clone, Copy)]
pub struct ExpandFields<'p> {
    pub src: &'p str,
    pub dst: &'p str,
    pub edges: &'p EdgeSelection,
    pub src_type: &'p str,
    pub dst_type: &'p str,
    pub min_hops: u32,
    pub max_hops: Option<u32>,
    pub edge_binding: Option<&'p str>,
    pub mode: ExpandMode,
    pub frontier_estimate: Option<u64>,
    pub policy: &'p ExpandPolicy,
}

/// The fields of [`PhysicalNode::SortMergeJoin`] beside its inputs.
#[derive(Debug, Clone, Copy)]
pub struct SortMergeJoinFields<'p> {
    pub kind: KeyJoinKind,
    pub on: &'p str,
    pub build: bool,
    pub drop_equal_addresses: bool,
}

/// The fields of [`PhysicalNode::HashJoin`] beside its inputs, with the
/// `ScanSpec` of its build scan, which the fallback lookup reads too.
#[derive(Debug, Clone, Copy)]
pub struct HashJoinFields<'p> {
    pub binding: &'p str,
    pub fallback: Option<AccessPath>,
    pub spec: &'p ScanSpec,
}

/// The fields of [`PhysicalNode::ContainsJoin`] beside its inputs.
#[derive(Debug, Clone, Copy)]
pub struct ContainsJoinFields<'p> {
    pub haystack: (&'p str, &'p str),
    pub needle: (&'p str, &'p str),
    pub conjunct: &'p IRExpr,
    pub residual: &'p [IRExpr],
}

impl ContainsJoinFields<'_> {
    /// The `$h.x contains $n.y` conjunct `haystack` and `needle` stand for,
    /// as the `Filter` over the `CrossJoin` wrote it.
    pub fn conjunct(&self) -> IRExpr {
        self.conjunct.clone()
    }
}

#[derive(Debug, Clone, Copy)]
pub struct CsvSourceFields<'p> {
    pub spec: &'p CsvSourceSpec,
    pub max_partitions: u32,
    pub max_workers: u32,
}

#[derive(Debug, Clone, Copy)]
pub struct DeltaSourceFields<'p> {
    pub spec: &'p DeltaSourceSpec,
}

/// The fields of [`PhysicalNode::Validate`] beside its input.
#[derive(Debug, Clone, Copy)]
pub struct ValidateFields<'p> {
    pub table: &'p str,
    pub checks: &'p [ValidateSpec],
    pub removal: ValidateRemoval,
    pub max_workers: u32,
}

/// The fields of [`PhysicalNode::FragmentWrite`] beside its input.
#[derive(Debug, Clone, Copy)]
pub struct FragmentWriteFields<'p> {
    pub spec: &'p FragmentWriteSpec,
    pub max_input_bytes: u64,
    pub max_workers: u32,
}

/// One method per [`PhysicalNode`] variant, called by [`PhysicalPlan::lower`]
/// with the node's inputs already lowered. `id` is the node the one operator
/// the method builds belongs to.
pub trait Lower {
    type Op;
    type Error: From<PlanError>;

    fn metadata_count(
        &mut self,
        id: NodeId,
        spec: &ScanSpec,
        return_exprs: &[IRProjection],
    ) -> Result<Self::Op, Self::Error>;

    fn scan(
        &mut self,
        id: NodeId,
        source: &ScanInput,
        spec: &ScanSpec,
        ordered: bool,
        keys_only: bool,
        ranked: Option<&RankedAccess>,
        input: Option<Self::Op>,
    ) -> Result<Self::Op, Self::Error>;

    fn sort_merge_join(
        &mut self,
        id: NodeId,
        fields: SortMergeJoinFields<'_>,
        left: Self::Op,
        right: Self::Op,
    ) -> Result<Self::Op, Self::Error>;

    /// Called with the probe (the traversal) and the build (the destination's
    /// table scan) lowered.
    fn hash_join(
        &mut self,
        id: NodeId,
        fields: HashJoinFields<'_>,
        probe: Self::Op,
        build: Self::Op,
    ) -> Result<Self::Op, Self::Error>;

    fn hydrate_by_address(
        &mut self,
        id: NodeId,
        side: SideId,
        input: Self::Op,
    ) -> Result<Self::Op, Self::Error>;

    /// Called with the rows that reached the output lowered.
    fn hydrate_columns(
        &mut self,
        id: NodeId,
        bindings: &[HydratedBinding],
        input: Self::Op,
    ) -> Result<Self::Op, Self::Error>;

    fn row_compare(&mut self, id: NodeId, input: Self::Op) -> Result<Self::Op, Self::Error>;

    fn classify_three_way(&mut self, id: NodeId, input: Self::Op) -> Result<Self::Op, Self::Error>;

    fn limit(&mut self, id: NodeId, rows: usize, input: Self::Op) -> Result<Self::Op, Self::Error>;

    /// The rows of the first `targets` distinct `binding` identities of an
    /// input sorted by score then identity.
    fn target_cut(
        &mut self,
        id: NodeId,
        binding: &str,
        targets: usize,
        input: Self::Op,
    ) -> Result<Self::Op, Self::Error>;

    /// Every input row with its exact score appended: under `Distance`, the
    /// distance of `binding`'s vector `property` to the node's bound query
    /// vector, a row whose vector is null dropping; under `Bm25`, `bm25_v1`
    /// of `binding`'s String `property` against the field corpus, a row
    /// whose value `query` does not match dropping.
    fn score(
        &mut self,
        id: NodeId,
        binding: &str,
        property: &str,
        kind: ScoreKind,
        query: &IRExpr,
        fallback: Option<crate::Bm25Pass>,
        input: Self::Op,
    ) -> Result<Self::Op, Self::Error>;

    /// Every input row with `value` evaluated on it, a failure refusing the
    /// read; the rows pass through unchanged.
    fn let_value(
        &mut self,
        id: NodeId,
        name: &str,
        value: &IRExpr,
        input: Self::Op,
    ) -> Result<Self::Op, Self::Error>;

    fn page(
        &mut self,
        id: NodeId,
        rows: usize,
        bytes: u64,
        resume: Option<&str>,
        input: Self::Op,
    ) -> Result<Self::Op, Self::Error>;

    fn cross_join(
        &mut self,
        id: NodeId,
        filters: &[IRExpr],
        left: Self::Op,
        right: Self::Op,
    ) -> Result<Self::Op, Self::Error>;

    /// Called with the collected side (`left`) and the scan it filters
    /// (`right`) lowered.
    fn contains_join(
        &mut self,
        id: NodeId,
        fields: ContainsJoinFields<'_>,
        left: Self::Op,
        right: Self::Op,
    ) -> Result<Self::Op, Self::Error>;

    fn filter(
        &mut self,
        id: NodeId,
        filters: &[IRExpr],
        input: Self::Op,
    ) -> Result<Self::Op, Self::Error>;

    fn expand(
        &mut self,
        id: NodeId,
        fields: ExpandFields<'_>,
        input: Self::Op,
    ) -> Result<Self::Op, Self::Error>;

    /// Called with the lowered outer input of an `AntiJoin` or an
    /// `OptionalJoin` before the walk enters the inner tree, whose
    /// [`Lower::outer_reference`] leaf reads what this set up.
    fn correlate_outer(
        &mut self,
        id: NodeId,
        outer_var: &str,
        outer: &Self::Op,
    ) -> Result<(), Self::Error>;

    fn anti_join(
        &mut self,
        id: NodeId,
        outer_var: &str,
        outer: Self::Op,
        inner: Self::Op,
    ) -> Result<Self::Op, Self::Error>;

    /// Called with both arms lowered, the left first.
    fn union(
        &mut self,
        id: NodeId,
        bindings: &[String],
        left: Self::Op,
        right: Self::Op,
    ) -> Result<Self::Op, Self::Error>;

    /// Called with the outer input and the inner tree lowered, after
    /// [`Lower::correlate_outer`].
    fn optional_join(
        &mut self,
        id: NodeId,
        outer_var: &str,
        outer: Self::Op,
        inner: Self::Op,
    ) -> Result<Self::Op, Self::Error>;

    /// Called with the inner tree lowered, and with the outer input lowered
    /// first (then [`Lower::correlate_outer`]) when the read correlates.
    fn correlate(
        &mut self,
        id: NodeId,
        fields: CorrelateFields<'_>,
        outer: Option<Self::Op>,
        inner: Self::Op,
    ) -> Result<Self::Op, Self::Error>;

    fn unit(&mut self, id: NodeId) -> Result<Self::Op, Self::Error>;

    fn outer_reference(&mut self, id: NodeId, outer_var: &str) -> Result<Self::Op, Self::Error>;

    /// Called with every arm subtree lowered, in written order.
    fn fuse(
        &mut self,
        id: NodeId,
        fields: FuseFields<'_>,
        arms: Vec<Self::Op>,
    ) -> Result<Self::Op, Self::Error>;

    fn projection(
        &mut self,
        id: NodeId,
        return_exprs: &[IRProjection],
        input: Self::Op,
    ) -> Result<Self::Op, Self::Error>;

    fn aggregate(
        &mut self,
        id: NodeId,
        fields: AggregateFields<'_>,
        input: Self::Op,
    ) -> Result<Self::Op, Self::Error>;

    /// `tiebreak` names the metadata columns the sort appends after
    /// `order_by`, in binding order with selected-edge type before identity;
    /// projections retain each declared key until the sort consumes it.
    fn sort(
        &mut self,
        id: NodeId,
        order_by: &[IROrdering],
        fetch: Option<usize>,
        tiebreak: &[ColumnRef],
        input: Self::Op,
    ) -> Result<Self::Op, Self::Error>;

    /// A load's leaf.
    fn csv_source(
        &mut self,
        id: NodeId,
        fields: CsvSourceFields<'_>,
    ) -> Result<Self::Op, Self::Error>;

    /// A write's leaf, the executor's staged delta.
    fn delta_source(
        &mut self,
        id: NodeId,
        fields: DeltaSourceFields<'_>,
    ) -> Result<Self::Op, Self::Error>;

    fn validate(
        &mut self,
        id: NodeId,
        fields: ValidateFields<'_>,
        input: Self::Op,
    ) -> Result<Self::Op, Self::Error>;

    fn fragment_write(
        &mut self,
        id: NodeId,
        fields: FragmentWriteFields<'_>,
        input: Self::Op,
    ) -> Result<Self::Op, Self::Error>;

    /// Called once with the lowered root. It builds no operator and hands the
    /// root back: the design rule is one operator per node.
    fn finish(&mut self, root: NodeId, op: Self::Op) -> Result<Self::Op, Self::Error>;
}

impl PhysicalPlan {
    /// Lower the plan from its root, inputs before their consumer. Refuses a
    /// plan with a live node the root does not reach or a node reached twice.
    pub fn lower<L: Lower>(&self, lowering: &mut L) -> Result<L::Op, L::Error> {
        self.check_total()?;
        let op = self.lower_node(self.root(), lowering)?;
        lowering.finish(self.root(), op)
    }

    /// The consumer of `id`, `None` for the root and for a tombstone.
    pub fn parent_of(&self, id: NodeId) -> Option<NodeId> {
        self.live()
            .find(|(_, node)| node.inputs().contains(&id))
            .map(|(parent, _)| parent)
    }

    fn check_total(&self) -> Result<(), PlanError> {
        let order = self.post_order();
        let mut reached: HashSet<NodeId> = HashSet::new();
        let mut repeated: Vec<NodeId> = Vec::new();
        for &id in &order {
            if !reached.insert(id) && !repeated.contains(&id) {
                repeated.push(id);
            }
        }
        if !repeated.is_empty() {
            return Err(PlanError::Internal(format!(
                "physical nodes {repeated:?} are the input of two consumers"
            )));
        }
        let unreached: Vec<NodeId> = self
            .live()
            .map(|(id, _)| id)
            .filter(|id| !reached.contains(id))
            .collect();
        if !unreached.is_empty() {
            return Err(PlanError::Internal(format!(
                "physical nodes {unreached:?} are live and unreachable from the root"
            )));
        }
        Ok(())
    }

    fn lower_node<L: Lower>(&self, id: NodeId, l: &mut L) -> Result<L::Op, L::Error> {
        let node = self
            .node(id)
            .ok_or_else(|| PlanError::Internal(format!("physical node {id} is a tombstone")))?;
        match node {
            PhysicalNode::MetadataCount { spec, return_exprs } => {
                l.metadata_count(id, spec, return_exprs)
            }
            PhysicalNode::Scan {
                source,
                spec,
                ordered,
                keys_only,
                ranked,
            } => {
                let input = match source {
                    ScanInput::Table => None,
                    ScanInput::Dependent { input, .. } => Some(self.lower_node(*input, l)?),
                };
                l.scan(
                    id,
                    source,
                    spec,
                    *ordered,
                    *keys_only,
                    ranked.as_ref(),
                    input,
                )
            }
            PhysicalNode::SortMergeJoin {
                left,
                right,
                kind,
                on,
                build,
                drop_equal_addresses,
            } => {
                let left = self.lower_node(*left, l)?;
                let right = self.lower_node(*right, l)?;
                let fields = SortMergeJoinFields {
                    kind: *kind,
                    on,
                    build: *build,
                    drop_equal_addresses: *drop_equal_addresses,
                };
                l.sort_merge_join(id, fields, left, right)
            }
            PhysicalNode::HashJoin {
                probe,
                build,
                binding,
                fallback,
            } => {
                let spec = match self.node(*build) {
                    Some(PhysicalNode::Scan {
                        source: ScanInput::Table,
                        spec,
                        ..
                    }) => spec,
                    _ => {
                        return Err(PlanError::Internal(format!(
                            "the build of hash join {id} is not a table scan"
                        ))
                        .into());
                    }
                };
                if spec.binding.as_deref() != Some(binding.as_str()) {
                    let other = spec.binding.as_deref().unwrap_or_default();
                    return Err(PlanError::Internal(format!(
                        "the build of hash join {id} scans `{other}`, not `{binding}`"
                    ))
                    .into());
                }
                let probe = self.lower_node(*probe, l)?;
                let build = self.lower_node(*build, l)?;
                let fields = HashJoinFields {
                    binding,
                    fallback: *fallback,
                    spec,
                };
                l.hash_join(id, fields, probe, build)
            }
            PhysicalNode::HydrateByAddress { input, side } => {
                let input = self.lower_node(*input, l)?;
                l.hydrate_by_address(id, *side, input)
            }
            PhysicalNode::HydrateColumns { input, bindings } => {
                let input = self.lower_node(*input, l)?;
                l.hydrate_columns(id, bindings, input)
            }
            PhysicalNode::RowCompare { input } => {
                let input = self.lower_node(*input, l)?;
                l.row_compare(id, input)
            }
            PhysicalNode::ClassifyThreeWay { input } => {
                let input = self.lower_node(*input, l)?;
                l.classify_three_way(id, input)
            }
            PhysicalNode::Limit { input, rows } => {
                let input = self.lower_node(*input, l)?;
                l.limit(id, *rows, input)
            }
            PhysicalNode::TargetCut {
                input,
                binding,
                targets,
            } => {
                let input = self.lower_node(*input, l)?;
                l.target_cut(id, binding, *targets, input)
            }
            PhysicalNode::Score {
                input,
                binding,
                type_name: _,
                property,
                kind,
                query,
                fallback,
            } => {
                let input = self.lower_node(*input, l)?;
                l.score(id, binding, property, *kind, query, *fallback, input)
            }
            PhysicalNode::Let { input, name, value } => {
                let input = self.lower_node(*input, l)?;
                l.let_value(id, name, value, input)
            }
            PhysicalNode::Page {
                input,
                rows,
                bytes,
                resume,
            } => {
                let input = self.lower_node(*input, l)?;
                l.page(id, *rows, *bytes, resume.as_deref(), input)
            }
            PhysicalNode::CrossJoin {
                left,
                right,
                filters,
            } => {
                let left = self.lower_node(*left, l)?;
                let right = self.lower_node(*right, l)?;
                l.cross_join(id, filters, left, right)
            }
            PhysicalNode::ContainsJoin {
                left,
                right,
                haystack,
                needle,
                conjunct,
                residual,
            } => {
                let left = self.lower_node(*left, l)?;
                let right = self.lower_node(*right, l)?;
                let fields = ContainsJoinFields {
                    haystack: (&haystack.0, &haystack.1),
                    needle: (&needle.0, &needle.1),
                    conjunct,
                    residual,
                };
                l.contains_join(id, fields, left, right)
            }
            PhysicalNode::Filter { input, filters } => {
                let input = self.lower_node(*input, l)?;
                l.filter(id, filters, input)
            }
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
                versions: _,
            } => {
                let input = self.lower_node(*input, l)?;
                let fields = ExpandFields {
                    src,
                    dst,
                    edges,
                    src_type,
                    dst_type,
                    min_hops: *min_hops,
                    max_hops: *max_hops,
                    edge_binding: edge_binding.as_deref(),
                    mode: *mode,
                    frontier_estimate: *frontier_estimate,
                    policy,
                };
                l.expand(id, fields, input)
            }
            PhysicalNode::AntiJoin {
                input,
                inner,
                outer_var,
                ..
            } => {
                let outer = self.lower_node(*input, l)?;
                l.correlate_outer(id, outer_var, &outer)?;
                let inner = self.lower_node(*inner, l)?;
                l.anti_join(id, outer_var, outer, inner)
            }
            PhysicalNode::Union {
                left,
                right,
                bindings,
            } => {
                let left = self.lower_node(*left, l)?;
                let right = self.lower_node(*right, l)?;
                l.union(id, bindings, left, right)
            }
            PhysicalNode::OptionalJoin {
                input,
                inner,
                outer_var,
            } => {
                let outer = self.lower_node(*input, l)?;
                l.correlate_outer(id, outer_var, &outer)?;
                let inner = self.lower_node(*inner, l)?;
                l.optional_join(id, outer_var, outer, inner)
            }
            PhysicalNode::Correlate {
                input,
                inner,
                outer_var,
                read,
                tiebreak,
            } => {
                let outer = match (input, outer_var) {
                    (Some(input), Some(outer_var)) => {
                        let outer = self.lower_node(*input, l)?;
                        l.correlate_outer(id, outer_var, &outer)?;
                        Some(outer)
                    }
                    (None, None) => None,
                    _ => {
                        return Err(PlanError::Internal(format!(
                            "correlate {id} has an outer input without its correlation name, or one without the other"
                        ))
                        .into());
                    }
                };
                let inner = self.lower_node(*inner, l)?;
                let fields = CorrelateFields {
                    outer_var: outer_var.as_deref(),
                    read,
                    tiebreak,
                };
                l.correlate(id, fields, outer, inner)
            }
            PhysicalNode::Unit {} => l.unit(id),
            PhysicalNode::OuterReference { outer_var } => l.outer_reference(id, outer_var),
            PhysicalNode::Fuse {
                arms,
                target,
                k,
                weights,
                partition,
            } => {
                let mut lowered = Vec::with_capacity(arms.len());
                for arm in arms {
                    lowered.push(self.lower_node(arm.input, l)?);
                }
                l.fuse(
                    id,
                    FuseFields {
                        arms,
                        target,
                        k: k.as_ref(),
                        weights: weights.as_ref(),
                        partition: partition.as_deref(),
                    },
                    lowered,
                )
            }
            PhysicalNode::Projection {
                input,
                return_exprs,
                ..
            } => {
                let input = self.lower_node(*input, l)?;
                l.projection(id, return_exprs, input)
            }
            PhysicalNode::Aggregate {
                input,
                return_exprs,
                aggregates,
                ..
            } => {
                let input = self.lower_node(*input, l)?;
                l.aggregate(
                    id,
                    AggregateFields {
                        return_exprs,
                        aggregates,
                    },
                    input,
                )
            }
            PhysicalNode::Sort {
                input,
                order_by,
                fetch,
                tiebreak,
            } => {
                let input = self.lower_node(*input, l)?;
                l.sort(id, order_by, *fetch, tiebreak, input)
            }
            PhysicalNode::DeltaSource { spec } => l.delta_source(id, DeltaSourceFields { spec }),
            PhysicalNode::CsvSource {
                spec,
                max_partitions,
                max_workers,
            } => l.csv_source(
                id,
                CsvSourceFields {
                    spec,
                    max_partitions: *max_partitions,
                    max_workers: *max_workers,
                },
            ),
            PhysicalNode::Validate {
                input,
                table,
                checks,
                removal,
                max_workers,
            } => {
                let input = self.lower_node(*input, l)?;
                l.validate(
                    id,
                    ValidateFields {
                        table,
                        checks,
                        removal: *removal,
                        max_workers: *max_workers,
                    },
                    input,
                )
            }
            PhysicalNode::FragmentWrite {
                input,
                spec,
                max_input_bytes,
                max_workers,
            } => {
                let input = self.lower_node(*input, l)?;
                l.fragment_write(
                    id,
                    FragmentWriteFields {
                        spec,
                        max_input_bytes: *max_input_bytes,
                        max_workers: *max_workers,
                    },
                    input,
                )
            }
        }
    }
}
