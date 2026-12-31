//! The join-order pass. `resolve` folds a `match` chain in declaration
//! order: the first-declared binding is the root scan and every other
//! binding is an `Expand` away from it. This pass starts the chain at the
//! binding, bounded by the row estimate below its table, whose greedy order
//! costs the fewest estimated rows in all (the pairs every hop emits and the
//! rows the destination's own bound keeps of them, the estimator's two steps
//! for a hop), and reaches the others by the
//! pattern's edges in that order, each edge reversed where the query wrote
//! it toward the start; a reversed traversal emits the same endpoint pairs. A chain
//! with no bounded binding keeps its written order: the rows of an unbounded
//! table are cheaper scanned in sequence at the root than reached one by one
//! through an `Expand`. A traversal that closes a cycle, which the lowering
//! writes into a temp binding with an identity filter, is taken only once the
//! binding it closes on is reached. It runs before predicate
//! placement, while the filters above each scan are still `Filter` nodes, so
//! a binding's estimate comes from the conjuncts that read it alone, and it
//! rewrites the chain's nodes in place.

use std::collections::HashSet;

use arrow_schema::SchemaRef;
use omnigraph_compiler::ir::{IRExpr, is_fresh_variable};

use crate::cost::{
    dependent_scan_rows, executed_hops, expand_ceiling, expand_rows, hop_fanout, scan_row_estimate,
};
use crate::error::PlanError;
use crate::key_set::PatternEdge;
use crate::logical::{LogicalId, LogicalNode, LogicalPlan, Predicate, ScanSpec};
use crate::optimizer::{gq_conjunct, reads_of_expr};
use crate::source::PlanSource;

/// One binding of a chain with the scan that reads it.
struct Vertex {
    binding: String,
    type_name: String,
    scan: LogicalId,
}

/// A chain over one root scan, bottom-up: the root `TableScan`, then every
/// `Filter`, `Expand` and dependent `TableScan` a single consumer links,
/// each `Expand` followed by the scan of the binding it introduces.
struct Chain {
    nodes: Vec<LogicalId>,
    vertices: Vec<Vertex>,
    edges: Vec<PatternEdge>,
    expands: Vec<LogicalId>,
    filters: Vec<LogicalId>,
    conjuncts: Vec<IRExpr>,
    /// Per edge, the binding a conjunct compares its far end with when the
    /// lowering made that end up: the real end of the cycle a temp closes.
    closes: Vec<Option<String>>,
}

/// The order a chain runs in: the vertex it starts at and, per step, the
/// edge taken and whether it runs reversed.
struct Order {
    root: usize,
    steps: Vec<(usize, bool)>,
}

impl Order {
    fn is_written(&self) -> bool {
        self.root == 0
            && self
                .steps
                .iter()
                .enumerate()
                .all(|(position, (edge, reversed))| *edge == position && !reversed)
    }
}

/// Reorders every chain whose estimates start it cheaper at another binding;
/// `true` when a chain changed. A ranked plan keeps its chain (the ranking
/// starts the traversal), as does a plan with edge selections (the budget
/// admits the indexed orientation the query wrote).
pub(crate) fn reorder_chains(
    plan: &mut LogicalPlan,
    source: &dyn PlanSource,
) -> Result<bool, PlanError> {
    if plan.traversal_work_limit().is_some()
        || plan.live().any(|(_, node)| {
            matches!(
                node,
                LogicalNode::Nearest { .. }
                    | LogicalNode::TextSearch { .. }
                    | LogicalNode::RankFuse { .. }
            )
        })
    {
        return Ok(false);
    }
    let roots: Vec<LogicalId> = plan
        .live()
        .filter_map(|(id, node)| match node {
            LogicalNode::TableScan { input: None, spec } if spec.binding.is_some() => Some(id),
            _ => None,
        })
        .collect();
    let mut fired = false;
    for root in roots {
        let Some(chain) = Chain::over(plan, root) else {
            continue;
        };
        let Some(order) = chain.order(plan, source) else {
            continue;
        };
        if order.is_written() {
            continue;
        }
        let top = chain.top();
        let parent = plan.parent_of(top);
        if parent.is_none() && plan.root() != top {
            continue;
        }
        let rebuilt = chain.rebuild(plan, source, &order)?;
        match parent {
            Some(parent) => plan.redirect_input(parent, top, rebuilt),
            None => plan.set_root(rebuilt),
        }
        fired = true;
    }
    Ok(fired)
}

impl Chain {
    /// The chain over `root`; `None` when the nodes above it are not the
    /// shape `resolve_pipeline` writes for one component, when a conjunct
    /// reads a binding outside the chain, or when the chain has no edge.
    fn over(plan: &LogicalPlan, root: LogicalId) -> Option<Chain> {
        let Some(LogicalNode::TableScan { input: None, spec }) = plan.node(root) else {
            return None;
        };
        let mut vertices = vec![Vertex {
            binding: spec.binding.clone()?,
            type_name: spec.table.node_type_name()?.to_string(),
            scan: root,
        }];
        let mut nodes = vec![root];
        let mut edges: Vec<PatternEdge> = Vec::new();
        let mut expands = Vec::new();
        let mut filters = Vec::new();
        let mut conjuncts = Vec::new();
        let mut introduced: Option<String> = None;
        let mut top = root;
        while let Some(parent) = plan.parent_of(top) {
            match plan.node(parent)? {
                LogicalNode::Filter { conjuncts: own, .. } => {
                    if introduced.is_some() {
                        return None;
                    }
                    filters.push(parent);
                    conjuncts.extend(own.iter().cloned());
                }
                node @ LogicalNode::Expand { .. } => {
                    if introduced.is_some() {
                        return None;
                    }
                    let edge = PatternEdge::from_node(node)?;
                    let known = |name: &str| {
                        vertices.iter().any(|vertex| vertex.binding == name)
                            || edges
                                .iter()
                                .any(|edge| edge.edge_binding.as_deref() == Some(name))
                    };
                    if !known(&edge.src)
                        || known(&edge.dst)
                        || edge.edge_binding.as_deref().is_some_and(known)
                    {
                        return None;
                    }
                    introduced = Some(edge.dst.clone());
                    edges.push(edge);
                    expands.push(parent);
                }
                LogicalNode::TableScan {
                    input: Some(_),
                    spec,
                } => {
                    let binding = spec.binding.as_deref()?;
                    if introduced.as_deref() != Some(binding)
                        || spec.fragments.is_some()
                        || spec.runtime_filter.is_some()
                        || spec.filter.is_some()
                    {
                        return None;
                    }
                    vertices.push(Vertex {
                        binding: binding.to_string(),
                        type_name: spec.table.node_type_name()?.to_string(),
                        scan: parent,
                    });
                    introduced = None;
                }
                _ => break,
            }
            nodes.push(parent);
            top = parent;
        }
        if introduced.is_some() || edges.is_empty() {
            return None;
        }
        let names: HashSet<&str> = vertices
            .iter()
            .map(|vertex| vertex.binding.as_str())
            .chain(edges.iter().filter_map(|edge| edge.edge_binding.as_deref()))
            .collect();
        if conjuncts
            .iter()
            .flat_map(read_bindings)
            .any(|binding| !names.contains(binding.as_str()))
        {
            return None;
        }
        let closes = edges
            .iter()
            .map(|edge| closed_end(edge, &conjuncts))
            .collect();
        Some(Chain {
            nodes,
            vertices,
            edges,
            expands,
            filters,
            conjuncts,
            closes,
        })
    }

    fn top(&self) -> LogicalId {
        *self.nodes.last().unwrap_or(&self.vertices[0].scan)
    }

    fn vertex(&self, binding: &str) -> Option<usize> {
        self.vertices
            .iter()
            .position(|vertex| vertex.binding == binding)
    }

    /// The rows a vertex's scan reads under the conjuncts that read its
    /// binding alone, and the rows of its table; `None` when the source
    /// holds no row count for it.
    fn bounded_rows(
        &self,
        plan: &LogicalPlan,
        vertex: &Vertex,
        source: &dyn PlanSource,
    ) -> Option<(u64, u64)> {
        let Some(LogicalNode::TableScan { spec, .. }) = plan.node(vertex.scan) else {
            return None;
        };
        let table = source.node_type(&vertex.type_name).ok()?.row_count?;
        let mut probe: ScanSpec = (**spec).clone();
        probe.filter = self
            .conjuncts
            .iter()
            .filter(|conjunct| {
                let read = read_bindings(conjunct);
                !read.is_empty() && read.iter().all(|binding| *binding == vertex.binding)
            })
            .map(gq_conjunct)
            .reduce(Predicate::and);
        Some((scan_row_estimate(&probe, source)?, table))
    }

    /// The root is the vertex bounded below its table whose greedy order sums
    /// to the fewest estimated rows (none bounded: the written order stands);
    /// a tie goes to the vertex the written chain reaches first.
    fn order(&self, plan: &LogicalPlan, source: &dyn PlanSource) -> Option<Order> {
        let (rows, tables): (Vec<u64>, Vec<u64>) = self
            .vertices
            .iter()
            .map(|vertex| self.bounded_rows(plan, vertex, source))
            .collect::<Option<Vec<(u64, u64)>>>()?
            .into_iter()
            .unzip();
        (0..rows.len())
            .filter(|&index| rows[index] < tables[index])
            .filter_map(|root| {
                let (steps, work) = self.greedy(root, &rows, &tables, source)?;
                Some((work, root, steps))
            })
            .min_by_key(|(work, root, _)| (*work, *root))
            .map(|(_, root, steps)| Order { root, steps })
    }

    /// The hops from `root`, each the unused edge that keeps the fewest rows (a
    /// tie keeps the chain's order; a cycle's closing edge waits for both ends),
    /// and the cost: the root's rows and every hop's emitted pairs and kept rows.
    fn greedy(
        &self,
        root: usize,
        rows: &[u64],
        tables: &[u64],
        source: &dyn PlanSource,
    ) -> Option<(Vec<(usize, bool)>, u64)> {
        let mut reached: HashSet<&str> = HashSet::from([self.vertices[root].binding.as_str()]);
        let mut frontier = rows[root];
        let mut work = frontier;
        let mut used = vec![false; self.edges.len()];
        let mut steps = Vec::with_capacity(self.edges.len());
        while steps.len() < self.edges.len() {
            let mut best: Option<(u64, u64, usize, bool)> = None;
            for (index, edge) in self.edges.iter().enumerate() {
                if used[index]
                    || self.closes[index]
                        .as_deref()
                        .is_some_and(|end| !reached.contains(end))
                {
                    continue;
                }
                let reversed = match (
                    reached.contains(edge.src.as_str()),
                    reached.contains(edge.dst.as_str()),
                ) {
                    (true, false) => false,
                    (false, true) => true,
                    _ => continue,
                };
                let to = self.vertex(if reversed { &edge.src } else { &edge.dst })?;
                let (pairs, kept) =
                    hop_rows(edge, reversed, frontier, rows[to], tables[to], source);
                if best.is_none_or(|(rows, ..)| kept < rows) {
                    best = Some((kept, pairs, index, reversed));
                }
            }
            let (kept, pairs, index, reversed) = best?;
            used[index] = true;
            let edge = &self.edges[index];
            reached.insert(if reversed { &edge.src } else { &edge.dst });
            reached.extend(edge.edge_binding.as_deref());
            frontier = kept;
            work = work.saturating_add(pairs).saturating_add(kept);
            steps.push((index, reversed));
        }
        Some((steps, work))
    }

    /// The chain rewritten in place to `order`, every conjunct in a `Filter`
    /// right above the node binding the last binding it reads, every node
    /// carrying the new root type's schema; returns the chain's new top.
    fn rebuild(
        &self,
        plan: &mut LogicalPlan,
        source: &dyn PlanSource,
        order: &Order,
    ) -> Result<LogicalId, PlanError> {
        let root = &self.vertices[order.root];
        let schema = source.node_type(&root.type_name)?.schema;
        let mut placed = vec![false; self.conjuncts.len()];
        let mut spare = self.filters.clone();
        let mut bound: HashSet<String> = HashSet::from([root.binding.clone()]);
        set_scan_input(plan, root.scan, None)?;
        let mut top = root.scan;
        top = self.place_filters(plan, top, &bound, &mut placed, &mut spare, &schema);
        for &(index, reversed) in &order.steps {
            let edge = &self.edges[index];
            let (from, to) = if reversed {
                (&edge.dst, &edge.src)
            } else {
                (&edge.src, &edge.dst)
            };
            let expand = self.expands[index];
            *plan.node_mut(expand).ok_or_else(|| {
                PlanError::Internal(format!("join-order node {expand} is gone"))
            })? = edge.leaving(from, top);
            top = expand;
            let scan = self.vertices[self.vertex(to).ok_or_else(|| {
                PlanError::Internal(format!("the join-order chain has no scan of `${to}`"))
            })?]
            .scan;
            set_scan_input(plan, scan, Some(top))?;
            top = scan;
            bound.insert(to.clone());
            bound.extend(edge.edge_binding.iter().cloned());
            top = self.place_filters(plan, top, &bound, &mut placed, &mut spare, &schema);
        }
        if placed.contains(&false) {
            return Err(PlanError::Internal(
                "the join-order chain left a conjunct unplaced".to_string(),
            ));
        }
        for &id in &self.nodes {
            plan.set_schema(id, schema.clone());
        }
        for id in spare {
            plan.splice_out(id, top);
        }
        Ok(top)
    }

    /// One `Filter` over `top` with every unplaced conjunct whose bindings
    /// are all in `bound`, in a spare node of the old chain or a new one;
    /// `top` itself when none is ready.
    fn place_filters(
        &self,
        plan: &mut LogicalPlan,
        top: LogicalId,
        bound: &HashSet<String>,
        placed: &mut [bool],
        spare: &mut Vec<LogicalId>,
        schema: &SchemaRef,
    ) -> LogicalId {
        let mut ready = Vec::new();
        for (index, conjunct) in self.conjuncts.iter().enumerate() {
            if !placed[index]
                && read_bindings(conjunct)
                    .iter()
                    .all(|binding| bound.contains(binding))
            {
                placed[index] = true;
                ready.push(conjunct.clone());
            }
        }
        if ready.is_empty() {
            return top;
        }
        let node = LogicalNode::Filter {
            input: top,
            conjuncts: ready,
        };
        match spare.pop() {
            Some(id) => {
                if let Some(slot) = plan.node_mut(id) {
                    *slot = node;
                }
                id
            }
            None => plan.add(node, schema.clone()),
        }
    }
}

/// The pairs `edge` emits from `frontier` in the orientation taken and the
/// rows the destination's scan (`bound` rows of `table`) keeps of them; a
/// selection without statistics emits the frontier unchanged.
fn hop_rows(
    edge: &PatternEdge,
    reversed: bool,
    frontier: u64,
    bound: u64,
    table: u64,
    source: &dyn PlanSource,
) -> (u64, u64) {
    let selection = if reversed {
        edge.edges.reversed()
    } else {
        edge.edges.clone()
    };
    let hops = executed_hops(edge.min_hops, edge.max_hops);
    let pairs = selection
        .named()
        .and_then(|member| {
            let stats = source.expand_statistics(&member.edge_type, member.direction)?;
            let fanout = hop_fanout(&stats, member.direction);
            let ceiling = expand_ceiling(frontier, &stats, member.direction);
            Some(expand_rows(frontier, fanout, hops, ceiling))
        })
        .unwrap_or(frontier);
    (pairs, dependent_scan_rows(pairs, bound, table))
}

/// The binding a conjunct reads beside `edge`'s far end, when the lowering
/// made that end up: a cycle-closing temp is compared with the end it closes on.
fn closed_end(edge: &PatternEdge, conjuncts: &[IRExpr]) -> Option<String> {
    if !is_fresh_variable(&edge.dst) {
        return None;
    }
    conjuncts
        .iter()
        .map(read_bindings)
        .find(|read| read.contains(&edge.dst))?
        .into_iter()
        .find(|binding| *binding != edge.dst)
}

fn set_scan_input(
    plan: &mut LogicalPlan,
    scan: LogicalId,
    to: Option<LogicalId>,
) -> Result<(), PlanError> {
    match plan.node_mut(scan) {
        Some(LogicalNode::TableScan { input, .. }) => {
            *input = to;
            Ok(())
        }
        _ => Err(PlanError::Internal(format!(
            "join-order node {scan} is not a table scan"
        ))),
    }
}

/// The distinct bindings a conjunct reads, in first-read order.
fn read_bindings(conjunct: &IRExpr) -> Vec<String> {
    let mut reads = Vec::new();
    reads_of_expr(conjunct, &mut reads);
    let mut bindings: Vec<String> = Vec::new();
    for read in reads {
        if !bindings.contains(&read.binding) {
            bindings.push(read.binding);
        }
    }
    bindings
}
