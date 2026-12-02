//! The cost decisions of one physical plan, typed for the explain document:
//! one [`CostDecision`] per decision a cost rule made, with every input the
//! rule read and the plan node whose output rows its row estimate stands for.

use serde::Serialize;

use crate::cost::{
    AccessCostInputs, AccessPath, AntiJoinStrategy, ExpandCostInputs, ExpandMode, Materialization,
};
use crate::mirror::DirectionMirror;
use crate::physical::NodeId;

/// One decision of a cost rule. `pass` is the pass whose rule decided, and
/// `rows_of` the plan node whose output rows the row estimate stands for:
/// the `id` a run's report counts them under.
#[derive(Debug, Clone, Serialize)]
#[serde(tag = "pass", rename_all = "snake_case")]
pub enum CostDecision {
    /// A dependent scan's access path (`choose_access_path`); `input_rows`
    /// estimates the rows of `rows_of`, the scan's input.
    AccessPath {
        rows_of: NodeId,
        binding: Option<String>,
        table: String,
        chosen: AccessPath,
        #[serde(flatten)]
        inputs: AccessCostInputs,
        hash_join_ratio: u64,
    },
    /// A costed `Expand`'s traversal mode (`choose_expand_mode`);
    /// `frontier_rows` estimates the rows of `rows_of`, the Expand's input.
    ExpandMode {
        rows_of: NodeId,
        src: String,
        dst: String,
        edge_type: String,
        direction: DirectionMirror,
        chosen: ExpandMode,
        #[serde(flatten)]
        inputs: ExpandCostInputs,
        csr_build_factor: f64,
    },
    /// A correlated block's strategy (`choose_anti_join_strategy`), from the
    /// row estimates of its two inner trees, of which a run executes one.
    AntiJoinStrategy {
        outer_var: String,
        chosen: AntiJoinStrategy,
        correlated_rows: u64,
        key_set_rows: u64,
    },
    /// Where one binding's return-only columns are read
    /// (`choose_materialization`); `rows` estimates the rows of `rows_of`,
    /// the binding's scan.
    LateMaterialization {
        rows_of: NodeId,
        binding: String,
        chosen: Materialization,
        rows: Option<u64>,
        limit: usize,
        hydrate_row_ratio: u64,
    },
}
