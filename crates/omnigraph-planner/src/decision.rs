//! The cost decisions of one physical plan, typed for the explain document:
//! one [`CostDecision`] per decision a cost rule made, with every input the
//! rule read and the plan node whose output rows its row estimate stands for.
//! A rule is a function of those inputs, so it is asked again with the rows a
//! run counted for that node in place of the estimate.

use serde::Serialize;

use crate::cost::{
    AccessCostInputs, AccessPath, AccessPathMargin, AntiJoinStrategy, ExpandCostInputs, ExpandMode,
    ExpandModeMargin, Materialization, MaterializationMargin, choose_access_path,
    choose_expand_mode, choose_materialization,
};
use crate::mirror::DirectionMirror;
use crate::physical::NodeId;

/// What a cost rule chose, in its own enum's spelling.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(untagged)]
pub enum CostChoice {
    AccessPath(AccessPath),
    ExpandMode(ExpandMode),
    Materialization(Materialization),
}

/// One decision of a cost rule. `pass` is the pass whose rule decided, and
/// `rows_of` the plan node whose output rows the row estimate stands for:
/// the `id` a run's report counts them under. `margin` is the comparison the
/// rule made, both sides as it computed them, so a reader sees how close the
/// choice was without running the alternative.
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
        margin: AccessPathMargin,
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
        margin: ExpandModeMargin,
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
        margin: MaterializationMargin,
    },
}

impl CostDecision {
    /// The plan node whose output rows this decision's row estimate stands
    /// for; `None` for a decision made from the rows of more than one node.
    pub fn rows_of(&self) -> Option<NodeId> {
        match self {
            Self::AccessPath { rows_of, .. }
            | Self::ExpandMode { rows_of, .. }
            | Self::LateMaterialization { rows_of, .. } => Some(*rows_of),
            Self::AntiJoinStrategy { .. } => None,
        }
    }

    /// What this decision's rule chooses with `rows` in place of its row
    /// estimate, every other input as recorded; `None` where `rows_of` is.
    pub fn chosen_from(&self, rows: u64) -> Option<CostChoice> {
        match self {
            Self::AccessPath { inputs, .. } => choose_access_path(
                Some(rows),
                Some(inputs.table_rows),
                inputs.build_bytes,
                inputs.build_bytes_budget,
            )
            .map(CostChoice::AccessPath),
            Self::ExpandMode { inputs, .. } => Some(CostChoice::ExpandMode(choose_expand_mode(
                &ExpandCostInputs {
                    frontier_rows: rows,
                    ..inputs.clone()
                },
            ))),
            Self::LateMaterialization { limit, .. } => Some(CostChoice::Materialization(
                choose_materialization(Some(rows), *limit),
            )),
            Self::AntiJoinStrategy { .. } => None,
        }
    }
}
