//! A physical plan with the values a run needs beside it: the query's
//! parameters and, per ranked scan, its query vector. Execution takes a
//! [`BoundPlan`] and nothing else about the query; serialized through the
//! planner-owned mirrors in `mirror.rs`, it is the replay boundary.

use std::collections::BTreeMap;
use std::sync::Arc;

use omnigraph_compiler::ir::ParamMap;
use omnigraph_formats::{Purpose, engine::bound::FORMAT};
use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::error::PlanError;
use crate::mirror::BoundPlanMirror;
use crate::physical::{NodeId, PhysicalPlan};

/// Saved execution plans use a separate version from rendered explain output.
/// Version 7 adds `distinct` to every aggregate expression. Version 8 adds
/// to version 7: a node's declared ordering is typed order keys (column,
/// expression with direction and null placement, identity, fused rank)
/// instead of their text; a ranked scan declares where it applies its
/// eligibility and its nearest policy, and the assumptions record full-text
/// coverage. Version 9 adds to version 8 every `AntiJoin`'s `strategy`
/// (`correlated` or `key_set`). Version 10 adds to version 9 every table's
/// `source` (`dataset` or `catalogue`) and the assumptions' catalogue
/// fingerprints. Version 11 adds to version 10 a literal arm for an integer
/// outside the `i64` range, carried as its decimal text. Version 12 adds to
/// version 11 an `rrf`'s `weights`, on its expression and its `RankFuse`.
/// Version 13 replaces version 12's two-arm `RankFuse`, its `rrf`
/// expression and its fused order key with a `Fuse` node over 2 to 16 arm
/// subtrees, each with its rank kind. Version 14 removes from version 13
/// the native ranked `bm25` scan: the `bm25` rank kind and expression, a
/// ranked scan's `eligibility`, a pre-pass's `on_empty` and
/// `coverage_admits`, and the assumptions' full-text coverage. Version 15
/// removes from version 14 a ranked scan's `kind`, which named `nearest`,
/// the one ranking a scan computes. Version 16 adds to version 15 the
/// assumptions' `plan_work`, the read's plan budget and the work typing,
/// shaping and planning charged to it, which a replay's compile must
/// charge again. Version 17 adds to version 16 the `collect` aggregate and
/// its `list` accumulator. Version 18 adds to version 17 the `stddev` and
/// `percentile` aggregates and an aggregate's `fraction`. Version 19 adds
/// to version 18 an exact `Score`'s `fallback`, the `two_pass` side a
/// `bm25` may finish by. Version 20 records each physical node’s row
/// estimate, its precision and the inputs to its derivation. Version 21
/// adds the `Unit` leaf for a scalar pipeline's one empty row.
pub const BOUND_PLAN_VERSION: u32 = omnigraph_formats::engine::bound::V21;

/// The envelope omits top-level `plan` and `values` so unversioned readers reject it.
#[derive(Serialize, Deserialize)]
struct BoundPlanEnvelope {
    bound_plan_version: u32,
    body: BoundPlanMirror,
}

#[derive(Deserialize)]
struct PlanHeader {
    bound_plan_version: u32,
}

/// The values of one run: every parameter as the engine resolved it (`now()`
/// among them) and the query vector of every `nearest` scan, keyed by the
/// scan's node id.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ValueTable {
    pub params: Arc<ParamMap>,
    pub vectors: BTreeMap<NodeId, Vec<f32>>,
}

/// A [`PhysicalPlan`] and its [`ValueTable`].
#[derive(Debug, Clone, PartialEq)]
pub struct BoundPlan {
    pub plan: PhysicalPlan,
    pub values: ValueTable,
}

impl Serialize for BoundPlan {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        BoundPlanEnvelope {
            bound_plan_version: FORMAT
                .select(Purpose("save"), BOUND_PLAN_VERSION)
                .map_err(serde::ser::Error::custom)?
                .number(),
            body: BoundPlanMirror::from(self),
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for BoundPlan {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        // Keep the original JSON until the header is admitted. A Value map
        // would lose duplicate versions and duplicate fields inside the body.
        let raw = Box::<serde_json::value::RawValue>::deserialize(deserializer)?;
        let invalid = |error| {
            D::Error::custom(format!(
                "cannot read saved bound plan ({error}). Please regenerate it with this version"
            ))
        };
        let header: PlanHeader = serde_json::from_str(raw.get()).map_err(invalid)?;
        FORMAT
            .admit(Purpose("load"), header.bound_plan_version)
            .map_err(|error| {
                D::Error::custom(format!(
                    "unsupported bound plan version {}. {error}. Please regenerate the saved plan",
                    error.found
                ))
            })?;
        let envelope: BoundPlanEnvelope = serde_json::from_str(raw.get()).map_err(invalid)?;
        Self::try_from(envelope.body).map_err(D::Error::custom)
    }
}

impl TryFrom<BoundPlanMirror> for BoundPlan {
    type Error = PlanError;

    fn try_from(mirror: BoundPlanMirror) -> Result<Self, PlanError> {
        Ok(Self {
            plan: PhysicalPlan::try_from(mirror.plan)?,
            values: ValueTable::from(mirror.values),
        })
    }
}
