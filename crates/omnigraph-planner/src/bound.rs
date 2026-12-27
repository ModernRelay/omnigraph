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
/// version 11 every node's row estimate record (`estimate`) under its
/// properties. A version 12 plan's `fanout` record follows the replay
/// envelope's version (`REPLAY_VERSION`): under envelope 1 it counts an
/// undirected hop's edges once, under envelope 2 at both of their ends, with
/// the input's rows per source in `ceiling`.
pub const BOUND_PLAN_VERSION: u32 = omnigraph_formats::engine::bound::V12;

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
