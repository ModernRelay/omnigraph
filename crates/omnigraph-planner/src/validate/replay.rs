//! Replay through acceptance (ADR 0047, "Execution and replay use the same
//! acceptance path"). A saved plan travels in a [`ReplayEnvelope`] with the
//! inputs of its query and the scope it was accepted under; replay decodes
//! it within the evidence byte limit, refuses unsupported versions before
//! decoding the plan, and accepts it again against requirements derived
//! afresh from the recompiled query. Deserialization never builds an
//! accepted plan, and a serialized type context or binding cannot validate
//! itself.

use omnigraph_compiler::CatalogIdentity;
use omnigraph_compiler::catalog::Catalog;
use omnigraph_formats::{
    Purpose,
    engine::{replay, rules, semantics},
};
use serde::{Deserialize, Serialize};

use super::budget::Budget;
use super::subset::Derivation;
use super::{
    AcceptInput, AcceptedBoundPlan, Evidence, ValidationError, ValidationLimits, ValidationScope,
    check,
};
use crate::bound::BoundPlan;

/// The replay envelope's format. A change to its fields or their meaning
/// bumps it, and so does a field of the plan it nests that changes meaning
/// while `BOUND_PLAN_VERSION` stays; an old envelope is then refused as
/// replan-required, never reinterpreted. Version 2: in the nested plan's
/// `fanout` estimate of an `Expand`, `fanout` and `ceiling` count an
/// undirected hop's edges at both of their ends, and `ceiling` multiplies
/// them by the input's rows per source.
pub const REPLAY_VERSION: u32 = omnigraph_formats::engine::replay::V2;

/// The catalogue of checks and rewrite rules acceptance applies. A rule id
/// keeps its meaning within one version. Version 3: Omnigraph 0.19.0's node kinds
/// (`TargetCut`, `Score`, `Let`, `Union`, `OptionalJoin`, `Correlate`,
/// `Fuse`) and their checks, each conjunct held to its region among them;
/// the `rank_bm25_scan` rule left with the native ranked `bm25` scan.
pub const RULES_VERSION: u32 = omnigraph_formats::engine::rules::V3;

/// The compiler and operator semantics a plan was built under. Version 5:
/// the language of `match` and its element list, its core operators and A3's
/// evaluation order.
pub const SEMANTICS_VERSION: u32 = omnigraph_formats::engine::semantics::V5;

/// The query a saved plan came from: its source and declaration name. Its
/// parameter values are the plan's own bound values.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayQuery {
    pub source: String,
    pub name: String,
}

/// A saved plan with everything replay needs to accept it again.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReplayEnvelope {
    pub replay_version: u32,
    pub rules_version: u32,
    pub semantics_version: u32,
    pub query: ReplayQuery,
    /// The scope the plan was accepted under; replay must reach it again.
    pub scope: ValidationScope,
    /// The digest of the accepted schema the plan was accepted under
    /// (`None` for a catalog built from source alone). Replay against a
    /// different schema is refused as incompatible facts.
    pub catalog: Option<String>,
    pub plan: BoundPlan,
    /// The checked derivation of a member of the exact fragment.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub derivation: Option<Derivation>,
}

/// The versions of an envelope, read before anything else is decoded.
#[derive(Deserialize)]
struct Header {
    replay_version: u32,
}

#[derive(Deserialize)]
struct RuleHeader {
    rules_version: u32,
    semantics_version: u32,
}

impl ReplayEnvelope {
    /// The envelope of an accepted run: its query, its bound plan, the scope
    /// its acceptance reached and the schema it was accepted under.
    pub fn new(
        source: &str,
        name: &str,
        plan: BoundPlan,
        evidence: &Evidence,
        catalog: Option<String>,
    ) -> Self {
        Self {
            replay_version: replay::FORMAT
                .select(Purpose("save"), REPLAY_VERSION)
                .expect("declared current replay writer")
                .number(),
            rules_version: rules::FORMAT
                .select(Purpose("save"), RULES_VERSION)
                .expect("declared current rules writer")
                .number(),
            semantics_version: semantics::FORMAT
                .select(Purpose("save"), SEMANTICS_VERSION)
                .expect("declared current semantics writer")
                .number(),
            query: ReplayQuery {
                source: source.to_string(),
                name: name.to_string(),
            },
            scope: evidence.scope(),
            catalog,
            plan,
            derivation: evidence.derivation().cloned(),
        }
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("a replay envelope serializes")
    }
}

/// Why replay refused a saved plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplayRefusal {
    /// The envelope is absent, obsolete or of an unsupported version: the
    /// caller resupplies the query for fresh planning.
    ReplanRequired { reason: String },
    /// A fact the plan was accepted under differs on the replay target:
    /// replan against the current view.
    IncompatibleFacts { prerequisite: String },
    /// The envelope is malformed, or its plan fails a check against the
    /// query's requirements.
    InvalidEvidence { reason: String },
    /// A configured validation limit ran out.
    Exhausted { limit: &'static str, value: u64 },
}

impl std::fmt::Display for ReplayRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ReplanRequired { reason } => write!(f, "replan required: {reason}"),
            Self::IncompatibleFacts { prerequisite } => {
                write!(f, "incompatible facts: {prerequisite}")
            }
            Self::InvalidEvidence { reason } => write!(f, "invalid replay evidence: {reason}"),
            Self::Exhausted { limit, value } => {
                write!(f, "validation limit `{limit}` ({value}) exhausted")
            }
        }
    }
}

impl From<ValidationError> for ReplayRefusal {
    fn from(error: ValidationError) -> Self {
        match error {
            ValidationError::Exhausted { limit, value } => Self::Exhausted { limit, value },
            violated @ ValidationError::Violated { .. } => Self::InvalidEvidence {
                reason: violated.to_string(),
            },
        }
    }
}

/// Decode `bytes` as a replay envelope: its length within the evidence byte
/// limit first, then its versions, then the rest.
pub fn decode_replay(
    bytes: &[u8],
    limits: ValidationLimits,
) -> Result<ReplayEnvelope, ReplayRefusal> {
    Budget::new(limits).evidence_bytes(u64::try_from(bytes.len()).unwrap_or(u64::MAX))?;
    let header: Header =
        serde_json::from_slice(bytes).map_err(|error| ReplayRefusal::ReplanRequired {
            reason: format!("the bytes carry no replay envelope header: {error}"),
        })?;
    let refuse = |field: &str, error: omnigraph_formats::Refusal| ReplayRefusal::ReplanRequired {
        reason: format!("{field} {error}. Please resubmit the query"),
    };
    let purpose = Purpose("replay");
    replay::FORMAT
        .admit(purpose, header.replay_version)
        .map_err(|e| refuse("replay_version", e))?;
    let children: RuleHeader =
        serde_json::from_slice(bytes).map_err(|error| ReplayRefusal::ReplanRequired {
            reason: format!("missing or malformed replay rules header ({error})"),
        })?;
    rules::FORMAT
        .admit(purpose, children.rules_version)
        .map_err(|e| refuse("rules_version", e))?;
    semantics::FORMAT
        .admit(purpose, children.semantics_version)
        .map_err(|e| refuse("semantics_version", e))?;
    serde_json::from_slice(bytes).map_err(|error| ReplayRefusal::InvalidEvidence {
        reason: format!("the replay envelope does not decode: {error}"),
    })
}

/// Accept a saved plan again: the requirements come from `input`, the query
/// recompiled against the replay target's catalog and bound to the plan's
/// own parameter values, and the plan must reach the scope it was saved
/// under.
pub fn accept_replay(
    envelope: ReplayEnvelope,
    input: &AcceptInput<'_>,
) -> Result<AcceptedBoundPlan, ReplayRefusal> {
    let catalog = catalog_digest(input.catalog);
    if catalog != envelope.catalog {
        return Err(ReplayRefusal::IncompatibleFacts {
            prerequisite: format!(
                "the plan was accepted under schema {}; the replay target's schema is {}",
                envelope.catalog.as_deref().unwrap_or("<unbound>"),
                catalog.as_deref().unwrap_or("<unbound>")
            ),
        });
    }
    // The plan budget's work is a function of the read and the schema: the
    // replay's compile must have charged exactly what the run's did.
    let recorded = envelope.plan.plan.assumptions().plan_work;
    let compiled = input.ir.work;
    let agrees = recorded.is_some_and(|recorded| {
        recorded.limit == compiled.limit
            && omnigraph_compiler::budget::WorkSpent {
                planning: 0,
                ..recorded.spent
            } == compiled.spent
    });
    if !agrees {
        return Err(ReplayRefusal::InvalidEvidence {
            reason: format!(
                "the plan records plan-budget work {}; the replay's compile charges {:?} before planning",
                recorded.map_or_else(|| "none".to_string(), |r| format!("{r:?}")),
                compiled
            ),
        });
    }
    let mut budget = Budget::new(input.limits);
    let (scope, derivation) = check(
        &envelope.plan.plan,
        input,
        envelope.derivation.clone(),
        &mut budget,
    )?;
    if scope != envelope.scope {
        return Err(ReplayRefusal::InvalidEvidence {
            reason: format!(
                "the envelope claims scope {}; replay established {}",
                envelope.scope.as_str(),
                scope.as_str()
            ),
        });
    }
    Ok(AcceptedBoundPlan {
        bound: envelope.plan,
        evidence: Evidence {
            scope,
            limits: input.limits,
            derivation,
        },
    })
}

/// The digest of the accepted schema a catalog projects, `None` for a
/// catalog built from source alone.
pub fn catalog_digest(catalog: &Catalog) -> Option<String> {
    match &catalog.identity {
        CatalogIdentity::Bound(schema) => omnigraph_compiler::schema_ir_hash(schema).ok(),
        CatalogIdentity::SourceUnbound => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bound::ValueTable;
    use crate::physical::PhysicalPlan;

    fn envelope() -> ReplayEnvelope {
        ReplayEnvelope {
            replay_version: REPLAY_VERSION,
            rules_version: RULES_VERSION,
            semantics_version: SEMANTICS_VERSION,
            query: ReplayQuery {
                source: "query q() { match { $d: Doc } return { $d.slug } }".to_string(),
                name: "q".to_string(),
            },
            scope: ValidationScope::ExactSubset,
            catalog: None,
            plan: BoundPlan {
                plan: PhysicalPlan::new(),
                values: ValueTable::default(),
            },
            derivation: Some(Derivation::default()),
        }
    }

    #[test]
    fn an_envelope_reads_back_equal() {
        let bytes = envelope().to_bytes();
        let decoded = decode_replay(&bytes, ValidationLimits::DEFAULT).unwrap();
        assert_eq!(decoded.query, envelope().query);
        assert_eq!(decoded.scope, ValidationScope::ExactSubset);
        assert_eq!(decoded.derivation, Some(Derivation::default()));
    }

    /// The byte limit refuses before anything is decoded, so even bytes that
    /// are no JSON at all exhaust it rather than fail to parse.
    #[test]
    fn bytes_over_the_limit_exhaust_before_decoding() {
        let limits = ValidationLimits {
            evidence_bytes: 8,
            ..ValidationLimits::DEFAULT
        };
        assert_eq!(
            decode_replay(b"not json at all", limits).unwrap_err(),
            ReplayRefusal::Exhausted {
                limit: "evidence_bytes",
                value: 8
            }
        );
    }

    /// A version is read before the rest: an unsupported one asks for the
    /// query again even when the body would not decode, and a missing header
    /// is no envelope.
    /// An envelope saved by a build before GQ 3 (rules and semantics
    /// version 2) holds a plan of another language and another catalogue of
    /// node kinds and checks: it asks for the query again, never decodes as
    /// invalid evidence.
    #[test]
    fn a_gq_2_envelope_asks_for_the_query_again() {
        let mut value = serde_json::to_value(envelope()).unwrap();
        value["rules_version"] = serde_json::json!(2);
        value["semantics_version"] = serde_json::json!(2);
        value["plan"] = serde_json::json!({ "node": "RankFuse" });
        let refusal = decode_replay(
            &serde_json::to_vec(&value).unwrap(),
            ValidationLimits::DEFAULT,
        )
        .unwrap_err();
        assert!(
            matches!(refusal, ReplayRefusal::ReplanRequired { .. }),
            "{refusal:?}"
        );
    }

    #[test]
    fn versions_are_checked_before_the_body() {
        for (field, unsupported) in [
            ("replay_version", u32::MAX),
            ("rules_version", u32::MAX),
            ("semantics_version", u32::MAX),
            ("replay_version", 1),
            // A v2 plan may have rounded a list member before narrowing (#1650).
            ("semantics_version", 2),
            // A v3 filter could match both signs of zero.
            ("semantics_version", 3),
            // v4 distinguished signed zeros in predicates.
            ("semantics_version", 4),
        ] {
            let mut value = serde_json::to_value(envelope()).unwrap();
            value[field] = serde_json::json!(unsupported);
            value["plan"] = serde_json::json!("not a plan");
            let refusal = decode_replay(
                &serde_json::to_vec(&value).unwrap(),
                ValidationLimits::DEFAULT,
            )
            .unwrap_err();
            assert!(
                matches!(&refusal, ReplayRefusal::ReplanRequired { reason } if reason.contains(field)),
                "{refusal:?}"
            );
        }
        assert!(matches!(
            decode_replay(br#"{"plan": {}}"#, ValidationLimits::DEFAULT).unwrap_err(),
            ReplayRefusal::ReplanRequired { .. }
        ));
        let mut value = serde_json::to_value(envelope()).unwrap();
        value["plan"] = serde_json::json!("not a plan");
        assert!(matches!(
            decode_replay(
                &serde_json::to_vec(&value).unwrap(),
                ValidationLimits::DEFAULT
            )
            .unwrap_err(),
            ReplayRefusal::InvalidEvidence { .. }
        ));
    }
}
