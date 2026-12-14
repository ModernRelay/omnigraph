use omnigraph_compiler::ir::IRExpr;
use omnigraph_compiler::query::value::{CompOp, Literal};
use omnigraph_compiler::{ExprType, ScalarType};

use crate::error::PlanError;
use crate::logical::{RuntimeInput, ScanAccess, ScanSpec};
use crate::optimizer::{Optimized, gq_conjunct};
use crate::passes::{PassId, PassStage};
use crate::physical::{PhysicalNode, ScanInput};
use crate::source::{IndexFact, IndexKind, PlanSource};

pub const PASS_SCAN_ACCESS: &str = PassId::ScanAccess.name();
pub const PASS_KEY_TO_ID: &str = PassId::KeyToId.name();

/// Record every fresh scan's access, and return the identity conjuncts the
/// key narrowing added (one per narrowed scan), which acceptance re-derives.
pub async fn finalize_scan_access(
    optimized: &mut Optimized,
    source: &(dyn PlanSource + Sync),
) -> Result<Vec<IRExpr>, PlanError> {
    let scans: Vec<_> = optimized
        .physical
        .live()
        .filter_map(|(id, node)| matches!(node, PhysicalNode::Scan { .. }).then_some(id))
        .collect();
    let mut narrowed = Vec::new();
    for id in &scans {
        let Some(PhysicalNode::Scan {
            source: input,
            spec,
            ranked,
            ..
        }) = optimized.physical.node_mut(*id)
        else {
            continue;
        };
        if spec.table.is_catalogue() {
            spec.access = Some(ScanAccess::Sequential);
            continue;
        }
        let facts = source.index_facts(&spec.table.type_key);
        let access = if matches!(input, ScanInput::Dependent { .. }) {
            ScanAccess::IdLookup {
                index: facts
                    .iter()
                    .find(|fact| {
                        fact.column == spec.columns.id
                            && matches!(fact.kind, IndexKind::Btree { usable: true })
                    })
                    .map(|fact| fact.name.clone()),
            }
        } else if spec.runtime_filter.is_some() {
            ScanAccess::Runtime {
                input: RuntimeInput::JoinFilter,
            }
        } else if ranked.is_some() {
            ScanAccess::Runtime {
                input: RuntimeInput::Nearest,
            }
        } else if let Some(input) = source.scan_runtime_input(spec) {
            ScanAccess::Runtime { input }
        } else if spec.filter.is_none() || !facts.iter().any(IndexFact::may_narrow) {
            ScanAccess::Sequential
        } else {
            if facts.iter().any(|fact| {
                fact.column == spec.columns.id
                    && matches!(fact.kind, IndexKind::Btree { usable: true })
            }) {
                narrowed.extend(narrow_key(spec, source)?);
            }
            source.index_split(spec).await?
        };
        spec.access = Some(access);
    }
    for pass in PassId::of_stage(PassStage::Finalize) {
        let applied = match pass {
            PassId::KeyToId => !narrowed.is_empty(),
            PassId::ScanAccess => !scans.is_empty(),
            PassId::Resolve
            | PassId::PredicatePushdown
            | PassId::AggregatePushdown
            | PassId::ProjectionPushdown
            | PassId::FragmentScope
            | PassId::AddressShortCircuit
            | PassId::LateMaterialization
            | PassId::JoinAlgorithm
            | PassId::ExpandMode
            | PassId::AccessPath
            | PassId::AntiJoinStrategy => continue,
        };
        if applied {
            optimized.fired.push(pass.name());
        }
    }
    Ok(narrowed)
}

fn narrow_key(spec: &mut ScanSpec, source: &dyn PlanSource) -> Result<Option<IRExpr>, PlanError> {
    let Some(type_name) = spec.table.type_key.strip_prefix("node:") else {
        return Ok(None);
    };
    let node = source.node_type(type_name)?;
    let [key] = node.key.as_slice() else {
        return Ok(None);
    };
    let Some(binding) = spec.binding.as_ref() else {
        return Ok(None);
    };
    let Some(original) = spec.filter.as_ref() else {
        return Ok(None);
    };
    // Every key equality selects at most the one row its canonical id
    // names, and the filter keeps all of them, so any one narrows the scan
    // to the same rows. The least id is taken, so the choice is a function
    // of the set of conjuncts, not of the order they were written in.
    let mut least: Option<String> = None;
    for conjunct in original
        .gq_filters()
        .into_iter()
        .flat_map(IRExpr::into_conjuncts)
    {
        let Some((left, CompOp::Eq, right)) = conjunct.comparison_parts() else {
            continue;
        };
        for (property, value) in [(left, right), (right, left)] {
            let IRExpr::PropAccess {
                variable,
                property,
                ty,
            } = property
            else {
                continue;
            };
            if variable != binding
                || property != key
                || !string_type(ty)
                || !string_type(value.ty())
                || !matches!(value, IRExpr::Literal(..) | IRExpr::Param(..))
            {
                continue;
            }
            let Some(id) = source.canonical_key_id(&spec.table.type_key, value)? else {
                continue;
            };
            if least.as_ref().is_none_or(|least| id < *least) {
                least = Some(id);
            }
        }
    }
    let Some(id) = least else {
        return Ok(None);
    };
    let ty = ExprType::Value {
        scalar: ScalarType::String,
        list: false,
        nullable: false,
    };
    let derived = IRExpr::comparison(
        IRExpr::PropAccess {
            variable: binding.clone(),
            property: spec.columns.id.into(),
            ty: ty.clone(),
        },
        CompOp::Eq,
        IRExpr::Literal(Literal::String(id), ty),
    );
    spec.filter = Some(original.clone().and(gq_conjunct(&derived)));
    Ok(Some(derived))
}

fn string_type(ty: &ExprType) -> bool {
    matches!(
        ty,
        ExprType::Value {
            scalar: ScalarType::String,
            list: false,
            ..
        }
    )
}
