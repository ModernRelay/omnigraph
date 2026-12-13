//! Deployment constraints come from the two cluster policies. A submitted
//! bundle cannot opt out of a constraint in the same change it would forbid.
use omnigraph_compiler::CATALOGUE_SCOPE;
use omnigraph_policy::{PolicyComparison, PolicyEngine, PolicyInvariant, PolicyResourceKind};

use crate::authorization::AppliedPolicies;
use crate::policy_binding::{CLUSTER_SCOPE, Scope};
use crate::{CapturedDeployment, ClusterState, Diagnostic, unfinished_initial_graphs};
use std::collections::BTreeSet;

pub(crate) fn enforce_captured(
    bundle: &CapturedDeployment,
    current: Option<(&ClusterState, &AppliedPolicies)>,
) -> Result<(), Diagnostic> {
    let applied = current.map(|(_, policies)| policies);
    let unfinished = match current {
        Some((state, policies))
            if policies.cluster().is_some_and(|p| {
                p.invariants()
                    .contains(&PolicyInvariant::NoNewGraphPermissions)
            }) =>
        {
            unfinished_initial_graphs(state, bundle)?
        }
        _ => BTreeSet::new(),
    };
    enforce(
        bundle.resources.values().filter_map(|resource| {
            let bindings = resource.applies_to.as_deref()?;
            Some((
                bindings,
                bundle.sources.get(&resource.digest).map(String::as_str),
            ))
        }),
        applied,
        &unfinished,
    )
}

/// Use the already captured sources on every path. An absent baseline means
/// source validation or the first installation, never an unbound graph in an
/// existing cluster. The latter starts with no grants.
pub(crate) fn enforce<'a>(
    inputs: impl Iterator<Item = (&'a [String], Option<&'a str>)> + Clone,
    applied: Option<&AppliedPolicies>,
    unfinished: &BTreeSet<&str>,
) -> Result<(), Diagnostic> {
    let source = |text: Option<&'a str>| {
        text.ok_or_else(|| {
            Diagnostic::error(
                "policy_invalid",
                "policies",
                "missing captured policy source",
            )
        })
    };
    let before = applied.and_then(AppliedPolicies::cluster);
    let after = inputs
        .clone()
        .find(|(bindings, _)| bindings.iter().any(|binding| binding == CLUSTER_SCOPE))
        .map(|(_, text)| {
            PolicyEngine::load_cluster_from_source(source(text)?)
                .map_err(|e| Diagnostic::error("policy_invalid", CLUSTER_SCOPE, e.to_string()))
        })
        .transpose()?;
    let after = after.as_ref();
    if [before, after]
        .into_iter()
        .flatten()
        .all(|policy| policy.invariants().is_empty())
    {
        return Ok(());
    }
    let check = |path: &str, comparison: PolicyComparison<'_>, kind| {
        let violations = comparison
            .violation_details(before, after, kind, applied.is_none())
            .map_err(|e| Diagnostic::error("policy_analysis_failed", path, e.to_string()))?;
        for (constraint, cause) in violations {
            if constraint == PolicyInvariant::NoIndirectReads
                && Scope::parse(path) == Some(Scope::Graph(CATALOGUE_SCOPE))
            {
                // No branch transfers are possible on the catalogue.
                continue;
            }
            return Err(Diagnostic::error(
                "policy_invariant_violation",
                path,
                crate::deployment::bounded_message(format!(
                    "The proposed permissions violate {} on {path}. {cause}",
                    constraint.as_str()
                )),
            ));
        }
        Ok(())
    };
    check(
        CLUSTER_SCOPE,
        PolicyComparison::new(before, after),
        PolicyResourceKind::Cluster,
    )?;
    // Only a proposed graph grant can introduce a new permission or
    // transfer. Removing a binding leaves no permits on that graph.
    for (bindings, text) in inputs {
        for path in bindings {
            let Some(Scope::Graph(graph)) = Scope::parse(path) else {
                continue;
            };
            let old = applied.and_then(|policies| policies.graph(graph));
            let next = PolicyEngine::load_graph_from_source(source(text)?, graph)
                .map_err(|e| Diagnostic::error("policy_invalid", path, e.to_string()))?;
            // Restore only a missing comparison baseline. Authorization
            // uses the actual applied policies and static checks still run.
            let baseline = old
                .as_deref()
                .or_else(|| unfinished.contains(graph).then_some(&next));
            check(
                path,
                PolicyComparison::new(baseline, Some(&next)),
                PolicyResourceKind::Graph,
            )?;
        }
    }
    Ok(())
}
