//! Advisory checks over already validated candidate policies. Both planning
//! paths use the captured bytes, including policies with no pending change.

use crate::diff::{ResourceKind, resource_kind};
use crate::policy_binding::Scope;
use crate::{CapturedDeployment, Diagnostic};
use omnigraph_compiler::CATALOGUE_SCOPE;
use omnigraph_policy::PolicyEngine;

pub(super) fn captured(bundle: &CapturedDeployment, diagnostics: &mut Vec<Diagnostic>) {
    for (address, resource) in &bundle.resources {
        if let Some(bindings) = &resource.applies_to {
            analyze(
                address,
                bindings,
                bundle.sources.get(&resource.digest).map(String::as_str),
                diagnostics,
            );
        }
    }
}

pub(super) fn analyze(
    address: &str,
    bindings: &[String],
    source: Option<&str>,
    diagnostics: &mut Vec<Diagnostic>,
) {
    let ResourceKind::Policy(name) = resource_kind(address) else {
        return;
    };
    let path = format!("policies.{name}.file");
    let Some(source) = source else {
        diagnostics.push(Diagnostic::warning(
            "policy_analysis_failed",
            path,
            "missing captured policy source",
        ));
        return;
    };
    // A shared graph bundle has the same grants on every graph.
    let result = if bindings
        .iter()
        .any(|b| Scope::parse(b) == Some(Scope::Cluster))
    {
        PolicyEngine::load_cluster_from_source(source).and_then(|engine| {
            for finding in engine.escalations()? {
                diagnostics.push(Diagnostic::warning(
                    "policy_admin_escalation",
                    &path,
                    finding.to_string(),
                ));
            }
            Ok(())
        })
    } else if let Some(graph) = bindings
        .iter()
        .find_map(|binding| match Scope::parse(binding) {
            Some(Scope::Graph(graph)) if graph != CATALOGUE_SCOPE => Some(graph),
            _ => None,
        })
    {
        PolicyEngine::load_graph_from_source(source, graph).and_then(|engine| {
            for finding in engine.indirect_reads()? {
                diagnostics.push(Diagnostic::warning(
                    "policy_indirect_read",
                    &path,
                    finding.to_string(),
                ));
            }
            Ok(())
        })
    } else {
        // The catalogue has no branches to transfer.
        return;
    };
    if let Err(error) = result {
        diagnostics.push(Diagnostic::warning(
            "policy_analysis_failed",
            path,
            error.to_string(),
        ));
    }
}

mod transitions;
pub(crate) use transitions::PolicyReview;

mod invariants;
pub(crate) use invariants::{enforce, enforce_captured};
