//! Advisory checks over already validated candidate policies. Both planning
//! paths use the captured bytes. Graph checks include unchanged grants.
//! Administrative risks on plans are relative to current authority.
use std::collections::{BTreeMap, BTreeSet};

use crate::diff::{ResourceKind, resource_kind};
use crate::policy_binding::Scope;
use crate::{CapturedDeployment, Diagnostic};
use omnigraph_compiler::CATALOGUE_SCOPE;
use omnigraph_policy::{EscalationScope, PolicyEngine};

pub(super) fn captured(bundle: &CapturedDeployment, diagnostics: &mut Vec<Diagnostic>) {
    for (address, resource) in &bundle.resources {
        if let Some(bindings) = &resource.applies_to
            && !bindings
                .iter()
                .any(|b| Scope::parse(b) == Some(Scope::Cluster))
        {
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
        PolicyEngine::load_cluster_from_source(source)
            .map(|engine| administrative(&path, None, &engine, diagnostics))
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

// Validation inventories current trust. A plan warns only when an actor
// gains a capability, even if a rule, group or bundle was renamed.
fn administrative(
    path: &str,
    before: Option<&PolicyEngine>,
    after: &PolicyEngine,
    diagnostics: &mut Vec<Diagnostic>,
) {
    let (Ok(old_edits), Ok(old_trust), Ok(edits), Ok(trust)) = (
        before.map(PolicyEngine::escalations).transpose(),
        before.map(PolicyEngine::infrastructure_trust).transpose(),
        after.escalations(),
        after.infrastructure_trust(),
    ) else {
        diagnostics.push(Diagnostic::warning(
            "policy_analysis_failed",
            path,
            "Could not check administrative grants.",
        ));
        return;
    };
    let scopes: BTreeMap<_, _> = old_edits
        .unwrap_or_default()
        .into_iter()
        .map(|f| (f.actor, f.scope))
        .collect();
    let trusted: BTreeSet<_> = old_trust
        .unwrap_or_default()
        .into_iter()
        .map(|f| f.actor)
        .collect();
    for finding in edits {
        if scopes.get(finding.actor).is_none_or(|old| {
            *old == EscalationScope::Graph && finding.scope == EscalationScope::Cluster
        }) {
            diagnostics.push(Diagnostic::warning(
                "policy_admin_escalation",
                path,
                finding.to_string(),
            ));
        }
    }
    for finding in trust {
        if !trusted.contains(finding.actor) {
            diagnostics.push(Diagnostic::warning(
                "policy_infrastructure_trust",
                path,
                finding.to_string(),
            ));
        }
    }
}

mod transitions;
pub(crate) use transitions::PolicyReview;
