//! Advisory checks over already validated candidate policies. Both planning
//! paths use the captured bytes, including policies with no pending change.

use crate::diff::{ResourceKind, resource_kind};
use crate::policy_binding::Scope;
use crate::{CapturedDeployment, Diagnostic};
use omnigraph_compiler::CATALOGUE_SCOPE;
use omnigraph_policy::PolicyEngine;

pub(super) fn captured(bundle: &CapturedDeployment, diagnostics: &mut Vec<Diagnostic>) {
    let mut remaining = crate::deployment::MAX_BUNDLE_BYTES;
    for (address, resource) in &bundle.resources {
        if let Some(bindings) = &resource.applies_to {
            analyze(
                address,
                bindings,
                bundle.sources.get(&resource.digest).map(String::as_str),
                &mut remaining,
                diagnostics,
            );
        }
    }
}

pub(super) fn analyze(
    address: &str,
    bindings: &[String],
    source: Option<&str>,
    remaining: &mut usize,
    diagnostics: &mut Vec<Diagnostic>,
) {
    let ResourceKind::Policy(name) = resource_kind(address) else {
        return;
    };
    // A shared bundle has identical grants on every graph. The catalogue
    // accepts graph policies but has no branches to transfer.
    let Some(graph) = bindings
        .iter()
        .find_map(|binding| match Scope::parse(binding) {
            Some(Scope::Graph(graph)) if graph != CATALOGUE_SCOPE => Some(graph),
            _ => None,
        })
    else {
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
    let result = PolicyEngine::load_graph_from_source(source, graph).and_then(|engine| {
        for warning in engine.implicit_transfer_scopes() {
            diagnostics.push(Diagnostic::warning(
                "policy_implicit_transfer_scope",
                &path,
                warning,
            ));
        }
        // Repeating all the determining rules for every actor can expand
        // a small bundle into gigabytes. Bound the advisory report only.
        for batch in engine.indirect_reads_by_actor() {
            for finding in batch? {
                let message = finding.to_string();
                let Some(left) = remaining.checked_sub(path.len() + message.len()) else {
                    diagnostics.push(Diagnostic::warning(
                        "policy_analysis_failed", &path,
                        "Indirect read report incomplete. The warnings exceed the deployment size limit. Review the contributing rules and groups before deployment.",
                    ));
                    *remaining = 0;
                    return Ok(());
                };
                *remaining = left;
                diagnostics.push(Diagnostic::warning("policy_indirect_read", &path, message));
            }
        }
        Ok(())
    });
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
