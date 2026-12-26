//! Plan/apply classification: resource diffing, dispositions, approval
//! gating, demotion (moved verbatim from lib.rs in the modularization).

use super::*;

/// Captured and file plans use the same address order. A digest change
/// takes precedence over metadata that changed with the file.
pub(crate) fn diff_state_resources(
    prior: &BTreeMap<String, StateResource>,
    desired: &BTreeMap<String, StateResource>,
) -> Vec<PlanChange> {
    let addresses: BTreeSet<_> = prior.keys().chain(desired.keys()).collect();
    let mut changes = Vec::new();
    for address in addresses {
        let before = prior.get(address);
        let after = desired.get(address);
        let (operation, metadata_change) = match (before, after) {
            (None, Some(_)) => (PlanOperation::Create, None),
            (Some(_), None) => (PlanOperation::Delete, None),
            (Some(old), Some(new)) if old.digest != new.digest => (PlanOperation::Update, None),
            (Some(old), Some(new)) => {
                let change = match resource_kind(address) {
                    ResourceKind::Policy(_) if old.applies_to != new.applies_to => {
                        PlanMetadataChange::PolicyBindings
                    }
                    ResourceKind::EmbeddingProvider(_)
                        if old.embedding_profile != new.embedding_profile =>
                    {
                        PlanMetadataChange::EmbeddingProfile
                    }
                    _ => continue,
                };
                (PlanOperation::Update, Some(change))
            }
            (None, None) => unreachable!("address came from the prior or desired resources"),
        };
        changes.push(PlanChange {
            resource: address.clone(),
            operation,
            before_digest: before.map(|resource| resource.digest.clone()),
            after_digest: after.map(|resource| resource.digest.clone()),
            disposition: None,
            reason: None,
            binding_change: metadata_change == Some(PlanMetadataChange::PolicyBindings),
            metadata_change,
            migration: None,
            text_only: false,
            delete_root: None,
        });
    }
    changes
}

pub(crate) fn compute_blast_radius(
    changes: &[PlanChange],
    dependencies: &[Dependency],
) -> Vec<BlastRadius> {
    changes
        .iter()
        .filter_map(|change| {
            let affected: Vec<_> = dependencies
                .iter()
                .filter_map(|dep| (dep.to == change.resource).then_some(dep.from.clone()))
                .collect();
            (!affected.is_empty()).then(|| BlastRadius {
                resource: change.resource.clone(),
                affected,
            })
        })
        .collect()
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ResourceKind {
    Graph(String),
    Schema(String),
    Query { graph: String, name: String },
    Policy(String),
    EmbeddingProvider(String),
    Unknown,
}

pub(crate) fn resource_kind(address: &str) -> ResourceKind {
    if let Some(graph) = address.strip_prefix("graph.") {
        ResourceKind::Graph(graph.to_string())
    } else if let Some(graph) = address.strip_prefix("schema.") {
        ResourceKind::Schema(graph.to_string())
    } else if let Some(rest) = address.strip_prefix("query.") {
        match rest.split_once('.') {
            Some((graph, name)) => ResourceKind::Query {
                graph: graph.to_string(),
                name: name.to_string(),
            },
            None => ResourceKind::Unknown,
        }
    } else if let Some(name) = address.strip_prefix("policy.") {
        ResourceKind::Policy(name.to_string())
    } else if let Some(name) = address.strip_prefix("provider.embedding.") {
        ResourceKind::EmbeddingProvider(name.to_string())
    } else {
        ResourceKind::Unknown
    }
}
