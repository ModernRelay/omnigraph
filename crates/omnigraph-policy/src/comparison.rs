//! Compare two installed or proposed bundles without treating the proposed
//! bundle as authority. Each request has two independent optional name slots.
use std::collections::BTreeSet;

use clap::ValueEnum;
use color_eyre::eyre::Result;

use super::{PolicyAction, PolicyEngine, PolicyGrant, PolicyResourceKind};

/// The protection of the same name in the applied and proposed policies.
pub type ProtectionChange = (bool, bool);

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum PermissionChange {
    Gained,
    Lost,
    /// At least one granting rule or group fell away but another grants access.
    Retained,
}

#[derive(Debug)]
pub struct PermissionDelta<'a> {
    pub actor: &'a str,
    pub action: PolicyAction,
    /// An absent slot stays absent, even when every branch is unprotected.
    pub branch: Option<ProtectionChange>,
    pub target_branch: Option<ProtectionChange>,
    pub change: PermissionChange,
    pub before: Vec<&'a PolicyGrant>,
    pub after: Vec<&'a PolicyGrant>,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum ForkChange {
    /// The destination becomes visible while its source is inaccessible.
    Exposed,
    /// Revoking creation or source visibility leaves a visible fork.
    Retained,
}

#[derive(Debug)]
pub struct ForkDelta<'a> {
    pub actor: &'a str,
    pub change: ForkChange,
}

/// A missing bundle contributes no grants. The caller owns target selection,
/// branch lifetime evidence, and access to the resulting report.
pub struct PolicyComparison<'a> {
    before: Option<&'a PolicyEngine>,
    after: Option<&'a PolicyEngine>,
    actors: BTreeSet<&'a str>,
    names: BTreeSet<&'a str>,
}

impl<'a> PolicyComparison<'a> {
    pub fn new(before: Option<&'a PolicyEngine>, after: Option<&'a PolicyEngine>) -> Self {
        let mut actors = BTreeSet::new();
        let mut names = BTreeSet::new();
        for policy in [before, after].into_iter().flatten() {
            actors.extend(policy.known_actors.iter().map(String::as_str));
            names.extend(policy.protected_branches.iter().map(String::as_str));
        }
        Self {
            before,
            after,
            actors,
            names,
        }
    }

    pub fn protection(&self, name: &str) -> ProtectionChange {
        (
            self.before
                .is_some_and(|p| p.protected_branches.contains(name)),
            self.after
                .is_some_and(|p| p.protected_branches.contains(name)),
        )
    }

    /// All other names were and remain unprotected. The set includes names
    /// whose class did not change, so a consumer can label every reported cell.
    pub fn protected_names(&self) -> impl Iterator<Item = (&'a str, ProtectionChange)> + '_ {
        self.names.iter().map(|&name| (name, self.protection(name)))
    }

    pub fn graph_changes(&self) -> Result<Vec<PermissionDelta<'a>>> {
        self.changes(true)
    }

    pub fn cluster_changes(&self) -> Result<Vec<PermissionDelta<'a>>> {
        self.changes(false)
    }

    fn changes(&self, graph: bool) -> Result<Vec<PermissionDelta<'a>>> {
        // Partition by how a name is classified on both sides. At most
        // four named classes plus omission, regardless of policy size.
        let mut slots = vec![None, Some((false, false))];
        for (_, pair) in self.protected_names() {
            if !slots.contains(&Some(pair)) {
                slots.push(Some(pair));
            }
        }
        let choices = |scoped| {
            if scoped {
                slots.as_slice()
            } else {
                &slots[..1]
            }
        };
        let mut deltas = Vec::new();
        for &actor in &self.actors {
            for &action in PolicyAction::value_variants() {
                if (action.resource_kind() == PolicyResourceKind::Graph) != graph {
                    continue;
                }
                for &branch in choices(action.uses_branch_scope()) {
                    for &target_branch in choices(action.uses_target_branch_scope()) {
                        let before = grants(
                            self.before,
                            actor,
                            action,
                            branch.map(|b| b.0),
                            target_branch.map(|b| b.0),
                        )?;
                        let after = grants(
                            self.after,
                            actor,
                            action,
                            branch.map(|b| b.1),
                            target_branch.map(|b| b.1),
                        )?;
                        let change = match (before.is_empty(), after.is_empty()) {
                            (true, false) => PermissionChange::Gained,
                            (false, true) => PermissionChange::Lost,
                            (false, false) if before.iter().any(|g| !after.contains(g)) => {
                                PermissionChange::Retained
                            }
                            _ => continue,
                        };
                        deltas.push(PermissionDelta {
                            actor,
                            action,
                            branch,
                            target_branch,
                            change,
                            before,
                            after,
                        });
                    }
                }
            }
        }
        Ok(deltas)
    }

    /// The caller supplies the historical origin of one live fork. This
    /// evaluates permission changes only, without inferring row provenance.
    pub fn fork_changes(&self, source: &str, destination: &str) -> Result<Vec<ForkDelta<'a>>> {
        let (old_source, new_source) = self.protection(source);
        let (old_target, new_target) = self.protection(destination);
        let mut changes = Vec::new();
        for &actor in &self.actors {
            let sees = |policy, class| -> Result<bool> {
                Ok(
                    !grants(policy, actor, PolicyAction::Read, Some(class), None)?.is_empty()
                        || !grants(policy, actor, PolicyAction::Export, Some(class), None)?
                            .is_empty(),
                )
            };
            let creates = |policy, source, target| -> Result<bool> {
                Ok(!grants(
                    policy,
                    actor,
                    PolicyAction::BranchCreate,
                    Some(source),
                    Some(target),
                )?
                .is_empty())
            };
            if !sees(self.after, new_target)? {
                continue;
            }
            let change = if !sees(self.before, old_target)? {
                if sees(self.after, new_source)? {
                    continue;
                }
                ForkChange::Exposed
            } else if (creates(self.before, old_source, old_target)?
                && !creates(self.after, new_source, new_target)?)
                || (sees(self.before, old_source)? && !sees(self.after, new_source)?)
            {
                ForkChange::Retained
            } else {
                continue;
            };
            changes.push(ForkDelta { actor, change });
        }
        Ok(changes)
    }
}

fn grants<'a>(
    policy: Option<&'a PolicyEngine>,
    actor: &str,
    action: PolicyAction,
    branch: Option<bool>,
    target: Option<bool>,
) -> Result<Vec<&'a PolicyGrant>> {
    let mut grants = Vec::new();
    if let Some(policy) = policy {
        policy.evaluate_with_grants(actor, action, branch, target, |g| grants.push(g))?;
        grants.sort_unstable_by_key(|g| &g.rule);
    }
    Ok(grants)
}

/// Constraints on the policy grants installed by a deployment. An empty
/// set leaves the comparison advisory.
#[derive(
    Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd, serde::Deserialize, serde::Serialize,
)]
#[serde(rename_all = "snake_case")]
pub enum PolicyInvariant {
    NoIndirectReads,
    NoNewGraphPermissions,
    NoNewClusterPermissions,
}

impl PolicyInvariant {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::NoIndirectReads => "no_indirect_reads",
            Self::NoNewGraphPermissions => "no_new_graph_permissions",
            Self::NoNewClusterPermissions => "no_new_cluster_permissions",
        }
    }
}

impl PermissionDelta<'_> {
    fn gain_reason(&self) -> String {
        let mut reason = format!("{:?} gains {}", self.actor, self.action);
        let label = |protected| if protected { "protected" } else { "unprotected" };
        for (slot, pair) in [("branch", self.branch), ("destination", self.target_branch)] {
            if let Some((old, new)) = pair {
                reason.push_str(&format!(" ({slot} {}", label(new)));
                if old != new {
                    reason.push_str(&format!(", previously {}", label(old)));
                }
                reason.push(')');
            }
        }
        if self.action == PolicyAction::Read && self.branch.is_none() {
            reason.push_str(" (no branch specified)");
        }
        if let Some(grant) = self.after.first() {
            reason.push_str(&format!(" via rule {:?} for group {:?}", grant.rule, grant.group));
        }
        reason.push('.');
        reason
    }
}

impl PolicyComparison<'_> {
    /// Both cluster bundles constrain this step. A fresh installation
    /// establishes the baseline for the two permission comparisons.
    pub fn violations(
        &self,
        applied: Option<&PolicyEngine>,
        proposed: Option<&PolicyEngine>,
        kind: PolicyResourceKind,
        bootstrap: bool,
    ) -> Result<Vec<PolicyInvariant>> {
        Ok(self.violation_details(applied, proposed, kind, bootstrap)?
            .into_iter().map(|(constraint, _)| constraint).collect())
    }

    /// A deterministic witness for each failed constraint, using candidate
    /// policy names only. No branch inventory or historical rows are needed.
    pub fn violation_details(
        &self,
        applied: Option<&PolicyEngine>,
        proposed: Option<&PolicyEngine>,
        kind: PolicyResourceKind,
        bootstrap: bool,
    ) -> Result<Vec<(PolicyInvariant, String)>> {
        use PolicyInvariant::*;
        let graph = kind == PolicyResourceKind::Graph;
        let mut violations = Vec::new();
        let constraints = [applied, proposed]
            .into_iter()
            .flatten()
            .flat_map(|policy| policy.invariants())
            .copied()
            .collect::<BTreeSet<_>>();
        for constraint in constraints {
            let cause = match constraint {
                NoIndirectReads if graph => self.after.map(PolicyEngine::first_indirect_read)
                    .transpose()?.flatten().map(|finding| finding.to_string()),
                NoNewGraphPermissions | NoNewClusterPermissions
                    if !bootstrap && graph == (constraint == NoNewGraphPermissions) => {
                    self.changes(graph)?.iter()
                        .find(|d| d.change == PermissionChange::Gained)
                        .map(PermissionDelta::gain_reason)
                }
                _ => None,
            };
            if let Some(cause) = cause {
                violations.push((constraint, cause));
            }
        }
        Ok(violations)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn losing_a_grant_and_losing_effective_access_are_different() {
        let source = r#"
version: 1
groups:
  ops: [owner]
  readers: [owner, guest]
rules:
  - id: management
    allow:
      actors: {group: ops}
      actions: [graph_list]
  - id: listing
    allow:
      actors: {group: readers}
      actions: [graph_list]
"#;
        let before = PolicyEngine::load_cluster_from_source(source).unwrap();
        let after =
            PolicyEngine::load_cluster_from_source(&source.replace("owner, guest", "new")).unwrap();
        let diff = PolicyComparison::new(Some(&before), Some(&after));
        let changes = diff.cluster_changes().unwrap();
        assert_eq!(
            changes
                .iter()
                .map(|d| (d.actor, d.action, d.change))
                .collect::<Vec<_>>(),
            [
                ("guest", PolicyAction::GraphList, PermissionChange::Lost),
                ("new", PolicyAction::GraphList, PermissionChange::Gained),
                ("owner", PolicyAction::GraphList, PermissionChange::Retained),
            ]
        );
        assert_eq!(changes[2].before.len(), 2);
        assert_eq!(changes[2].after[0].group, "ops");
        assert!(
            PolicyComparison::new(Some(&after), None)
                .cluster_changes()
                .unwrap()
                .iter()
                .all(|d| d.change == PermissionChange::Lost)
        );
    }

    #[test]
    fn protecting_a_source_keeps_an_existing_unprotected_fork_visible() {
        let source = r#"
version: 1
protected_branches: []
groups:
  readers: [actor]
rules:
  - id: read
    allow:
      actors: {group: readers}
      actions: [read]
      branch_scope: unprotected
"#;
        let before = PolicyEngine::load_graph_from_source(source, "graph").unwrap();
        let after =
            PolicyEngine::load_graph_from_source(&source.replace("[]", "[main]"), "graph").unwrap();
        let diff = PolicyComparison::new(Some(&before), Some(&after));
        let changes = diff.fork_changes("main", "review").unwrap();
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].change, ForkChange::Retained);
        assert!(diff.fork_changes("review", "main").unwrap().is_empty());
    }

    #[test]
    fn invariants_are_explicit_cluster_constraints() {
        let source = "version: 1\ninvariants: [no_indirect_reads]\n";
        assert!(PolicyEngine::load_graph_from_source(source, "graph").is_err());
        assert!(PolicyEngine::load_server_from_source(source).is_err());
        for invalid in ["unknown", "no_indirect_reads, no_indirect_reads"] {
            assert!(
                PolicyEngine::load_cluster_from_source(
                    &source.replace("no_indirect_reads", invalid)
                )
                .is_err()
            );
        }
        let cluster = PolicyEngine::load_cluster_from_source(source).unwrap();
        assert_eq!(
            cluster.invariants().iter().copied().collect::<Vec<_>>(),
            [PolicyInvariant::NoIndirectReads]
        );
    }
}
