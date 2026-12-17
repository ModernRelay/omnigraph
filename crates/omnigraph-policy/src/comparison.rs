//! Compare two installed or proposed bundles without treating the proposed
//! bundle as authority. Compare the requests operations can make.
use std::collections::BTreeSet;

use clap::ValueEnum;
use color_eyre::eyre::Result;

use super::{PolicyAction, PolicyEngine, PolicyGrant, PolicyResourceKind};

/// The protection of the same name in the applied and proposed policies.
pub type ProtectionChange = (bool, bool);

impl PolicyAction {
    /// A live main branch is permanent.
    pub fn excludes_main_target(self) -> bool {
        matches!(self, Self::BranchCreate | Self::BranchDelete)
    }
}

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

impl PermissionDelta<'_> {
    /// A fork can become visible, or remain visible after the actor loses
    /// access to its source or permission to create it.
    pub fn requires_fork_review(&self) -> bool {
        match self.action {
            PolicyAction::Read | PolicyAction::Export => {
                self.branch.is_some() && self.change != PermissionChange::Retained
            }
            PolicyAction::BranchCreate => self.change == PermissionChange::Lost,
            _ => false,
        }
    }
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
    catalogue: bool,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Report {
    All,
    FirstGain,
}

impl<'a> PolicyComparison<'a> {
    pub fn new(before: Option<&'a PolicyEngine>, after: Option<&'a PolicyEngine>) -> Self {
        let mut actors = BTreeSet::new();
        let mut names = BTreeSet::new();
        for policy in [before, after].into_iter().flatten() {
            actors.extend(policy.actor_groups.keys().map(String::as_str));
            names.extend(policy.protected_branches.iter().map(String::as_str));
        }
        Self {
            before,
            after,
            actors,
            names,
            catalogue: false,
        }
    }

    /// The catalogue uses a graph policy, but can only ask for read
    /// without a branch name. Both plans and constraints use this domain.
    pub fn catalogue(before: Option<&'a PolicyEngine>, after: Option<&'a PolicyEngine>) -> Self {
        Self {
            catalogue: true,
            ..Self::new(before, after)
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
        self.changes(true, Report::All)
    }

    pub fn cluster_changes(&self) -> Result<Vec<PermissionDelta<'a>>> {
        self.changes(false, Report::All)
    }

    fn changes(&self, graph: bool, report: Report) -> Result<Vec<PermissionDelta<'a>>> {
        // Partition by how a name is classified on both sides. At most
        // four named classes plus omission, regardless of policy size.
        // The unlisted class always has multiple distinct future names.
        let ordinary = Some((false, false));
        let mut slots = vec![None, ordinary];
        let mut non_main = BTreeSet::from([ordinary]);
        let mut multiple = BTreeSet::from([ordinary]);
        for (name, pair) in self.protected_names() {
            if name != "main" {
                non_main.insert(Some(pair));
            }
            if !slots.contains(&Some(pair)) {
                slots.push(Some(pair));
            } else {
                multiple.insert(Some(pair));
            }
        }
        // Graph-wide read checks omit the branch. Other scoped operations
        // supply all used names, including defaults and resolved commits.
        let choices = |used, optional| match (used, optional) {
            (false, _) => &slots[..1],
            (true, true) => slots.as_slice(),
            (true, false) => &slots[1..],
        };
        let mut deltas = Vec::new();
        for &actor in &self.actors {
            for &action in PolicyAction::value_variants() {
                if (action.resource_kind() == PolicyResourceKind::Graph) != graph {
                    continue;
                }
                if self.catalogue && action != PolicyAction::Read {
                    continue;
                }
                for &branch in choices(
                    action.uses_branch_scope() && !self.catalogue,
                    action == PolicyAction::Read,
                ) {
                    for &target_branch in choices(action.uses_target_branch_scope(), false) {
                        // main cannot be created or deleted. A merge needs
                        // two distinct names, even within a single class.
                        if action.excludes_main_target() && !non_main.contains(&target_branch) {
                            continue;
                        }
                        if action == PolicyAction::BranchMerge
                            && branch == target_branch
                            && !multiple.contains(&branch)
                        {
                            continue;
                        }
                        let before = decision(
                            self.before,
                            actor,
                            action,
                            branch.map(|b| b.0),
                            target_branch.map(|b| b.0),
                        )?;
                        let after = decision(
                            self.after,
                            actor,
                            action,
                            branch.map(|b| b.1),
                            target_branch.map(|b| b.1),
                        )?;
                        let change = match (before.allowed, after.allowed) {
                            (false, true) => PermissionChange::Gained,
                            _ if report == Report::FirstGain => continue,
                            (true, false) => PermissionChange::Lost,
                            (true, true)
                                if before.grants.iter().any(|g| !after.grants.contains(g)) =>
                            {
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
                            before: before.grants,
                            after: after.grants,
                        });
                        if report == Report::FirstGain {
                            return Ok(deltas);
                        }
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
                    decision(policy, actor, PolicyAction::Read, Some(class), None)?.allowed
                        || decision(policy, actor, PolicyAction::Export, Some(class), None)?
                            .allowed,
                )
            };
            let creates = |policy, source, target| -> Result<bool> {
                Ok(decision(
                    policy,
                    actor,
                    PolicyAction::BranchCreate,
                    Some(source),
                    Some(target),
                )?
                .allowed)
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

fn decision<'a>(
    policy: Option<&'a PolicyEngine>,
    actor: &str,
    action: PolicyAction,
    branch: Option<bool>,
    target: Option<bool>,
) -> Result<super::analysis::AuditDecision<'a>> {
    match policy {
        Some(policy) => policy.audit_decision(actor, action, branch, target),
        None => Ok(Default::default()),
    }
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
        let label = |protected| {
            if protected {
                "protected"
            } else {
                "unprotected"
            }
        };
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
            reason.push_str(&format!(
                " via rule {:?} for group {:?}",
                grant.rule, grant.group
            ));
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
        Ok(self
            .violation_details(applied, proposed, kind, bootstrap)?
            .into_iter()
            .map(|(constraint, _)| constraint)
            .collect())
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
                NoIndirectReads if graph && !self.catalogue => self
                    .after
                    .map(PolicyEngine::first_indirect_read)
                    .transpose()?
                    .flatten()
                    .map(|finding| finding.to_string()),
                NoNewGraphPermissions | NoNewClusterPermissions
                    if !bootstrap && graph == (constraint == NoNewGraphPermissions) =>
                {
                    self.changes(graph, Report::FirstGain)?
                        .first()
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
    fn changes_compare_the_names_used_by_operations() {
        let source = r#"
version: 1
protected_branches: []
groups:
  team: [actor]
rules:
  - id: source
    allow: {actors: {group: team}, actions: [read, export, change, maintain], branch_scope: unprotected}
  - id: transfer
    allow: {actors: {group: team}, actions: [branch_create, branch_merge], branch_scope: unprotected, target_branch_scope: unprotected}
  - id: target
    allow: {actors: {group: team}, actions: [schema_apply, branch_delete, branch_claim, commit_publish, commit_drop], target_branch_scope: unprotected}
"#;
        let load = |yaml: &str| PolicyEngine::load_graph_from_source(yaml, "graph").unwrap();
        let before = load(source);
        let unrestricted = source
            .replace(", target_branch_scope: unprotected", "")
            .replace(", branch_scope: unprotected", "");
        let after = load(&unrestricted);
        // All names remain unprotected. Only graph-wide read is new.
        let changes = PolicyComparison::new(Some(&before), Some(&after))
            .graph_changes()
            .unwrap();
        assert_eq!(changes.len(), 1, "{changes:?}");
        assert_eq!(changes[0].action, PolicyAction::Read);
        assert_eq!(changes[0].branch, None);
        assert_eq!(changes[0].change, PermissionChange::Gained);
        assert!(!changes[0].requires_fork_review());

        for (names, can_target, can_merge_within) in [
            ("main", false, false),
            ("release", true, false),
            ("main, release", true, true),
        ] {
            let proposed = load(&unrestricted.replace("[]", &format!("[{names}]")));
            let changes = PolicyComparison::new(None, Some(&proposed))
                .graph_changes()
                .unwrap();
            let protected = Some((false, true));
            let ordinary = Some((false, false));
            let includes = |action, branch, target| {
                changes
                    .iter()
                    .any(|d| d.action == action && d.branch == branch && d.target_branch == target)
            };
            assert_eq!(
                includes(PolicyAction::BranchCreate, ordinary, protected),
                can_target
            );
            assert_eq!(
                includes(PolicyAction::BranchDelete, None, protected),
                can_target
            );
            assert_eq!(
                includes(PolicyAction::BranchMerge, protected, protected),
                can_merge_within
            );
            assert!(includes(PolicyAction::BranchMerge, ordinary, protected));
            assert!(includes(PolicyAction::BranchCreate, protected, ordinary));
        }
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
        let permissions = diff.graph_changes().unwrap();
        assert_eq!(permissions.len(), 1);
        assert!(permissions[0].requires_fork_review());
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
