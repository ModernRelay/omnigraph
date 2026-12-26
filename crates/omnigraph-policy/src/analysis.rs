//! Read-only analysis of the determining permits returned by Cedar.
use std::collections::HashMap;
use std::fmt;
use std::sync::OnceLock;

use cedar_policy::{Policy, PolicySet};

use color_eyre::eyre::{Result, eyre};

use super::{IndirectRead, PolicyAction, PolicyEngine};

/// The original rule and group behind one compiled permit.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct PolicyGrant {
    pub action: PolicyAction,
    pub rule: String,
    pub group: String,
}

/// Every permit has exactly one group predicate and one action. Group
/// members are interchangeable within that subset. Keep the full set as
/// the authority for ordinary requests and reuse only audit decisions.
#[derive(Clone, Default)]
pub(super) struct Audit(HashMap<String, HashMap<PolicyAction, Permits>>);

#[derive(Clone, Default)]
struct Permits {
    policies: PolicySet,
    // Each of the two slots is absent, unprotected or protected.
    decisions: [[OnceLock<Result<CachedDecision, String>>; 3]; 3],
}

#[derive(Clone)]
struct CachedDecision {
    allowed: bool,
    grants: Vec<PolicyGrant>,
}

#[derive(Default)]
pub(super) struct AuditDecision<'a> {
    pub(super) allowed: bool,
    pub(super) grants: Vec<&'a PolicyGrant>,
}

impl Audit {
    pub(super) fn add(&mut self, group: &str, action: PolicyAction, permit: Policy) -> Result<()> {
        self.0
            .entry(group.to_owned())
            .or_default()
            .entry(action)
            .or_default()
            .policies
            .add(permit)?;
        Ok(())
    }
}

impl PolicyEngine {
    pub(super) fn audit_decision(
        &self,
        actor: &str,
        action: PolicyAction,
        branch: Option<bool>,
        target: Option<bool>,
    ) -> Result<AuditDecision<'_>> {
        let slot = |value: Option<bool>| value.map_or(0, |v| usize::from(v) + 1);
        let mut result = AuditDecision::default();
        let Some(groups) = self.actor_groups.get(actor) else {
            return Ok(result);
        };
        for group in groups {
            let Some(permits) = self
                .audit
                .0
                .get(group)
                .and_then(|actions| actions.get(&action))
            else {
                continue;
            };
            let decision = permits.decisions[slot(branch)][slot(target)]
                .get_or_init(|| {
                    self.evaluate_permits(&permits.policies, actor, action, branch, target)
                        .map(|decision| CachedDecision {
                            allowed: decision.allowed,
                            grants: decision.grants.into_iter().cloned().collect(),
                        })
                        .map_err(|err| err.to_string())
                })
                .as_ref()
                .map_err(|error| eyre!("{error}"))?;
            result.allowed |= decision.allowed;
            result.grants.extend(&decision.grants);
        }
        result.grants.sort_unstable_by_key(|g| &g.rule);
        Ok(result)
    }
}

/// One possible transfer, with all the grants that allow the transfer
/// or let the caller see the destination, in rule ID order.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct IndirectReadFinding<'a> {
    pub path: IndirectRead<'a>,
    pub grants: Vec<&'a PolicyGrant>,
}

impl fmt::Display for IndirectReadFinding<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let class = |protected| {
            if protected {
                "protected"
            } else {
                "unprotected"
            }
        };
        write!(
            f,
            "possible indirect read by {:?} via {} from {} to {} branches. \
             This actor can query or export the destination but can do neither on the source.",
            self.path.actor,
            self.path.action,
            class(self.path.source_protected),
            class(self.path.target_protected()),
        )?;
        for grant in &self.grants {
            write!(
                f,
                " Rule {:?} grants {} to group {:?}.",
                grant.rule, grant.action, grant.group
            )?;
        }
        Ok(())
    }
}

impl PolicyEngine {
    /// The first witness in actor order, preferring creation to merge.
    pub fn indirect_read(&self) -> Result<Option<IndirectRead<'_>>> {
        Ok(self.first_indirect_read()?.map(|finding| finding.path))
    }

    pub(super) fn first_indirect_read(&self) -> Result<Option<IndirectReadFinding<'_>>> {
        for findings in self.indirect_reads_by_actor() {
            if let Some(first) = findings?.into_iter().next() {
                return Ok(Some(first));
            }
        }
        Ok(None)
    }

    /// Every possible indirect read under this policy, including transfers
    /// involving future branches. A merge may carry only some source rows.
    pub fn indirect_reads(&self) -> Result<Vec<IndirectReadFinding<'_>>> {
        let mut all = Vec::new();
        for findings in self.indirect_reads_by_actor() {
            all.extend(findings?);
        }
        Ok(all)
    }

    /// Stream the same report, retaining at most one actor's reasons at a time.
    pub fn indirect_reads_by_actor(
        &self,
    ) -> impl Iterator<Item = Result<Vec<IndirectReadFinding<'_>>>> {
        // A new protected branch needs a name other than main, which exists.
        let can_create_protected = self.protected_branches.iter().any(|name| name != "main");
        self.actor_groups
            .keys()
            .take_while(|_| !self.protected_branches.is_empty())
            .map(move |actor| self.actor_findings(actor, can_create_protected))
    }

    fn actor_findings<'a>(
        &'a self,
        actor: &'a str,
        can_create_protected: bool,
    ) -> Result<Vec<IndirectReadFinding<'a>>> {
        let visible = |class| -> Result<AuditDecision<'_>> {
            let mut read = self.audit_decision(actor, PolicyAction::Read, Some(class), None)?;
            let export = self.audit_decision(actor, PolicyAction::Export, Some(class), None)?;
            read.allowed |= export.allowed;
            read.grants.extend(export.grants);
            Ok(read)
        };
        let protected = visible(true)?;
        let unprotected = visible(false)?;
        let (source_protected, access) = match (protected.allowed, unprotected.allowed) {
            (false, true) => (true, unprotected.grants),
            (true, false) => (false, protected.grants),
            _ => return Ok(Vec::new()),
        };
        let mut findings = Vec::new();
        // A load that forks uses the identical creation grant plus change.
        for action in [PolicyAction::BranchCreate, PolicyAction::BranchMerge] {
            if action == PolicyAction::BranchCreate && !source_protected && !can_create_protected {
                continue;
            }
            let decision = self.audit_decision(
                actor,
                action,
                Some(source_protected),
                Some(!source_protected),
            )?;
            if decision.allowed {
                let mut grants = decision.grants;
                grants.extend_from_slice(&access);
                grants.sort_unstable_by_key(|g| (&g.rule, g.action.as_str()));
                findings.push(IndirectReadFinding {
                    path: IndirectRead {
                        actor,
                        action,
                        source_protected,
                    },
                    grants,
                });
            }
        }
        Ok(findings)
    }
}

/// The widest policy an actor can edit to grant itself new permissions.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum EscalationScope {
    Cluster,
    Graph,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct EscalationFinding<'a> {
    pub actor: &'a str,
    pub scope: EscalationScope,
    pub grants: Vec<&'a PolicyGrant>,
}

impl fmt::Display for EscalationFinding<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let scope = match self.scope {
            EscalationScope::Cluster => "cluster and graph",
            EscalationScope::Graph => "graph",
        };
        write!(
            f,
            "{:?} can edit {scope} policies to grant themselves additional permissions.",
            self.actor
        )?;
        display_grants(f, &self.grants)
    }
}

/// Effective control over server-side provider credentials and Blob access.
/// This trust boundary is independent of policy editing.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct InfrastructureTrustFinding<'a> {
    pub actor: &'a str,
    pub grants: Vec<&'a PolicyGrant>,
}

impl fmt::Display for InfrastructureTrustFinding<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{:?} can configure providers and external Blob access. Trust this actor with the server's environment and credentials.",
            self.actor
        )?;
        display_grants(f, &self.grants)
    }
}

fn display_grants(f: &mut fmt::Formatter<'_>, grants: &[&PolicyGrant]) -> fmt::Result {
    for grant in grants {
        write!(
            f,
            " Rule {:?} grants {} to group {:?}.",
            grant.rule, grant.action, grant.group
        )?;
    }
    Ok(())
}

impl PolicyEngine {
    fn cluster_grants(
        &self,
        actor: &str,
        actions: &[PolicyAction],
    ) -> Result<Option<Vec<&PolicyGrant>>> {
        let mut grants = Vec::new();
        for &action in actions {
            let decision = self.audit_decision(actor, action, None, None)?;
            if !decision.allowed {
                return Ok(None);
            }
            grants.extend(decision.grants);
        }
        grants.sort_unstable_by_key(|grant| (&grant.rule, grant.action.as_str()));
        Ok(Some(grants))
    }

    /// Report actors with authority to deploy their own policy edits. Count
    /// grants across all groups. Infrastructure trust is a separate boundary.
    pub fn escalations(&self) -> Result<Vec<EscalationFinding<'_>>> {
        let mut findings = Vec::new();
        for actor in self.actor_groups.keys() {
            let (scope, grants) =
                if let Some(grants) = self.cluster_grants(actor, &[PolicyAction::ConfigManage])? {
                    (EscalationScope::Cluster, grants)
                } else if let Some(grants) =
                    self.cluster_grants(actor, &[PolicyAction::Deploy, PolicyAction::PolicyManage])?
                {
                    (EscalationScope::Graph, grants)
                } else {
                    continue;
                };
            findings.push(EscalationFinding {
                actor,
                scope,
                grants,
            });
        }
        Ok(findings)
    }

    /// Include owners as well as delegates with both required grants.
    pub fn infrastructure_trust(&self) -> Result<Vec<InfrastructureTrustFinding<'_>>> {
        let mut findings = Vec::new();
        for actor in self.actor_groups.keys() {
            let grants = match self.cluster_grants(actor, &[PolicyAction::ConfigManage])? {
                Some(grants) => Some(grants),
                None => self.cluster_grants(
                    actor,
                    &[PolicyAction::Deploy, PolicyAction::InfrastructureManage],
                )?,
            };
            if let Some(grants) = grants {
                findings.push(InfrastructureTrustFinding { actor, grants });
            }
        }
        Ok(findings)
    }
}
