//! Read-only analysis of the determining permits returned by Cedar.
use std::fmt;

use color_eyre::eyre::Result;

use super::{IndirectRead, PolicyAction, PolicyEngine};

/// The original rule and group behind one compiled permit.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct PolicyGrant {
    pub action: PolicyAction,
    pub rule: String,
    pub group: String,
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
        for findings in self.findings() {
            if let Some(first) = findings?.first() {
                return Ok(Some(first.path));
            }
        }
        Ok(None)
    }

    /// Every possible indirect read under this policy, including transfers
    /// involving future branches. A merge may carry only some source rows.
    pub fn indirect_reads(&self) -> Result<Vec<IndirectReadFinding<'_>>> {
        let mut all = Vec::new();
        for findings in self.findings() {
            all.extend(findings?);
        }
        Ok(all)
    }

    fn findings(&self) -> impl Iterator<Item = Result<Vec<IndirectReadFinding<'_>>>> {
        // A new protected branch needs a name other than main, which exists.
        let can_create_protected = self.protected_branches.iter().any(|name| name != "main");
        self.known_actors
            .iter()
            .take_while(|_| !self.protected_branches.is_empty())
            .map(move |actor| self.actor_findings(actor, can_create_protected))
    }

    fn actor_findings<'a>(
        &'a self,
        actor: &'a str,
        can_create_protected: bool,
    ) -> Result<Vec<IndirectReadFinding<'a>>> {
        let visible = |class| -> Result<Vec<&PolicyGrant>> {
            let mut reasons = Vec::new();
            for action in [PolicyAction::Read, PolicyAction::Export] {
                self.evaluate_with_grants(actor, action, Some(class), None, |g| reasons.push(g))?;
            }
            Ok(reasons)
        };
        let protected = visible(true)?;
        let unprotected = visible(false)?;
        let (source_protected, access) = match (protected.is_empty(), unprotected.is_empty()) {
            (true, false) => (true, unprotected),
            (false, true) => (false, protected),
            _ => return Ok(Vec::new()),
        };
        let mut findings = Vec::new();
        // A load that forks uses the identical creation grant plus change.
        for action in [PolicyAction::BranchCreate, PolicyAction::BranchMerge] {
            if action == PolicyAction::BranchCreate && !source_protected && !can_create_protected {
                continue;
            }
            let mut grants = Vec::new();
            self.evaluate_with_grants(
                actor,
                action,
                Some(source_protected),
                Some(!source_protected),
                |g| grants.push(g),
            )?;
            if !grants.is_empty() {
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
        for actor in &self.known_actors {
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
        for actor in &self.known_actors {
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
