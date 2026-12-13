//! Policy changes in an observed plan. Both deployments are immutable
//! inputs. Branch observations describe the live graph at planning time.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use omnigraph::db::{BranchDetail, Omnigraph};
use omnigraph_compiler::CATALOGUE_SCOPE;
use omnigraph_policy::{
    ForkChange, ForkDelta, PermissionChange, PolicyAction, PolicyComparison, PolicyEngine,
    PolicyGrant, PolicyRequest, ProtectionChange,
};

use crate::authorization::AppliedPolicies;
use crate::policy_binding::{PolicyBindings, Scope};
use crate::{
    CapturedDeployment, ClusterState, DeploymentCaller, Diagnostic, StateResource, graph_address,
};

#[derive(Default)]
pub(crate) struct PolicyReview {
    pending: BTreeMap<String, GraphReview>,
    diagnostics: Vec<Diagnostic>,
}

struct GraphReview {
    before: Option<Arc<PolicyEngine>>,
    after: PolicyEngine,
    viewer: Option<String>,
    graph_identity: String,
}

// A graph can have many live forks, but at most 16 source/destination
// class transitions. Evaluate the actors just once per pair.
type ForkChanges<'a> = BTreeMap<(ProtectionChange, ProtectionChange), Option<Vec<ForkDelta<'a>>>>;

fn bindings(
    resources: &BTreeMap<String, StateResource>,
) -> Result<BTreeMap<String, &str>, Diagnostic> {
    let bindings = PolicyBindings::of(resources)?;
    let mut scopes = BTreeMap::new();
    for (address, targets) in bindings.bundles() {
        for target in targets {
            let name = match target {
                Scope::Cluster => "cluster".to_owned(),
                Scope::Graph(graph) => graph_address(graph),
            };
            scopes.insert(name, resources[address].digest.as_str());
        }
    }
    Ok(scopes)
}

fn incomplete(path: &str) -> Diagnostic {
    Diagnostic::warning(
        "policy_fork_review_incomplete",
        path,
        "The plan could not inspect all live fork origins under the applied permissions. Review existing forks before changing access.",
    )
}

fn failed(path: &str) -> Diagnostic {
    Diagnostic::warning(
        "policy_analysis_failed",
        path,
        "Could not compare applied and proposed grants.",
    )
}

impl PolicyReview {
    pub(crate) fn new(
        applied: &AppliedPolicies,
        state: &ClusterState,
        bundle: &CapturedDeployment,
        caller: &DeploymentCaller,
    ) -> Self {
        let mut review = Self::default();
        let (Ok(before), Ok(after)) = (
            bindings(&state.applied_revision.resources),
            bindings(&bundle.resources),
        ) else {
            review.diagnostics.push(failed("policies"));
            return review;
        };
        // Compare by bound resource. Renaming a file or rebinding identical
        // bytes has no effect. Moving a bundle to a different graph does.
        for scope in before.keys().chain(after.keys()).collect::<BTreeSet<_>>() {
            if before.get(scope) == after.get(scope) {
                continue;
            }
            let proposed = after.get(scope).map(|digest| bundle.sources.get(*digest));
            if matches!(proposed, Some(None)) {
                review.diagnostics.push(failed(scope));
                continue;
            }
            let source = proposed.flatten();
            match Scope::parse(scope) {
                Some(Scope::Cluster) => {
                    let Ok(candidate) = source
                        .map(|s| PolicyEngine::load_cluster_from_source(s))
                        .transpose()
                    else {
                        review.diagnostics.push(failed(scope));
                        continue;
                    };
                    if let Some(after) = &candidate {
                        super::administrative(
                            scope,
                            applied.cluster(),
                            after,
                            &mut review.diagnostics,
                        );
                    }
                    let diff = PolicyComparison::new(applied.cluster(), candidate.as_ref());
                    review.permissions(scope, &diff);
                }
                Some(Scope::Graph(graph)) => {
                    let old = applied.graph(graph);
                    let Ok(candidate) = source
                        .map(|s| PolicyEngine::load_graph_from_source(s, graph))
                        .transpose()
                    else {
                        review.diagnostics.push(failed(scope));
                        continue;
                    };
                    let diff = PolicyComparison::new(old.as_deref(), candidate.as_ref());
                    let needs_forks = review.permissions(scope, &diff);
                    if needs_forks
                        && graph != CATALOGUE_SCOPE
                        && bundle.resources.contains_key(scope)
                        && let Ok(root) = state.graph_root_name(graph)
                        && let Some(after) = candidate
                    {
                        let viewer = match caller {
                            DeploymentCaller::StorageOwner { .. } => None,
                            DeploymentCaller::AuthenticatedIdentity(id) => {
                                Some(id.actor().to_owned())
                            }
                        };
                        review.pending.insert(
                            graph.to_string(),
                            GraphReview {
                                before: old,
                                after,
                                viewer,
                                graph_identity: crate::sha256_hex(root.as_bytes()),
                            },
                        );
                    }
                }
                None => review.diagnostics.push(failed(scope)),
            }
        }
        review
    }

    fn permissions(&mut self, path: &str, diff: &PolicyComparison<'_>) -> bool {
        let graph = path.strip_prefix("graph.");
        let catalogue = graph == Some(CATALOGUE_SCOPE);
        let changes = if graph.is_some() {
            diff.graph_changes()
        } else {
            diff.cluster_changes()
        };
        let Ok(changes) = changes else {
            self.diagnostics.push(failed(path));
            return false;
        };
        let mut classes: BTreeMap<ProtectionChange, Vec<&str>> = BTreeMap::new();
        if !catalogue {
            for (name, pair) in diff.protected_names() {
                classes.entry(pair).or_default().push(name);
                if pair.0 != pair.1 {
                    let now = if pair.1 { "protected" } else { "unprotected" };
                    self.diagnostics.push(Diagnostic::warning(
                        "policy_branch_reclassified",
                        path,
                        format!("Branch {name:?} becomes {now}."),
                    ));
                }
            }
        }
        let label = |slot, exclude_main| match slot {
            None => "omitted".to_owned(),
            Some((false, false)) if exclude_main => {
                "all other names except main (unprotected in both policies)".to_owned()
            }
            Some((false, false)) => "all other names (unprotected in both policies)".to_owned(),
            Some(pair) if exclude_main => format!(
                "{:?}",
                classes[&pair]
                    .iter()
                    .copied()
                    .filter(|&name| name != "main")
                    .collect::<Vec<_>>()
            ),
            Some(pair) => format!("{:?}", classes[&pair]),
        };
        let mut needs_forks = false;
        for delta in changes {
            if catalogue && (delta.action != PolicyAction::Read || delta.branch.is_some()) {
                continue;
            }
            let (code, verb, reasons) = match delta.change {
                PermissionChange::Gained => {
                    ("policy_permission_gained", "gains", grants(&delta.after))
                }
                PermissionChange::Lost => {
                    ("policy_permission_lost", "loses", grants(&delta.before))
                }
                PermissionChange::Retained => (
                    "policy_permission_retained",
                    "retains",
                    format!(
                        "previously {}, now {}",
                        grants(&delta.before),
                        grants(&delta.after)
                    ),
                ),
            };
            needs_forks |= delta.requires_fork_review();
            self.diagnostics.push(Diagnostic::warning(
                code,
                path,
                format!(
                    "{:?} {verb} {} (branch {}, target {}). {reasons}",
                    delta.actor,
                    delta.action,
                    label(delta.branch, false),
                    label(delta.target_branch, delta.action.excludes_main_target()),
                ),
            ));
        }
        needs_forks
    }

    /// Reuse the already verified handle. A management grant does not grant
    /// access to branch metadata. The candidate cannot authorize this listing.
    pub(crate) async fn observe(&mut self, graph: &str, db: &Omnigraph) {
        let Some(review) = self.pending.remove(graph) else {
            return;
        };
        let path = graph_address(graph);
        let mut complete = false;
        if review.can_list(None) {
            let listing = db
                .branch_list_detailed(&mut |name| review.can_list(Some(name)))
                .await;
            if let Ok(list) = listing {
                complete = list.details.len() == list.branches.len();
                let diff = PolicyComparison::new(review.before.as_deref(), Some(&review.after));
                let mut cache = ForkChanges::new();
                for detail in list.details.iter().filter(|d| d.name != "main") {
                    if !review.fork(&path, &diff, &mut cache, detail, &mut self.diagnostics) {
                        complete = false;
                    }
                }
            }
        }
        if !complete {
            self.diagnostics.push(incomplete(&path));
        }
    }

    pub(crate) fn finish(self, diagnostics: &mut Vec<Diagnostic>) {
        diagnostics.extend(self.diagnostics);
        for graph in self.pending.keys() {
            diagnostics.push(incomplete(&graph_address(graph)));
        }
    }
}

fn grants(grants: &[&PolicyGrant]) -> String {
    grants
        .iter()
        .map(|g| format!("rule {:?} for group {:?}", g.rule, g.group))
        .collect::<Vec<_>>()
        .join(", ")
}

impl GraphReview {
    fn can_list(&self, name: Option<&str>) -> bool {
        let Some(actor) = &self.viewer else {
            return true;
        };
        self.before.as_ref().is_some_and(|engine| {
            engine
                .authorize(
                    actor,
                    &PolicyRequest {
                        action: PolicyAction::Read,
                        branch: name.map(str::to_owned),
                        target_branch: None,
                    },
                )
                .is_ok_and(|d| d.allowed)
        })
    }

    fn fork<'a>(
        &self,
        path: &str,
        diff: &PolicyComparison<'a>,
        cache: &mut ForkChanges<'a>,
        detail: &BranchDetail,
        diagnostics: &mut Vec<Diagnostic>,
    ) -> bool {
        let (Some(head), Some(origin), Some(start), Some(birth)) = (
            &detail.head,
            detail.from.as_deref(),
            detail.from_commit_id.as_deref(),
            detail.lifetime_id.as_deref(),
        ) else {
            return false;
        };
        if detail.retirement_pending || !self.can_list(Some(origin)) {
            return false;
        }
        let parent = match (origin, &detail.from_lifetime_id) {
            ("main", _) => "main".to_owned(),
            (_, Some(id)) => format!("{origin:?} (lifetime {id})"),
            _ => return false,
        };
        let key = (diff.protection(origin), diff.protection(&detail.name));
        let Some(changes) = cache
            .entry(key)
            .or_insert_with(|| diff.fork_changes(origin, &detail.name).ok())
            .as_ref()
        else {
            return false;
        };
        let observed = if head.graph_commit_id == start {
            "The fork still points to that snapshot."
        } else {
            "The fork has moved and may retain inherited data."
        };
        for change in changes {
            let (code, description) = match change.change {
                ForkChange::Exposed => (
                    "policy_inherited_access",
                    "gains access to a fork while its source is inaccessible",
                ),
                ForkChange::Retained => (
                    "policy_fork_access_retained",
                    "keeps access to an existing fork after losing creation or source access",
                ),
            };
            diagnostics.push(Diagnostic::warning(code, path, format!(
                "{:?} {description}. Branch {:?} (lifetime {birth} in graph {}) started from {parent} at {start}. {observed}",
                change.actor, detail.name, self.graph_identity,
            )));
        }
        true
    }
}
