//! Configuration-owned authorization for callers that already authenticated
//! an identity. The applied ledger owns policy; candidate files never do.

use std::sync::Arc;

use omnigraph_formats::cluster::plan_authorization;
use omnigraph_policy::{PolicyAction, PolicyEngine, PolicyRequest};

use crate::policy_binding::{PolicyBindings, Scope};

use super::*;

const MAX_AUTHORIZATION_RESOURCES: usize = 4096;
const MAX_POLICY_BYTES: usize = 1_048_576;
const MAX_POLICY_TOTAL_BYTES: usize = 8_388_608;

/// Identity supplied by a trusted authentication boundary, not request data.
/// Storage-holding embedders remain responsible for establishing that boundary.
#[derive(Debug, Clone)]
pub struct IdentityAuthorization {
    actor: String,
    bootstrap: Option<BootstrapAuthorization>,
}

impl IdentityAuthorization {
    pub fn authenticated(actor: impl Into<String>) -> Result<Self, Diagnostic> {
        let actor = actor.into();
        if actor.is_empty()
            || actor.len() > 256
            || actor.trim() != actor
            || actor.chars().any(char::is_control)
        {
            return Err(refusal(
                "identity_invalid",
                "actor",
                "authenticated actor is invalid",
            ));
        }
        Ok(Self {
            actor,
            bootstrap: None,
        })
    }

    /// Explicit first-initialization authority, already verified by the caller.
    /// Never derive this capability from an absent policy or an empty graph list.
    /// The caller must bind it to its exact initialization request and must not
    /// issue it for normal apply, restore, or recovery.
    pub fn bootstrap(
        actor: impl Into<String>,
        initial_config_digest: String,
        initial_resource_digests: BTreeMap<String, String>,
    ) -> Result<Self, Diagnostic> {
        let mut identity = Self::authenticated(actor)?;
        if !valid_digest(&initial_config_digest)
            || initial_resource_digests.len() > MAX_AUTHORIZATION_RESOURCES
            || initial_resource_digests
                .iter()
                .any(|(address, digest)| address.len() > 512 || !valid_digest(digest))
        {
            return Err(refusal(
                "bootstrap_authority_invalid",
                "bootstrap",
                "initial configuration authority is invalid",
            ));
        }
        identity.bootstrap = Some(BootstrapAuthorization {
            initial_config_digest,
            initial_resource_digests,
        });
        Ok(identity)
    }

    /// Derive an explicitly authorized initialization from local source files.
    /// Like [`Self::bootstrap`], the caller must already hold exact trusted
    /// bootstrap authority. This constructor performs no remote state or graph
    /// reads; the authorized operation checks the pristine base before preview.
    pub fn bootstrap_config_dir(
        actor: impl Into<String>,
        config_dir: impl AsRef<Path>,
    ) -> Result<Self, Diagnostic> {
        let outcome = load_desired(config_dir.as_ref());
        if let Some(diagnostic) = outcome
            .diagnostics
            .into_iter()
            .find(|diagnostic| diagnostic.severity == DiagnosticSeverity::Error)
        {
            return Err(diagnostic);
        }
        let desired = outcome.desired.ok_or_else(|| {
            refusal(
                "configuration_invalid",
                CLUSTER_CONFIG_FILE,
                "initial configuration is unavailable",
            )
        })?;
        Self::bootstrap(actor, desired.config_digest, desired.resource_digests)
    }

    pub fn actor(&self) -> &str {
        &self.actor
    }

    pub(crate) fn has_bootstrap_authority(&self) -> bool {
        self.bootstrap.is_some()
    }

    pub(crate) fn check_bootstrap_input(
        &self,
        config_digest: &str,
        resources: &BTreeMap<String, String>,
    ) -> Result<(), Diagnostic> {
        let bootstrap = self.bootstrap.as_ref().ok_or_else(|| {
            refusal(
                "bootstrap_authority_required",
                "bootstrap",
                "initialization requires exact, explicitly granted bootstrap authority",
            )
        })?;
        if bootstrap.initial_config_digest != config_digest
            || &bootstrap.initial_resource_digests != resources
        {
            return Err(refusal(
                "bootstrap_authority_mismatch",
                "bootstrap",
                "initial configuration differs from the explicitly authorized initialization",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
struct BootstrapAuthorization {
    initial_config_digest: String,
    initial_resource_digests: BTreeMap<String, String>,
}

/// Exact candidate effect identity. Execution dispositions and migration
/// previews are derived; this binds every resource operation and both digests.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AuthorizedEffect {
    pub resource: String,
    pub operation: String,
    pub before_digest: Option<String>,
    pub after_digest: Option<String>,
    pub binding_change: bool,
    pub metadata_change: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PolicyAuthorizationCheck {
    pub resource: String,
    pub action: String,
    pub branch: Option<String>,
    pub target_branch: Option<String>,
}

/// Evidence of policy evaluation, not a bearer capability. Apply rechecks the
/// actor and current applied policy under its lock before any effect.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(remote = "Self", deny_unknown_fields)]
pub struct PlanAuthorization {
    pub version: u8,
    pub actor: String,
    pub canonical_root: String,
    pub state_revision: u64,
    pub state_cas: Option<String>,
    pub applied_config_digest: Option<String>,
    pub desired_config_digest: String,
    pub policy_digests: BTreeMap<String, String>,
    pub effects: Vec<AuthorizedEffect>,
    pub checks: Vec<PolicyAuthorizationCheck>,
    pub bootstrap: bool,
}

gate::issued_json!(
    PlanAuthorization,
    plan_authorization::FORMAT,
    "apply plan",
    "authorize plan"
);

#[derive(Debug, Clone, Serialize)]
pub struct AuthorizedPlanOutput {
    pub plan: PlanOutput,
    pub authorization: Option<PlanAuthorization>,
}

/// Current applied-policy evidence for a protected result projection.
#[derive(Debug, Clone, Serialize)]
pub struct PlanReadAuthorization {
    pub actor: String,
    pub canonical_root: String,
    pub state_revision: u64,
    pub state_cas: String,
    pub applied_config_digest: Option<String>,
    pub policy_digests: BTreeMap<String, String>,
    pub graphs: Vec<String>,
}

pub(crate) struct AppliedPolicies {
    cluster: Option<PolicyEngine>,
    graphs: BTreeMap<String, Arc<PolicyEngine>>,
    pub(crate) digests: BTreeMap<String, String>,
}

impl AppliedPolicies {
    pub(crate) async fn load(
        backend: &ClusterStore,
        state: &ClusterState,
    ) -> Result<Self, Diagnostic> {
        let policies = Self::load_optional(backend, state).await?;
        if policies.cluster.is_none() {
            return Err(refusal(
                "cluster_policy_required",
                "cluster",
                "identity-authorized operations require an applied cluster management policy; migrate existing clusters explicitly",
            ));
        }
        Ok(policies)
    }

    /// Storage owners need no management policy, but every installed graph
    /// policy is still loaded and enforced by the engine.
    pub(crate) async fn load_optional(
        backend: &ClusterStore,
        state: &ClusterState,
    ) -> Result<Self, Diagnostic> {
        if state.applied_revision.resources.len() > MAX_AUTHORIZATION_RESOURCES {
            return Err(refusal(
                "policy_bounds_exceeded",
                CLUSTER_STATE_FILE,
                "applied resource count exceeds the authorization bound",
            ));
        }
        let bindings = PolicyBindings::of(&state.applied_revision.resources)?;
        let mut cluster = None;
        let mut graphs = BTreeMap::new();
        let mut digests = BTreeMap::new();
        let mut total_bytes = 0usize;
        for (address, scopes) in bindings.bundles() {
            let entry = &state.applied_revision.resources[address];
            let source = read_policy_payload(
                backend,
                address,
                entry,
                MAX_POLICY_BYTES.min(MAX_POLICY_TOTAL_BYTES.saturating_sub(total_bytes)),
            )
            .await?;
            total_bytes = total_bytes.saturating_add(source.len());
            if total_bytes > MAX_POLICY_TOTAL_BYTES {
                return Err(policy_bytes_exceeded(address));
            }
            for scope in scopes {
                match scope {
                    Scope::Cluster => {
                        cluster = Some(PolicyEngine::load_cluster_from_source(&source).map_err(
                            |err| refusal("applied_policy_invalid", address, err.to_string()),
                        )?);
                    }
                    Scope::Graph(graph) => {
                        graphs.insert(
                            graph.to_string(),
                            Arc::new(compile_graph(address, &source, graph)?),
                        );
                    }
                }
            }
            digests.insert(address.to_string(), entry.digest.clone());
        }
        Ok(Self {
            cluster,
            graphs,
            digests,
        })
    }

    /// The policy bound to `graph` alone, by the bindings every reader uses
    /// ([`PolicyBindings`]). Only that bundle's payload is read, so a damaged
    /// payload the graph does not use cannot block it, while its own bundle
    /// refuses when it is absent, oversized or invalid.
    pub(crate) async fn load_graph(
        backend: &ClusterStore,
        state: &ClusterState,
        graph: &str,
    ) -> Result<Option<Arc<PolicyEngine>>, Diagnostic> {
        if state.applied_revision.resources.len() > MAX_AUTHORIZATION_RESOURCES {
            return Err(refusal(
                "policy_bounds_exceeded",
                CLUSTER_STATE_FILE,
                "applied resource count exceeds the authorization bound",
            ));
        }
        let bindings = PolicyBindings::of(&state.applied_revision.resources)?;
        let Some(address) = bindings.graph(graph) else {
            return Ok(None);
        };
        let entry = &state.applied_revision.resources[address];
        let source = read_policy_payload(backend, address, entry, MAX_POLICY_BYTES).await?;
        Ok(Some(Arc::new(compile_graph(address, &source, graph)?)))
    }

    pub(crate) fn check_cluster(&self, actor: &str) -> Result<(), Diagnostic> {
        self.check_cluster_action(actor, PolicyAction::ConfigManage)
    }

    fn check_cluster_action(&self, actor: &str, action: PolicyAction) -> Result<(), Diagnostic> {
        check(
            self.cluster.as_ref().ok_or_else(|| {
                refusal(
                    "cluster_policy_required",
                    "cluster",
                    "identity-authorized operations require an applied cluster policy",
                )
            })?,
            actor,
            action,
            "cluster",
            None,
            None,
        )
    }

    /// The owner can deploy without separate grants. Only an ordinary
    /// denial lets us try the delegated route. Evaluation errors propagate.
    pub(crate) fn deployment_authority(&self, actor: &str) -> Result<PolicyAction, Diagnostic> {
        match self.check_cluster(actor) {
            Ok(()) => Ok(PolicyAction::ConfigManage),
            Err(error) if error.code == "policy_denied" => {
                self.check_cluster_action(actor, PolicyAction::Deploy)?;
                Ok(PolicyAction::Deploy)
            }
            Err(error) => Err(error),
        }
    }

    /// Compare the validated resource projections. Plan flags can omit a
    /// binding change when the same bundle's contents also changed.
    /// A config digest also covers metadata.name and local file paths.
    /// Those edits alone require deploy. The server uses the captured bytes
    /// at its admitted root, so only changed resources need extra grants.
    pub(crate) fn check_deployment(
        &self,
        actor: &str,
        state: &ClusterState,
        candidate: &CapturedDeployment,
    ) -> Result<Vec<PolicyAction>, Diagnostic> {
        let authority = self.deployment_authority(actor)?;
        if authority == PolicyAction::ConfigManage {
            return Ok(vec![authority]);
        }
        let before = &state.applied_revision.resources;
        let after = &candidate.resources;
        let mut policy_changed = false;
        let mut infrastructure_changed = false;
        for address in before.keys().chain(after.keys()).collect::<BTreeSet<_>>() {
            let old = before.get(address);
            let new = after.get(address);
            let pair = old.zip(new);
            match resource_kind(address) {
                ResourceKind::Policy(_) => {
                    if pair
                        .is_some_and(|(a, b)| a.digest == b.digest && a.applies_to == b.applies_to)
                    {
                        continue;
                    }
                    // Removing or moving the current cluster bundle also
                    // changes who decides future deployments.
                    if old
                        .into_iter()
                        .chain(new)
                        .flat_map(|entry| entry.applies_to.iter().flatten())
                        .any(|target| Scope::parse(target) == Some(Scope::Cluster))
                    {
                        return Err(refusal(
                            "policy_denied",
                            "cluster",
                            "changing the cluster policy requires config_manage",
                        ));
                    }
                    policy_changed = true;
                }
                ResourceKind::EmbeddingProvider(_) => {
                    infrastructure_changed |= pair.is_none_or(|(a, b)| {
                        a.digest != b.digest || a.embedding_profile != b.embedding_profile
                    });
                }
                ResourceKind::Graph(_) => {
                    // The composite digest also covers ordinary schema and
                    // query edits. Check only lifecycle and runtime bindings.
                    infrastructure_changed |= pair.is_none_or(|(a, b)| {
                        a.embedding_provider != b.embedding_provider
                            || a.external_blob_policy
                                .as_ref()
                                .unwrap_or(&omnigraph::ExternalBlobPolicy::Deny)
                                != b.external_blob_policy
                                    .as_ref()
                                    .unwrap_or(&omnigraph::ExternalBlobPolicy::Deny)
                    });
                }
                ResourceKind::Schema(_) | ResourceKind::Query { .. } => {}
                ResourceKind::Unknown => {
                    return Err(refusal(
                        "deployment_scope",
                        address,
                        "unsupported deployment resource",
                    ));
                }
            }
        }
        let mut checks = vec![authority];
        for (required, action) in [
            (policy_changed, PolicyAction::PolicyManage),
            (infrastructure_changed, PolicyAction::InfrastructureManage),
        ] {
            if required {
                self.check_cluster_action(actor, action)?;
                checks.push(action);
            }
        }
        Ok(checks)
    }

    pub(crate) fn check_graph(
        &self,
        actor: &str,
        graph: &str,
        action: PolicyAction,
    ) -> Result<(), Diagnostic> {
        let policy = self.graphs.get(graph).ok_or_else(|| {
            refusal(
                "graph_policy_required",
                graph,
                "protected graph operation requires an applied graph policy",
            )
        })?;
        check(
            policy,
            actor,
            action,
            graph,
            (action == PolicyAction::Read).then_some("main"),
            (action == PolicyAction::SchemaApply).then_some("main"),
        )
    }

    pub(crate) fn cluster(&self) -> Option<&PolicyEngine> {
        self.cluster.as_ref()
    }

    pub(crate) fn graph(&self, graph: &str) -> Option<Arc<PolicyEngine>> {
        self.graphs.get(graph).cloned()
    }
}

fn check(
    policy: &PolicyEngine,
    actor: &str,
    action: PolicyAction,
    resource: &str,
    branch: Option<&str>,
    target: Option<&str>,
) -> Result<(), Diagnostic> {
    let decision = policy
        .authorize(
            actor,
            &PolicyRequest {
                action,
                branch: branch.map(str::to_string),
                target_branch: target.map(str::to_string),
            },
        )
        .map_err(|err| refusal("policy_evaluation_failed", resource, err.to_string()))?;
    if !decision.allowed {
        return Err(refusal("policy_denied", resource, decision.message));
    }
    Ok(())
}

pub(crate) async fn authorize_candidate(
    backend: &ClusterStore,
    desired: &DesiredCluster,
    captured: &CapturedDeployment,
    snapshot: &store::StateSnapshot,
    changes: &[PlanChange],
    identity: &IdentityAuthorization,
) -> Result<(PlanAuthorization, Option<AppliedPolicies>), Diagnostic> {
    let state = snapshot.state.as_ref();
    if !desired.state_lock {
        return Err(refusal(
            "authorization_requires_lock",
            "state.lock",
            "identity-authorized configuration requires the cluster state lock",
        ));
    }
    if changes.len() > MAX_AUTHORIZATION_RESOURCES {
        return Err(refusal(
            "policy_bounds_exceeded",
            "changes",
            "plan effect count exceeds the authorization bound",
        ));
    }
    refuse_pending_recovery(backend).await?;
    let bootstrap = identity.bootstrap.as_ref();
    let mut checks = Vec::new();
    let policies = if let Some(bootstrap) = bootstrap {
        if bootstrap.initial_config_digest != desired.config_digest
            || bootstrap.initial_resource_digests != desired.resource_digests
        {
            return Err(refusal(
                "bootstrap_authority_mismatch",
                "bootstrap",
                "initial configuration differs from the explicitly authorized initialization",
            ));
        }
        if state.is_some_and(|state| !pristine_bootstrap_state(state)) {
            return Err(refusal(
                "bootstrap_already_initialized",
                "bootstrap",
                "bootstrap authority cannot operate on an initialized cluster",
            ));
        }
        // The explicit capability authorizes installation, not candidate-policy
        // self-authorization. Validate that it actually installs an initial
        // management policy for the authenticated creator.
        validate_initial_policy(desired, captured, &identity.actor)?;
        None
    } else {
        let state = state.ok_or_else(|| {
            refusal(
                "cluster_policy_required",
                CLUSTER_STATE_FILE,
                "no applied policy exists; initialization requires explicit bootstrap authority",
            )
        })?;
        let policies = AppliedPolicies::load(backend, state).await?;
        for action in policies.check_deployment(&identity.actor, state, captured)? {
            checks.push(PolicyAuthorizationCheck {
                resource: "cluster".to_owned(),
                action: action.to_string(),
                branch: None,
                target_branch: None,
            });
        }
        // Deletion removes the existing schema. Both it and a schema
        // replacement require the graph's own grants, even for an owner.
        for (address, old) in &state.applied_revision.resources {
            let ResourceKind::Schema(graph) = resource_kind(address) else {
                continue;
            };
            if captured
                .resources
                .get(address)
                .is_some_and(|new| new.digest == old.digest)
            {
                continue;
            }
            for action in [PolicyAction::Read, PolicyAction::SchemaApply] {
                policies.check_graph(&identity.actor, &graph, action)?;
                checks.push(PolicyAuthorizationCheck {
                    resource: graph_address(&graph),
                    action: action.to_string(),
                    branch: (action == PolicyAction::Read).then(|| "main".to_owned()),
                    target_branch: (action == PolicyAction::SchemaApply).then(|| "main".to_owned()),
                });
            }
        }
        policy_analysis::enforce_captured(captured, Some((state, &policies)))?;
        // A read-write graph open also owns its recovery sweep. This caller
        // was authorized for the candidate effects, not an interrupted
        // writer's older data/schema/branch effects. Inspect every affected
        // existing graph before any member of the candidate can begin. The
        // apply invocation repeats this under its cluster lock; callers still
        // retain the existing external graph-writer exclusion contract.
        let affected_graphs = changes
            .iter()
            .filter_map(|change| match resource_kind(&change.resource) {
                ResourceKind::Graph(graph) | ResourceKind::Schema(graph) => Some(graph),
                ResourceKind::Query { graph, .. } => Some(graph),
                _ => None,
            })
            .filter(|graph| {
                state
                    .applied_revision
                    .resources
                    .contains_key(&graph_address(graph))
            })
            .collect::<BTreeSet<_>>();
        for graph in affected_graphs {
            let root = &backend.applied_graph_root(state, &graph)?;
            if !captured.resources.contains_key(&graph_address(&graph))
                && !backend.graph_root_exists(root).await.map_err(|error| {
                    refusal(
                        "graph_unavailable",
                        graph_address(&graph),
                        error.to_string(),
                    )
                })?
            {
                // The applied identity still authorizes removing an already
                // absent graph; it must never be recreated to inspect recovery.
                continue;
            }
            Omnigraph::ensure_no_pending_recovery_with_storage(
                root,
                backend.graph_storage(root).await?,
            )
            .await
            .map_err(|error| {
                refusal(
                    "policy_recovery_required",
                    graph_address(&graph),
                    error.to_string(),
                )
            })?;
        }
        Some(policies)
    };
    let evidence = PlanAuthorization {
        version: plan_authorization::V1,
        actor: identity.actor.clone(),
        canonical_root: backend.canonical_root()?,
        state_revision: state.map_or(0, |state| state.state_revision),
        state_cas: snapshot.state_cas.clone(),
        applied_config_digest: state.and_then(|state| state.applied_revision.config_digest.clone()),
        desired_config_digest: desired.config_digest.clone(),
        policy_digests: policies
            .as_ref()
            .map(|p| p.digests.clone())
            .unwrap_or_default(),
        effects: changes.iter().map(effect).collect(),
        checks,
        bootstrap: bootstrap.is_some(),
    };
    Ok((evidence, policies))
}

fn validate_initial_policy(
    desired: &DesiredCluster,
    captured: &CapturedDeployment,
    actor: &str,
) -> Result<(), Diagnostic> {
    let (address, _) = desired
        .policy_bindings
        .iter()
        .find(|(_, bindings)| bindings.iter().any(|scope| scope == "cluster"))
        .ok_or_else(|| {
            refusal(
                "bootstrap_policy_required",
                "cluster",
                "initialization must explicitly declare a cluster management policy",
            )
        })?;
    let resource = captured.resources.get(address).ok_or_else(|| {
        refusal(
            "bootstrap_policy_required",
            address,
            "initial policy source missing",
        )
    })?;
    let source = captured.sources.get(&resource.digest).ok_or_else(|| {
        refusal(
            "bootstrap_policy_required",
            address,
            "initial policy source missing",
        )
    })?;
    if source.len() > MAX_POLICY_BYTES || sha256_hex(source.as_bytes()) != resource.digest {
        return Err(refusal(
            "resource_content_changed",
            address,
            "initial policy source differs from its authorized digest",
        ));
    }
    let policy = PolicyEngine::load_cluster_from_source(source)
        .map_err(|err| refusal("bootstrap_policy_required", address, err.to_string()))?;
    check(
        &policy,
        actor,
        PolicyAction::ConfigManage,
        "cluster",
        None,
        None,
    )
}

pub(crate) fn compare_authorization(
    expected: &PlanAuthorization,
    actual: &PlanAuthorization,
) -> Result<(), Diagnostic> {
    let same_base = expected.state_revision == actual.state_revision
        && expected.state_cas == actual.state_cas
        && expected.applied_config_digest == actual.applied_config_digest;
    plan_authorization::FORMAT
        .admit(
            omnigraph_formats::Purpose("apply plan"),
            expected.version.into(),
        )
        .map_err(|error| {
            refusal(
                "plan_authorization_stale",
                "authorization",
                format!("{error}. Obtain a fresh authorized plan."),
            )
        })?;
    if expected.actor != actual.actor
        || expected.effects.len() > MAX_AUTHORIZATION_RESOURCES
        || expected.canonical_root != actual.canonical_root
        || expected.desired_config_digest != actual.desired_config_digest
        || expected.policy_digests != actual.policy_digests
        || expected.effects != actual.effects
        || expected.bootstrap != actual.bootstrap
        || !same_base
    {
        return Err(refusal(
            "plan_authorization_stale",
            "authorization",
            "exact plan, actor, root or applied policy revision changed; obtain a fresh authorized plan",
        ));
    }
    Ok(())
}

fn effect(change: &PlanChange) -> AuthorizedEffect {
    AuthorizedEffect {
        resource: change.resource.clone(),
        operation: match change.operation {
            PlanOperation::Create => "create",
            PlanOperation::Update => "update",
            PlanOperation::Delete => "delete",
        }
        .to_string(),
        before_digest: change.before_digest.clone(),
        after_digest: change.after_digest.clone(),
        binding_change: change.binding_change,
        metadata_change: change.metadata_change.map(|metadata| {
            match metadata {
                PlanMetadataChange::PolicyBindings => "policy_bindings",
                PlanMetadataChange::EmbeddingProfile => "embedding_profile",
            }
            .to_string()
        }),
    }
}

pub(crate) async fn refuse_pending_recovery(backend: &ClusterStore) -> Result<(), Diagnostic> {
    let mut diagnostics = Vec::new();
    let pending = backend
        .list_recovery_sidecar_locations(&mut diagnostics)
        .await;
    if !pending.is_empty() || !diagnostics.is_empty() {
        return Err(refusal(
            "policy_recovery_required",
            CLUSTER_RECOVERIES_DIR,
            "pending or uncertain recovery blocks serving and changes. Preserve the cluster root and resolve the evidence with the original build.",
        ));
    }
    Ok(())
}

/// Reauthorize a protected historical plan/result projection using CURRENT
/// applied policy. `graphs` must enumerate every remote schema represented by
/// that projection; the saved author's identity or receipt is never a read grant.
/// The caller must not release the projection when this function refuses.
pub async fn authorize_plan_read(
    storage_root: &str,
    identity: &IdentityAuthorization,
    graphs: &[String],
) -> Result<PlanReadAuthorization, Diagnostic> {
    if graphs.len() > MAX_AUTHORIZATION_RESOURCES || identity.bootstrap.is_some() {
        return Err(refusal(
            "plan_read_authority_invalid",
            "graphs",
            "historical projection requires ordinary identity and bounded graph scope",
        ));
    }
    let backend = ClusterStore::for_storage_root(storage_root)?;
    let mut observations = backend.observations();
    let snapshot = backend
        .read_state_for(&mut observations, gate::PLAN_READ)
        .await?;
    let state = snapshot.state.ok_or_else(|| {
        refusal(
            "cluster_policy_required",
            CLUSTER_STATE_FILE,
            "applied cluster state is required",
        )
    })?;
    refuse_pending_recovery(&backend).await?;
    let policies = AppliedPolicies::load(&backend, &state).await?;
    policies.check_cluster(&identity.actor)?;
    let graphs: BTreeSet<String> = graphs.iter().cloned().collect();
    for graph in &graphs {
        policies.check_graph(&identity.actor, graph, PolicyAction::Read)?;
    }
    Ok(PlanReadAuthorization {
        actor: identity.actor.clone(),
        canonical_root: backend.canonical_root()?,
        state_revision: observations.state_revision,
        state_cas: observations.state_cas.ok_or_else(|| {
            refusal(
                "policy_revision_missing",
                CLUSTER_STATE_FILE,
                "applied state CAS is required",
            )
        })?,
        applied_config_digest: observations.applied_config_digest,
        policy_digests: policies.digests,
        graphs: graphs.into_iter().collect(),
    })
}

/// Effect-free execution preflight for a trusted orchestrator. This checks the
/// complete candidate against current applied policy before the caller writes
/// its own execution artifacts. It is read-only evidence, never writer
/// authority. Deployment rechecks current policy and scope under its stamped
/// root admission.
pub async fn authorize_apply_plan(
    config_dir: impl AsRef<Path>,
    identity: &IdentityAuthorization,
    expected: &PlanAuthorization,
) -> Result<PlanAuthorization, Diagnostic> {
    let sources = config::capture_desired(config_dir.as_ref());
    let outcome = sources.outcome;
    if let Some(diagnostic) = outcome
        .diagnostics
        .into_iter()
        .find(|diagnostic| diagnostic.severity == DiagnosticSeverity::Error)
    {
        return Err(diagnostic);
    }
    let desired = outcome.desired.ok_or_else(|| {
        refusal(
            "configuration_invalid",
            CLUSTER_CONFIG_FILE,
            "candidate configuration is unavailable",
        )
    })?;
    let backend = store_for(&desired.config_dir, desired.storage_root.as_deref())?;
    let mut observations = backend.observations();
    let snapshot = backend
        .read_state_for(&mut observations, gate::PREFLIGHT)
        .await?;
    let captured = capture_desired_deployment(&desired, sources.sources, None)?;
    if let Some(state) = &snapshot.state {
        crate::deployment::preview_deployment_scope(state, &captured)?;
        let mut diagnostics = Vec::new();
        if !validate_state_graph_resource_digests(state, &mut diagnostics) {
            return Err(diagnostics.remove(0));
        }
    }
    let changes = crate::diff::diff_state_resources(
        &snapshot
            .state
            .as_ref()
            .map(|state| state.applied_revision.resources.clone())
            .unwrap_or_default(),
        &captured.resources,
    );
    let (authorization, _) =
        authorize_candidate(&backend, &desired, &captured, &snapshot, &changes, identity).await?;
    compare_authorization(expected, &authorization)?;
    Ok(authorization)
}

pub(crate) fn valid_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
}
/// One bound bundle's verified payload, at most `limit` bytes and never more
/// than one bundle may hold.
async fn read_policy_payload(
    backend: &ClusterStore,
    address: &str,
    entry: &StateResource,
    limit: usize,
) -> Result<String, Diagnostic> {
    let source = backend
        .read_verified_payload_bounded(&resource_kind(address), &entry.digest, address, limit)
        .await?;
    if source.len() > MAX_POLICY_BYTES {
        return Err(policy_bytes_exceeded(address));
    }
    Ok(source)
}

fn policy_bytes_exceeded(address: &str) -> Diagnostic {
    refusal(
        "policy_bounds_exceeded",
        address,
        "applied policy bytes exceed the authorization bound",
    )
}

fn compile_graph(address: &str, source: &str, graph: &str) -> Result<PolicyEngine, Diagnostic> {
    PolicyEngine::load_graph_from_source(source, graph)
        .map_err(|err| refusal("applied_policy_invalid", address, err.to_string()))
}

fn refusal(code: &str, path: impl Into<String>, message: impl Into<String>) -> Diagnostic {
    Diagnostic::error(code, path, message)
}
