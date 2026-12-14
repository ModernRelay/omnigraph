//! Durable graph lifecycle and runtime configuration in the cluster ledger.
//!
//! Graph publication remains engine authority. This module stores immutable
//! input and the engine's exact outcomes; it never reconstructs a receipt from
//! schema-text equality or replays an interrupted schema invocation.
//!
//! Fresh apply bootstraps the current ledger version
//! (`STAMPED_LEDGER_VERSION`) directly. The applied revision and every
//! achieved base keep each graph's exact source and IR digests and its schema
//! identity domain and version, captured coherently during conversion and
//! advanced only by successful schema outcomes. Serving and preparation of an
//! affected graph compare that identity even after its receipt is evicted, so
//! a recreated graph with identical schema text is refused; an unaffected
//! graph is not opened. Ordinary apply never adopts a foreign schema identity
//! as an implicit correction.

use super::*;
use omnigraph::db::{
    GraphCreateReconciliation, PreparedGraphCreate, PreparedSchemaApply, PreparedSchemaSettlement,
    SchemaApplySettlement,
};

mod execution;
pub use execution::*;
mod bootstrap;
pub use bootstrap::{
    BootstrapServingReceipt, MAX_BOOTSTRAP_SERVING_RECEIPT_BYTES, bootstrap_serving,
    claim_bootstrap_serving,
};

pub(crate) const MAX_LEDGER_BYTES: usize = 16 * 1024 * 1024;
pub const MAX_BUNDLE_BYTES: usize = 16 * 1024 * 1024;
pub(crate) const MAX_RESULT_BYTES: usize = 1024 * 1024;
pub(crate) const MAX_RESULTS_BYTES: usize = 4 * 1024 * 1024;
pub(crate) const MAX_RESULTS: usize = 32;
pub(crate) const MAX_RESOURCES: usize = 4096;
pub(crate) const MAX_DIAGNOSTIC_BYTES: usize = 4096;
pub(crate) const GRAPH_COMPLETION_RESERVE_BYTES: usize = 8192;

/// Exact first-initialization base, shared by planning and execution.
pub(crate) fn pristine_bootstrap_state(state: &ClusterState) -> bool {
    matches!(state.version, 2 | crate::types::STAMPED_LEDGER_VERSION)
        && state.state_revision == 1
        && state.next_sequence == Some(1)
        && state.outstanding.is_none()
        && state.deployment_results.as_ref().is_some_and(Vec::is_empty)
        && state.applied_revision.result_revision == Some(0)
        && state
            .applied_revision
            .schema_contracts
            .as_ref()
            .is_some_and(BTreeMap::is_empty)
        && state.applied_revision.config_digest.is_none()
        && state.applied_revision.resources.is_empty()
}

/// The caller still owns authentication. Stored authority never grants effect
/// permission; an authenticated initiating actor may read its exact receipt.
///
/// `StorageOwner` keeps the storage-owner trust boundary with an optional
/// actor label. An `AuthenticatedIdentity` needs current cluster
/// `ConfigManage` or `Deploy` and the extra grants for each proposed effect;
/// schema effects and their recovery also need `Read` and `SchemaApply` on
/// each affected graph. Delegation excludes recovery and cluster policy
/// changes. Deployment status needs current deployment authority, without
/// data access to unrelated graphs. The original authority stays immutable:
/// recovery records the current executor and keeps the authored engine
/// receipt.
#[derive(Debug, Clone)]
pub enum DeploymentCaller {
    StorageOwner { actor: Option<String> },
    AuthenticatedIdentity(IdentityAuthorization),
}

impl DeploymentCaller {
    pub fn storage_owner(actor: Option<String>) -> Self {
        Self::StorageOwner { actor }
    }

    pub fn actor(&self) -> Option<&str> {
        match self {
            Self::StorageOwner { actor } => actor.as_deref(),
            Self::AuthenticatedIdentity(identity) => Some(identity.actor()),
        }
    }

    fn authority(&self) -> Result<DeploymentAuthority, Diagnostic> {
        if self.actor().is_some_and(|actor| {
            actor.is_empty()
                || actor.len() > 256
                || actor.trim() != actor
                || actor.chars().any(char::is_control)
        }) {
            return Err(refusal("identity_invalid", "invalid deployment actor"));
        }
        Ok(DeploymentAuthority {
            kind: match self {
                Self::StorageOwner { .. } => AuthorityKind::StorageOwner,
                Self::AuthenticatedIdentity(_) => AuthorityKind::AuthenticatedIdentity,
            },
            actor: self.actor().map(str::to_owned),
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthorityKind {
    StorageOwner,
    AuthenticatedIdentity,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeploymentAuthority {
    pub kind: AuthorityKind,
    pub actor: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AchievedDeploymentBase {
    pub result_revision: u64,
    pub resource_digests: BTreeMap<String, String>,
    pub schema_contracts: BTreeMap<String, omnigraph::db::SchemaContractDigest>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub graph_roots: BTreeMap<String, String>,
    pub capture_cas: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DeploymentAuthorization {
    pub version: u32,
    pub ledger_id: String,
    pub authority: DeploymentAuthority,
    pub base: AchievedDeploymentBase,
    pub input_digest: String,
    pub policy_digests: BTreeMap<String, String>,
    pub effects: Vec<AuthorizedEffect>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapturedDeployment {
    pub(crate) version: u32,
    pub(crate) canonical_root: String,
    pub(crate) config_digest: String,
    pub(crate) config_semantics: String,
    pub(crate) resources: BTreeMap<String, StateResource>,
    pub(crate) sources: BTreeMap<String, String>,
}

/// Frozen, bounded source input. The server never opens caller-supplied paths.
impl CapturedDeployment {
    pub fn canonical_root(&self) -> &str {
        &self.canonical_root
    }
    pub fn config_digest(&self) -> &str {
        &self.config_digest
    }
    /// Immutable input identity used by the ledger and deployment receipts.
    pub fn input_digest(&self) -> Result<String, Diagnostic> {
        serde_json::to_vec(self)
            .map(|bytes| sha256_hex(&bytes))
            .map_err(|error| refusal("deployment_encode", error.to_string()))
    }
    pub fn graph_ids(&self) -> Vec<String> {
        self.resources
            .keys()
            .filter_map(|address| match resource_kind(address) {
                ResourceKind::Graph(graph) => Some(graph),
                _ => None,
            })
            .collect()
    }
}

pub(crate) type DeploymentBundle = CapturedDeployment;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct OutstandingDeployment {
    pub id: String,
    pub input_digest: String,
    pub authorization: DeploymentAuthorization,
    pub graphs: BTreeMap<String, GraphDeployment>,
    pub reserved_ledger_bytes: usize,
    pub reserved_result_bytes: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct GraphDeployment {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub create: Option<PreparedGraphCreate>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delete: Option<GraphDeletion>,
    pub intent: Option<PreparedSchemaApply>,
    pub observed_manifest_version: u64,
    pub state: GraphDeploymentState,
    pub settlement: Option<PreparedSchemaSettlement>,
    pub recovery_executor: Option<DeploymentAuthority>,
}

/// Exact managed root accepted for deletion. This authority survives a partial
/// purge, when opening a graph manifest is no longer possible.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct GraphDeletion {
    pub root: String,
    pub contract: omnigraph::db::SchemaContractDigest,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum GraphDeploymentState {
    NotStarted,
    Started,
    Settled { result: Box<GraphDeploymentResult> },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case", deny_unknown_fields)]
pub enum GraphDeploymentResult {
    Deleted {
        contract: omnigraph::db::SchemaContractDigest,
    },
    Created {
        graph_manifest_version: u64,
        contract: omnigraph::db::SchemaContractDigest,
    },
    Schema {
        result: SchemaApplySettlement,
    },
    QueryOnly {
        graph_manifest_version: u64,
        schema_digest: String,
    },
    Refused {
        code: String,
    },
    NotAttempted,
}

impl GraphDeploymentResult {
    fn accepted(&self) -> bool {
        matches!(
            self,
            Self::Schema {
                result: SchemaApplySettlement::Committed { .. }
                    | SchemaApplySettlement::NoOp { .. }
            } | Self::QueryOnly { .. }
                | Self::Created { .. }
                | Self::Deleted { .. }
        )
    }

    fn terminal(&self) -> bool {
        !matches!(
            self,
            Self::Schema {
                result: SchemaApplySettlement::Unknown
            }
        )
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeploymentResult {
    pub id: String,
    pub input_digest: String,
    pub authority: DeploymentAuthority,
    pub base: AchievedDeploymentBase,
    pub result_revision: u64,
    pub config_digest: Option<String>,
    pub graphs: BTreeMap<String, GraphDeploymentResult>,
    pub recovery_executors: BTreeMap<String, DeploymentAuthority>,
    pub converged: bool,
}

/// A bounded snapshot. Lookup never opens a graph or resumes execution.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeploymentStatus {
    pub canonical_root: String,
    pub ledger_id: String,
    pub state_revision: u64,
    pub result_revision: u64,
    pub next_sequence: u64,
    pub lock_id: Option<String>,
    pub outstanding_id: Option<String>,
    pub lookup: Option<DeploymentLookup>,
}

impl DeploymentStatus {
    /// Allocate a fresh client-known identity before submission. This does not
    /// reserve the sequence; stale concurrent submissions are refused.
    pub fn next_deployment_id(&self) -> String {
        format!("{}:{}:{}", self.ledger_id, self.next_sequence, Ulid::new())
    }
}

// Bounded control responses deliberately own their result without a second
// heap allocation; this is not a per-row or hot query representation.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum DeploymentLookup {
    Outstanding {
        id: String,
        input_digest: String,
        graphs: BTreeMap<String, String>,
    },
    Complete {
        result: DeploymentResult,
    },
    IdentityMismatch,
    /// The sequence was consumed, but the requested nonce's acceptance and
    /// outcome can no longer be established. This is never retry permission.
    ResultExpired {
        acceptance: String,
        outcome: String,
    },
    NotRecorded,
    DifferentLedger,
}

#[derive(Debug)]
struct DeploymentId {
    ledger: String,
    sequence: u64,
}

pub(crate) fn canonical_ulid(part: &str) -> bool {
    part.parse::<Ulid>().is_ok_and(|id| id.to_string() == part)
}

impl DeploymentId {
    fn parse(value: &str) -> Result<Self, Diagnostic> {
        if value.len() > 75 {
            return Err(refusal(
                "deployment_id_invalid",
                "invalid deployment identity",
            ));
        }
        let mut parts = value.split(':');
        let (Some(ledger), Some(sequence), Some(nonce), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(refusal(
                "deployment_id_invalid",
                "invalid deployment identity",
            ));
        };
        let parsed_sequence = sequence
            .parse::<u64>()
            .ok()
            .filter(|n| *n > 0 && n.to_string() == sequence);
        if !canonical_ulid(ledger) || !canonical_ulid(nonce) || parsed_sequence.is_none() {
            return Err(refusal(
                "deployment_id_invalid",
                "invalid deployment identity",
            ));
        }
        Ok(Self {
            ledger: ledger.to_owned(),
            sequence: parsed_sequence.unwrap(),
        })
    }
}

pub(crate) fn refusal(code: &str, message: impl Into<String>) -> Diagnostic {
    Diagnostic::error(code, CLUSTER_STATE_FILE, bounded_message(message.into()))
}

pub(crate) fn bounded_message(mut message: String) -> String {
    const SUFFIX: &str = " [truncated]";
    if message.len() > MAX_DIAGNOSTIC_BYTES {
        let mut end = MAX_DIAGNOSTIC_BYTES - SUFFIX.len();
        while !message.is_char_boundary(end) {
            end -= 1;
        }
        message.truncate(end);
        message.push_str(SUFFIX);
    }
    message
}

fn encoded_size(value: &impl Serialize) -> Result<usize, Diagnostic> {
    serde_json::to_vec(value)
        .map(|bytes| bytes.len())
        .map_err(|error| refusal("deployment_encode", error.to_string()))
}

fn valid_actor(actor: Option<&str>) -> bool {
    actor.is_none_or(|actor| {
        !actor.is_empty()
            && actor.len() <= 256
            && actor.trim() == actor
            && !actor.chars().any(char::is_control)
    })
}

fn valid_authority(authority: &DeploymentAuthority) -> bool {
    valid_actor(authority.actor.as_deref())
        && (authority.kind != AuthorityKind::AuthenticatedIdentity || authority.actor.is_some())
}

fn valid_resource_name(value: &str) -> bool {
    let mut diagnostics = Vec::new();
    config::validate_id("resource", "resource", value, &mut diagnostics);
    diagnostics.is_empty()
}

fn valid_address(address: &str) -> bool {
    address.len() <= 512
        && match resource_kind(address) {
            ResourceKind::Graph(id)
            | ResourceKind::Schema(id)
            | ResourceKind::Policy(id)
            | ResourceKind::EmbeddingProvider(id) => valid_resource_name(&id),
            ResourceKind::Query { graph, name } => {
                valid_resource_name(&graph) && valid_resource_name(&name)
            }
            ResourceKind::Unknown => false,
        }
}

fn valid_digests(digests: &BTreeMap<String, String>) -> bool {
    digests.len() <= MAX_RESOURCES
        && digests
            .iter()
            .all(|(address, digest)| valid_address(address) && authorization::valid_digest(digest))
}

/// The name of an exact root an outstanding create or delete records, when
/// the root is an incarnation of `graph` under some cluster's `graphs/`.
fn exact_root_name<'a>(graph: &str, root: &'a str) -> Option<&'a str> {
    let (_, name) = root.rsplit_once("/graphs/")?;
    (root.len() <= 4096
        && (Path::new(root).is_absolute()
            || omnigraph_storage::storage_kind_for_uri(root)
                .is_ok_and(|kind| kind.is_object_store()))
        && crate::graph_id::managed_graph_id(name) == Some(graph))
    .then_some(name)
}

fn valid_graph_creation(state: &ClusterState, graph: &str, entry: &GraphDeployment) -> bool {
    let settled = match &entry.state {
        GraphDeploymentState::Settled { result } => Some(result.as_ref()),
        _ => None,
    };
    let Some(create) = &entry.create else {
        return !matches!(settled, Some(GraphDeploymentResult::Created { .. }));
    };
    create.validate().is_ok()
        && (state.version != crate::types::STAMPED_LEDGER_VERSION
            || (exact_root_name(graph, create.root()).is_some()
                && !state.applied_revision.graph_roots.contains_key(graph)))
        && entry.intent.is_none()
        && entry.delete.is_none()
        && entry.settlement.is_none()
        && entry.observed_manifest_version == 0
        && match settled {
            Some(GraphDeploymentResult::Created {
                graph_manifest_version,
                contract,
            }) => *graph_manifest_version != 0 && create.desired_contract() == contract,
            None
            | Some(GraphDeploymentResult::NotAttempted | GraphDeploymentResult::Refused { .. }) => {
                true
            }
            _ => false,
        }
}

fn valid_graph_roots(
    roots: &BTreeMap<String, String>,
    contracts: &BTreeMap<String, omnigraph::db::SchemaContractDigest>,
) -> bool {
    roots.keys().eq(contracts.keys())
        && roots
            .iter()
            .all(|(graph, name)| crate::graph_id::managed_graph_id(name) == Some(graph.as_str()))
}

fn valid_base(base: &AchievedDeploymentBase, version: u32) -> bool {
    valid_digests(&base.resource_digests)
        && valid_contracts(&base.schema_contracts, &base.resource_digests)
        && (version != crate::types::STAMPED_LEDGER_VERSION
            || valid_graph_roots(&base.graph_roots, &base.schema_contracts))
        && base
            .capture_cas
            .strip_prefix("sha256:")
            .is_some_and(authorization::valid_digest)
}

fn valid_contracts(
    contracts: &BTreeMap<String, omnigraph::db::SchemaContractDigest>,
    resources: &BTreeMap<String, String>,
) -> bool {
    let graphs: BTreeSet<_> = resources
        .keys()
        .filter_map(|address| address.strip_prefix("graph."))
        .collect();
    graphs.len() == contracts.len()
        && contracts.iter().all(|(graph, contract)| {
            graphs.contains(graph.as_str())
                && resources.get(&schema_address(graph)) == Some(&contract.source_hash)
                && valid_contract(contract)
        })
}

fn valid_contract(contract: &omnigraph::db::SchemaContractDigest) -> bool {
    authorization::valid_digest(&contract.source_hash)
        && contract
            .schema_ir_hash
            .strip_prefix("sha256:")
            .is_some_and(authorization::valid_digest)
        && contract
            .schema_identity_domain
            .parse::<Ulid>()
            .is_ok_and(|id| id.to_string() == contract.schema_identity_domain)
        && contract.schema_identity_version == 2
}

fn validate_projection(state: &ClusterState) -> Result<(), Diagnostic> {
    let resources = &state.applied_revision.resources;
    for (address, resource) in resources {
        if !valid_address(address) {
            return Err(refusal("invalid_state", "invalid applied resource address"));
        }
        match resource_kind(address) {
            ResourceKind::Graph(graph) => {
                if !resources.contains_key(&schema_address(&graph))
                    || resource
                        .embedding_provider
                        .as_ref()
                        .is_some_and(|provider| {
                            !matches!(resource_kind(provider), ResourceKind::EmbeddingProvider(_))
                                || !resources.contains_key(provider)
                        })
                    || resource.applies_to.is_some()
                    || resource.embedding_profile.is_some()
                {
                    return Err(refusal(
                        "invalid_state",
                        "incomplete applied graph projection",
                    ));
                }
            }
            ResourceKind::Schema(graph) | ResourceKind::Query { graph, .. } => {
                if !resources.contains_key(&graph_address(&graph))
                    || resource.applies_to.is_some()
                    || resource.embedding_provider.is_some()
                    || resource.embedding_profile.is_some()
                    || resource.external_blob_policy.is_some()
                {
                    return Err(refusal(
                        "invalid_state",
                        "invalid applied schema/query projection",
                    ));
                }
            }
            ResourceKind::Policy(_) => {
                if resource.applies_to.as_ref().is_none_or(|bindings| {
                    bindings.is_empty()
                        || bindings.len() > MAX_RESOURCES
                        || bindings.iter().any(|binding| {
                            binding != "cluster"
                                && binding.strip_prefix("graph.")
                                    != Some(omnigraph_compiler::CATALOGUE_SCOPE)
                                && (!matches!(resource_kind(binding), ResourceKind::Graph(_))
                                    || !resources.contains_key(binding))
                        })
                }) || resource.embedding_provider.is_some()
                    || resource.embedding_profile.is_some()
                    || resource.external_blob_policy.is_some()
                {
                    return Err(refusal("invalid_state", "invalid applied policy bindings"));
                }
            }
            ResourceKind::EmbeddingProvider(_) => {
                if resource
                    .embedding_profile
                    .as_ref()
                    .is_none_or(|profile| embedding_provider_digest(profile) != resource.digest)
                    || resource.applies_to.is_some()
                    || resource.embedding_provider.is_some()
                    || resource.external_blob_policy.is_some()
                {
                    return Err(refusal("invalid_state", "invalid applied provider binding"));
                }
            }
            ResourceKind::Unknown => unreachable!("address was validated"),
        }
    }
    // One bundle per scope, never both kinds in one: the rule every reader
    // selects a bundle by, so a v2 ledger that breaks it is not read at all.
    crate::policy_binding::PolicyBindings::of(resources)?;
    let mut diagnostics = Vec::new();
    if !validate_state_graph_resource_digests(state, &mut diagnostics) {
        return Err(diagnostics.remove(0));
    }
    Ok(())
}

pub(crate) fn validate_state(state: &ClusterState) -> Result<(), Diagnostic> {
    use crate::types::STAMPED_LEDGER_VERSION;
    match (state.version, &state.admission_stamp) {
        (1 | 2, None) => {}
        (STAMPED_LEDGER_VERSION, Some(stamp)) if stamp.is_valid() => {}
        (1 | 2 | STAMPED_LEDGER_VERSION, _) => {
            return Err(refusal(
                "invalid_state_version",
                "the admission stamp is missing, invalid or incompatible with the ledger version",
            ));
        }
        (3, _) => {
            return Err(refusal(
                "unsupported_state_version",
                "ledger v3 has no graph root incarnations; initialize a fresh cluster for this release",
            ));
        }
        (4, _) => {
            return Err(refusal(
                "unsupported_state_version",
                "ledger v4 records each graph root by location; initialize a fresh cluster for this release",
            ));
        }
        _ => {
            return Err(refusal(
                "unsupported_state_version",
                "unknown cluster ledger version",
            ));
        }
    }
    if state.version == 1 {
        if state.ledger_id.is_some()
            || state.next_sequence.is_some()
            || state.outstanding.is_some()
            || state.deployment_results.is_some()
            || state.applied_revision.result_revision.is_some()
            || state.applied_revision.schema_contracts.is_some()
        {
            return Err(refusal(
                "invalid_state_version",
                "v1 ledger carries v2 authority",
            ));
        }
        return Ok(());
    }
    let ledger_id = state
        .ledger_id
        .as_deref()
        .ok_or_else(|| refusal("invalid_state", "missing ledger identity"))?;
    if !ledger_id
        .parse::<Ulid>()
        .is_ok_and(|id| id.to_string() == ledger_id)
        || state.next_sequence.is_none_or(|sequence| sequence == 0)
        || state.applied_revision.result_revision.is_none()
        || state.applied_revision.schema_contracts.is_none()
        || state.applied_revision.resources.len() > MAX_RESOURCES
        || state
            .applied_revision
            .resources
            .iter()
            .any(|(address, resource)| {
                address.len() > 512 || !authorization::valid_digest(&resource.digest)
            })
    {
        return Err(refusal(
            "invalid_state",
            "invalid deployment ledger identity or bounds",
        ));
    }
    let current = state.version == STAMPED_LEDGER_VERSION;
    if current
        && !valid_graph_roots(
            &state.applied_revision.graph_roots,
            state.applied_revision.schema_contracts.as_ref().unwrap(),
        )
    {
        return Err(refusal(
            "invalid_state",
            "applied graph roots do not match the exact graph inventory",
        ));
    }
    let next = state.next_sequence.unwrap();
    validate_projection(state)?;
    if !valid_contracts(
        state.applied_revision.schema_contracts.as_ref().unwrap(),
        &state_resource_digests(state),
    ) {
        return Err(refusal(
            "invalid_state",
            "applied schema contracts do not match the exact graph inventory",
        ));
    }
    if state
        .applied_revision
        .config_digest
        .as_deref()
        .is_some_and(|digest| !authorization::valid_digest(digest))
    {
        return Err(refusal(
            "invalid_state",
            "invalid applied configuration digest",
        ));
    }
    let results = state
        .deployment_results
        .as_ref()
        .ok_or_else(|| refusal("invalid_state", "missing bounded results"))?;
    if results.len() > MAX_RESULTS || encoded_size(results)? > MAX_RESULTS_BYTES {
        return Err(refusal(
            "deployment_bounds",
            "retained results exceed their bound",
        ));
    }
    let mut seen = BTreeSet::new();
    for result in results {
        let id = DeploymentId::parse(&result.id)?;
        if id.ledger != ledger_id
            || id.sequence >= next
            || !seen.insert(id.sequence)
            || encoded_size(result)? > MAX_RESULT_BYTES
            || result.graphs.len() > MAX_RESOURCES
            || result.graphs.values().any(|outcome| !outcome.terminal())
            || result
                .graphs
                .values()
                .filter_map(|outcome| match outcome {
                    GraphDeploymentResult::Refused { code } => Some(code.len()),
                    _ => None,
                })
                .sum::<usize>()
                > MAX_DIAGNOSTIC_BYTES
            || result.graphs.iter().any(|(graph, outcome)| match outcome {
                GraphDeploymentResult::Refused { code } => {
                    code.len() > 128
                        || !code
                            .bytes()
                            .all(|byte| byte.is_ascii_lowercase() || byte == b'_')
                }
                GraphDeploymentResult::Created {
                    graph_manifest_version,
                    contract,
                } => *graph_manifest_version == 0 || !valid_contract(contract),
                GraphDeploymentResult::Deleted { contract } => {
                    !valid_contract(contract)
                        || result.base.schema_contracts.get(graph) != Some(contract)
                }
                GraphDeploymentResult::QueryOnly {
                    graph_manifest_version,
                    schema_digest,
                } => *graph_manifest_version == 0 || !authorization::valid_digest(schema_digest),
                _ => false,
            })
            || !valid_authority(&result.authority)
            || !valid_base(&result.base, state.version)
            || !authorization::valid_digest(&result.input_digest)
            || result
                .config_digest
                .as_deref()
                .is_some_and(|digest| !authorization::valid_digest(digest))
            || result.result_revision > state.applied_revision.result_revision.unwrap()
            || result
                .graphs
                .keys()
                .any(|graph| !valid_resource_name(graph))
            || result.recovery_executors.iter().any(|(graph, authority)| {
                !result.graphs.contains_key(graph) || !valid_authority(authority)
            })
        {
            return Err(refusal(
                "invalid_state",
                "invalid terminal deployment result",
            ));
        }
    }
    if let Some(pending) = &state.outstanding {
        let id = DeploymentId::parse(&pending.id)?;
        if id.ledger != ledger_id
            || id.sequence.checked_add(1) != Some(next)
            || seen.contains(&id.sequence)
            || pending.authorization.ledger_id != ledger_id
            || pending.authorization.version != 2
            || pending.authorization.input_digest != pending.input_digest
            || !authorization::valid_digest(&pending.input_digest)
            || pending.graphs.len() > MAX_RESOURCES
            || pending.reserved_ledger_bytes > MAX_LEDGER_BYTES
            || pending.reserved_result_bytes > MAX_RESULT_BYTES
            || !valid_authority(&pending.authorization.authority)
            || !valid_base(&pending.authorization.base, state.version)
            || pending.authorization.base.result_revision
                != state.applied_revision.result_revision.unwrap()
            || pending.authorization.base.resource_digests != state_resource_digests(state)
            || pending.authorization.base.graph_roots != state.applied_revision.graph_roots
            || Some(&pending.authorization.base.schema_contracts)
                != state.applied_revision.schema_contracts.as_ref()
            || !valid_digests(&pending.authorization.policy_digests)
            || pending.authorization.effects.len() > MAX_RESOURCES
            || pending.authorization.effects.iter().any(|effect| {
                !valid_address(&effect.resource)
                    || !matches!(effect.operation.as_str(), "create" | "update" | "delete")
                    || effect
                        .before_digest
                        .as_deref()
                        .is_some_and(|digest| !authorization::valid_digest(digest))
                    || effect
                        .after_digest
                        .as_deref()
                        .is_some_and(|digest| !authorization::valid_digest(digest))
                    || effect.binding_change
                    || effect.metadata_change.is_some()
            })
            || pending.graphs.iter().any(|(graph, entry)| {
                !valid_resource_name(graph)
                    || (entry.create.is_none()
                        && !state
                            .applied_revision
                            .resources
                            .contains_key(&graph_address(graph)))
                    || !valid_graph_creation(state, graph, entry)
                    || (entry.create.is_none() && entry.delete.is_none() && entry.observed_manifest_version == 0)
                    || entry.delete.as_ref().is_some_and(|delete| {
                        !valid_contract(&delete.contract)
                            || (current && exact_root_name(graph, &delete.root).is_none_or(|name| state.applied_revision.graph_roots.get(graph).map(String::as_str) != Some(name)))
                            || (!current && (delete.root.len() > 4096 || !delete.root.ends_with(&format!("/graphs/{graph}.omni"))))
                            || pending.authorization.base.schema_contracts.get(graph) != Some(&delete.contract)
                            || entry.intent.is_some()
                            || entry.settlement.is_some()
                            || matches!(&entry.state, GraphDeploymentState::Settled { result } if !matches!(result.as_ref(), GraphDeploymentResult::Deleted { contract } if contract == &delete.contract))
                    })
                    || (entry.delete.is_none() && matches!(&entry.state, GraphDeploymentState::Settled { result } if matches!(result.as_ref(), GraphDeploymentResult::Deleted { .. })))
                    || entry.intent.as_ref().is_some_and(|intent| {
                        intent.actor() != pending.authorization.authority.actor.as_deref()
                            || intent.base_manifest_version() != entry.observed_manifest_version
                    })
                    || (entry.intent.is_none()
                        && entry.create.is_none()
                        && entry.delete.is_none()
                        && (entry.settlement.is_some()
                            || matches!(entry.state, GraphDeploymentState::Started)))
                    || entry
                        .recovery_executor
                        .as_ref()
                        .is_some_and(|authority| !valid_authority(authority))
            })
            || encoded_size(state)? > pending.reserved_ledger_bytes
            || pending.reserved_result_bytes == 0
        {
            return Err(refusal(
                "invalid_state",
                "invalid outstanding deployment authority",
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
