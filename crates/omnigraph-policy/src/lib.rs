use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt;
use std::fs;
use std::path::Path;
use std::str::FromStr;

use cedar_policy::{
    Authorizer, Context, Decision, Entities, Entity, EntityId, EntityTypeName, EntityUid, Policy,
    PolicyId, PolicySet, Request, Schema, ValidationMode, Validator,
};
use clap::ValueEnum;
use color_eyre::eyre::{Result, bail, eyre};
use serde::{Deserialize, Serialize};
use serde_json::json;

mod analysis;
pub use analysis::{
    EscalationFinding, EscalationScope, IndirectReadFinding, InfrastructureTrustFinding,
    PolicyGrant,
};
mod comparison;
pub use comparison::PolicyInvariant;
pub use comparison::{
    ForkChange, ForkDelta, PermissionChange, PermissionDelta, PolicyComparison, ProtectionChange,
};

#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash, Serialize, Deserialize, ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum PolicyAction {
    Read,
    Export,
    Change,
    SchemaApply,
    BranchCreate,
    BranchDelete,
    BranchMerge,
    /// Claim a branch's writer epoch, a takeover that fences every other
    /// writer of the branch (`Omnigraph::claim_branch_writer_as`).
    /// Target-branch scoped: the scope is the branch claimed.
    BranchClaim,
    /// Publish an unpublished graph commit onto its recorded target branch
    /// (`commit publish "<id>"`). Target-branch scoped:
    /// the scope is the branch the commit lands on.
    CommitPublish,
    /// Drop an unpublished graph commit (`commit drop "<id>"`). Target-branch
    /// scoped: the branch the proposal would have landed on.
    CommitDrop,
    /// Content-preserving maintenance: optimize, index builds and the
    /// full-text rebuild. Branch scoped like `change`: the scope is the
    /// branch whose tables the operation maintains, `main` for optimize. It
    /// grants no right to change data or to delete history.
    Maintain,
    /// Reclaim storage: cleanup, which permanently deletes table versions and
    /// files no retained commit needs. A run covers every branch's history,
    /// so the action is graph scoped and takes no branch scope.
    Reclaim,
    /// Reserved action; no current engine or HTTP operation uses this grant.
    Admin,
    /// List the server's graph registry. This is server-scoped, with no branch
    /// scope. Graph creation and deletion need `config_manage` or both
    /// `deploy` and `infrastructure_manage`.
    GraphList,
    /// Invoke a stored query by name. This graph-scoped grant covers every
    /// stored query on that graph; the query's own read or change permission
    /// is checked separately. Branch scopes are unsupported for this action.
    InvokeQuery,
    /// Change the cluster's configuration, including policy membership,
    /// graph creation, and the initial schema of a newly created graph.
    /// Existing graph schema changes additionally require `read` and `schema_apply`.
    ConfigManage,
    /// Submit an ordinary deployment or plan and inspect deployment status.
    Deploy,
    /// Edit a graph or catalogue policy in a deployment.
    PolicyManage,
    /// Manage graph lifecycles, provider settings and external Blob controls.
    InfrastructureManage,
}

impl PolicyAction {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Export => "export",
            Self::Change => "change",
            Self::SchemaApply => "schema_apply",
            Self::BranchCreate => "branch_create",
            Self::BranchDelete => "branch_delete",
            Self::BranchMerge => "branch_merge",
            Self::BranchClaim => "branch_claim",
            Self::CommitPublish => "commit_publish",
            Self::CommitDrop => "commit_drop",
            Self::Maintain => "maintain",
            Self::Reclaim => "reclaim",
            Self::Admin => "admin",
            Self::GraphList => "graph_list",
            Self::InvokeQuery => "invoke_query",
            Self::ConfigManage => "config_manage",
            Self::Deploy => "deploy",
            Self::PolicyManage => "policy_manage",
            Self::InfrastructureManage => "infrastructure_manage",
        }
    }

    fn uses_branch_scope(self) -> bool {
        matches!(
            self,
            Self::Read
                | Self::Export
                | Self::Change
                | Self::Maintain
                | Self::BranchCreate
                | Self::BranchMerge
        )
    }

    fn uses_target_branch_scope(self) -> bool {
        matches!(
            self,
            Self::BranchCreate
                | Self::SchemaApply
                | Self::BranchDelete
                | Self::BranchMerge
                | Self::BranchClaim
                | Self::CommitPublish
                | Self::CommitDrop
        )
    }

    /// Which Cedar resource entity governs this action.
    /// Per-graph actions (Read, Change, …) apply to `Omnigraph::Graph::"<id>"`.
    /// Server-scoped management actions (GraphList) apply to
    /// `Omnigraph::Server::"root"`. `Admin` is reserved without a current
    /// call site, and is classified as per-graph.
    pub fn resource_kind(self) -> PolicyResourceKind {
        match self {
            Self::GraphList => PolicyResourceKind::Server,
            Self::ConfigManage | Self::Deploy | Self::PolicyManage | Self::InfrastructureManage => {
                PolicyResourceKind::Cluster
            }
            Self::Read
            | Self::Export
            | Self::Change
            | Self::SchemaApply
            | Self::BranchCreate
            | Self::BranchDelete
            | Self::BranchMerge
            | Self::BranchClaim
            | Self::CommitPublish
            | Self::CommitDrop
            | Self::Maintain
            | Self::Reclaim
            | Self::Admin
            | Self::InvokeQuery => PolicyResourceKind::Graph,
        }
    }
}

/// Which Cedar entity an action's policies apply to. Internal to
/// `omnigraph-policy` — drives the `compile_policy_source` template
/// and the request-time resource UID construction.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum PolicyResourceKind {
    /// `Omnigraph::Graph::"<graph_label>"` — per-graph actions.
    Graph,
    /// `Omnigraph::Server::"root"` — management actions.
    Server,
    /// `Omnigraph::Cluster::"root"` — applied cluster configuration.
    Cluster,
}

/// Which kind of policy file the caller is loading. Drives the
/// load-time validation that catches a "wrong action in wrong file"
/// mistake — a graph policy with `graph_list` rules, or a server
/// policy with `read` rules, both compile silently as Cedar but
/// never match any actual request. Typing the loader makes the
/// mistake a load-time error.
///
/// Pairs with [`PolicyAction::resource_kind`]: every action's resource
/// kind must match the engine kind it's loaded under.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum PolicyEngineKind {
    /// Engine is loaded for a single graph; only actions whose
    /// `resource_kind()` is `PolicyResourceKind::Graph` are allowed.
    Graph,
    /// Engine is loaded for server-level management endpoints; only
    /// actions whose `resource_kind()` is `PolicyResourceKind::Server`
    /// are allowed.
    Server,
    /// The cluster-bound bundle: cluster configuration and server inventory
    /// rules, each still bound to its own resource kind.
    Cluster,
}

impl fmt::Display for PolicyAction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for PolicyAction {
    type Err = color_eyre::eyre::Error;

    fn from_str(value: &str) -> Result<Self> {
        match value.trim() {
            "read" => Ok(Self::Read),
            "export" => Ok(Self::Export),
            "change" => Ok(Self::Change),
            "schema_apply" => Ok(Self::SchemaApply),
            "branch_create" => Ok(Self::BranchCreate),
            "branch_delete" => Ok(Self::BranchDelete),
            "branch_merge" => Ok(Self::BranchMerge),
            "branch_claim" => Ok(Self::BranchClaim),
            "commit_publish" => Ok(Self::CommitPublish),
            "commit_drop" => Ok(Self::CommitDrop),
            "maintain" => Ok(Self::Maintain),
            "reclaim" => Ok(Self::Reclaim),
            "admin" => Ok(Self::Admin),
            "graph_list" => Ok(Self::GraphList),
            "invoke_query" => Ok(Self::InvokeQuery),
            "config_manage" => Ok(Self::ConfigManage),
            "deploy" => Ok(Self::Deploy),
            "policy_manage" => Ok(Self::PolicyManage),
            "infrastructure_manage" => Ok(Self::InfrastructureManage),
            other => bail!("unknown policy action '{other}'"),
        }
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PolicyBranchScope {
    Any,
    Protected,
    Unprotected,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolicyActorSelector {
    pub group: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolicyAllowRule {
    pub actors: PolicyActorSelector,
    pub actions: Vec<PolicyAction>,
    pub branch_scope: Option<PolicyBranchScope>,
    pub target_branch_scope: Option<PolicyBranchScope>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolicyRule {
    pub id: String,
    pub allow: PolicyAllowRule,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolicyConfig {
    pub version: u32,
    /// Deployment constraints belong to the cluster bundle.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub invariants: Vec<PolicyInvariant>,
    #[serde(default)]
    pub groups: BTreeMap<String, Vec<String>>,
    #[serde(default)]
    pub protected_branches: Vec<String>,
    #[serde(default)]
    pub rules: Vec<PolicyRule>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolicyTestConfig {
    pub version: u32,
    #[serde(default)]
    pub cases: Vec<PolicyTestCase>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolicyTestCase {
    pub id: String,
    pub actor: String,
    pub action: PolicyAction,
    pub branch: Option<String>,
    pub target_branch: Option<String>,
    pub expect: PolicyExpectation,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PolicyExpectation {
    Allow,
    Deny,
}

/// What a caller wants to do, sans identity. Actor identity flows
/// through a separate `actor_id: &str` parameter on
/// [`PolicyEngine::authorize`] / [`PolicyChecker::check`] — encoding
/// the architectural invariant that actor identity is server-authoritative
/// and must not be supplied by the same code path that supplies the
/// requested action. In the HTTP layer, the bearer-token middleware
/// resolves the actor and passes it independently; clients cannot
/// smuggle identity inside this struct.
#[derive(Debug, Clone)]
pub struct PolicyRequest {
    pub action: PolicyAction,
    pub branch: Option<String>,
    pub target_branch: Option<String>,
}

/// A branch name refused by [`ensure_canonical_branch_name`].
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum BranchNameError {
    Empty,
    ControlCharacter(String),
    SurroundingWhitespace(String),
}

impl fmt::Display for BranchNameError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BranchNameError::Empty => write!(f, "branch name cannot be empty"),
            BranchNameError::ControlCharacter(name) => {
                write!(f, "branch name {name:?} contains a control character")
            }
            BranchNameError::SurroundingWhitespace(name) => {
                write!(f, "branch name {name:?} has leading or trailing whitespace")
            }
        }
    }
}

impl std::error::Error for BranchNameError {}

/// Accept a branch name only in a spelling no layer reads differently.
///
/// A policy decision compares the request's branch names with
/// `protected_branches` as written, and the engine opens the branch it is
/// given, so the two decide about one branch only while nothing rewrites the
/// name between them. A name that a reader could take for another spelling
/// is refused rather than corrected: an empty name, one with leading or
/// trailing whitespace (the Unicode set `str::trim` removes), or one holding a
/// control character. Every surface that accepts a branch name applies this
/// rule before it authorizes or resolves the name. Lance's `check_valid_branch`
/// refuses whitespace and control characters in a ref name, so no branch
/// created through it is made unreachable by the rule.
pub fn ensure_canonical_branch_name(name: &str) -> Result<(), BranchNameError> {
    if name.chars().any(char::is_control) {
        return Err(BranchNameError::ControlCharacter(name.to_string()));
    }
    if name.trim() != name {
        return Err(BranchNameError::SurroundingWhitespace(name.to_string()));
    }
    if name.is_empty() {
        return Err(BranchNameError::Empty);
    }
    Ok(())
}

#[derive(Debug, Clone)]
pub struct PolicyDecision {
    pub allowed: bool,
    pub matched_rule_id: Option<String>,
    pub message: String,
}

/// An actor can transfer data between branch classes and query or export
/// the destination, while neither operation is allowed on the source.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct IndirectRead<'a> {
    pub actor: &'a str,
    pub action: PolicyAction,
    pub source_protected: bool,
}

impl IndirectRead<'_> {
    /// Within one class the source and destination have identical visibility.
    pub fn target_protected(&self) -> bool {
        !self.source_protected
    }
}

pub struct PolicyCompiler;

/// One policy evaluation: an actor the policy does not know, or the allow or
/// deny with the rule that decided it.
enum Evaluation {
    UnknownActor,
    Allow(Option<String>),
    Deny(Option<String>),
}

#[derive(Clone)]
pub struct PolicyEngine {
    invariants: BTreeSet<PolicyInvariant>,
    graph_id: String,
    protected_branches: BTreeSet<String>,
    actor_groups: ActorGroups,
    audit: analysis::Audit,
    schema: Schema,
    entities: Entities,
    policies: PolicySet,
    policy_to_rule: HashMap<PolicyId, PolicyGrant>,
    implicit_transfer_scopes: Vec<String>,
}

impl PolicyConfig {
    pub fn load(path: &Path) -> Result<Self> {
        Self::from_source(&fs::read_to_string(path)?)
    }

    /// Parse + validate a policy from YAML source. The from-content twin of
    /// `load` for callers whose policies don't live on the local filesystem
    /// (e.g. a cluster catalog on object storage).
    pub fn from_source(source: &str) -> Result<Self> {
        let config: Self = yaml_serde::from_str(source)?;
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<()> {
        if self.version != 1 {
            bail!("policy version must be 1");
        }

        let mut seen = BTreeSet::new();
        for invariant in &self.invariants {
            if !seen.insert(invariant) {
                bail!("duplicate policy invariant '{}'", invariant.as_str());
            }
        }

        for (group, members) in &self.groups {
            if group.trim().is_empty() {
                bail!("policy group names must not be blank");
            }
            if members.is_empty() {
                bail!("policy group '{group}' must not be empty");
            }
            for actor in members {
                if actor.trim().is_empty() {
                    bail!("policy group '{group}' contains a blank actor id");
                }
            }
        }

        // A request's branch is compared with these names as written, so an
        // entry no request can spell would protect nothing.
        for branch in &self.protected_branches {
            ensure_canonical_branch_name(branch)
                .map_err(|err| eyre!("protected_branches: {err}"))?;
        }

        let mut seen_rule_ids = HashSet::new();
        for rule in &self.rules {
            if rule.id.trim().is_empty() {
                bail!("policy rule ids must not be blank");
            }
            if !seen_rule_ids.insert(rule.id.clone()) {
                bail!("duplicate policy rule id '{}'", rule.id);
            }
            if rule.allow.actors.group.trim().is_empty() {
                bail!("policy rule '{}' must reference a non-blank group", rule.id);
            }
            if !self.groups.contains_key(rule.allow.actors.group.as_str()) {
                bail!(
                    "policy rule '{}' references unknown group '{}'",
                    rule.id,
                    rule.allow.actors.group
                );
            }
            if rule.allow.actions.is_empty() {
                bail!("policy rule '{}' must include at least one action", rule.id);
            }
            // A transfer can constrain both ends in one permit. Every
            // action must supply every slot the rule constrains.
            if rule.allow.branch_scope.is_some() {
                for action in &rule.allow.actions {
                    if !action.uses_branch_scope() {
                        bail!(
                            "policy rule '{}' uses branch_scope with unsupported action '{}'",
                            rule.id,
                            action
                        );
                    }
                }
            }
            if rule.allow.target_branch_scope.is_some() {
                for action in &rule.allow.actions {
                    if !action.uses_target_branch_scope() {
                        bail!(
                            "policy rule '{}' uses target_branch_scope with unsupported action '{}'",
                            rule.id,
                            action
                        );
                    }
                }
            }
            // Server-scoped actions have no branch context and
            // must not be mixed with per-graph actions in the same
            // rule (each rule generates one Cedar `permit` referencing
            // a specific resource kind).
            let mut server_scoped = false;
            let mut graph_scoped = false;
            let mut cluster_scoped = false;
            for action in &rule.allow.actions {
                match action.resource_kind() {
                    PolicyResourceKind::Server => server_scoped = true,
                    PolicyResourceKind::Graph => graph_scoped = true,
                    PolicyResourceKind::Cluster => cluster_scoped = true,
                }
            }
            if server_scoped && graph_scoped {
                bail!(
                    "policy rule '{}' mixes the server-scoped action `graph_list` \
                     with per-graph actions; split into separate rules",
                    rule.id
                );
            }
            if cluster_scoped && (graph_scoped || server_scoped) {
                bail!(
                    "policy rule '{}' mixes cluster configuration actions with other resource kinds; split into separate rules",
                    rule.id
                );
            }
            if server_scoped
                && (rule.allow.branch_scope.is_some() || rule.allow.target_branch_scope.is_some())
            {
                bail!(
                    "policy rule '{}' uses branch_scope/target_branch_scope with a \
                     server-scoped action; server-scoped actions have no branch context",
                    rule.id
                );
            }
        }

        Ok(())
    }
}

impl PolicyTestConfig {
    pub fn load(path: &Path) -> Result<Self> {
        let config: Self = yaml_serde::from_str(&fs::read_to_string(path)?)?;
        if config.version != 1 {
            bail!("policy test version must be 1");
        }
        let mut seen = HashSet::new();
        for case in &config.cases {
            if case.id.trim().is_empty() {
                bail!("policy test case ids must not be blank");
            }
            if !seen.insert(case.id.clone()) {
                bail!("duplicate policy test case id '{}'", case.id);
            }
            if case.actor.trim().is_empty() {
                bail!("policy test case '{}' must not use a blank actor", case.id);
            }
        }
        Ok(config)
    }
}

impl PolicyCompiler {
    pub fn compile(config: &PolicyConfig, graph_id: &str) -> Result<PolicyEngine> {
        config.validate()?;
        let (schema, schema_warnings) = Schema::from_cedarschema_str(policy_schema_source())?;
        let schema_warnings = schema_warnings
            .map(|warning| warning.to_string())
            .collect::<Vec<_>>();
        if !schema_warnings.is_empty() {
            bail!("policy schema warnings:\n{}", schema_warnings.join("\n"));
        }
        let (entities, actor_groups) = compile_entities(config, graph_id, &schema)?;
        let mut audit = analysis::Audit::default();
        let (policies, policy_to_rule) = compile_policies(config, graph_id, &mut audit)?;
        let validator = Validator::new(schema.clone());
        let validation = validator.validate(&policies, ValidationMode::Strict);
        let errors = validation
            .validation_errors()
            .map(|err| err.to_string())
            .collect::<Vec<_>>();
        if !errors.is_empty() {
            bail!("policy validation failed:\n{}", errors.join("\n"));
        }

        Ok(PolicyEngine {
            invariants: config.invariants.iter().copied().collect(),
            graph_id: graph_id.to_string(),
            protected_branches: config.protected_branches.iter().cloned().collect(),
            actor_groups,
            audit,
            schema,
            entities,
            policies,
            policy_to_rule,
            implicit_transfer_scopes: implicit_transfer_scopes(config),
        })
    }
}

fn implicit_transfer_scopes(config: &PolicyConfig) -> Vec<String> {
    use PolicyBranchScope::{Protected, Unprotected};
    let mut warnings = Vec::new();
    for rule in &config.rules {
        let allow = &rule.allow;
        let (side, field) = match (allow.branch_scope, allow.target_branch_scope) {
            (Some(Protected | Unprotected), None) => ("destination", "target_branch_scope"),
            (None, Some(Protected | Unprotected)) => ("source", "branch_scope"),
            _ => continue,
        };
        for action in &allow.actions {
            if action.uses_branch_scope() && action.uses_target_branch_scope() {
                warnings.push(format!(
                    "Rule {:?} grants {} to group {:?} with any {side}. Set {field} explicitly, using any if intended.",
                    rule.id, action.as_str(), allow.actors.group
                ));
            }
        }
    }
    warnings
}

impl PolicyEngine {
    pub fn invariants(&self) -> &BTreeSet<PolicyInvariant> {
        &self.invariants
    }

    /// Transfers with one restricted end and an implicitly unrestricted other end.
    pub fn implicit_transfer_scopes(&self) -> &[String] {
        &self.implicit_transfer_scopes
    }

    /// Load a per-graph policy file. Rejects rules whose actions are
    /// server-scoped (e.g. `graph_list`) — those belong in a server
    /// policy file, not a per-graph one.
    ///
    /// `graph_id` is the label of the graph this engine governs;
    /// becomes the Cedar `Omnigraph::Graph::"<graph_id>"` resource
    /// for every per-graph action evaluated against this engine.
    pub fn load_graph(path: &Path, graph_id: &str) -> Result<Self> {
        let config = PolicyConfig::load(path)?;
        validate_kind_alignment(&config, PolicyEngineKind::Graph)?;
        PolicyCompiler::compile(&config, graph_id)
    }

    /// `load_graph` from YAML content instead of a file path — for policies
    /// that live in a non-filesystem catalog (cluster object storage).
    pub fn load_graph_from_source(source: &str, graph_id: &str) -> Result<Self> {
        let config = PolicyConfig::from_source(source)?;
        validate_kind_alignment(&config, PolicyEngineKind::Graph)?;
        PolicyCompiler::compile(&config, graph_id)
    }

    /// Load a server-level policy file. Rejects rules whose actions
    /// are per-graph (e.g. `read`, `change`) — those belong in a
    /// per-graph policy file, not the server one. Takes no `graph_id`:
    /// server-scoped actions resolve against the singleton
    /// `Omnigraph::Server::"root"` entity, never a Graph.
    pub fn load_server(path: &Path) -> Result<Self> {
        Self::load_server_from_source(&fs::read_to_string(path)?)
    }

    /// `load_server` from YAML content instead of a file path.
    pub fn load_server_from_source(source: &str) -> Result<Self> {
        let config = PolicyConfig::from_source(source)?;
        validate_kind_alignment(&config, PolicyEngineKind::Server)?;
        // The Graph entity created by the compiler is never referenced
        // by a server-scoped rule, so the label below is purely a
        // placeholder. Use the canonical SERVER_RESOURCE_ID so any
        // future inspection of an unreachable Graph entity at least
        // points at the right concept.
        PolicyCompiler::compile(&config, SERVER_RESOURCE_ID)
    }

    /// Load the bundle bound to `cluster` in cluster configuration.
    /// Configuration and server-inventory actions use distinct Cedar resources.
    pub fn load_cluster(path: &Path) -> Result<Self> {
        Self::load_cluster_from_source(&fs::read_to_string(path)?)
    }

    pub fn load_cluster_from_source(source: &str) -> Result<Self> {
        let config = PolicyConfig::from_source(source)?;
        validate_kind_alignment(&config, PolicyEngineKind::Cluster)?;
        PolicyCompiler::compile(&config, CLUSTER_RESOURCE_ID)
    }

    /// Evaluate a request. `actor_id` is supplied as a separate
    /// argument (not inside `PolicyRequest`) so the type system enforces
    /// the "server-authoritative actor identity" invariant — clients
    /// supplying a `PolicyRequest` cannot smuggle identity through the
    /// same struct that carries the requested action.
    pub fn authorize(&self, actor_id: &str, request: &PolicyRequest) -> Result<PolicyDecision> {
        // The decision compares these names with `protected_branches` as
        // written; one a caller could have meant as another spelling has no
        // decision, whoever asks.
        for branch in [&request.branch, &request.target_branch]
            .into_iter()
            .flatten()
        {
            ensure_canonical_branch_name(branch)?;
        }
        let class = |name: Option<&str>| name.map(|name| self.is_protected(name));
        Ok(
            match self.evaluate(
                actor_id,
                request.action,
                class(request.branch.as_deref()),
                class(request.target_branch.as_deref()),
            )? {
                Evaluation::UnknownActor => self.deny(
                    None,
                    format!(
                        "policy denied action '{}' for unknown actor '{}'",
                        request.action, actor_id
                    ),
                ),
                Evaluation::Allow(rule) => PolicyDecision {
                    allowed: true,
                    matched_rule_id: rule,
                    message: format!(
                        "policy allowed action '{}' for actor '{}'",
                        request.action, actor_id
                    ),
                },
                Evaluation::Deny(rule) => {
                    let message = format!(
                        "policy denied action '{}'{}{} for actor '{}'",
                        request.action,
                        request
                            .branch
                            .as_deref()
                            .map(|branch| format!(" on branch '{}'", branch))
                            .unwrap_or_default(),
                        request
                            .target_branch
                            .as_deref()
                            .map(|branch| format!(" targeting branch '{}'", branch))
                            .unwrap_or_default(),
                        actor_id
                    );
                    self.deny(rule, message)
                }
            },
        )
    }

    /// Whether the policy protects `branch`: whether `protected_branches`
    /// lists that exact name. This is the class every decision gives the name,
    /// whoever asks and whether or not the branch exists.
    pub fn is_protected(&self, branch: &str) -> bool {
        self.protected_branches.contains(branch)
    }

    /// Whether `actor_id` holds any graph-scoped action on this graph, for
    /// some choice of branches. The decision depends only on presence and
    /// protection in each slot. Enumerate the two classes independently so
    /// a transfer allowed only between different classes is counted too.
    pub fn may_act_on_graph(&self, actor_id: &str) -> Result<bool> {
        let classes = |scoped: bool| -> Vec<Option<bool>> {
            match (scoped, self.protected_branches.is_empty()) {
                (false, _) => vec![None],
                (true, true) => vec![Some(false)],
                (true, false) => vec![Some(false), Some(true)],
            }
        };
        for action in PolicyAction::value_variants() {
            if action.resource_kind() != PolicyResourceKind::Graph {
                continue;
            }
            for branch in classes(action.uses_branch_scope()) {
                for target in classes(action.uses_target_branch_scope()) {
                    if let Evaluation::Allow(_) =
                        self.evaluate(actor_id, *action, branch, target)?
                    {
                        return Ok(true);
                    }
                }
            }
        }
        Ok(false)
    }

    /// Evaluate `action` for `actor_id` against the only facts a decision may
    /// test about the branches a request names: whether `branch` and
    /// `target_branch` are named, and whether each is protected.
    fn evaluate(
        &self,
        actor_id: &str,
        action: PolicyAction,
        branch_protected: Option<bool>,
        target_branch_protected: Option<bool>,
    ) -> Result<Evaluation> {
        if !self.actor_groups.contains_key(actor_id) {
            return Ok(Evaluation::UnknownActor);
        }
        let decision = self.evaluate_permits(
            &self.policies,
            actor_id,
            action,
            branch_protected,
            target_branch_protected,
        )?;
        let rule = decision.grants.first().map(|g| g.rule.clone());
        Ok(if decision.allowed {
            Evaluation::Allow(rule)
        } else {
            Evaluation::Deny(rule)
        })
    }

    fn evaluate_permits(
        &self,
        permits: &PolicySet,
        actor_id: &str,
        action: PolicyAction,
        branch_protected: Option<bool>,
        target_branch_protected: Option<bool>,
    ) -> Result<analysis::AuditDecision<'_>> {
        let principal = entity_uid("Actor", actor_id)?;
        let action_uid = entity_uid("Action", action.as_str())?;
        // Pick the resource entity based on the action's `resource_kind`.
        // Server-scoped actions (`graph_list`) bind to
        // `Omnigraph::Server::"root"`; per-graph actions bind to
        // `Omnigraph::Graph::"<graph_label>"`.
        let resource = match action.resource_kind() {
            PolicyResourceKind::Server => entity_uid("Server", SERVER_RESOURCE_ID)?,
            PolicyResourceKind::Graph => entity_uid("Graph", &self.graph_id)?,
            PolicyResourceKind::Cluster => entity_uid("Cluster", CLUSTER_RESOURCE_ID)?,
        };
        let context_value = json!({
            "has_branch": branch_protected.is_some(),
            "branch_is_protected": branch_protected.unwrap_or(false),
            "has_target_branch": target_branch_protected.is_some(),
            "target_branch_is_protected": target_branch_protected.unwrap_or(false),
        });
        let context = Context::from_json_value(context_value, Some((&self.schema, &action_uid)))?;
        let cedar_request =
            Request::new(principal, action_uid, resource, context, Some(&self.schema))?;
        let response = Authorizer::new().is_authorized(&cedar_request, permits, &self.entities);
        let errors = response
            .diagnostics()
            .errors()
            .map(|err| err.to_string())
            .collect::<Vec<_>>();
        if !errors.is_empty() {
            bail!("policy evaluation failed:\n{}", errors.join("\n"));
        }

        let allowed = response.decision() == Decision::Allow;
        let mut grants = Vec::new();
        for id in response.diagnostics().reason() {
            let grant = self
                .policy_to_rule
                .get(id)
                .ok_or_else(|| eyre!("unmapped Cedar policy ID {id:?}"))?;
            grants.push(grant);
        }
        if allowed == grants.is_empty() {
            bail!("Cedar decision disagrees with determining permits");
        }
        grants.sort_unstable_by_key(|g| &g.rule);
        Ok(analysis::AuditDecision { allowed, grants })
    }

    pub fn run_tests(&self, tests: &PolicyTestConfig) -> Result<()> {
        if tests.version != 1 {
            bail!("policy test version must be 1");
        }
        let mut failures = Vec::new();
        for case in &tests.cases {
            let decision = self.authorize(
                &case.actor,
                &PolicyRequest {
                    action: case.action,
                    branch: case.branch.clone(),
                    target_branch: case.target_branch.clone(),
                },
            )?;
            let expected_allowed = matches!(case.expect, PolicyExpectation::Allow);
            if decision.allowed != expected_allowed {
                failures.push(format!(
                    "{}: expected {:?} but got {}",
                    case.id,
                    case.expect,
                    if decision.allowed { "allow" } else { "deny" }
                ));
            }
        }
        if failures.is_empty() {
            Ok(())
        } else {
            bail!("policy tests failed:\n{}", failures.join("\n"))
        }
    }

    pub fn known_actor_count(&self) -> usize {
        self.actor_groups.len()
    }

    fn deny(&self, matched_rule_id: Option<String>, message: String) -> PolicyDecision {
        PolicyDecision {
            allowed: false,
            matched_rule_id,
            message,
        }
    }
}

/// Reject any rule whose actions don't match the engine kind
/// being loaded. Closes the "wrong action in wrong file silently
/// no-ops" class — `graph_list` in a per-graph file or `read` in
/// a server file fails at load time instead of compiling cleanly
/// and never matching a request.
fn validate_kind_alignment(config: &PolicyConfig, kind: PolicyEngineKind) -> Result<()> {
    if kind != PolicyEngineKind::Cluster && !config.invariants.is_empty() {
        bail!("policy invariants require a cluster policy");
    }
    for rule in &config.rules {
        for action in &rule.allow.actions {
            let allowed = match kind {
                PolicyEngineKind::Graph => action.resource_kind() == PolicyResourceKind::Graph,
                PolicyEngineKind::Server => action.resource_kind() == PolicyResourceKind::Server,
                PolicyEngineKind::Cluster => matches!(
                    action.resource_kind(),
                    PolicyResourceKind::Cluster | PolicyResourceKind::Server
                ),
            };
            if !allowed {
                let (got, expected_file) = match action.resource_kind() {
                    PolicyResourceKind::Server => ("server-scoped", "server policy file"),
                    PolicyResourceKind::Graph => ("per-graph", "per-graph policy file"),
                    PolicyResourceKind::Cluster => ("cluster-scoped", "cluster policy file"),
                };
                bail!(
                    "policy rule '{}' uses {} action '{}' in a {:?} policy file; \
                     move it to a {}",
                    rule.id,
                    got,
                    action,
                    kind,
                    expected_file
                );
            }
        }
    }
    Ok(())
}

type ActorGroups = BTreeMap<String, BTreeSet<String>>;

fn compile_entities(
    config: &PolicyConfig,
    graph_id: &str,
    schema: &Schema,
) -> Result<(Entities, ActorGroups)> {
    let mut group_entities = Vec::new();
    for group in config.groups.keys() {
        group_entities.push(Entity::new(
            entity_uid("Group", group)?,
            HashMap::new(),
            HashSet::<EntityUid>::new(),
        )?);
    }

    let mut actor_groups = ActorGroups::new();
    for (group, members) in &config.groups {
        for actor in members {
            actor_groups
                .entry(actor.clone())
                .or_default()
                .insert(group.clone());
        }
    }

    let mut actor_entities = Vec::new();
    for (actor, groups) in &actor_groups {
        let parents = groups
            .iter()
            .map(|group| entity_uid("Group", group))
            .collect::<Result<HashSet<_>>>()?;
        actor_entities.push(Entity::new(
            entity_uid("Actor", actor)?,
            HashMap::new(),
            parents,
        )?);
    }

    let graph_entity = Entity::new(
        entity_uid("Graph", graph_id)?,
        HashMap::new(),
        HashSet::<EntityUid>::new(),
    )?;

    let mut entities = Vec::new();
    entities.extend(group_entities);
    entities.extend(actor_entities);
    entities.push(graph_entity);

    // Include the `Omnigraph::Server::"root"` entity
    // whenever any rule references a server-scoped action. Cedar's
    // schema validator will otherwise reject the policy. Keeping this
    // conditional (rather than always-on) avoids polluting test
    // assertions for graph-only policies.
    let any_server_scoped = config.rules.iter().any(|rule| {
        rule.allow
            .actions
            .iter()
            .any(|action| action.resource_kind() == PolicyResourceKind::Server)
    });
    if any_server_scoped {
        entities.push(Entity::new(
            entity_uid("Server", SERVER_RESOURCE_ID)?,
            HashMap::new(),
            HashSet::<EntityUid>::new(),
        )?);
    }
    if config.rules.iter().any(|rule| {
        rule.allow
            .actions
            .iter()
            .any(|action| action.resource_kind() == PolicyResourceKind::Cluster)
    }) {
        entities.push(Entity::new(
            entity_uid("Cluster", CLUSTER_RESOURCE_ID)?,
            HashMap::new(),
            HashSet::<EntityUid>::new(),
        )?);
    }

    Ok((
        Entities::from_entities(entities, Some(schema))?,
        actor_groups,
    ))
}

fn compile_policies(
    config: &PolicyConfig,
    graph_id: &str,
    audit: &mut analysis::Audit,
) -> Result<(PolicySet, HashMap<PolicyId, PolicyGrant>)> {
    let mut policies = Vec::new();
    let mut policy_to_rule = HashMap::new();

    for rule in &config.rules {
        for action in &rule.allow.actions {
            let policy_id = PolicyId::new(format!("{}:{}", rule.id, action.as_str()));
            let source = compile_policy_source(rule, action, graph_id);
            let policy = Policy::parse(Some(policy_id.clone()), source.as_str())?;
            audit.add(&rule.allow.actors.group, *action, policy.clone())?;
            policy_to_rule.insert(
                policy_id,
                PolicyGrant {
                    rule: rule.id.clone(),
                    group: rule.allow.actors.group.clone(),
                    action: *action,
                },
            );
            policies.push(policy);
        }
    }

    Ok((PolicySet::from_policies(policies)?, policy_to_rule))
}

fn compile_policy_source(rule: &PolicyRule, action: &PolicyAction, graph_id: &str) -> String {
    let mut conditions = Vec::new();
    if let Some(scope) = rule.allow.branch_scope {
        conditions.push(branch_scope_condition(scope));
    }
    if let Some(scope) = rule.allow.target_branch_scope {
        conditions.push(target_branch_scope_condition(scope));
    }

    let when = if conditions.is_empty() {
        String::new()
    } else {
        format!("\nwhen {{ {} }}", conditions.join(" && "))
    };

    // Emit the resource literal that matches the action's
    // `resource_kind`. Per-graph actions reference the engine's
    // `Omnigraph::Graph::"<graph_label>"` instance; server-scoped
    // actions reference the singleton `Omnigraph::Server::"root"`.
    let resource_literal = match action.resource_kind() {
        PolicyResourceKind::Graph => {
            format!("Omnigraph::Graph::{}", cedar_literal(graph_id))
        }
        PolicyResourceKind::Server => {
            format!("Omnigraph::Server::{}", cedar_literal(SERVER_RESOURCE_ID))
        }
        PolicyResourceKind::Cluster => {
            format!("Omnigraph::Cluster::{}", cedar_literal(CLUSTER_RESOURCE_ID))
        }
    };

    format!(
        r#"permit (
    principal in Omnigraph::Group::{group},
    action == Omnigraph::Action::{action},
    resource == {resource_literal}
){when};"#,
        group = cedar_literal(&rule.allow.actors.group),
        action = cedar_literal(action.as_str()),
        when = when,
        resource_literal = resource_literal,
    )
}

fn branch_scope_condition(scope: PolicyBranchScope) -> String {
    match scope {
        PolicyBranchScope::Any => "true".to_string(),
        PolicyBranchScope::Protected => {
            "context.has_branch && context.branch_is_protected".to_string()
        }
        PolicyBranchScope::Unprotected => {
            "context.has_branch && context.branch_is_protected == false".to_string()
        }
    }
}

fn target_branch_scope_condition(scope: PolicyBranchScope) -> String {
    match scope {
        PolicyBranchScope::Any => "true".to_string(),
        PolicyBranchScope::Protected => {
            "context.has_target_branch && context.target_branch_is_protected".to_string()
        }
        PolicyBranchScope::Unprotected => {
            "context.has_target_branch && context.target_branch_is_protected == false".to_string()
        }
    }
}

fn policy_schema_source() -> &'static str {
    // `entity Server;` plus the `graph_list` action that
    // binds to it. Per-graph actions stay bound to `Graph`.
    // The Cedar schema string lives here (not on a fixture file) so any
    // omnigraph-policy build picks up the new vocabulary in lock-step
    // with the Rust code.
    r#"
namespace Omnigraph {
    // What a decision may test about the branches a request names: whether
    // each is named and whether it is protected, never the name itself, so a
    // decision is the same for every branch of one class.
    type RequestContext = {
        has_branch: Bool,
        has_target_branch: Bool,
        branch_is_protected: Bool,
        target_branch_is_protected: Bool,
    };

    entity Actor in [Group];
    entity Group;
    entity Graph;
    entity Server;
    entity Cluster;

    action "read" appliesTo { principal: Actor, resource: Graph, context: RequestContext };
    action "export" appliesTo { principal: Actor, resource: Graph, context: RequestContext };
    action "change" appliesTo { principal: Actor, resource: Graph, context: RequestContext };
    action "schema_apply" appliesTo { principal: Actor, resource: Graph, context: RequestContext };
    action "branch_create" appliesTo { principal: Actor, resource: Graph, context: RequestContext };
    action "branch_delete" appliesTo { principal: Actor, resource: Graph, context: RequestContext };
    action "branch_merge" appliesTo { principal: Actor, resource: Graph, context: RequestContext };
    action "branch_claim" appliesTo { principal: Actor, resource: Graph, context: RequestContext };
    action "commit_publish" appliesTo { principal: Actor, resource: Graph, context: RequestContext };
    action "commit_drop" appliesTo { principal: Actor, resource: Graph, context: RequestContext };
    action "maintain" appliesTo { principal: Actor, resource: Graph, context: RequestContext };
    action "reclaim" appliesTo { principal: Actor, resource: Graph, context: RequestContext };
    action "admin" appliesTo { principal: Actor, resource: Graph, context: RequestContext };
    action "invoke_query" appliesTo { principal: Actor, resource: Graph, context: RequestContext };

    action "graph_list" appliesTo { principal: Actor, resource: Server, context: RequestContext };
    action "config_manage" appliesTo { principal: Actor, resource: Cluster, context: RequestContext };
    action "deploy" appliesTo { principal: Actor, resource: Cluster, context: RequestContext };
    action "policy_manage" appliesTo { principal: Actor, resource: Cluster, context: RequestContext };
    action "infrastructure_manage" appliesTo { principal: Actor, resource: Cluster, context: RequestContext };
}
"#
}

/// Canonical id of the `Omnigraph::Server` Cedar entity. There's only one
/// (the running server); the id is fixed at `"root"` so Cedar rules can
/// reference it unambiguously: `resource == Omnigraph::Server::"root"`.
const SERVER_RESOURCE_ID: &str = "root";
const CLUSTER_RESOURCE_ID: &str = "root";

fn entity_uid(entity_type: &str, id: &str) -> Result<EntityUid> {
    let typename = EntityTypeName::from_str(&format!("Omnigraph::{entity_type}"))?;
    let entity_id = EntityId::from_str(id).map_err(|err| eyre!(err.to_string()))?;
    Ok(EntityUid::from_type_name_and_id(typename, entity_id))
}

fn cedar_literal(value: &str) -> String {
    serde_json::to_string(value).expect("string literal should serialize")
}

impl PolicyRequest {
    pub fn action(&self) -> PolicyAction {
        self.action
    }

    pub fn branch(&self) -> Option<&str> {
        self.branch.as_deref()
    }

    pub fn target_branch(&self) -> Option<&str> {
        self.target_branch.as_deref()
    }
}

// ─── PolicyChecker trait + ResourceScope ─────────────────────────────────────
//
// The trait below is the engine-layer integration point for policy
// enforcement. `Omnigraph::enforce()` calls `check()` at the head of
// every mutating method; consumers in the engine crate hold an
// `Arc<dyn PolicyChecker>` and don't reach into Cedar internals.
//
// Two enforcement layers compose via this trait — different methods,
// same Cedar policies:
//
// * **Engine-layer (this trait — `check`)** — coarse gate at operation
//   entry. Answers "can this actor invoke this action on this scope at all?"
// * **Query-layer (not built; would add `predicate_for`)** — fine gate
//   inside the query planner. Answers "for the rows/types touched, which
//   can the actor see/modify?" Cedar predicates compile to DataFusion
//   `Expr` and push into the scan.
//
// The two layers have non-overlapping responsibilities and must not
// drift. `ResourceScope` deliberately stays at branch granularity;
// per-type and per-row scope belong to `predicate_for`. Do not add `Type(TypeRef)`
// or `Row(predicate)` variants to `ResourceScope`.

/// Resource scope for a policy decision. Branch-grained on purpose —
/// per-type / per-entity granularity belongs to the query layer.
///
/// The variants map to today's `(branch, target_branch)` pair convention
/// in [`PolicyRequest`]. Each writer in the engine picks the variant
/// that matches how the existing HTTP-layer Cedar policies were
/// written, so the engine-layer enforce() call and the HTTP-layer
/// authorize_request() call evaluate the same decision.
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum ResourceScope {
    /// Action applies to the graph as a whole (no branch context).
    /// Used by graph-level ops if any ever go through enforcement.
    /// Maps to `(branch: None, target_branch: None)`.
    Graph,
    /// Action operates on a single branch — reading from it, writing
    /// to it, mutating it. Maps to `(branch: Some(X), target_branch: None)`.
    /// Used by Read, Export, Change.
    Branch(String),
    /// Action targets a branch as its destination/effect. The action
    /// modifies this branch (SchemaApply applies the new schema to it)
    /// or removes it (BranchDelete). Maps to
    /// `(branch: None, target_branch: Some(X))`.
    /// Used by SchemaApply, BranchDelete.
    TargetBranch(String),
    /// Action transitions between two branches. `source` is the
    /// branch being read-from / merged-from / forked-from; `target`
    /// is the destination. Maps to
    /// `(branch: Some(source), target_branch: Some(target))`.
    /// Used by BranchCreate (from→new), BranchMerge (source→target).
    BranchTransition { source: String, target: String },
}

impl ResourceScope {
    /// Lower the scope into the (branch, target_branch) pair carried
    /// by today's [`PolicyRequest`]. The mapping preserves the
    /// HTTP-layer's existing scope conventions so Cedar policies don't
    /// have to be rewritten when engine-layer enforcement is enabled.
    pub fn to_branch_pair(&self) -> (Option<&str>, Option<&str>) {
        match self {
            ResourceScope::Graph => (None, None),
            ResourceScope::Branch(branch) => (Some(branch.as_str()), None),
            ResourceScope::TargetBranch(target) => (None, Some(target.as_str())),
            ResourceScope::BranchTransition { source, target } => {
                (Some(source.as_str()), Some(target.as_str()))
            }
        }
    }
}

/// Engine-layer policy enforcement error. `Denied` is the normal "policy
/// said no" path; `Internal` covers evaluation failures (malformed rule,
/// Cedar internal error, etc.).
#[derive(Debug, Clone)]
pub enum PolicyError {
    /// Policy evaluated successfully and denied the action.
    Denied(String),
    /// Policy evaluation itself failed (not a denial — a bug or
    /// configuration error).
    Internal(String),
}

impl fmt::Display for PolicyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PolicyError::Denied(msg) => write!(f, "policy denied: {msg}"),
            PolicyError::Internal(msg) => write!(f, "policy evaluation failed: {msg}"),
        }
    }
}

impl std::error::Error for PolicyError {}

/// Engine-layer policy enforcement trait. Implemented by `PolicyEngine`
/// (Cedar-backed) and any mock checker used in tests.
///
/// A query-layer pushdown would extend this trait with a method —
/// roughly `fn predicate_for(&self, type_ref: &TypeRef, actor: &str) ->
/// Option<DataFusionExpr>`. Engine and query-layer enforcement back to
/// the same Cedar policies but consume different methods. Don't conflate
/// them by overloading `check`.
pub trait PolicyChecker: Send + Sync {
    /// Engine-layer gate. Called at the head of every mutating engine
    /// method. `Ok(())` allows the action; `Err(PolicyError::Denied)`
    /// denies; `Err(PolicyError::Internal)` reports an evaluation bug.
    fn check(
        &self,
        action: PolicyAction,
        scope: &ResourceScope,
        actor: &str,
    ) -> Result<(), PolicyError>;
}

impl PolicyChecker for PolicyEngine {
    fn check(
        &self,
        action: PolicyAction,
        scope: &ResourceScope,
        actor: &str,
    ) -> Result<(), PolicyError> {
        let (branch, target_branch) = scope.to_branch_pair();
        let request = PolicyRequest {
            action,
            branch: branch.map(|s| s.to_string()),
            target_branch: target_branch.map(|s| s.to_string()),
        };
        let decision = self
            .authorize(actor, &request)
            .map_err(|e| PolicyError::Internal(e.to_string()))?;
        if decision.allowed {
            Ok(())
        } else {
            Err(PolicyError::Denied(decision.message))
        }
    }
}

#[cfg(test)]
mod tests {

    #[test]
    fn from_source_twins_match_path_loaders() {
        let yaml = r#"
version: 1
groups:
  readers: ["act-r"]
protected_branches: [main]
rules:
  - id: r1
    allow:
      actors: { group: readers }
      actions: [read]
      branch_scope: any
"#;
        let config = PolicyConfig::from_source(yaml).unwrap();
        assert_eq!(config.version, 1);
        let engine = PolicyEngine::load_graph_from_source(yaml, "g1").unwrap();
        drop(engine);

        let server_yaml = r#"
version: 1
groups:
  admins: ["act-a"]
rules:
  - id: s1
    allow:
      actors: { group: admins }
      actions: [graph_list]
"#;
        PolicyEngine::load_server_from_source(server_yaml).unwrap();
        // Kind misalignment stays loud through the from-source path.
        assert!(PolicyEngine::load_graph_from_source(server_yaml, "g1").is_err());
        assert!(PolicyEngine::load_server_from_source(yaml).is_err());

        for (unknown_field, invalid_yaml) in [
            (
                "kind",
                r#"
version: 1
kind: server
rules: []
"#,
            ),
            (
                "branch_scpoe",
                r#"
version: 1
groups:
  readers: ["act-r"]
rules:
  - id: typo-must-not-widen-access
    allow:
      actors: { group: readers }
      actions: [read]
      branch_scpoe: protected
"#,
            ),
        ] {
            let error = PolicyConfig::from_source(invalid_yaml).unwrap_err();
            assert!(
                error.to_string().contains(unknown_field),
                "unexpected error for {unknown_field}: {error}"
            );
        }
    }
    use super::{
        BranchNameError, PolicyAction, PolicyCompiler, PolicyConfig, PolicyEngine,
        PolicyExpectation, PolicyRequest, PolicyResourceKind, PolicyTestCase, PolicyTestConfig,
    };

    #[test]
    fn rejects_duplicate_rule_ids() {
        let policy: PolicyConfig = yaml_serde::from_str(
            r#"
version: 1
groups:
  team: [act-andrew]
rules:
  - id: same
    allow:
      actors: { group: team }
      actions: [read]
      branch_scope: any
  - id: same
    allow:
      actors: { group: team }
      actions: [export]
      branch_scope: any
"#,
        )
        .unwrap();

        let err = policy.validate().unwrap_err();
        assert!(err.to_string().contains("duplicate policy rule id"));
    }

    #[test]
    fn rejects_unknown_group_references() {
        let policy: PolicyConfig = yaml_serde::from_str(
            r#"
version: 1
groups:
  team: [act-andrew]
rules:
  - id: bad
    allow:
      actors: { group: admins }
      actions: [read]
      branch_scope: any
"#,
        )
        .unwrap();

        let err = policy.validate().unwrap_err();
        assert!(err.to_string().contains("references unknown group"));
    }

    #[test]
    fn rejects_invalid_scope_action_combinations() {
        let policy: PolicyConfig = yaml_serde::from_str(
            r#"
version: 1
groups:
  team: [act-andrew]
rules:
  - id: bad
    allow:
      actors: { group: team }
      actions: [branch_merge, branch_delete]
      branch_scope: protected
"#,
        )
        .unwrap();

        let err = policy.validate().unwrap_err();
        assert!(
            err.to_string()
                .contains("unsupported action 'branch_delete'")
        );
        // Adding a valid transfer action cannot give the others a second slot.
        let mut combined = policy;
        combined.rules[0].allow.actions = vec![PolicyAction::BranchCreate, PolicyAction::Read];
        combined.rules[0].allow.target_branch_scope = Some(super::PolicyBranchScope::Unprotected);
        let err = combined.validate().unwrap_err();
        assert!(err.to_string().contains("unsupported action 'read'"));
    }

    #[test]
    fn transfer_scopes_must_match_together_within_one_grant() {
        let source = r#"version: 1
protected_branches: [main, release]
groups:
  publishers: [pat]
rules:
  - id: promote
    allow:
      actors: {group: publishers}
      actions: [branch_create, branch_merge]
      branch_scope: unprotected
      target_branch_scope: protected
  - id: fork
    allow:
      actors: {group: publishers}
      actions: [branch_create, branch_merge]
      branch_scope: protected
      target_branch_scope: unprotected
"#;
        let engine = PolicyEngine::load_graph_from_source(source, "graph").unwrap();
        assert!(engine.may_act_on_graph("pat").unwrap());
        for action in [PolicyAction::BranchCreate, PolicyAction::BranchMerge] {
            for (from, to, rule) in [
                (Some("main"), Some("dev"), Some("fork")),
                (Some("dev"), Some("release"), Some("promote")),
                (Some("main"), Some("release"), None),
                (Some("dev"), Some("other"), None),
                (None, Some("release"), None),
                (Some("main"), None, None),
            ] {
                let request = PolicyRequest {
                    action,
                    branch: from.map(String::from),
                    target_branch: to.map(String::from),
                };
                let decision = engine.authorize("pat", &request).unwrap();
                assert_eq!(decision.allowed, rule.is_some(), "{request:?}");
                assert_eq!(decision.matched_rule_id.as_deref(), rule, "{request:?}");
            }
        }
    }

    #[test]
    fn compiles_and_authorizes_branch_and_target_rules() {
        let policy: PolicyConfig = yaml_serde::from_str(
            r#"
version: 1
groups:
  team: [act-andrew, act-bruno]
  admins: [act-andrew]
protected_branches: [main]
rules:
  - id: team-read
    allow:
      actors: { group: team }
      actions: [read, export]
      branch_scope: any
  - id: team-write
    allow:
      actors: { group: team }
      actions: [change]
      branch_scope: unprotected
  - id: admins-promote
    allow:
      actors: { group: admins }
      actions: [branch_delete, branch_merge]
      target_branch_scope: protected
"#,
        )
        .unwrap();

        let engine = PolicyCompiler::compile(&policy, "graph").unwrap();
        let allow = engine
            .authorize(
                "act-bruno",
                &PolicyRequest {
                    action: PolicyAction::Change,
                    branch: Some("feature".to_string()),
                    target_branch: None,
                },
            )
            .unwrap();
        assert!(allow.allowed);
        assert_eq!(allow.matched_rule_id.as_deref(), Some("team-write"));

        let deny = engine
            .authorize(
                "act-bruno",
                &PolicyRequest {
                    action: PolicyAction::BranchDelete,
                    branch: None,
                    target_branch: Some("main".to_string()),
                },
            )
            .unwrap();
        assert!(!deny.allowed);

        let admin = engine
            .authorize(
                "act-andrew",
                &PolicyRequest {
                    action: PolicyAction::BranchDelete,
                    branch: None,
                    target_branch: Some("main".to_string()),
                },
            )
            .unwrap();
        assert!(admin.allowed);
        assert_eq!(admin.matched_rule_id.as_deref(), Some("admins-promote"));

        // A spelling of protected main that is not main as written gets no
        // decision, on either side of a transition, whoever asks.
        for (actor, name) in [
            ("act-bruno", " main"),
            ("act-bruno", "main "),
            ("act-bruno", "main\u{3000}"),
            ("act-bruno", "\tmain"),
            ("act-bruno", ""),
            ("act-unknown", " main"),
        ] {
            for (branch, target_branch) in [
                (Some(name.to_string()), None),
                (Some("feature".to_string()), Some(name.to_string())),
            ] {
                let request = PolicyRequest {
                    action: PolicyAction::BranchMerge,
                    branch,
                    target_branch,
                };
                let err = engine.authorize(actor, &request).unwrap_err();
                assert!(err.downcast_ref::<BranchNameError>().is_some(), "{err}");
            }
        }
    }

    #[test]
    fn protected_branches_must_be_canonical() {
        for entry in [r#"" main""#, r#""main ""#, r#""\tmain""#, r#""""#] {
            let source = format!(
                "version: 1\ngroups:\n  team: [act-a]\nprotected_branches: [{entry}]\nrules: []\n"
            );
            let err = PolicyConfig::from_source(&source).unwrap_err().to_string();
            assert!(
                err.starts_with("protected_branches: branch name"),
                "{entry}: {err}"
            );
        }
        PolicyConfig::from_source(
            "version: 1\ngroups:\n  team: [act-a]\nprotected_branches: [main, release/1.2]\nrules: []\n",
        )
        .unwrap();
    }

    #[test]
    fn policy_tests_enforce_expected_outcomes() {
        let policy: PolicyConfig = yaml_serde::from_str(
            r#"
version: 1
groups:
  team: [act-andrew]
protected_branches: [main]
rules:
  - id: team-read
    allow:
      actors: { group: team }
      actions: [read]
      branch_scope: any
"#,
        )
        .unwrap();
        let engine = PolicyCompiler::compile(&policy, "graph").unwrap();
        let tests = PolicyTestConfig {
            version: 1,
            cases: vec![
                PolicyTestCase {
                    id: "allow-read".to_string(),
                    actor: "act-andrew".to_string(),
                    action: PolicyAction::Read,
                    branch: Some("main".to_string()),
                    target_branch: None,
                    expect: PolicyExpectation::Allow,
                },
                PolicyTestCase {
                    id: "deny-change".to_string(),
                    actor: "act-andrew".to_string(),
                    action: PolicyAction::Change,
                    branch: Some("main".to_string()),
                    target_branch: None,
                    expect: PolicyExpectation::Deny,
                },
            ],
        };

        engine.run_tests(&tests).unwrap();
    }

    #[test]
    fn schema_apply_uses_target_branch_scope() {
        let policy: PolicyConfig = yaml_serde::from_str(
            r#"
version: 1
groups:
  admins: [act-ragnor]
protected_branches: [main]
rules:
  - id: admins-schema-apply
    allow:
      actors: { group: admins }
      actions: [schema_apply]
      target_branch_scope: protected
"#,
        )
        .unwrap();

        let engine = PolicyCompiler::compile(&policy, "graph").unwrap();
        let allow = engine
            .authorize(
                "act-ragnor",
                &PolicyRequest {
                    action: PolicyAction::SchemaApply,
                    branch: None,
                    target_branch: Some("main".to_string()),
                },
            )
            .unwrap();
        assert!(allow.allowed);

        let deny = engine
            .authorize(
                "act-ragnor",
                &PolicyRequest {
                    action: PolicyAction::SchemaApply,
                    branch: None,
                    target_branch: Some("feature".to_string()),
                },
            )
            .unwrap();
        assert!(!deny.allowed);
    }

    #[test]
    fn commit_publish_and_drop_use_target_branch_scope() {
        let policy: PolicyConfig = yaml_serde::from_str(
            r#"
version: 1
groups:
  reviewers: [act-ragnor]
protected_branches: [main]
rules:
  - id: reviewers-publish
    allow:
      actors: { group: reviewers }
      actions: [commit_publish, commit_drop]
      target_branch_scope: protected
"#,
        )
        .unwrap();

        let engine = PolicyCompiler::compile(&policy, "graph").unwrap();
        for action in [PolicyAction::CommitPublish, PolicyAction::CommitDrop] {
            let allow = engine
                .authorize(
                    "act-ragnor",
                    &PolicyRequest {
                        action,
                        branch: None,
                        target_branch: Some("main".to_string()),
                    },
                )
                .unwrap();
            assert!(allow.allowed, "{action:?} onto main");

            let deny = engine
                .authorize(
                    "act-ragnor",
                    &PolicyRequest {
                        action,
                        branch: None,
                        target_branch: Some("feature".to_string()),
                    },
                )
                .unwrap();
            assert!(!deny.allowed, "{action:?} onto feature");
        }

        let branch_scoped: PolicyConfig = yaml_serde::from_str(
            r#"
version: 1
groups:
  reviewers: [act-ragnor]
rules:
  - id: bad
    allow:
      actors: { group: reviewers }
      actions: [commit_publish]
      branch_scope: protected
"#,
        )
        .unwrap();
        let err = branch_scoped.validate().unwrap_err();
        assert!(err.to_string().contains("unsupported action"));
    }

    #[test]
    fn branch_claim_uses_target_branch_scope() {
        let policy: PolicyConfig = yaml_serde::from_str(
            r#"
version: 1
groups:
  owners: [act-ragnor]
protected_branches: [main]
rules:
  - id: owners-claim
    allow:
      actors: { group: owners }
      actions: [branch_claim]
      target_branch_scope: protected
"#,
        )
        .unwrap();
        let engine = PolicyCompiler::compile(&policy, "graph").unwrap();
        let claim: PolicyAction = "branch_claim".parse().unwrap();
        assert_eq!(claim.as_str(), "branch_claim");
        for (branch, allowed) in [("main", true), ("feature", false)] {
            let decision = engine
                .authorize(
                    "act-ragnor",
                    &PolicyRequest {
                        action: claim,
                        branch: None,
                        target_branch: Some(branch.to_string()),
                    },
                )
                .unwrap();
            assert_eq!(decision.allowed, allowed, "branch_claim on {branch}");
        }

        let branch_scoped: PolicyConfig = yaml_serde::from_str(
            r#"
version: 1
groups:
  owners: [act-ragnor]
rules:
  - id: bad
    allow:
      actors: { group: owners }
      actions: [branch_claim]
      branch_scope: protected
"#,
        )
        .unwrap();
        let err = branch_scoped.validate().unwrap_err();
        assert!(err.to_string().contains("unsupported action"));
    }

    /// Issue #1473: a caller can learn whether the policy protects a branch.
    /// The answer is the exact name's, whether or not the branch exists.
    #[test]
    fn is_protected_reports_the_listed_branches_issue_1473() {
        let yaml = r#"
version: 1
groups:
  team: [act-a]
protected_branches: [main, release/1.2]
rules:
  - id: team-read
    allow:
      actors: { group: team }
      actions: [read]
      branch_scope: any
"#;
        let engine = PolicyEngine::load_graph_from_source(yaml, "graph").unwrap();
        assert!(engine.is_protected("main"));
        assert!(engine.is_protected("release/1.2"));
        for name in ["release", "release/1.20", "Main", "feature"] {
            assert!(!engine.is_protected(name), "{name}");
        }

        let unprotected = yaml.replace("protected_branches: [main, release/1.2]\n", "");
        let engine = PolicyEngine::load_graph_from_source(&unprotected, "graph").unwrap();
        assert!(!engine.is_protected("main"));
    }

    /// `may_act_on_graph` agrees with `authorize` over every branch class: a
    /// read scoped to unprotected branches is a grant even when `main` is
    /// protected, a grant scoped to protected branches is none while the
    /// policy protects no branch, and a target-scoped grant counts like any
    /// other.
    #[test]
    fn may_act_on_graph_covers_every_branch_class() {
        let engine = |protected: &str, scope: &str| {
            let policy: PolicyConfig = yaml_serde::from_str(&format!(
                "version: 1\nprotected_branches: [{protected}]\ngroups:\n  readers: [act-reader]\n  writers: [act-writer]\n  mergers: [act-merger]\nrules:\n  - id: read\n    allow: {{ actors: {{ group: readers }}, actions: [read], branch_scope: {scope} }}\n  - id: write\n    allow: {{ actors: {{ group: writers }}, actions: [change], branch_scope: any }}\n  - id: merge\n    allow: {{ actors: {{ group: mergers }}, actions: [branch_merge], target_branch_scope: {scope} }}\n"
            ))
            .unwrap();
            PolicyCompiler::compile(&policy, "knowledge").unwrap()
        };
        let reads = |engine: &PolicyEngine, branch: &str| {
            engine
                .authorize(
                    "act-reader",
                    &PolicyRequest {
                        action: PolicyAction::Read,
                        branch: Some(branch.to_string()),
                        target_branch: None,
                    },
                )
                .unwrap()
                .allowed
        };
        for (protected, scope, main, feature, granted) in [
            ("main", "unprotected", false, true, true),
            ("main", "protected", true, false, true),
            ("main", "any", true, true, true),
            ("", "unprotected", true, true, true),
            ("", "protected", false, false, false),
        ] {
            let engine = engine(protected, scope);
            assert_eq!(reads(&engine, "main"), main, "{protected} {scope}");
            assert_eq!(reads(&engine, "feature"), feature, "{protected} {scope}");
            for actor in ["act-reader", "act-merger"] {
                assert_eq!(
                    engine.may_act_on_graph(actor).unwrap(),
                    granted,
                    "{actor} {protected} {scope}"
                );
            }
            assert!(engine.may_act_on_graph("act-writer").unwrap());
            assert!(!engine.may_act_on_graph("act-unknown").unwrap());
            // Separate readers and publishers do not give one actor both grants.
            assert_eq!(engine.indirect_read().unwrap(), None);
        }
    }

    #[test]
    fn indirect_read_combines_grants_and_checks_possible_destinations() {
        use PolicyAction::{BranchCreate, BranchMerge};
        // Both actors can transfer by one group and see rows by the other.
        // Policy-only checks include future branches, except a new main.
        for (protected, scope, actions, expected) in [
            ("", "unprotected", "branch_create", None),
            ("main", "protected", "branch_create", None),
            (
                "main",
                "protected",
                "branch_create, branch_merge",
                Some(BranchMerge),
            ),
            (
                "main, release",
                "protected",
                "branch_create",
                Some(BranchCreate),
            ),
            (
                "main",
                "unprotected",
                "branch_merge, branch_create",
                Some(BranchCreate),
            ),
            ("main", "any", "branch_create", None),
        ] {
            let policy = format!(
                r#"version: 1
protected_branches: [{protected}]
groups:
  authors: [zoe, amy]
  readers: [zoe, amy]
rules:
  - id: transfer
    allow: {{actors: {{group: authors}}, actions: [{actions}], target_branch_scope: {scope}}}
  - id: see
    allow: {{actors: {{group: readers}}, actions: [export], branch_scope: {scope}}}
"#
            );
            let engine = PolicyEngine::load_graph_from_source(&policy, "knowledge").unwrap();
            assert_eq!(
                engine.indirect_read().unwrap(),
                expected.map(|action| super::IndirectRead {
                    actor: "amy",
                    action,
                    source_protected: scope == "unprotected",
                }),
                "{policy}"
            );
            // Restricting transfers to the visible class removes the
            // indirect path without requiring access to any other source.
            let restricted = policy.replace(
                "target_branch_scope:",
                &format!("branch_scope: {scope}, target_branch_scope:"),
            );
            let engine = PolicyEngine::load_graph_from_source(&restricted, "knowledge").unwrap();
            assert_eq!(engine.indirect_read().unwrap(), None, "{restricted}");
        }
    }

    #[test]
    fn indirect_reads_include_all_contributing_groups_and_rules() {
        let mut config: PolicyConfig = yaml_serde::from_str(
            r#"version: 1
protected_branches: [main]
groups:
  creators: [zoe, amy]
  writers: [amy]
  readers: [amy, zoe]
rules:
  - id: see
    allow: {actors: {group: readers}, actions: [read, export], branch_scope: unprotected}
  - id: create
    allow: {actors: {group: creators}, actions: [branch_create]}
  - id: publish
    allow: {actors: {group: writers}, actions: [branch_merge, branch_create]}
  - id: local
    allow: {actors: {group: writers}, actions: [branch_merge], branch_scope: unprotected}
"#,
        )
        .unwrap();
        for id in ["team's view", "a\"b", "a\\b", "a\tb"] {
            config.rules[0].id = id.to_owned();
            let policy = PolicyCompiler::compile(&config, "graph").unwrap();
            let request = PolicyRequest {
                action: PolicyAction::Read,
                branch: Some("scratch".into()),
                target_branch: None,
            };
            let decision = policy.authorize("amy", &request).unwrap();
            assert!(decision.allowed);
            assert_eq!(decision.matched_rule_id.as_deref(), Some(id));
            let paths = policy.indirect_reads().unwrap();
            assert_eq!(paths.len(), 3);
            assert!(paths.iter().all(|f| f.grants.iter().any(|g| g.rule == id)));
            config.rules[0].allow.branch_scope = None;
            let unrestricted = PolicyCompiler::compile(&config, "graph").unwrap();
            assert!(unrestricted.indirect_reads().unwrap().is_empty());
            config.rules[0].allow.branch_scope = Some(super::PolicyBranchScope::Unprotected);
        }
        config.rules[0].id = "see".into();
        let engine = PolicyCompiler::compile(&config, "graph").unwrap();
        // Compare every cached group union with the unpartitioned Cedar set.
        // Amy and Zoe overlap but do not belong to exactly the same groups.
        use clap::ValueEnum;
        for actor in ["amy", "zoe"] {
            for &action in PolicyAction::value_variants() {
                for branch in [None, Some(false), Some(true)] {
                    for target in [None, Some(false), Some(true)] {
                        let full = engine
                            .evaluate_permits(&engine.policies, actor, action, branch, target)
                            .unwrap();
                        let audit = engine
                            .audit_decision(actor, action, branch, target)
                            .unwrap();
                        assert_eq!(audit.allowed, full.allowed);
                        assert_eq!(audit.grants, full.grants);
                    }
                }
            }
        }
        let all = engine.indirect_reads().unwrap();
        assert_eq!(
            all.iter()
                .map(|f| (f.path.actor, f.path.action))
                .collect::<Vec<_>>(),
            [
                ("amy", PolicyAction::BranchCreate),
                ("amy", PolicyAction::BranchMerge),
                ("zoe", PolicyAction::BranchCreate)
            ]
        );
        assert_eq!(engine.indirect_read().unwrap(), Some(all[0].path));
        let reasons = |i: usize| {
            all[i]
                .grants
                .iter()
                .map(|g| (g.rule.as_str(), g.group.as_str(), g.action))
                .collect::<Vec<_>>()
        };
        let see = [
            ("see", "readers", PolicyAction::Export),
            ("see", "readers", PolicyAction::Read),
        ];
        let create = ("create", "creators", PolicyAction::BranchCreate);
        assert_eq!(
            reasons(0),
            [
                create,
                ("publish", "writers", PolicyAction::BranchCreate),
                see[0],
                see[1]
            ]
        );
        assert_eq!(
            reasons(1),
            [
                ("publish", "writers", PolicyAction::BranchMerge),
                see[0],
                see[1]
            ]
        );
        assert_eq!(reasons(2), [create, see[0], see[1]]);
    }

    #[test]
    fn graph_list_action_authorizes_against_server_resource() {
        let policy: PolicyConfig = yaml_serde::from_str(
            r#"
version: 1
groups:
  admins: [act-andrew]
  viewers: [act-bruno]
rules:
  - id: admins-list-graphs
    allow:
      actors: { group: admins }
      actions: [graph_list]
"#,
        )
        .unwrap();

        // The graph_label passed at compile time is irrelevant for
        // server-scoped actions — they resolve against
        // `Omnigraph::Server::"root"` regardless. We pass a sentinel
        // so it's obvious the value isn't used.
        let engine = PolicyCompiler::compile(&policy, "ignored").unwrap();

        let allow = engine
            .authorize(
                "act-andrew",
                &PolicyRequest {
                    action: PolicyAction::GraphList,
                    branch: None,
                    target_branch: None,
                },
            )
            .unwrap();
        assert!(allow.allowed);
        assert_eq!(allow.matched_rule_id.as_deref(), Some("admins-list-graphs"));

        // Different actor, same policy → deny.
        let deny = engine
            .authorize(
                "act-bruno",
                &PolicyRequest {
                    action: PolicyAction::GraphList,
                    branch: None,
                    target_branch: None,
                },
            )
            .unwrap();
        assert!(!deny.allowed);
    }

    #[test]
    fn invoke_query_authorizes_per_graph() {
        let policy: PolicyConfig = yaml_serde::from_str(
            r#"
version: 1
groups:
  team: [act-alice]
  others: [act-bruno]
rules:
  - id: team-invoke-queries
    allow:
      actors: { group: team }
      actions: [invoke_query]
"#,
        )
        .unwrap();
        let engine = PolicyCompiler::compile(&policy, "graph").unwrap();

        let allow = engine
            .authorize(
                "act-alice",
                &PolicyRequest {
                    action: PolicyAction::InvokeQuery,
                    branch: None,
                    target_branch: None,
                },
            )
            .unwrap();
        assert!(allow.allowed);
        assert_eq!(
            allow.matched_rule_id.as_deref(),
            Some("team-invoke-queries")
        );

        // Actor outside the group → deny.
        let deny = engine
            .authorize(
                "act-bruno",
                &PolicyRequest {
                    action: PolicyAction::InvokeQuery,
                    branch: None,
                    target_branch: None,
                },
            )
            .unwrap();
        assert!(!deny.allowed);
    }

    #[test]
    fn invoke_query_rejects_branch_scope() {
        // invoke_query is graph-scoped (like admin) — per-branch access is
        // enforced by the inner read/change gate — so a rule that puts a
        // `branch_scope` qualifier on it is rejected at validate().
        let policy: PolicyConfig = yaml_serde::from_str(
            r#"
version: 1
groups:
  team: [act-alice]
rules:
  - id: team-invoke-any-branch
    allow:
      actors: { group: team }
      actions: [invoke_query]
      branch_scope: any
"#,
        )
        .unwrap();
        let err = policy.validate().unwrap_err().to_string();
        assert!(
            err.contains("branch_scope") && err.contains("invoke_query"),
            "branch_scope on invoke_query must be rejected: {err}"
        );
    }

    #[test]
    fn server_scoped_rule_cannot_use_branch_scope() {
        let policy: PolicyConfig = yaml_serde::from_str(
            r#"
version: 1
groups:
  admins: [act-andrew]
rules:
  - id: bad-branch-scope-on-graph-list
    allow:
      actors: { group: admins }
      actions: [graph_list]
      branch_scope: any
"#,
        )
        .unwrap();
        let err = policy.validate().unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("branch_scope") || msg.contains("server-scoped"),
            "expected branch_scope rejection for server-scoped action; got: {msg}"
        );
    }

    #[test]
    fn rule_mixing_server_and_per_graph_actions_is_rejected() {
        // A single rule must reference exactly one resource kind.
        // `graph_list` (Server) + `read` (Graph) in one allow block
        // is invalid — operators must split the rule.
        let policy: PolicyConfig = yaml_serde::from_str(
            r#"
version: 1
groups:
  admins: [act-andrew]
rules:
  - id: mixed-resource-kinds
    allow:
      actors: { group: admins }
      actions: [graph_list, read]
"#,
        )
        .unwrap();
        let err = policy.validate().unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("server-scoped") || msg.contains("split into separate rules"),
            "expected mix-resource-kinds rejection; got: {msg}"
        );
    }

    #[test]
    fn per_graph_rules_continue_to_work_alongside_server_rules() {
        // Decision 6 contract: existing operator policies (which only
        // reference per-graph actions) keep compiling and authorizing
        // as before, even when the compiled-in schema now declares
        // `Server` + `graph_*` actions. This pins the "Cedar refactor
        // is operator-invisible" promise.
        let policy: PolicyConfig = yaml_serde::from_str(
            r#"
version: 1
groups:
  team: [act-andrew]
protected_branches: [main]
rules:
  - id: team-read
    allow:
      actors: { group: team }
      actions: [read, export]
      branch_scope: any
"#,
        )
        .unwrap();
        let engine = PolicyCompiler::compile(&policy, "graph").unwrap();
        let allow = engine
            .authorize(
                "act-andrew",
                &PolicyRequest {
                    action: PolicyAction::Read,
                    branch: Some("main".to_string()),
                    target_branch: None,
                },
            )
            .unwrap();
        assert!(allow.allowed);
        assert_eq!(allow.matched_rule_id.as_deref(), Some("team-read"));
    }

    // ─── load_graph / load_server kind alignment ────────────────────

    /// A per-graph policy file containing a `graph_list` rule fails
    /// at load time. Pre-fix, the file compiled cleanly and the rule
    /// silently never matched (per-graph engine never gets a
    /// `graph_list` check). Closes the "wrong action, wrong file,
    /// silent no-op" class.
    #[test]
    fn load_graph_rejects_server_scoped_action() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bad-graph-policy.yaml");
        std::fs::write(
            &path,
            r#"
version: 1
groups:
  admins: [act-andrew]
rules:
  - id: misplaced-graph-list
    allow:
      actors: { group: admins }
      actions: [graph_list]
"#,
        )
        .unwrap();
        let err = match PolicyEngine::load_graph(&path, "g1") {
            Ok(_) => panic!("expected server-scoped action in per-graph file to be rejected"),
            Err(e) => e,
        };
        let msg = err.to_string();
        assert!(
            msg.contains("server-scoped") && msg.contains("graph_list"),
            "expected server-scoped-in-graph-file rejection, got: {msg}"
        );
    }

    /// A server policy file containing a `read` rule fails at load
    /// time. Pre-fix, the file compiled cleanly and the rule silently
    /// never matched (server engine never gets a `read` check).
    #[test]
    fn load_server_rejects_per_graph_action() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bad-server-policy.yaml");
        std::fs::write(
            &path,
            r#"
version: 1
groups:
  team: [act-andrew]
rules:
  - id: misplaced-read
    allow:
      actors: { group: team }
      actions: [read]
      branch_scope: any
"#,
        )
        .unwrap();
        let err = match PolicyEngine::load_server(&path) {
            Ok(_) => panic!("expected per-graph action in server file to be rejected"),
            Err(e) => e,
        };
        let msg = err.to_string();
        assert!(
            msg.contains("per-graph") && msg.contains("read"),
            "expected per-graph-in-server-file rejection, got: {msg}"
        );
    }

    /// Positive case: a properly-shaped per-graph policy loads via
    /// `load_graph` and authorizes as expected. Verifies the
    /// kind-alignment check is permissive when the file is correct.
    #[test]
    fn load_graph_accepts_per_graph_only_policy() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ok-graph-policy.yaml");
        std::fs::write(
            &path,
            r#"
version: 1
groups:
  team: [act-andrew]
rules:
  - id: team-read
    allow:
      actors: { group: team }
      actions: [read]
      branch_scope: any
"#,
        )
        .unwrap();
        let engine = PolicyEngine::load_graph(&path, "g1").unwrap();
        let decision = engine
            .authorize(
                "act-andrew",
                &PolicyRequest {
                    action: PolicyAction::Read,
                    branch: Some("main".to_string()),
                    target_branch: None,
                },
            )
            .unwrap();
        assert!(decision.allowed);
    }

    /// Positive case: a properly-shaped server policy loads via
    /// `load_server` and authorizes the `graph_list` action.
    #[test]
    fn load_server_accepts_server_only_policy() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ok-server-policy.yaml");
        std::fs::write(
            &path,
            r#"
version: 1
groups:
  admins: [act-andrew]
rules:
  - id: admins-list-graphs
    allow:
      actors: { group: admins }
      actions: [graph_list]
"#,
        )
        .unwrap();
        let engine = PolicyEngine::load_server(&path).unwrap();
        let decision = engine
            .authorize(
                "act-andrew",
                &PolicyRequest {
                    action: PolicyAction::GraphList,
                    branch: None,
                    target_branch: None,
                },
            )
            .unwrap();
        assert!(decision.allowed);
    }

    #[test]
    fn config_manage_is_explicit_cluster_authority_not_graph_admin() {
        let source = r#"
version: 1
groups:
  owners: [principal:owner]
  readers: [principal:reader]
rules:
  - id: manage-configuration
    allow:
      actors: {group: owners}
      actions: [config_manage]
  - id: inspect-registry
    allow:
      actors: {group: readers}
      actions: [graph_list]
"#;
        let policy = PolicyEngine::load_cluster_from_source(source).unwrap();
        let request = |action| PolicyRequest {
            action,
            branch: None,
            target_branch: None,
        };
        assert!(
            policy
                .authorize("principal:owner", &request(PolicyAction::ConfigManage))
                .unwrap()
                .allowed
        );
        assert!(
            !policy
                .authorize("principal:reader", &request(PolicyAction::ConfigManage))
                .unwrap()
                .allowed
        );
        assert!(
            !policy
                .authorize("principal:unknown", &request(PolicyAction::ConfigManage))
                .unwrap()
                .allowed
        );
        assert!(
            policy
                .authorize("principal:reader", &request(PolicyAction::GraphList))
                .unwrap()
                .allowed
        );
        assert!(PolicyEngine::load_server_from_source(source).is_err());
        assert!(PolicyEngine::load_graph_from_source(source, "graph").is_err());
        assert_eq!(
            PolicyAction::ConfigManage.resource_kind(),
            PolicyResourceKind::Cluster
        );
        assert_eq!(
            PolicyAction::Admin.resource_kind(),
            PolicyResourceKind::Graph
        );
        assert_eq!(
            "config_manage".parse::<PolicyAction>().unwrap(),
            PolicyAction::ConfigManage
        );
        for scope in ["branch_scope", "target_branch_scope"] {
            let scoped = source.replace(
                "actions: [config_manage]",
                &format!("actions: [config_manage]\n      {scope}: any"),
            );
            assert!(PolicyEngine::load_cluster_from_source(&scoped).is_err());
        }
        for action in ["read", "graph_list"] {
            let mixed = source.replace(
                "actions: [config_manage]",
                &format!("actions: [config_manage, {action}]"),
            );
            assert!(PolicyEngine::load_cluster_from_source(&mixed).is_err());
        }
    }

    #[test]
    fn every_action_round_trips_through_its_name() {
        use clap::ValueEnum;
        for &action in PolicyAction::value_variants() {
            let name = action.as_str();
            assert_eq!(action.to_string(), name);
            assert_eq!(name.parse::<PolicyAction>().unwrap(), action, "{name}");
            assert_eq!(
                serde_json::to_value(action).unwrap(),
                serde_json::Value::String(name.to_string())
            );
            assert_eq!(
                serde_json::from_value::<PolicyAction>(serde_json::json!(name)).unwrap(),
                action
            );
        }
        assert_eq!(
            "maintain".parse::<PolicyAction>().unwrap(),
            PolicyAction::Maintain
        );
        assert_eq!(
            "reclaim".parse::<PolicyAction>().unwrap(),
            PolicyAction::Reclaim
        );
        assert!("maintenance".parse::<PolicyAction>().is_err());
    }

    /// A rule granting any one action compiles under the Cedar schema and
    /// allows that action, so no action can be added to the enum without its
    /// declaration.
    #[test]
    fn every_action_is_declared_in_the_cedar_schema() {
        use clap::ValueEnum;
        for &action in PolicyAction::value_variants() {
            let source = format!(
                "version: 1\ngroups:\n  g: [act]\nrules:\n  - id: r\n    allow:\n      actors: {{ group: g }}\n      actions: [{}]\n",
                action.as_str()
            );
            let engine = match action.resource_kind() {
                PolicyResourceKind::Graph => PolicyEngine::load_graph_from_source(&source, "graph"),
                PolicyResourceKind::Server => PolicyEngine::load_server_from_source(&source),
                PolicyResourceKind::Cluster => PolicyEngine::load_cluster_from_source(&source),
            }
            .unwrap_or_else(|error| panic!("{action}: {error}"));
            let decision = engine
                .authorize(
                    "act",
                    &PolicyRequest {
                        action,
                        branch: None,
                        target_branch: None,
                    },
                )
                .unwrap();
            assert!(decision.allowed, "{action}: {}", decision.message);
        }
    }

    #[test]
    fn maintain_is_branch_scoped_and_reclaim_takes_no_branch_scope() {
        let policy: PolicyConfig = yaml_serde::from_str(
            r#"
version: 1
groups:
  automation: [act-bot]
  writers: [act-writer]
protected_branches: [main]
rules:
  - id: automation-maintains-unprotected
    allow:
      actors: { group: automation }
      actions: [maintain]
      branch_scope: unprotected
  - id: writers-change
    allow:
      actors: { group: writers }
      actions: [change]
      branch_scope: any
"#,
        )
        .unwrap();
        let engine = PolicyCompiler::compile(&policy, "graph").unwrap();
        let decide = |actor: &str, action, branch: Option<&str>| {
            engine
                .authorize(
                    actor,
                    &PolicyRequest {
                        action,
                        branch: branch.map(str::to_string),
                        target_branch: None,
                    },
                )
                .unwrap()
                .allowed
        };
        assert!(decide("act-bot", PolicyAction::Maintain, Some("feature")));
        assert!(!decide("act-bot", PolicyAction::Maintain, Some("main")));
        // Maintenance grants neither data writes nor reclamation.
        assert!(!decide("act-bot", PolicyAction::Change, Some("feature")));
        assert!(!decide("act-bot", PolicyAction::Reclaim, None));
        // And `change` grants no maintenance.
        assert!(!decide(
            "act-writer",
            PolicyAction::Maintain,
            Some("feature")
        ));
        assert!(!decide("act-writer", PolicyAction::Reclaim, None));

        let reclaim = r#"
version: 1
groups:
  automation: [act-bot]
rules:
  - id: automation-reclaims
    allow:
      actors: { group: automation }
      actions: [reclaim]
"#;
        let engine = PolicyEngine::load_graph_from_source(reclaim, "graph").unwrap();
        let allowed = engine
            .authorize(
                "act-bot",
                &PolicyRequest {
                    action: PolicyAction::Reclaim,
                    branch: None,
                    target_branch: None,
                },
            )
            .unwrap();
        assert!(allowed.allowed);
        assert_eq!(
            PolicyAction::Reclaim.resource_kind(),
            PolicyResourceKind::Graph
        );
        for scope in ["branch_scope", "target_branch_scope"] {
            let scoped = reclaim.replace(
                "actions: [reclaim]",
                &format!("actions: [reclaim]\n      {scope}: any"),
            );
            let Err(error) = PolicyEngine::load_graph_from_source(&scoped, "graph") else {
                panic!("{scope} on reclaim must be refused");
            };
            assert!(
                error.to_string().contains("unsupported action 'reclaim'"),
                "{scope}: {error}"
            );
        }
        let target_scoped_maintain = reclaim.replace("[reclaim]", "[maintain]").replace(
            "actions: [maintain]",
            "actions: [maintain]\n      target_branch_scope: any",
        );
        assert!(PolicyEngine::load_graph_from_source(&target_scoped_maintain, "graph").is_err());
    }
}
