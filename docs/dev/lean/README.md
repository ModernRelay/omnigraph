# Policy audit in Lean

**A request has one consistent answer. A sequence of allowed requests can still
reveal a snapshot the caller cannot read directly.** The distinction matters for
agents that work on short-lived branches of a shared graph.

`Contract: keeps E6, branch:1, branch:4, read:5`. The [contract](../contract.md) leaves D9 open.
The [verification project](../../../verification/lean/) checks the policy
model and compares it with the Rust engine and the HTTP server. The
[validation warning](../../user/operations/policy.md#validate-and-test) is
advisory by default. A cluster can [require invariants](#deployment-invariants)
when installing policies.

## The smallest example

Consider two groups on a graph where only `main` is protected.

| Group | Permission |
|---|---|
| Creators | Create an unprotected branch |
| Readers | Read an unprotected branch |

An actor in both groups cannot query `main`. The actor can start a new
unprotected branch at `main` and query that branch. Both observations refer
to the **same snapshot**. A later write on `main` leaves the fork at its old
head. No rule grants the actor continuing access to `main`.

The policy language has only permits. A missing permit for one request cannot
override a permit for a different request. Neither group alone gives the
actor this indirect read. The diagnostic checks **all of an actor's
groups together**. The proof is `safe_groups_can_conflict` in
[Branches.lean](../../../verification/lean/Branches.lean). The Rust decision table and server tests share
[the overlapping groups fixture](../../../crates/omnigraph-policy/examples/fixtures/overlapping.yaml).

## Three different promises

| Promise | Result in the model |
|---|---|
| A caller who can transfer data and read the destination can read the source | **False** for some valid policies on creation, merge and a load that forks. A successful named fork gives a concrete snapshot counterexample (`fork_observation`). |
| Every caller transferring data must be able to read its source | The proposed [#1586](https://github.com/ModernRelay/omnigraph/pull/1586) rule implies the first promise. It also refuses a writer that cannot read either branch (`blind_creation`). |
| Every reader of the destination could read the source | **False** even with the proposed check. An authorized publisher can share a snapshot with another reader (`guard_allows_sharing`). |

The third promise would restrict intentional sharing. The server's
[`policy_diff_continuation_follows_a_moved_inherited_head`](../../../crates/omnigraph-server/tests/integration/auth_policy.rs)
already expects a reader to see an inherited head on an unprotected branch.
For a fixed policy, checking that the destination's readers are a subset of
the source's readers on every allowed transfer is necessary and sufficient
for the same property along **arbitrarily long chains** of transfers
(`audience_iff_paths`). This only concerns data carried along those edges.

**What a static check can decide.** `checkCaller_iff` proves a finite check
equivalent to the first promise for every actor and a supplied set of possible
transfers. `checkCaller_paths` extends the result to chains of any length
when the same actor initiates every step.

### Composing transfer scopes

If every transfer rule leaves the source unrestricted, changing the source
class cannot affect admission (`source_irrelevant`). In that case the first
promise requires read access to every possible source of an allowed transfer
with a readable target (`requires_every_source`).

An operator can [set both scopes in one rule](../../user/operations/policy.md#restrict-branch-creation-and-merge).
For `branch_create` and `branch_merge`, `branch_scope` tests the source and
`target_branch_scope` tests the destination. Both predicates must hold for
the **same grant** (`compile_correct`). Every action in a rule that uses both
fields must support both (`combined_actions`). A target-only rule keeps its
previous meaning. A fork from a commit uses the branch that wrote it as the
source. A load that forks needs the same pair and `change` on the destination.

In `scoped_transfers`, both scopes select unprotected branches. A reader
can fork, merge and load between two such branches without gaining access to
protected `main`. A writer with neither read grant can still transfer between
those branches. The proposed read requirement would refuse that writer.
The [HTTP comparison](../../../crates/omnigraph-server/tests/integration/auth_policy/operations.rs)
also checks that a reader of both branches can preview a merge that the
source scope prevents them from publishing.

Use `reads` for the literal query permission. Use `seesRows` to include
snapshot export and change-feed baselines, which have a separate `export`
grant. `export_only` separates the two checks. An existing-target load checks
`change` and has no fork. For a merge, the model covers the permission to
transfer changes. It makes no claim that all source rows survive the merge.

### What the warning means

`policy validate` checks applied graph policies. `cluster validate` and
`cluster plan` check proposed policies before deployment. The
[policy engine](../../../crates/omnigraph-policy/src/analysis.rs)
reports every possible indirect read in actor ID order, with creation
before merge. Each finding names the granting rules and groups for the
transfer and for reading or exporting the destination. The check considers
possible future branch names. A protected source or merge target needs at
least one protected name. A new protected target needs a protected name
other than `main`. The branchless catalogue is outside the check.

`violation_iff` proves that the report contains exactly the failures of
the caller implication on the supplied domain. `supportingGrants_iff` and
`grantingIds_iff` characterize all contributing actions and original rule
IDs. Group membership is resolved before the model runs. Rust tests own
the attribution to group names. The single-result `indirect_read` returns
the first finding's path. `no_witness_iff` connects an empty report to
`checkCaller`. `advisory_exact` proves that considering only cross-class
creation and merge covers all feasible class pairs in this model. Within a
class the caller has the same visibility at both ends. A load that creates
a branch already requires the corresponding creation grant.

The warning describes a possibility. It does not predict branch existence,
current contents, a successful merge, or what another actor might publish.

## Changes over time

**Revoking creation prevents the next fork.** A new query of an existing
fork depends on the caller's current grants and the fork's current protection
class. The server finishes already admitted requests under their original
policy (E6). Revocation cannot recall data a caller has already received.

Here is one sequence from the [live deployment test](../../../crates/omnigraph-server/tests/boot_settings.rs).
Only `main` starts protected. The member initially has `branch_create` and
`read` on unprotected branches. The member cannot query `main` during these steps.

| Change | What a new request by the member can see |
|---|---|
| Fork `scratch` from `main` at commit 1 | A query of `scratch` returns commit 1. |
| Publish commit 2 on `main`, then remove the creation grant | A second fork is denied. A query of `scratch` still returns commit 1. |
| Protect `scratch` | A query is denied. The branch still points to commit 1. |
| Remove that protection | The same query returns commit 1 again. |
| Replace `read` with `export` | A query is denied. Export returns the rows from commit 1. |
| Move the member to a different group granting the same export | Export still succeeds. |
| Remove the remaining grants | Both query and export are denied. |

[Temporal.lean](../../../verification/lean/Temporal.lean) separates a branch's
name, lifetime, head commit and protection class. `inherited_access` proves
the query and export conditions for **any** reader after arbitrarily many
policy replacements and changes elsewhere. The fork must remain untouched.
`fresh_lifetime` proves that a successful recreation under the same name
starts a different lifetime, even at the same commit. The lifetime number is
an abstraction in Lean. The HTTP test compares actual head IDs and rows.
In `reused_name`, an operator deletes `scratch` and recreates it from commit
2. With the same read permission, the member now sees commit 2 there.
This requires a new publication by the operator. Advancing `main` alone
never updates the old fork.

**Two policies can each pass the warning check and still expose a snapshot.**
First grant only creation on unprotected branches. The member forks `sealed`
from `main` but cannot see rows on either branch. Then replace creation with
read on unprotected branches. The member can now read the inherited snapshot
on `sealed`. Neither policy alone combines the two permissions.
`clean_views_can_expose` proves this case and the server test reproduces it.

`temporal_paths` gives a sufficient condition for the caller guarantee over
any chain of successful forks by the same actor. Each creation must pass
the static check and each policy replacement must preserve or narrow the
set of actors who can query or export each live branch. Then a caller who
can see the carried snapshot at the end could see it at its source at the
start. The second condition would also restrict intentional grants. The
deployment plan reports changes. A cluster can forbid new graph permissions
to keep access from expanding.

### Comparing two policies

The plan compares the same branch name under the applied and proposed
policies. A name may stay protected, lose protection, gain protection or
stay unprotected. An omitted name is a separate case.
`exhaustive` proves these classes cover every slot. `covers` proves the
comparison includes every resolved request. Graph-wide read may omit the
branch. Transfers need both names. The comparison excludes creation and
deletion of `main` and merges of a branch into itself. `permission_iff` proves
the conditions for gaining or losing a permission when source and target
change independently. The plan reports a retained permission when an old
grant disappears but access survives, for example through a second group.

For a known live fork, `fork_iff` distinguishes two cases. An actor can
gain read or export access to the fork while the recorded source name is
inaccessible under the new policy. An actor can also keep access to the
fork while losing access to its source or permission to create it. For
example, protecting the source can leave a reader who never had creation
rights able to read an existing copy. `fork_triggers_review` proves either
outcome has a permission change that triggers the live fork check, even
if source visibility is the only loss. `stale_fork` excludes a deleted
lifetime even if another branch now uses the name. `visible_snapshot`
connects either report to the inherited snapshot when the fork still points
at its start commit. Once its head moves, the report makes no claim about
which inherited rows remain.

## Deployment invariants

Cluster policy can require any combination of three checks on a proposed
deployment. `violations_iff` proves that both applied and proposed requirements
bind the change. Adding a requirement takes effect immediately. Removing it
cannot bypass it in that same deployment (`removal`). Once the removal
succeeds, a later deployment can add the previously blocked permission.

| Invariant | What it rejects |
|---|---|
| `no_indirect_reads` | A candidate graph policy with an indirect read, even at bootstrap or when the graph policy is unchanged. |
| `no_new_graph_permissions` | Any new graph permission, including access gained through a change in branch protection. |
| `no_new_cluster_permissions` | Any new cluster permission, including server inventory through `graph_list`. |

`bootstrap_iff` treats the initial permissions as the baseline.
`noCatalogueGains_iff` covers the catalogue's only request, a read
with no branch. No transfer is possible there.
`noGains_iff` checks every actor, action and supported pair of branch
classes. Unchanged decisions, losses and changes in the rules supporting
an existing grant pass the permission checks. The static check still
applies when enabled. In `split_rejected`, Alice's separate reader and
creator groups together violate it. The proof compares one resolved
resource at a time. Rust supplies the resource bindings and deployment
stage.

For a graph missing after a failed first installation, `retry_iff` proves
that under a graph freeze a gain over the achieved state requires current
authority, a complete history of attempts at the same input that never
created the graph and any required static check. Rust verifies the receipt
sequence and revision chain and binds the input digest to the captured
sources. The proof takes that validated history as an input.

## Who can grant themselves access?

An actor with `config_manage` can replace both cluster and graph policies.
An actor with `deploy` and `policy_manage` can replace graph policies,
including the catalogue policy. Either actor can grant themselves a graph
read in a later deployment if the invariants permit it. The escalation report lists the broadest
authority and all grants supporting it, even across groups. Validation
lists every such actor. Plans flag increases in authority.

Before optional constraints, `escalation_read_iff` proves that an actor
denied a graph read can install that read through an otherwise valid policy
edit exactly when the full report names them. `cluster_unchanged` proves that
repeated edits by a delegate cannot change cluster grants. `no_self_install`
proves that repeated edits by a caller without either form of policy
authority leave both policies unchanged. Each decision uses the **applied**
policy.

`authorized_iff` checks how deployment requirements combine. Delegates
need `deploy` and every extra permission for the change, including
`infrastructure_manage` for infrastructure changes. Even a cluster owner
must pass the graph checks. `infrastructure_trust_iff` proves the independent
trust report covers precisely the actors allowed to deploy infrastructure
changes when the graph checks pass.

`poll_no_payload_iff` gives a current deployer access to a poll without a
receipt. `poll_recorded_iff` restricts retained receipts to the authenticated
initiator or a current cluster owner. Rust determines whether a retained
ID matches and whether the initiator was authenticated.

The proof takes the classification of changes
and the graph checks as inputs. Rust owns those checks, initial bootstrap,
recovery and validation of the candidate. The model concerns policy edits
on an initialized cluster. It makes no claim about access through storage,
provider credentials or the host environment.

## Change feed replay

The fork's snapshot contains the values at the fork point. Its history can
also contain values that were overwritten or deleted before that point.
Each new poll requires `read` on the requested branch and on the branch that
wrote each delivered commit. A cursor records progress and carries no grant.
The [live deployment test](../../../crates/omnigraph-server/tests/boot_settings.rs)
first lets the member read both branches, then protects `main`. The member
can still poll `scratch` from now. Resuming its saved cursor to replay the
next commit from `main` returns `403`. Restoring access lets that same cursor
deliver the missing commit.

[Feed.lean](../../../verification/lean/Feed.lean) takes a validated position
and the remaining first-parent history at a fixed cut. `authorized_prefix`
proves that every page preserves order and requires both permissions.
`poll_allowed_iff` shows that those two reads on the requested branch
and the first pending commit suffice to make progress at any positive limit.
`stop_before_denial` proves that a later denial preserves the cursor after
any completed prefix. `revoked_mid_commit` covers a token inside a commit.
The model counts matching rows and assumes a positive page limit. The
[HTTP tests](../../../crates/omnigraph-server/tests/integration/auth_policy.rs)
also check that denial takes precedence over a schema error and that a
different bearer cannot reuse the original reader's permission. Token
decoding, byte limits, retention and snapshot I/O are outside this proof.

## Proofs and implementation boundaries

[Model.lean](../../../verification/lean/Model.lean) defines the permit fragment,
transfer checks and static search. Read the statements of the theorems as
well as their proofs. `guard_suffices` and
`invoke_requires_both` follow directly from definitions. Equivalences such
as `compile_correct`, `checkCaller_iff` and `audience_iff_paths` relate
independently stated properties. The Rust comparisons test the assumptions
behind those definitions on concrete cases.

| Model | What Lean checks | Rust reference |
|---|---|---|
| [Policy.lean](../../../verification/lean/Policy.lean) | Rule expansion allows exactly the requests with a matching rule. Refusal means no match. Rule order is irrelevant. Adding permits preserves existing grants at fixed branch classification. Bundle kinds stay separate. | [PolicyConfig, PolicyCompiler and PolicyEngine](../../../crates/omnigraph-policy/src/lib.rs) |
| [Policy.lean](../../../verification/lean/Policy.lean) | `mayAct_iff` proves the finite search over independent source and target classes covers exactly the possible graph grants. Separate protected and unprotected grants need not cover an omitted branch. | `may_act_on_graph`, `evaluate` and [access reporting](../../../crates/omnigraph-api-types/src/lib.rs) |
| [Branches.lean](../../../verification/lean/Branches.lean) | Current checks, a candidate source guard, an executable consistency check, counterexamples and path closure. | [branch_create_body, authorize_load_scope, admit_branch_merge](../../../crates/omnigraph-server/src/handlers.rs), [engine branch checks](../../../crates/omnigraph/src/db/omnigraph.rs), [merge](../../../crates/omnigraph/src/exec/merge.rs) and [load](../../../crates/omnigraph/src/loader/mod.rs) |
| [Operations.lean](../../../verification/lean/Operations.lean) | `no_new_snapshot` connects the first promise to the creator's actual observation in the fork model. Stored invocation needs both grants. Merge preview and publication have different permissions. | [Server handlers](../../../crates/omnigraph-server/src/handlers.rs) and [branch semantics](../contract.md#branch) |
| [Operations.lean](../../../verification/lean/Operations.lean) | Deployment requirements, receipt access, policy escalation and infrastructure trust. | [Deployment checks](../../../crates/omnigraph-cluster/src/authorization.rs) and [escalation findings](../../../crates/omnigraph-policy/src/analysis.rs) |
| [Temporal.lean](../../../verification/lean/Temporal.lean) | Retained snapshots, revocation, reclassification, name reuse and caller visibility along chains of forks. | [Live policy deployments](../../../crates/omnigraph-server/tests/boot_settings.rs) and [branch semantics](../contract.md#branch) |
| [Transitions.lean](../../../verification/lean/Transitions.lean) | Permission changes across two policies and visibility of a known live fork. | [PolicyComparison](../../../crates/omnigraph-policy/src/comparison.rs) and [deployment plan](../../../crates/omnigraph-cluster/src/policy_analysis/transitions.rs) |
| [Invariants.lean](../../../verification/lean/Invariants.lean) | Static and comparative deployment requirements, bootstrap and constraint removal. | [PolicyComparison::violations](../../../crates/omnigraph-policy/src/comparison.rs) |
| [Feed.lean](../../../verification/lean/Feed.lean) | Authorization and progress during historical replay and continuation. | [Feed walk](../../../crates/omnigraph/src/changes/feed.rs) and [server admission](../../../crates/omnigraph-server/src/handlers.rs) |

The input is a successfully parsed bundle with canonical names, unique rule
IDs and resolved group members. The model checks the action, scope and
resource restrictions of typed loaders. Each rule expands to one permit per
action. A request carries an independently resolved actor and two optional
branch classes. A name is protected exactly when listed, including `main`.
An omitted slot differs from an unprotected branch. Invalid names and Cedar
evaluation errors are outside the Boolean decision model.

The proofs quantify over policies in this model. The Rust comparison below
checks selected inputs against real Cedar. It provides evidence for the
translation, with no formal verification of Rust, Cedar internals, YAML parsing,
HTTP routing, token handling, concurrent policy replacement or storage.
The class-based transfer analysis in `Branches.lean` holds membership and
classification fixed. `Temporal.lean` orders successful installations,
publications and retirements between requests. It tracks named forks from
live heads. It excludes transfers through merges, historical replay,
in-flight requests, error messages and other channels.
Direct reads, no-policy modes and trusted storage access have separate
[contract boundaries](../contract.md#boundary).

## Relationship to Cedar

[Cedar's authorization theorems](https://github.com/cedar-policy/cedar-spec/blob/b182068fb59ab06789b565e177156b7abceeafce/cedar-lean/Cedar/Thm/Authorization.lean)
provide independent specifications for comparison.

| Cedar | What Omnigraph proves in its model |
|---|---|
| `allowed_only_if_explicitly_permitted`, `default_deny` | `allows_iff`, `compile_correct` and `deny_iff` characterize exactly which permits and original rules grant the request. |
| `unchanged_allow_when_add_permit`, `forbid_trumps_permit` | `monotone` assumes a permit-only fragment, unchanged membership of existing permits and a fixed classification of the request. |
| `order_and_dup_independent` | `order_independent` and `duplicate_independent` preserve the Boolean decision. Repeating an action within one rule is invalid. Adding an equivalent rule with a smaller ID can change the diagnostic. |
| `determiningPolicies_of` | Cedar gives satisfied permits on allow and satisfied forbids on deny. `matched_minimum` proves the reported ID in the model is the least granting original ID. `no_match_iff_denied` relates its absence to refusal. |

[Cedar's typechecking soundness theorem](https://github.com/cedar-policy/cedar-spec/blob/b182068fb59ab06789b565e177156b7abceeafce/cedar-lean/Cedar/Thm/Typechecking.lean)
requires successful typechecking and an instance of a well-formed environment.
The [compiler](../../../crates/omnigraph-policy/src/lib.rs) uses strict validation
and emits group membership, identifier equality and Boolean context tests.
It emits no extension calls, arithmetic or entity attribute reads. The audit
does not prove that all generated requests and entities meet the theorem's
premises. An evaluation error fails the comparison.

## Reproduce

The proofs use the Lean standard distribution. Install Elan to select the
[pinned Lean version](../../../verification/lean/lean-toolchain) and the
[usual Rust build dependencies](../../../AGENTS.md#build-and-test). Run from
the repository root.

```sh
verification/lean/check.sh
verification/lean/check.sh 42 750   # alternate seed and accepted policy count
```

The [full CI job](../ci.md) runs the default command. Ordinary Cargo builds
and tests have no Lean dependency. [check.sh](../../../verification/lean/check.sh)
keeps generated programs, compiled proofs and comparisons in a temporary
directory. It fails at the first unsuccessful stage.

1. Compile with warnings as errors, replay each module in a separate `leanchecker` process
   and [audit theorem dependencies](../../../verification/lean/Check.lean)
   against the standard axioms.
2. Compare the [fixed table](../../../verification/lean/DecisionTable.lean)
   byte for byte with the [Rust example](../../../crates/omnigraph-policy/examples/decision_table.rs).
   The matrix covers three loaders and all 16 pairs of omitted, `any`,
   `protected` and `unprotected` scopes for each action. Named cases add
   overlaps, duplicate actions, mixed resources, reversed rule IDs, different
   protected lists and a pair of rules that each allow only one class to
   transfer within itself. Another case checks both transfer directions,
   overlapping grants and a rule granting both read and export. The
   cluster cases cover all 16 subsets of the four deployment permissions.
3. [Generate policies](../../../verification/lean/Generate.lean) in Lean and
   load the same inputs through Rust. The default seed is `20261213` with
   500 distinct accepted policies and additional invalid cases. A failure
   names the seed, case, loader and policy.
4. Compare [permission and fork changes](../../../verification/lean/TransitionTable.lean)
   with the Rust comparison for a policy replacement covering all four
   protection pairs, overlapping groups, graph-wide read, the decision to
   review existing forks and both fork outcomes.
5. Compare [deployment invariants](../../../verification/lean/InvariantTable.lean)
   with Rust for graph and cluster policies across bootstrap, changes to
   constraints, binding changes, reclassification, gains and losses.
6. Compare [expected operations](../../../verification/lean/OperationTable.lean)
   with [in-process HTTP observations](../../../crates/omnigraph-server/tests/integration/auth_policy/operations.rs)
   and [requests across live deployments](../../../crates/omnigraph-server/tests/boot_settings.rs).
   Compare [feed replay](../../../crates/omnigraph-server/tests/integration/auth_policy.rs)
   by ordered author names, row counts and continuation types.
   The server test checks statuses, rows and unchanged heads on denial. It
   labels snapshots by commit equality so a fresh run can use different IDs.
   The proposed #1586 guard is checked in Lean only.
7. [Change one fact at a time](../../../verification/lean/Mutations.lean) in
   temporary copies of the executable model. Each variant must run and
   produce a different fixed row. Substitutions cover every other choice of
   permitted fields (source, target, both or neither), resource kind and
   each entry of the scope truth table. Compilation failure fails the check.

For every accepted policy, [the decision format](../../../verification/lean/Decisions.lean)
records each of three actors' `may_act_on_graph` bit followed by every action
with all nine combinations of absent, `main` and `scratch` in the two slots.
The minimum granting IDs follow in request order. A denial carries no ID.
The final three fields list indirect reads, policy escalation and infrastructure trust.
Each finding lists its grants sorted by rule ID and action name. The
comparison checks the order and contents of all three reports and verifies
that the original single-witness API agrees with the first indirect read.

Review any change to a theorem's premises, the comparison inputs or a
counterexample together with the [contract](../contract.md#citing) and
the owning Rust tests. The [upgrade proposal](lean-upgrade-proposal.md)
records the acceptance criteria and the deferred Cedar equivalence proof.
