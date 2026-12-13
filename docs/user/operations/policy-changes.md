# Review permission changes

Run a plan before changing a policy, its bindings or its protected branches.

```bash
omnigraph cluster plan --target production --config ./company-brain --json > first.json
```

A plan compares the proposed grants with those currently applied to the
same graph or cluster. Moving a policy from one graph to another can remove
access on one graph and add it on the other. The comparison covers grants
made through [policies](policy.md). It excludes access through storage
ownership, authentication settings and external credentials.

## Check who gains and loses access

Look in the plan diagnostics for the actor, action, source and destination.
Each permission warning groups names with the same protection before and
after the change. An omitted branch means the request has no branch in that
slot. For example, a graph-wide `read` check omits the branch. Creating
and merging branches always check both names, including a source resolved
from a commit. The comparison excludes creation and deletion of `main`
and merging a branch into itself.

| Warning | What to check |
| --- | --- |
| `policy_permission_gained` | The listed rules and groups now allow the action. |
| `policy_permission_lost` | The last grant for this action and scope went away. |
| `policy_permission_retained` | A grant went away but another rule or group still allows the action. Check both lists. |
| `policy_branch_reclassified` | A name entered or left `protected_branches`. Check every affected action, including transfers. |

The comparison includes possible future names. A grant describes what the
policy permits. A particular operation may have other requirements.

## Inspect existing forks

Suppose Alice creates `scratch` from `main` at commit 1. Next, `main`
advances to commit 2. Removing Alice's creation grant leaves `scratch`
in place. If Alice can query it, she still sees the snapshot at commit 1.
She gains no access to commit 2 through that fork.

- `policy_inherited_access` means an existing fork becomes visible through
  `read` or `export` while the actor can do neither on its source.
  This can happen even when both policies pass a
  [single-policy check](policy.md).
- `policy_fork_access_retained` means the actor keeps access to the fork
  while losing permission to create it or to see its source. Protecting
  `main` can leave someone who never had creation rights able to export
  `scratch`.

To recheck a fork before applying the change, repeat the plan with the
same proposed configuration. Use `jq` to show the fork warnings by file.

```bash
omnigraph cluster plan --target production --config ./company-brain --json > second.json
jq -r '.diagnostics[] |
  select(.code == "policy_inherited_access" or .code == "policy_fork_access_retained") |
  [input_filename, .path, .message] | @tsv' first.json second.json
```

For the same actor and branch, compare the graph identifier, branch
lifetime ID and starting commit in both messages. Treat the IDs as opaque.
Deleting and recreating `scratch` gives it a new lifetime even at the same
commit. A missing warning alone cannot tell you whether a fork still exists.
If the fork has moved, the plan cannot tell which inherited rows remain.
The check covers the recorded immediate origin. It does not trace every
merge or copy between graphs.

A served plan uses the caller's applied read permissions. If you see
`policy_fork_review_incomplete`, review the forks with an operator who
can read the graph and the relevant branches. Some older branches lack
enough history to identify their lifetimes. If `policy_analysis_failed`
appears, investigate the affected policy before relying on the plan.

These warnings describe the graph at planning time. They leave authorization
unchanged. Repeat the plan if branches or grants have changed.

## Rust branch details

Code constructing `BranchDetail` or `GraphBranchDetail` must now supply
`lifetime_id` and `from_lifetime_id`. Use `None` when the identity is
unknown or refers to `main`. Use `..` in patterns that ignore new fields.
The HTTP branch response is unchanged.

## Block unwanted changes

To require a check, set `invariants` at the top level of the policy file
[bound to the cluster](policy.md#bind-a-policy). Choose any combination.
Omit the field to keep the checks advisory.

```yaml
version: 1
invariants:
  - no_indirect_reads
  - no_new_graph_permissions
  - no_new_cluster_permissions
groups:
  owners: [principal:alice]
rules:
  - id: manage
    allow: {actors: {group: owners}, actions: [config_manage]}
```

| Constraint | What it rejects |
| --- | --- |
| `no_indirect_reads` | A graph policy that lets one actor transfer from a source they cannot query or export into a branch they can query or export. This includes possible future branches. The catalogue has no branch transfers. |
| `no_new_graph_permissions` | New graph permissions after initialization, including gains through membership, binding or branch protection changes. For the catalogue only a new branchless `read` counts. |
| `no_new_cluster_permissions` | Any new cluster management or inventory grant after initialization, including `graph_list`. |

Run `omnigraph cluster validate --config ./company-brain` to check the
candidate for indirect reads. Run a plan against the target to compare
grants. Direct and served deployments check constraints before applying
effects. A violation returns `policy_invariant_violation` with the
constraint and affected scope. For a refused grant, the message identifies
the first affected actor, action, branch classes and a granting rule and
group. For an indirect read, it describes the transfer and its permits.
Long messages are marked as truncated.

The first deployment sets the baseline for both permission comparisons.
Later deployments must satisfy the constraints in **both** the applied
and proposed policies. Removing a constraint and granting the permission
it forbids in the same deployment fails. To relax the constraint, have
a cluster manager deploy its removal separately, then review the new
grant in another plan. Revocations and equivalent rewrites are allowed
under the two permission freezes.

If the first deployment stops before creating a graph, reconcile its
original ID. A terminal receipt records what happened. To finish installing
the graph under a freeze, submit the **same captured input** with a new ID
and current deployment authority. This requires the full sequence of
incomplete receipts from the first attempt. A changed source fails this
check. Accepting another input or losing the first receipt ends this option.
To recover after that, deploy the removal of the freeze separately, install
the intended grants, then re-enable it.

The [S3 serving bootstrap](../clusters/index.md#first-boot-from-a-bootstrap-receipt)
installs only a management policy. It refuses `no_new_graph_permissions`
because it has no graph grants to preserve. Install the graph and catalogue
grants first and enable the freeze in a later deployment.

For Alice's existing fork, `no_indirect_reads` alone can miss a transfer
split across two deployments. If the second deployment removes creation
permission and grants a new read, `no_new_graph_permissions` blocks that
grant too. The freeze also prevents unrelated new graph grants.

These constraints apply to policy decisions. They cannot revoke data
already copied, change the host's permission to read storage, or restrict
the server option that lets static tokens read graphs without a policy.
An [escalation warning](deployment-permissions.md) describes authority
to edit policy. The constraints still apply to each proposed edit.

Rust code constructing `PolicyConfig` must now supply `invariants`.
Use `Vec::new()` to keep the existing behavior.
