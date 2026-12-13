# Delegate deployments

Bind a policy to `cluster` to let an operator submit changes to a running
cluster. The server checks the **currently applied** grants before planning
or applying a change. A proposed grant cannot authorize its own installation.

Existing `config_manage` grants keep full management authority. To give
someone less authority, grant `deploy` and only the additional permissions
they need. Check all groups the person belongs to. These are actions in a
[policy](policy.md), so you can name and combine groups as needed.

## Choose permissions

| Operation | Required cluster grants for a delegate |
| --- | --- |
| Inspect deployment status, plan or deploy stored queries | `deploy` |
| Edit `metadata.name` or move unchanged source files without changing resource names or bindings | `deploy` |
| Change a graph or catalogue policy, including its bindings | `deploy` and `policy_manage` |
| Create or delete graphs, edit embedding providers or bindings, or change external Blob access | `deploy` and `infrastructure_manage` |
| Change an existing graph's schema | `deploy` |
| Change or remove the cluster policy or its binding | Only `config_manage` allows this |

A deployment with several effects requires all applicable grants. For
example, creating a graph and adding its policy requires all three
delegated actions. Schema changes and graph deletions also require the
graph's `read` and `schema_apply` on `main`, even for a cluster manager.
Grant `graph_list` separately if the operator needs the server inventory.

A new file path or cluster name can change the configuration digest even
when the deployed resources stay the same. The server uses the captured
file contents. Changing a policy's name, contents or targets requires the
policy permissions above.

If you lose a submission response, poll the original deployment ID. With
`deploy` you can observe `not_recorded` while the server prepares the change.
Keep waiting while `in_progress` is true. A mismatched ID, another ledger
or an expired result reveals no receipt. The authenticated initiator can
still read the exact retained receipt after losing deployment access.
Reading another actor's receipt requires `config_manage`. Delegation
does not authorize bootstrap, ledger upgrades or stopped-writer recovery.

## Example

This cluster policy lets the release group deploy stored queries. People
who also belong to the editors group can change graph permissions. Only
Alice can change the cluster management grants.

```yaml
version: 1
groups:
  owners: [principal:alice]
  release: [principal:bob, principal:carol]
  editors: [principal:carol]
rules:
  - id: administer
    allow: {actors: {group: owners}, actions: [config_manage]}
  - id: submit
    allow: {actors: {group: release}, actions: [deploy]}
  - id: graph-permissions
    allow: {actors: {group: editors}, actions: [policy_manage]}
```

## Review trust before granting access

Use `cluster validate` for the full list of trusted actors in the proposed
configuration. `policy validate` prints the applied policy's list as
information on standard error. For these two checks, `cluster plan` warns
only when someone gains authority.

- `policy_admin_escalation` names people who can grant themselves permissions.
  Alice can edit cluster and graph policies. Carol can grant herself graph
  permissions. Review the named groups and rules together.
- `policy_infrastructure_trust` names people trusted with the server's
  environment and credentials, including Alice. They can choose which
  environment variable
  supplies a provider key and which service receives it. They also control
  access to external Blob locations. If the server rejects the serving
  configuration with HTTP 409, check the server logs for the failed binding.
  The response omits provider environment variable names.
- Trust deployers with the behavior of stored queries that other people
  invoke. Query execution still checks the permissions of the caller.
- Direct storage access remains a separate trust boundary. Restrict access
  to the underlying storage and to the host independently.

[Cluster policy invariants](policy-changes.md#block-unwanted-changes) can
block a change even when the actor has permission to submit it.
Use [permission comparisons](policy-changes.md) to review the proposed
change. An action check with `policy explain` tests an individual grant.
For example, a manager can submit a deployment through `config_manage`
even if the policy contains no separate `deploy` grant.

## Upgrading Rust callers

Add `Deploy`, `PolicyManage` and `InfrastructureManage` to exhaustive
matches on `PolicyAction`. All three use the cluster resource. An
identity-authorized schema plan requires deployment permission as well as
the graph permissions for applying the change.
