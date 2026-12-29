---
rfc: "2026-12-29-consent-for-graph-removal"
title: "Consent for graph removal"
track: maintainer
status: draft
implementation: not-started
authors:
  - pronskiy
created: 2026-12-29
updated: 2026-12-29
discussion: null
supersedes: []
superseded_by: []
blocked_on: []
---

# RFC: Consent for graph removal

## Summary

`cluster apply` deletes every graph that the submitted configuration no longer
declares, with all its branches and history, and asks nobody. This RFC adds one
rule at every door: **a deployment names the graphs it removes, and it is
refused before any effect unless the names equal the graphs it would remove.**
The CLI spells it `--remove-graph ID`, repeated once per graph.

It also makes removal need the `reclaim` permission, the action for permanent
removal, on top of the `read` and `schema_apply` it needs today. The ledger
format and the deletion protocol do not change.

Contract: keeps E2, E6, E7, reclaim.changes, reclaim.refuses; closes G17; changes reclaim:3

## Motivation

The contract says that `cleanup` and removing a graph are the only operations
that cannot be undone, and that "they are guarded by consent". `cleanup` is:
it needs `--confirm`, and `--yes` or a typed yes for a target that is not local.
Graph removal is not. This RFC records that as gap `G17`.

Three ordinary mistakes remove a graph today:

- **A stale source directory.** Deployment compares the submitted source with
  the applied ledger. If one person adds `billing` and another applies a
  checkout from before that, the second apply deletes `billing`. The request
  names the ledger's next sequence, but the CLI reads it while submitting, so it
  says nothing about the state the author reviewed.
- **A rename.** A graph's ID is its identity in the cluster. Changing `crm` to
  `sales` in `cluster.yaml` deletes `crm` and creates an empty `sales`.
- **An agent that repairs a configuration.** Dropping a declaration that fails
  validation makes the apply succeed.

`cluster plan` reports the removal, with the root in `delete_root` in its JSON.
Its text output, on a direct root, prints only `Delete graph.crm`, without
saying that history goes too. Nothing makes a caller run the plan, and the
ledger can change between the plan and the apply.

Instructions in the skill help an agent that follows them. They do not bind a
script, a person or another client, so the check belongs in the product.

## User and operational behavior

```console
$ omnigraph cluster apply --target production --config .
error: this deployment would remove graphs it does not name: billing
  Removing a graph deletes its root: every branch, all history, managed Blobs.
  If billing should stay, declare it in cluster.yaml.
  If its owner agreed to the removal, name it with --remove-graph.
  Nothing was changed.

$ omnigraph cluster apply --target production --config . --remove-graph billing
```

- The named set must **equal** the removed set. A graph that would be removed
  and is not named refuses. So does a name that this deployment would not
  remove: a typo, a graph still declared, or one already gone. A script that
  keeps the flag after its removal has run therefore fails instead of holding
  a standing consent.
- With no removal and no flag both sets are empty, and nothing changes. The
  first deployment to a fresh root removes nothing, so any name refuses there.
- A retry under a new deployment ID after the removal succeeded refuses, because
  the graph is already gone. The message says so and points to looking up the
  original deployment ID.
- The rule has no exemption for a local root. `--yes` does not satisfy it,
  because `--yes` does not say what the caller agreed to. There is no prompt.
- `cluster plan` never refuses for this. Its text output adds the root and what
  goes with it under each removed graph, and the flag that apply will need. A
  plan against a server prints JSON only, which already carries `delete_root`.
- A managed cluster follows the same rule: `cluster apply --plan PREVIEW_ID`
  takes `--remove-graph` too. The managed service compares the names with the
  saved plan before it submits, and forwards them. It never fills them in from
  the plan, because then nobody would have named anything.
- Resubmitting a recorded deployment ID only observes it, as today, whatever
  the names say.
- Finishing an accepted removal with `--deployment-id` and `--writers-stopped`
  takes no names. Consent was given when the removal was accepted.

Over HTTP, `POST /cluster/deployments` gains `remove_graphs`, an array of graph
IDs that defaults to empty. A mismatch answers 409 with `effects: none` and a new
registered error code, `graph_removal_mismatch`. Its typed detail has two lists:
`unnamed` (would be removed, not named) and `not_removed` (named, would not be
removed). Other deployment refusals answer the general code `conflict` with their
reason in the message; this one is typed because a client acts on the lists. No
graph closes to requests. `POST /cluster/plan` does not change.

A caller needs `reclaim` on a graph to remove it, as well as `read` and
`schema_apply`. The cluster grants for deleting a graph stay as they are. A
served route then checks `reclaim`, so the access report names it; today it
leaves it out because only the direct CLI and embedded callers use it.

## Design

**One owner.** The comparison lives in `omnigraph-cluster`, which both doors
already call. The direct CLI and the server pass the names as an argument next
to the captured deployment. Neither computes the removed set itself.

**Two call sites, one function.**

1. In deployment preparation, against the exact ledger version whose CAS the
   acceptance replaces. This is the authoritative check. If the ledger moves
   first, nothing is accepted on the old comparison.
2. In the server's preview, which runs before it closes and drains the affected
   graphs. A refusal there costs the graphs no availability.

Planning uses the same preparation and passes no expectation, so it reports the
removal instead of refusing.

**The names stay outside the captured deployment.** The capture is source, and
its digest identifies the input of a deployment ID. Consent belongs to one
submission. Keeping it out leaves the capture format and the ledger untouched.
An accepted removal is already recorded with its root, and with equality the
names would repeat that record.

**What it does not do.** Names show that the caller knew what would go. They do
not show that a person agreed: an agent can copy an ID out of the refusal. The
limit on an agent is its permission. On a server, a token without `reclaim`
cannot remove a graph with any flag. A direct caller with storage access, on a
graph with no applied policy, passes no permission check at all, so there the
names are the only stop.

**Why `reclaim`, and why as an addition.** The contract lists graph removal
under the kind `reclaim`, and an account that may change a schema has no evident
claim to delete every branch. Today the action covers only versions and files
that no retained commit needs. If it replaced `schema_apply`, every actor that
holds it for `cleanup` would gain the power to delete live graphs, with no change
in any policy file. Required as well, it widens nobody. A separate `graph_delete`
would split one kind of authority in two.

## Invariants

- **5, crash convergence.** Unchanged. The check precedes acceptance, and
  recovery resumes the recorded root.
- **10, trust at the boundary.** Kept. The names grant nothing, and the
  permission check still decides.
- **11, explicit outcomes.** Kept. The refusal is typed and has no effects.
- **12, one source of truth.** Kept. The removed set is derived from the ledger
  and the source, and compared once.

The support boundary "removing a graph declaration authorizes deletion of its
exact managed root" changes: the declaration and the name together authorize it.

No deny-list item applies. Lance is not involved: a root is removed through
control-object storage.

## Compatibility and reversibility

- **HTTP.** A request that removed a graph without naming it is now refused.
  That is an incompatible behavior change, so the contract advances from `1` to
  `2` under the wire rules, together with any other change waiting for `2`. A
  client that decides from the error code whether a refusal had effects must know
  `graph_removal_mismatch` before it talks to a server that sends it.
- **CLI.** Automation that removes graphs must add `--remove-graph`. Automation
  that never removes one is unaffected.
- **Managed clusters.** The managed service is a client of the same route, so it
  supports contract `2`, the names and the new code before any server it manages
  is upgraded. Until then those servers stay on their current release.
- **Policy.** An actor that removes graphs today also needs `reclaim`. No
  existing grant gains authority. The permission is checked again when an
  accepted removal is recovered, and policy cannot change while a deployment is
  outstanding. A removal accepted before the upgrade by an actor without
  `reclaim` is therefore finished with the earlier release. The breaking note
  says so.
- **Storage.** No format changes. An older build can still open the root.
- **Reverting** drops a request field and a refusal. It strands no data.

## Alternatives

- **Do nothing and rely on the plan.** Planning is optional, and its answer can
  be out of date by the time of the apply.
- **Accept `--yes`.** It matches the other destructive commands. It would also
  pass in the stale-source case, where the caller agreed to remove one graph and
  the apply removes two. Those commands name their target in the command itself;
  here the target is computed, so the consent has to name it.
- **Bind the apply to a plan** by its ledger CAS. This is stronger: it refuses
  after any deployment in between. It also refuses for unrelated ones, forces two
  steps on every deployment, and does not show that the caller read the plan. The
  exact next sequence in a deployment ID already gives most of it to a caller
  that fixes the ID when it plans. It can be added later without changing this
  rule.
- **Name the root instead of the ID.** An ID that was removed and declared again
  has a new root, so an ID could match a newer graph. The window is one plan to
  one apply, and the cost is a long opaque path in every command.
- **Retire first, delete later.** A grace period would make the mistake
  recoverable, as deleting a whole managed cluster is (ADR 0061). It needs a
  retired state in the ledger, a way back, and an owner for the later deletion.
  That is a separate feature, and it would still need this consent.
- **A marker in `cluster.yaml`,** such as `removed: [billing]`. It is reviewable
  in Git, but it stays after the removal and becomes a standing consent.
- **A persisted approval**, as ADR 0004 had. The server runtime decision removed
  that machinery. Names in the request need no stored record.

## Evidence and tests

Extend the existing owners:

| Owner | What it proves |
|---|---|
| `omnigraph-cluster` `deployment/tests.rs`, `graph_removal_deletes_exact_managed_root_and_retains_peers` | Unnamed, extra and exact names; a refusal leaves the ledger and the root byte for byte as they were; a graph added after the source was written is refused by name |
| `omnigraph-cluster` failpoints | Recovery finishes an accepted removal without names |
| `omnigraph-server` `boot_settings.rs`, beside `deletion_of_missing_registry_entry_refuses_before_effects` | 409 with both lists and no effects; affected graphs keep serving; a caller with `schema_apply` and no `reclaim` is refused, and so is one with `reclaim` and no `schema_apply` |
| `omnigraph-cli` `cluster_e2e_declared_graph_removal_deletes_owned_storage`, and the live removal inside `live_apply_changes_schema_queries_and_adds_graph_without_restart` | The flag at both doors, the plan text, and `--yes` alone refusing |
| `omnigraph-cli` `managed/tests.rs` | `--remove-graph` with `--plan` sends the names, and a mismatch is reported as a refusal without effects |
| Server OpenAPI test | The new field and error code |

Tests that remove a graph today add the flag. That is the behavior this RFC
changes, not a weakened check.

## Rollout

1. **Plan output.** The text plan states the root and the loss. Additive, and it
   can ship at once.
2. **Names.** The check, the CLI flag, the HTTP field and the new contract
   number in one pull request, with the user guides, the agent skill and a
   breaking note. It updates `reclaim:3`, the support boundary above and the
   control-plane guide, and deletes `G17`.
3. **Permission.** Require `reclaim` too and name it in the access report, with
   its own breaking note. The code does not depend on step 2, but both ship in
   one release so that one contract number covers them.

The managed service is updated between the release of steps 2 and 3 and the
upgrade of the servers it manages.

`implementation` becomes `in-progress` with step 1 and `complete` with the
last of the three.

## Unresolved questions

- **`reclaim` as well as `schema_apply`, or instead of it?** This RFC proposes
  both, so that no existing grant widens. The cost is that an account meant only
  to retire graphs must also be allowed to change their schemas. Replacing
  `schema_apply` avoids that and needs every `reclaim` grant reviewed.

## Decision log

- 2026-12-29: drafted.
- 2026-12-29: settled the managed path. The caller names removals there too, and
  the managed service is updated before the servers.
