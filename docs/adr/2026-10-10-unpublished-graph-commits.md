# ADR: Unpublished graph commits

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-10-10, as an RFC
- **Outcome:** accepted and shipped. Two of the tests it asked for were not
  written.

## Context

An agent could already propose a change by creating a branch, writing to it,
inspecting it, merging it and deleting it. For a single write that is many
steps. The wish was to keep the complete result of one write, readable by its
commit id but invisible on every branch, and later publish exactly what was
inspected, or throw it away, without running the write again. A served
benchmark also wanted to repeat a write against an unchanged branch and inspect
each result afterwards.

## Decision

- `as commit` on a mutation declaration, or after the target of a branch merge,
  stores the result as an unpublished commit, a proposal. It is refused on a
  read-only declaration. A stored query keeps its clause, and request settings
  cannot change it.
- A write that changes nothing returns no commit and makes no proposal.
- A write that changes something returns its usual receipt and a commit marked
  `published: false`. Reading that commit as a snapshot shows the target's
  captured state plus the write, under the proposal's own schema and pins.
- `commit publish "<id>"` installs that exact result on its recorded target
  branch, if the branch still has the captured head and is the same branch, not
  one deleted and created again. The commit keeps its id and content. One
  ordinary `__manifest` publication makes it visible, and no table change runs
  again. A moved head gives HTTP 412 with the current head. Publishing an id
  that is already published returns that result and never makes a second
  commit.
- `commit drop "<id>"` makes the proposal unreachable. A published commit cannot
  be dropped (409). A second drop answers 404, because nothing records the
  first one.
- A proposal is a detached version of the target branch's `__manifest`, with
  the complete result rows, the schema and the recipe for its later
  publication. An engine-owned Lance tag, `unpublished_<id>`, is the only way to
  find it, and it is created only if absent. A merge proposal holds its inputs
  with the existing merge-input tags.
- There is no time limit. A proposal lives while its target has the same head
  and has not been deleted. When the head has provably moved past it, or the
  branch was deleted, it expires and cannot be published. When the evidence is
  incomplete, the proposal is kept and operations on it are refused. `cleanup`
  keeps live proposals' data and releases the tags of expired ones.
- New policy actions, `commit_publish` and `commit_drop`, apply to the recorded
  target branch. Creating a proposal needs the usual write or merge permission,
  and reading one needs read. This is a voluntary review step, not an approval
  boundary: anyone who may write can skip `as commit`.
- The HTTP API gains a publish route, a drop route, a listing of a branch's
  proposals and an `as_commit` option on merge, which cannot be combined with
  deleting the source branch. The CLI gets matching commands.
- After an unclear storage answer, creation and publication read back their
  exact attempt. If that read fails too, the outcome is unknown. Drop releases
  the held inputs first and then deletes the tag, so a retried drop can finish.
- A proposal acknowledges that the snapshot is stored, not that a branch
  changed. The rule that unpublished effects stay unreachable is widened only
  for proposals asked for this way.
- A new storage stamp makes older binaries refuse the graph before they write
  or clean up, because they would treat the new tags as user tags.

## Alternatives

- **A named branch per proposal.** The strongest baseline: it allows many writes
  and merges. A proposal trades extra storage logic for fewer steps for one
  write. No speed advantage was claimed.
- **A hidden branch.** It needs hidden discovery, policy and lifetime rules.
  Deferred until several writes per proposal are needed.
- **Publish, then reset.** Readers would see the write in between.
- **Skip the catalog write.** Nothing could be read back by id.
- **Mark a linear catalog version as unpublished.** Every branch reader would
  have to skip such versions.
- **Keep proposals after the head moves.** It changes the short-lived contract
  and needs its own retention rules.
- **Record drops.** It adds a revocation record and a reclamation protocol.

## Consequences

- Dropping or expiring a proposal does not free its storage on an idle branch.
  The detached `__manifest` versions are not pruned (#644).
- A proposal records who wrote it and when, not who published it. An approval
  trail must be kept elsewhere.
- Publication changes the proposal's physical catalog version, so callers
  identify it by commit id.
- Across two writing processes, a drop and a publish are not fenced against
  each other.
- Reverting needs every proposal published or dropped, then export and rebuild.

### Left out

- `as commit` for loads and schema apply, and proposals in the `snapshot`
  command.
- Hidden branches. Unattached graph branches later served chained writes
  without one.
- Enforced approval roles, and immediate reclamation after a drop.
- A test that a proposal keeps its commit id when the target's history buffer
  is released, or after a metadata-only publication
  (#1756).
- Tests of proposal expiry across branch deletion and `cleanup`, and proposal
  operations in the deterministic simulation (#1756).
