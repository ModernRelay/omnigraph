---
rfc: "2026-12-23-lazy-branch-creation"
title: "Lazy branch creation"
track: maintainer
status: draft
implementation: in-progress
authors:
  - azimafroozeh
created: 2026-12-23
updated: 2026-12-24
discussion: null
supersedes: []
superseded_by: []
blocked_on: []
---

# RFC: Lazy branch creation

> A term set in ***bold italics*** is being defined at that exact spot.

## Summary

A branch other than `main` exists only after a `branch create`, or after a
`load` that names a ***base***, the branch a new branch starts from. A
mutation can say where its branch stands with a ***named head***, the
contract's term for "only if the head is still commit X": `--if-commit` on
the CLI, the `Omnigraph-If-Graph-Commit` header over HTTP, `if_graph_commit`
in MCP. It is compared with the branch's ***effective head***, the commit a
read of the branch returns: its own newest commit, or the head it started
from while it has published none. A mutation cannot create its branch. A
caller that works on one branch per task therefore creates the branch in one
request and writes in the next, and a branch it opens and never writes to is
still created, stored and deleted.

***Lazy branch creation*** creates a branch with the first write request
that names it and its base, and with no request of its own. Nothing is
deferred: the engine never accepts a create and holds it. A `load` does this
today. This RFC extends lazy branch creation to a mutation, and lets a named
head cover the create. `mutate --from <base>` creates a missing target branch
at the base's head and then runs the mutation on it, which is the option
`load` has. With a named head beside the base, a branch that does not exist
counts as the unwritten branch it would be: it is created only while the
base's effective head is the named commit, and it starts at that commit. A
branch that exists must stand at the named commit, as today.

One request shape then serves every write of a caller that holds the grant to
create branches. The first write names the commit the caller read on the
base. Each later write names the commit of the answer before it, or the
commit it named when that answer has no commit. If the base moved since that
read, the first write is refused and nothing is created. The caller reads the
base again, or sends today's two requests, which start the branch at the
older commit. Every ***door***, the contract's word for a way in (the
embedded engine, the CLI, and the HTTP server with its MCP tools), takes the
base and applies the same rules.

Unchanged: `branch create`, which still creates in its own request, and what
a create writes; a mutation with no base, which still refuses a missing
branch; `load --from`; the named head on a branch that exists; GQ syntax. A
caller that names a base on its first write and never calls `branch create`
stores nothing for the branch before that write. A branch that is written
costs today's create and write, and one open of the missing branch before
them. From a base other than `main`, that open can also cost the create one
more read of the base, as it does today for a refused write followed by
`branch create`.

Contract: keeps `E2`, `E4`, `branch:1`, `D4`; changes `write:3`, `E6`, `G7`,
`branch+branch` and the two-step list of Kinds (`D14`)
([the contract](../dev/contract.md#citing); the sentences are in
[Contract statements](#contract-statements)).

## Motivation

The work this engine is tuned for gives each task its own branch, and its
most common write is a small commit on that branch
([the work](../dev/workload.md), Coordinate and Author). Today's contract
makes the first of those writes harder than the rest in three ways.

**The first write is two requests.** Nothing joins two requests except a
named head (`write:3`). The exact recipe today is
`branch create <name> --from-commit <id>`, then `mutate --if-commit <id>` on
the new branch. It is correct. It is two round trips for one intent, which
for an agent is two tool calls, and the caller composes it.

**The option exists on one write and not on the other.** `load --from <base>`
creates a missing target branch. `mutate` has no such option, and the work
calls its small attributed commits "the most common write". `load` in turn
has no named head.

**A branch opened and never written is paid for in full.** A caller that
opens its branch when a task starts, before it knows whether the task writes,
pays a create and later a delete for a branch that adds nothing to the graph.
The storage-cost golden records a branch create as 13 GETs, 4 LISTs and 10
PUTs, and a branch delete as 26 GETs, 5 LISTs and 4 PUTs
(`crates/omnigraph-dst/cost_table.txt`, the rows `BranchCreate` and
`BranchDelete`). A create also takes the schema gate's exclusive side, so
writers on every branch of the process wait for it
([writes](../dev/writes.md)). How often callers do this is not measured. For
a branch that is written this RFC removes no storage request, so the work's
starting hypothesis, "Creating and discarding a branch costs about what a
small commit costs", is where it was.

This needs an RFC: it adds a CLI, HTTP and MCP contract and an engine entry
point that composes two write protocols, and it changes contract statements.

## User and operational behavior

A mutation says where its branch stands. Rows are the state of the target
branch. Columns are what the request names. A failed named head is the code
`precondition_failed` (412) with the detail `precondition_failure`; the cells
name the detail.

| Target branch | base | base and named head | named head, as today | neither, as today |
|---|---|---|---|---|
| missing; the base's effective head is the named commit | created at the base's head; the write runs | created at that commit; the write runs | `not_found` (404) | `not_found` (404) |
| missing; the base's effective head is another commit | created at the base's head; the write runs | `precondition_failure`: `expected` the named commit, `actual` the base's head, `branch` the base; nothing is created | `not_found` (404) | `not_found` (404) |
| exists; its effective head is the named commit | the write runs | the write runs | the write runs | the write runs |
| exists; its effective head is another commit | the write runs; the base is not compared | `precondition_failure` with the branch's head | `precondition_failure` | the write runs |
| ***not ready***: registered on `main` with no tree, the state an interrupted create leaves | `branch_not_ready` | `branch_not_ready` | `branch_not_ready` | `branch_not_ready` |
| ***retirement pending***: a delete was interrupted after it ended the tree | `branch_deleted` | `branch_deleted` | `branch_deleted` | `branch_deleted` |

- **Every door takes the base.** On the CLI,
  `omnigraph mutate <name> --query q.gq --branch review --from main
  --if-commit <id>` for an ad hoc mutation, and
  `omnigraph mutate <name> --branch review --from main --if-commit <id>` for
  a stored one. Exit codes are unchanged: 4 for a named head that did not
  hold with no earlier effect, 2 when an earlier step of the request left an
  effect. Over HTTP the four mutation routes take `from` in the body:
  `POST /graphs/{graph_id}/mutate`, `/mutate/if-graph-commit`,
  `/queries/{query_name}` and `/queries/{query_name}/if-graph-commit`. The
  named head stays a header on the two conditional routes. In MCP, `mutate`
  takes `from` beside `if_graph_commit`. Embedded, one new `Session` entry
  point takes the base.
- **The answer says what happened.** A mutation's answer gains
  `base_branch`, the base the request named or `null`, echoed even when the
  branch existed, and `branch_created`. They are the names a load's report
  uses, and the answer always carries both. The answer to a statement sent
  through `mutate` carries neither: its effect stays in `outcome`. A failed
  named head gains `branch`, the branch whose head is `actual`: the target
  when it exists, the base when the target is missing. So a caller knows
  which branch to read again.
- **The head compared is the target's when the target exists and the base's
  when it is missing.** A base that has not been written since its own create
  is compared by the commit a read of it returns. With a named head, a name
  another branch holds is refused, with that branch's head as `actual`. A
  retry after a lost answer is refused when the first attempt published a
  commit: the branch's head is now that commit, and `actual` names it. One
  order is fixed: the create compares the base before it tries the name. So
  when another request creates the target and the base also moves, both
  after this request's first open, the answer names the base.
- **Of two requests that name one missing branch, one base and one commit,
  one write lands.** The other answers `precondition_failure` with the
  first's commit. The request that created the branch can be the one that
  loses. Its failure then reports `effects: partial`, the CLI exits 2, and
  the branch holds the other request's commit. A request that lost the name
  and then the race left no effect, and exits 4.
- **A named head does not make every retry safe.** A branch another caller
  created at the same commit and has not written satisfies it; both callers
  hold the same data at that point, and only one write lands on that commit.
  A retry whose first attempt created the branch, after the branch was merged
  somewhere other than its base and deleted, creates the branch again with
  the write on it, since the base has not moved. Merged into its base, the
  base's head moved and the retry is refused. A mutation that stages nothing
  (it matched no row) publishes no commit, so its retry runs again. One that
  rewrites equal values publishes a commit (`G6`), and its retry is refused.
- **The base alone has no check.** It is `load`'s contract with one
  difference, that a create that loses the name goes on: a missing branch is
  created at the base's head, and a branch that exists is written as it is.
  A retry writes twice, and a write to a branch someone deleted creates it
  again with that one write in it. A caller that names the base on every
  write names the head too.
- **The create and the write are two steps.** They are not all-or-nothing
  together, as a load onto a new branch is not (`D14`). If the write fails
  after the create, the branch stays. A typed refusal then reports
  `effects: partial`, and an opaque failure reports `unknown`, as after a
  load's fork. The same request sent again runs on that branch. A mutation
  that stages nothing still creates the branch: its answer has
  `branch_created: true` and no commit. So does a mutation that does not
  typecheck: the attempt checks it on its branch, after the create, and its
  refusal follows the create. The create runs at most once in a request.
- **Some requests are refused before any effect.** A base on a statement
  sent through `mutate` (`branch …`, `commit …`, `load csv`), on a read
  declaration, on a write `as commit` or `as unattached branch`, on a stored
  read, or equal to a target other than `main`. Each answers `bad_request`
  (400), as a stored mutation that names a snapshot does, and the CLI refuses
  a statement with a base as it refuses one with `--if-commit` today. When
  the target is missing: a base that does not exist is `not_found` naming the
  base, and every refusal `branch create <target> --from <base>` has today
  applies,
  among them a name above or below a live branch's, such as `team/a/x`
  beside `team/a` (`branch_exists`), an export in progress, and a schema
  state that does not validate. When the target exists the base is not read,
  as a load does not read it. Its name is still checked, as beside `main`.
- **With target `main` the base is ignored at every door.** No equality
  refusal and no `branch_create` check, as a load ignores a base beside
  `main`. The route refusals above still apply, and `base_branch` echoes the
  base, as a load's report does. One check remains: a base whose name no
  branch can have is refused, as a load refuses it.
- **A branch that is not ready or pending retirement is not missing.** A
  not-ready branch answers `branch_not_ready` to every request until
  `branch delete` removes it, and the same request then creates it. A
  retirement-pending branch answers `branch_deleted` until the next
  `branch delete` finishes it. A target deleted under an attempt that had
  opened it answers `not_found` from a later open, which cannot say that the
  request had no effect, so the create does not run for it. The same request
  sent again is a first write to a missing branch. A branch deleted between
  this request's create and its restart answers what that open answers,
  marked as following the create, and the create does not run again.
- **A missing branch with no base stays refused.** `not_found`, HTTP 404: a
  missing branch can be a typo, so it must not become a fork that holds the
  data. Over HTTP and MCP the mutation handlers end this 404 with "; pass
  `from` to create it", the hint a load's has. The direct CLI says `--from`.
  The engine's error and the 404 of a missing base are unchanged.
- **Naming a base needs the grant to create.** A request that names a base
  and a target other than `main` needs `change` on the target, as today, and
  `branch_create` from the base to the target, whether or not the branch
  exists. Every door asks both before the first effect: the HTTP handler
  before admission, the engine before its first attempt. A load asks
  `branch_create` only when it would fork, which it knows because it looks
  first. Here the rule is on the request: the same request needs the same
  grants whatever the branch's state at that instant, and a look can be stale
  by the time of the open. A caller without the grant leaves the base off: on
  a branch that exists the named head alone is the same check.
- **Under `--claim` a direct command reads the branch list first.** A direct
  mutation that names a base claims `main` when it will create its branch,
  where the branch's row is published, and the target otherwise, as
  `claim_for_load` does. Four checks come before the claim: the route
  refusals above, a base equal to the target, a base that does not exist,
  and both grants, as `load_claim_branch` asks a load's grants. A refusal the
  create itself makes follows the claim, as a load's does: a name the create
  cannot take, an export in progress, a schema state that does not validate,
  and a named head the base does not hold. The command then reports
  `effects: partial` and exits 2. This is the one path that looks.
- **For operators, the create inside a mutation is today's create.** It
  takes the schema gate's exclusive side, and creates contend for a version
  on `main`. Both costs now fall inside a write call, for the first write of
  a branch. A first write refused for a moved base takes the gate too: the
  comparison is made under it.

## Design

Checked against `ModernRelay/omnigraph` at `5524173e` on 2026-12-23; every
file the body names is of that version. Lance is unchanged: the create is
today's `branch create`, the same row on `main`, native ref and shallow
clone.

### Sequence

A mutation attempt opens the target branch, captures its view and compares
the named head with that view's effective head (`mutate_one_attempt` in
`crates/omnigraph/src/exec/mutation.rs`). The head is checked again at
publication, under the branch's gates (`write:3`). With a base:

1. The write route is resolved and `change` is checked on the target, as
   today. A base with a route other than an ordinary publish is refused.
   With target `main` the base is ignored from here on. Otherwise a base
   equal to the target is refused, and `branch_create` from the base to the
   target is checked.
2. The first attempt runs. If its open succeeds, the request is today's
   mutation and the base is not read.
3. If the open fails because the branch does not exist, the create runs as
   its own operation, and the attempts start again on the new branch. The
   create runs at most once in a request. If the branch is gone again when
   the attempts restart, the request returns that open's error, marked as
   following the create.
4. An error after a create that registered the branch is marked as following
   an earlier publication, as a load's is (`after_earlier_publication`), so a
   typed refusal reports `effects: partial`. After a lost name nothing is
   marked: the request left no effect.

The create cannot run inside an attempt. An attempt prepares with no gate,
"every acquisition in between returns an error"
(`crates/omnigraph/src/db/write_queue.rs`), and branch creation takes the
schema gate's exclusive side. So it runs between attempts, under its own
gates.

The create follows a failed open, not a look. `load` looks first: it reads
the branch list on every load that names a base and a branch other than
`main` (`load_destination_missing`, `crates/omnigraph/src/loader/mod.rs`).
That look sends no request in a process that holds `main`'s writer epoch, as
the serving process does, and one probe of `main` otherwise. Here no look is
needed: the open is the authority on whether the branch exists, and a look
can be stale by the time of the open. A write whose branch exists reads
nothing more than it reads today, except a direct command under `--claim`.
The price is on the path that creates: one open of a branch that does not
exist, before the create. That open has one side cost. A handle keeps the
view of one branch besides the branch it is bound to, and the open of
another branch discards it (`validated_cached_coordinator`,
`crates/omnigraph/src/db/omnigraph.rs`). When that view was the base's, the
create reads the base again. A handle bound to `main` creates from `main`
with no such read, and a refused write followed by `branch create` costs the
same today.

### The create

- **With no named head** it is `branch_create_from_as` on the base: a start
  at the base's head.
- **With a named head** the same start takes the head it expects, a change
  in `crates/omnigraph/src/db/omnigraph.rs`. Under the create's gates it
  captures the base, compares the capture's effective head with the named
  commit, and refuses a mismatch before any effect as `precondition_failure`
  naming the base. The direct CLI reports that refusal as a failed named
  head: exit 4, `effects: none`. On a match it creates the branch as a head
  start does today.
- **The comparison holds in one process.** The create holds the schema
  gate's exclusive side and the gates of both branches, so no writer of the
  process moves the base between the comparison and the row. Two writing
  processes are outside the documented support boundary: branch creation is
  "safe from one only" (`G2`). There the ***fork point***, the version of
  the base a new branch starts from, can move for a base of `main`: a start
  from `main` forks from "the version of main each attempt loads"
  (`ForkPoint::MainAtAttempt`, `crates/omnigraph-catalog/src/lib.rs`), so
  another process's commit on `main` in that window gives a branch at the
  newer head. The write's own named head then fails, typed, with
  `effects: partial`. A start from another branch is fixed at the captured
  version today.
- **A create that loses the name goes on.** A create that answers
  `BranchExists` with the target itself as the live name lost it to another
  creator. The mutation goes on: with a named head the head decides, and with
  the base alone the branch is one that exists. Any other `BranchExists` is
  an overlapping name and is returned. A create refused for its base's head
  has not tried the name.
- **One seam follows the create.** A ***seam***, a named point where a test
  stops or fails an operation, sits after the create:
  `mutation.post_branch_create_pre_stage`, the twin of
  `load.post_branch_create_pre_stage`.

### Entry point

`crates/omnigraph/tests/forbidden_apis.rs` lists every engine entry point
that writes, each under its protocol. The seven mutation entry points are
`MUTATION_V9`. The loader's entry points that may create a branch are
`Composed("optional branch create, then Load v9")`. The base enters by one
new `Session` entry point, registered as
`Composed("optional branch create, then Mutation v9")`. A door calls it only
when the request names a base, and the seven are unchanged, so a mutation
with no base runs the code it runs today.

### Wire shapes

- `ChangeRequest` and `InvokeStoredQueryRequest` gain `from`, the name
  `IngestRequest` uses, omitted from the body when absent.
- `ChangeOutput` gains `base_branch` and `branch_created`, the names
  `LoadReportOutput` uses. A mutation's answer always carries both, and a
  statement's answer omits both; a reader defaults them when absent.
  `MutationReceipt` gains the same two facts.
- `PreconditionFailureOutput` gains `branch`, defaulted when absent. The
  engine's error carries the branch today.
- `MutateArguments` gains `from`.
- The GQT `--- mutate` header gains `from: <base>` and `if_commit: $name`,
  where `$name` is a commit bound by `--- bind commit $name`. No case can
  state a mutation with a named head today.

### Contract statements

The pull request that implements the behaviour changes these in
`docs/dev/contract.md`:

- **Kinds.** A third two-step operation: `mutate`, or `query invoke` of a
  stored mutation, with a base onto a branch that does not exist yet is
  `branch`, then `write` `D14`.
- **`D14`.** "A load or a mutation onto a new branch is two steps." The
  decision stays open.
- **`write:3`.** On a branch that does not exist yet, a write that names a
  base and a head creates the branch only if that commit is the base's head
  when the create registers it `G2`. The branch starts there, and the write
  then applies under the first sentence.
- **`E6`.** A mutation that names a base and a target other than `main`
  needs the creation grant a load that would fork needs, whether or not it
  forks.
- **`G7`.** A write that names a base and a head is safe to send again
  unless its branch was deleted after its commit reached a branch other than
  its base, by a merge elsewhere or by a branch started from it. The second
  send then creates the branch again and applies.
- **`branch+branch`.** A mutation whose create loses the name to another
  creator is not refused for it: it goes on as a write to a branch that
  exists. Its create compares a named head with the base first, so a base
  that also moved refuses the mutation, naming the base.

`D4` is kept and made no easier to reach. The condition stays the whole head,
and it now also covers the base of a branch that does not exist yet: any
commit on the base in between refuses the first write.

## Invariants

Against [the architectural invariants](../dev/invariants.md):

- **2 and 4, one publication.** The mutation's graph change is one
  `__manifest` publication, as today. The create is a branch registration
  on `main`, a separate step that changes a name and no data.
- **3, one coherent view.** The named head is compared on the attempt's view
  and again at publication. For a missing branch it is compared with the
  capture the branch is created from, under the create's gates.
- **5, crash convergence.** No new durable state. A crash after the create
  leaves the branch, which a `branch create` with nothing after it leaves
  today. A crash inside the create leaves the not-ready row that
  `branch delete` removes, as today.
- **8, integrity failures are loud.** A missing branch with no base is
  still refused. With a named head, a taken name at another commit is a typed
  `precondition_failure`. With the base alone it is written, as a load writes
  a branch that exists.
- **9, typed semantics.** The base is an address of the request, as `branch`
  and a load's `from` are. It selects no write mode and changes no plan.
- **10, trust.** The new entry point applies `change` and `branch_create`
  itself, so embedded and direct CLI writers do not bypass them, and every
  door applies the same two checks.
- **11, bounded.** A mutation with no base, and a write whose branch
  exists, read and write what they do today. The create runs at most once in
  a request.
- **12, one source of truth.** No new record. A branch exists exactly when
  `main` holds its row.
- **13, evidence.** Below. The cost claim is a row of the checked-in golden.

Deny-list. The item "process-local locks presented as distributed writer
fencing": the create's gates stay process-local, and the support boundary
"Branch creation/deletion and cleanup require a single writing process"
covers a create inside a mutation as it covers `branch create`. The item
"silent retries, partial results, swallowed errors, or acknowledgement before
durable graph visibility": the restart after the create happens once and
shows as `branch_created`, a lost name shows as `branch_created: false`, and
the answer follows the write's publication. No invariant is weakened.

## Compatibility and reversibility

- **Nothing stored changes.** No format, stamp or record changes. A branch a
  mutation created is an ordinary branch.
- **An older server refuses the new field, and the HTTP contract version does
  not move.** `from` is an optional request field. An older server refuses a
  body that carries it and writes nothing. A newer client that names no base
  sends today's body. An older client ignores the answer's two new fields
  and the `branch` of a failed named head. A newer client reads an older
  server's answer with all three at their defaults. The field needs no route
  of its own: a server that ignored it would refuse a missing branch, and
  would write a branch that exists without the creation check the field
  brings. Request bodies reject unknown fields, so no supported server
  ignores it.
- **The mutation routes gain the answers of a create.** The four routes can
  now answer what `branch create` answers: `branch_exists` (409), the export
  refusal, a base that is not found (404), and for a base other than `main`
  the refusals of a fixed start. Their OpenAPI responses gain them.
- **An older MCP server refuses the new argument.** The `mutate` tool schema
  gains an optional argument, and an older server refuses a call that carries
  it, as it refuses every unknown argument. Clients refresh cached tool
  schemas after a server upgrade, as the MCP guide asks today.
- **The CLI gains one flag.** Exit codes are unchanged.
- **No existing grant changes meaning.** No mutation names a base today. A
  caller that names one beside a target other than `main` needs
  `branch_create`.
- **Ten texts change.** They say a failed named head wrote nothing: the doc
  comments of the code `precondition_failed` and of its detail, the OpenAPI
  descriptions of the two conditional routes, the conditional-mutation,
  server and MCP guides, the `mutate` tool description, the MCP server
  instructions, and the Named line of `write:3`. With a base that holds for
  the write only: the branch may have been created. Phase 2 rewrites each.
- **Reverting removes four things.** The flag, the field, the argument and
  the entry point. Nothing stored depends on them.

## Alternatives

| Alternative | Reason not selected |
|---|---|
| Do nothing: `branch create <name> --from-commit <id>`, then `mutate --if-commit <id>` | The design without the new entry point. It is exact today, so the case for this RFC is cost and not correctness: two requests per first write, and a stored branch, a delete, and one wait of every writer while the create holds the schema gate's exclusive side, for every caller that creates first and then writes nothing. It also starts a branch at a commit the base has moved past, which this design refuses |
| A clause on the write, `as new branch from <base>` | A new keyword. The first write and the later writes of one caller become two declarations. A retry after a create that published nothing is refused there and runs here. After a published write both refuse, and here `actual` is a commit the caller can read |
| A keyword on `branch create` that defers the create | A GQ statement is one request ("Statements: one per file", `crates/omnigraph-compiler/src/query/query.pest`). The HTTP API has no session and a direct CLI command is one process, so a create that writes nothing has no place to keep its branch |
| Publish an unattached series under a name | `as unattached branch` writes with no create, but its snapshots are never published, and [the decision](../adr/2026-10-11-unattached-graph-branches.md) left "Publishing or merging an unattached series" to an RFC of its own |
| `--from-commit <id>` on `mutate`, implying the named head | One flag, but it would check on `mutate` what it only selects on `branch create` |
| A create that writes only the row, with the tree deferred to the first write | [The decision](../adr/2026-11-19-branch-row-in-the-catalog.md) left it out: "Deferring tree creation until the first write would introduce a race between that write and deletion." It also keeps one publication on `main` per create and a delete per abandoned branch. The two stack: that one would make every create cheaper, this one removes the create nobody writes to |
| A missing branch started at an older commit of the base, when the named head is no longer the base's head | A caller on a busy base never loses. But the start proves the commit is retained under the schema gate's exclusive side, its creation grant is asked on the branch that wrote the commit, and a branch merged and deleted between two attempts is created again with the write applied a second time. It can be added later without breaking a caller |
| A fork point fixed at the captured version when the base is `main`, as a start at a commit has | The design with one mechanism more. Its only failing scenario is a second process that commits on `main` between the comparison and the row, which is outside the documented support boundary. Inside the boundary the create's gates hold the base still. It would add a path in the catalog and the refusals of a fixed start (a schema changed since the capture, a cleanup release in preparation) to a start from `main` |
| Create at the base's head with no comparison, and let the write's own named head decide | The design without phase 1. When the base moved since the caller's read, which is inside the support boundary, each such request leaves an unwritten branch and a `precondition_failure` with `effects: partial`. Here it creates nothing |
| Look first, as `load` does | The look sends no request in a process that holds `main`'s writer epoch and one probe of `main` otherwise, on every write that names a base. It buys nothing: the open is the authority on whether the branch exists, and the look can be stale by the time of the open |
| Ask `branch_create` only when the branch is missing, as a load does | The grant a request needs would then depend on whether the branch exists at that instant, which a look answers and the open may contradict. Asked of the request, the same request needs the same grants at every door and at every moment |
| Return `branch_exists` when a create with no named head loses the name | It makes a race visible, and it makes two requests sent together differ from the same two sent a second apart, where the second writes a branch that exists |

Precedent audit. In the repository: `load --from` is the same composed
protocol, with the same two steps, the same `base_branch` and
`branch_created` in its report and the same claim on `main`. This RFC
diverges from it in five places, each stated above: the create follows a
failed open and not a look; every door asks the creation grant of every
request that names a base and a target other than `main`, where a load asks
it only when it would fork; a named head covers the create; a create that
loses the name to another creator goes on, where a load returns
`branch_exists`; and a base equal to its target is refused, where a load
whose target exists does not read its base. Such a base can create nothing,
so the request is refused as a mistake before it runs. The named head is
`write:3`. Outside it: Git's `push --force-with-lease=<refname>:<expect>` is
the same compare-and-swap on a ref, and its create case is an empty
`<expect>`, "the named ref must not already exist" (`git-push(1)`). Here the
expected value for a missing branch is the base's head, because a branch
starts from a commit of the graph and not from the writer's own history.

## Evidence and tests

Following [the testing map](../dev/testing.md). A behavior visible in rows,
counts or errors is a GQT case; a Rust test names the reason the format
cannot express it.

- **GQT (`crates/omnigraph-gqt/cases/`), with the two header arguments
  documented in `crates/omnigraph-gqt/FORMAT.md`:** every cell of the table
  above; a base that has not been written since its create; the same request
  twice, with a mutation that publishes and with one that stages nothing;
  each refusal before any effect; a base beside `main`; a branch written,
  deleted and written again with the base alone, and refused with the named
  head; a failed write after the create, then the same request succeeding; a
  not-ready target before and after `branch delete`; a retirement-pending
  target; a fault at the seam after the create, a create whose publication
  is in doubt or whose acknowledgement is lost, and a write in doubt after
  the create, each followed by the same request, on the host that runs
  `--- seam`; the same request after its branch was merged and deleted; a
  mutation with a base on a branch that exists and the same
  mutation without one, under equal `--- expect requests` lines, on the host
  that runs them.
- **Engine (`crates/omnigraph/tests/`):** two sessions that name one missing branch,
  one base and one commit, one write landing, and the creator losing while
  held at the seam after its create, in `failpoints.rs` (reason:
  concurrency; a session line of a concurrent block takes no base and no
  named head); the branch deleted between the create and the restart, with
  one create and that open's error (reason: one request held between two of
  its steps); `branch_create` denied with `change` allowed, on a branch that
  exists and on one that does not (reason: a policy file).
- **Server (`crates/omnigraph-server/tests/`):** `from` on the four routes;
  both grants asked at the handler; the two answer fields, absent on a
  statement's answer, and the `branch` of a failed named head; the hint on a
  mutation's 404; the responses the four routes gain, in the regenerated
  `openapi.json`; the MCP argument and its dispatch.
- **CLI (`crates/omnigraph-cli/tests/`):** the flag on both forms; a direct
  command with a base and a stale head on a missing branch exiting 4 with
  `branch` the base, and one whose write fails after its create exiting 2;
  the look, the refusals and the claim on `main` under `--claim`; the request
  a newer client sends, which carries `from` only when the command names a
  base, so an older server accepts every other mutation.
- **`forbidden_apis.rs`:** the new entry point's line.
- **Cost (`crates/omnigraph-dst/cost_table.txt`):** six new rows from one
  scenario run twice on a fresh handle. With a base: a mutation with no base
  on a missing branch, one that creates its branch, and the same one on the
  branch that exists. Without one: `branch create`, then the same two writes.

Acceptance: every test green; no existing line of the golden moves; the
creating row equals the refused row, the `branch create` row and the first
write after it added together, and the write with a base on a branch that
exists equals the second write after a `branch create`.

## Rollout

1. **The head start that names its head**, in `db`: a start at a branch's
   head takes the head it expects and compares it under its gates. No door
   reaches it, and nothing a user can observe changes.
2. **The mutation and the doors.** The entry point and its line in
   `forbidden_apis.rs`, the GQT arguments and cases, the CLI flag, the HTTP
   field, the `branch` of a failed named head and the routes' new responses,
   the MCP argument and tool descriptions, the contract statements, the texts
   that say a failed named head wrote nothing, the user and developer guides,
   the agent skill and a changelog note.

`implementation` moves to `in-progress` at phase 1 and to `complete` when
phase 2 ships.

## Unresolved questions

None that acceptance waits on.

## Decision log

- 2026-12-23: Created. The decisions, each with what it rejects:
  - **How a mutation creates its branch.** Two options that exist, a base
    and a named head, on one request. Rejected: a new clause on the write; a
    keyword on `branch create`.
  - **What a named head means for a missing branch.** The base's effective
    head, so a first write is refused when the base moved. Rejected: a start
    at an older commit of the base, which can be added later.
  - **Where the comparison is made.** Under the create's gates, followed by
    today's head start. Rejected: a fork point fixed at the captured
    version, whose only scenario is two writing processes.
  - **The base alone.** Created at the base's head, a branch that exists
    written as it is, as a load does. Rejected: comparing the base of a
    branch that exists with the one named; refusing a create that lost the
    name.
  - **When the create runs.** After the first attempt's open fails, between
    attempts, at most once. Rejected: inside the attempt, which takes no
    gate; after a look, which the open can contradict.
  - **Where the base enters.** One new entry point with its own protocol.
    Rejected: a parameter on the seven mutation entry points.
  - **The creation grant.** Asked at every door of every request that names
    a base and a target other than `main`. Rejected: asking only when the
    branch is missing, which makes the grant depend on the branch's state at
    that instant.
  - **Whose head a failed named head reports.** The detail names the branch.
    Rejected: leaving the caller to infer it.
- 2026-12-24: Implemented, both rollout steps in one pull request.
  `implementation` is `in-progress` and not `complete` while this RFC is a
  draft: `complete` follows the maintainer decision that accepts it. Three
  sentences are added: a first write refused for a moved base takes the
  create's gate; a mutation that does not typecheck still creates its
  branch; the seam joins the hunt's window list as one no workload crosses.
  Seven sentences of the body are superseded and rewritten:
  - **A lost name beside a moved base.** The guide and the contract line said
    a mutation that loses the name is never refused for it. The create
    compares the base before it tries the name, so when both happen after the
    request's first open, the request is refused naming the base. Both orders
    refuse or land safely; this one keeps the comparison where the decision
    of 2026-12-23 put it.
  - **A read declaration with a base.** The refusals before any effect did
    not list it. A read parses as a declaration that publishes to its branch,
    so it reached the create and was refused only by the attempt after it. It
    is refused with the other shapes, and under `--claim` before the claim.
  - **A target deleted under an attempt that had opened it.** The guide said
    it answers `branch_deleted`. It answers `not_found` from the open of the
    next attempt, and no create follows: only a request's first open can find
    the branch missing with no effect behind it.
  - **The cost rows.** Evidence listed three new rows, explained against the
    golden's `BranchCreate` row, which sums every create of another scenario.
    The scenario now also runs without a base, so the creating row is read
    against a `branch create` and a write measured on the same handle state.
  - **The seam's name.** Design said `mutate.post_branch_create_pre_stage`. It
    is `mutation.post_branch_create_pre_stage`: every seam a mutation crosses
    carries that family word, and the seam tooling selects by it.
  - **The head start's evidence.** Evidence listed an engine test of the head
    start that names its head, beside the branch-create tests. The start is
    reached only through the new entry point, which keeps that entry point
    the one new one, so its two outcomes are held by the GQT cells of the
    table.
  - **The older server's evidence.** Evidence listed a test beside
    `remote_if_commit_fails_closed_against_an_older_server`, which stops at
    contract discovery before any body is sent. The property is the request a
    newer client sends, and the test pins that.
- 2026-12-24: Review of the implementation. Three statements of the body are
  narrowed, with no change of behaviour:
  - **What precedes the claim.** The body said the refusals and both grants
    are checked before the claim. A direct command checks the route, the
    base's identity and existence, and the grants. A refusal the create
    itself makes follows the claim, as a load's does.
  - **A base beside `main` or beside a branch that exists.** The body said
    the base is ignored there, and not read. Its name is still checked at
    every door, as a load's is.
  - **The price of the creating path.** The body said one open of the missing
    branch. From a base other than `main` that open can cost the create one
    more read of the base.

  Evidence gains four cases: the same request after its branch was merged
  and deleted (`G7`), a create left in doubt, a create whose acknowledgement
  is lost, and a write in doubt after the create.
