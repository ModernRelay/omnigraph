---
rfc: "2026-12-25-waiting-on-change-feeds"
title: "Waiting on a branch change feed"
track: maintainer
status: draft
implementation: not-started
authors:
  - MR Engineering
created: 2026-12-25
updated: 2027-01-01
discussion: null
supersedes: []
superseded_by: []
blocked_on:
  - "Demonstrate bounded admission and cancellation under concurrent waits, including policy reload and writer takeover"
  - "Extend served cursor, pagination and refusal parity to schema changes, merges, policy changes and historical reads through the log publisher"
  - "Verify branch identity and commit capture from the same query cut under inherited heads, concurrent recreation, cleanup and policy changes"
  - "Bound cold history reads and cut construction as well as head checks, open handles and memory per waiter on local and remote stores"
  - "Verify deployment and graph continuity on every strict read and retry, including a served copy and a verified move"
---

# RFC: Waiting on a branch change feed

## Summary

A consumer installs state once and then reads what changed. Propose `changes baseline` and `changes read`. Both produce a durable cursor at completion. Waiting changes when a read returns. It creates no subscription and requires no new recovery procedure. A connector can already install a baseline and continue by cursor over [today's polling interface](../user/branching/changes.md). The guarded query handoff and server wait need transport changes.

Contract ([the contract](../dev/contract.md)). Targets E1–E7, read:1–2, read:5–7, read:11–12, write:2–3, write:5–7, read+reclaim and reclaim:1. A waiting read selects its answer at the final successful probe within the request. This needs an explicit timing rule alongside head at start in Definitions. It covers progress under existing filters. Waiting for a matching change in read:8 and G10 still requires a client loop. This draft proposes semantics for conditions over changed entities. The served language and durable write identity (G7) remain open. Keep G14 open for unordered limits and D10 for groups tied on their sort keys. No storage format or shipped behavior changes in this draft.

## Motivation

A reader that has installed a snapshot needs the first change after that exact cut. An idle service wants fewer empty requests. A scheduled job wants to finish as soon as it catches up. Both must survive a consumer restart, a branch merge and a storage rewrite without losing a delete. Exposing physical log entries would tie both to retention, writer takeover and the layout of grouped commits.

## User and operational behavior

### Proposed interface

| Consumer intent | CLI | HTTP |
|---|---|---|
| Install a projection | `changes baseline --out items.jsonl` | `POST /graphs/{graph_id}/changes/baseline` |
| Continue from durable progress | `changes read --cursor C` | `GET /graphs/{graph_id}/changes?cursor=C` |
| Deliver a single commit | `changes read --cursor C --max-commits 1` | `GET /graphs/{graph_id}/changes?cursor=C&max_commits=1` |
| Follow a branch query at head (B, K) | `changes read --branch feature --branch-id B --after K` | `GET /graphs/{graph_id}/changes?branch=feature&branch_id=B&after=K` |
| Start on the current branch after retained commit K | `changes read --after K --wait-ms 5000` | `GET /graphs/{graph_id}/changes?after=K&wait_ms=5000` |
| Establish a starting boundary | `changes read --start now` or `--start beginning` | The same route with `start=now` or `start=beginning` |
| Finish an incomplete page | The CLI follows pages automatically | The same route with `page_token=T` |

Require exactly one start selector. An accidentally missing checkpoint must fail before reading. An implicit start at the current head could lose the whole backlog. A commit id selects an exact historical boundary. A cursor additionally binds the branch lifetime and projection. Verify ancestry and access for `after` and begin strictly after that commit. Use `after` alone only to deliberately select history on the branch that exists when the call starts. A recreated branch can inherit the same commit. An id alone cannot prove continuity. An explicit `now` captures its initial boundary once and returns immediately so the caller can persist it before waiting. It cannot reconstruct a previous boundary after a lost reply.

Expose the [engine commit budget](../../crates/omnigraph/src/changes/model.rs) as a positive optional `max_commits` per page, independent of the number of entity changes and bytes. Count a resumed block and an empty filtered block each as one. Repeat the budget on every continuation. It is a scheduling choice outside cursor identity. With one, a caller can assemble at most one commit across pages and receive its durable cursor. Larger per-page budgets do not cap the total across pages. A strict single-commit caller must check that every fragment belongs to one commit before applying anything, including when an older server might ignore a parameter.

### Query handoff

A branch name can be reused and several branches can share a commit. A branch-head query therefore returns two facts about the rows it read, `branch_id` and `graph_commit_id`. Together they identify the observed head. The first is opaque and identifies a branch lifetime within a graph history. A copied history can share that identity. It stays stable through writes, compaction and writer takeover. The second names the exact commit. A query by historical snapshot alone makes no claim about a live branch. Never manufacture a branch identity from its name, the commit or a second head lookup.

1. Capture both fields with the query result. Install the complete projection and pair together. Refuse a handoff if either is unavailable. The proposed SDK takes the pair as a single value when following a query. Bind the intended feed filters to the local checkpoint before the first read. [Resuming the same prefix](#capturing-the-query-and-resuming-its-feed) can yield different page boundaries after another commit.
2. Read after the commit with the branch id as a precondition. Authorize the requested branch, then compare its lifetime and verify first-parent membership on the same captured cut. A newer head is expected. A different lifetime is a refusal even if it inherited the commit. On a wake revalidate the same lifetime. Never retry by dropping the precondition. Only `after` accepts this additional field. A cursor or page token already binds the lifetime and scope.
3. On terminal success replace the initial pair with the scoped cursor in the same transaction as the effects. Until then retry with the original pair and filters. On a restart a missing half of the pair is an invalid checkpoint. Never silently start at now. An arbitrary query may require recomputation on change. The pair alone does not prove a mapping from entity changes to result rows.

For a reproducible subset, give `limit` a total order with a stable tie-breaker. When selecting the group with the highest count, order by count and then by the full group key. [A different plan](#when-the-first-row-changes-without-a-commit) can change either an unordered result or the winner of a tie at the same commit. If the saved subset depends on the previous plan, rebuild it before resuming. An empty poll cannot detect that change.

This uses the same branch identity needed by conditional writes and retry admission in the [graph log proposal](2026-11-26-graph-writes-through-one-log.md#user-and-operational-behavior). A feed checks continuity and allows the head to advance. A fresh conditional write requires equality. An exact retry asks for the first answer within the original lifetime, even if the head has moved. None grants authority. Keep the feed's [existing lifetime check](../../crates/omnigraph/src/db/graph_coordinator.rs) behind the interface. Its opaque representation and the token format remain implementation details.

### Waiting

Allow a positive bounded `wait_ms` on a server read from a cursor or exact commit. Omission or zero means immediate. Reject unsupported durations and positive waits on a direct target, page continuation or start mode. The example requests up to five seconds. The duration affects scheduling only and stays outside cursor identity.

Return the ordinary result as soon as there is **any progress**, including an empty filtered commit. Return an ordinary caught-up result on expiry only after a successful final head check. A caller interested only in matching entities saves progress through empty blocks and repeats with the remaining time budget. This bounds server state on a busy branch with sparse matches. Measure `wait_ms` once from admission on a monotonic clock. Notifications never extend it. Set a separate finite request deadline. Reserve time for the final check by shortening the idle period when necessary. A ready notification cannot postpone expiry. Bound delivery separately once the server hands off the response. The [body timeout](../../crates/omnigraph-server/src/workload.rs) covers input collection and gives a bodyless GET no such bound. A timeout or failed check cannot certify an empty history. If the request deadline wins before [handoff](#wait-admission-and-cancellation), return an error without progress. An active probe still counts against admission until it exits.

## Design

### Identity and progress

Share the captured branch lifetime and commit reference across operations. Each operation adds only the evidence it consumes. These are logical types. They do not require changing the stored token format.

| Value | Contains | Check at use |
|---|---|---|
| Branch identity | Graph and history identity, normalized branch and its incarnation | Same lifetime, even if the current commit has changed |
| Observed head | Branch identity and effective commit id | Equality for a conditional write, first-parent membership for a feed start |
| Feed cursor | Branch identity, completed commit boundary and filter scope | Same scope and a retained continuation on that chain |
| Page token | Feed scope, fixed read cut, previous boundary and position inside the next block | Finish only this cut and block |
| Connector checkpoint | Selected source, projection definition and durable progress | Resume only the same source and mapping |

The [feed implementation](../../crates/omnigraph/src/changes/feed.rs) already validates the graph identity domain, genesis, branch, lifetime witness and filter digest together. Reuse the first four as the branch identity input. A fixed witness for main only works inside the graph and history context. A fork's first observed commit was authored on another branch. The branch id must come from the requested branch, never from the author of that commit. Capture the lifetime and effective commit together without constructing a full first-parent index for every query. The [existing SDK continuation](../../crates/omnigraph/src/changes/model.rs) already separates partial and complete results. Keep the [wire codecs](../../crates/omnigraph/src/changes/token.rs) separate and opaque.

A connector must distinguish the selected source from a common history prefix. [Shallow clones](../adr/2026-11-10-graph-shallow-clone.md) inherit that prefix and can then diverge. Bind the local checkpoint to the configured source and projection in the same transaction as its rows. Refuse a changed binding before delivering a block. A deliberate switch requires a fresh installation or a separately verified continuity decision. The source binding must survive endpoint changes for the same deployment and distinguish independently writable clones. A path in a local fixture detects a changed route only. It cannot detect a replacement at the same address. When deployment identity is unavailable the connector cannot promise detection of that replacement.

The [fingerprint path](../../crates/omnigraph/src/db/omnigraph/fingerprint/mod.rs) already obtains a branch identifier and effective commit from one coordinator. Reuse that capture in query execution. A second fingerprint request can race a replacement and adds unnecessary work. The [catalog lifetime](../../crates/omnigraph-catalog/src/branch_detail.rs) and [feed witness](../../crates/omnigraph/src/db/graph_coordinator.rs) encode the same native identifier differently on a registered fork. Derive each representation from the captured identifier. Never compare the encoded strings across interfaces.

Treat main, a registered named branch and a named branch with no reliable lifetime separately. Main cannot be recreated within a history. For a named branch with an empty native version mapping, [lifetime lookup](../../crates/omnigraph-catalog/src/branch_detail.rs) returns no identifier. Preserve ordinary queries and refuse a continuity-dependent handoff in that case. Never interpret absence alone as main. Verify these cases independently of the graph commit, including a fork before its first write.

For managed targets, persist the [configured control plane, organization, cluster and cluster incarnation](../../crates/omnigraph-config/src/lib.rs) with the graph selection on each side. Check the [resolved context](../../crates/omnigraph-cli/src/managed.rs) before resuming. This catches a change of configured deployment even when the route stays fixed. An endpoint move requires verified continuity. Cluster identity alone cannot establish graph continuity within that deployment.

The [serving graph](../../crates/omnigraph-cluster/src/serve.rs) names a graph and root. [Read admission](../../crates/omnigraph-cluster/src/graph_read.rs) checks cluster state and the schema contract. For a managed target, derive continuity from two authorities. Use the external deployment assignment verified by the server against its admitted cluster. Within it, use the ledger id and the [applied graph root name](../../crates/omnigraph-cluster/src/store.rs) for the selected graph. That record names a lifetime independently of the storage location. The ledger revision, lock and writer generation can all change while the graph stays the same.

The [data token verifier](../../crates/omnigraph-server/src/data_tokens.rs) already checks the cluster incarnation against trust bound to the canonical root. That is evidence of intended deployment. Exclusivity still requires an operator or control plane that assigns a different incarnation to every independently writable copy, fences the old assignment on a verified move and prevents rollback to an earlier copy under the same assignment. A copied ledger cannot attest these facts. A direct endpoint needs the equivalent external guarantee or it must refuse strict continuity.

For strict delivery bind the observed branch id, cursor and page token to this context at issuance and verify it on the request that reads or publishes. Keep the history witness inside that scope. Reject a missing binding, a token from a different assignment or an old unbound token. Require a new baseline or separately verified continuity before switching. Preserve existing history-only polling where this stronger guarantee is unavailable and disclose the limitation. A second lookup cannot close a replacement race.

### Result types

Use a single completion value for both operations. A baseline ends with `{ "baseline": { "graph_commit_id": "K", "cursor": "C" } }`. The commit id identifies the installed state. The cursor resumes its projection. An explicit start at now returns empty blocks, a cursor and `caught_up: true`. A feed exposes commit ids through completed blocks and never discloses an unread head. A feed page carries blocks and exactly one of these mutually exclusive outcomes.

| Outcome | Required fields | Consumer action |
|---|---|---|
| Continue | `next_page_token` | Stage the partial result and finish the same captured cut |
| Complete | `cursor`, `caught_up` | Commit effects and cursor together, then read again if behind |

Represent the outcomes as a union in the SDK and a discriminated-by-presence `oneOf` in OpenAPI. Reject both outcomes together, neither outcome or a cursor without a boolean `caught_up`. A page token fixes the upper bound on the changes to deliver. Each terminal page compares its cursor with the head observed by that request. [Replaying one token](#a-waiting-read-in-the-server) can therefore return the same changes and cursor with `caught_up` changing from true to false. Persist a cursor only after applying its changes. A page token can expire without changing the last durable cursor. No additional server acknowledgement is needed.

### Read protocol

1. For a state replica, install the complete baseline and its `cursor` together. Discard an interrupted baseline. Validate the graph, branch lifetime, filter scope and authorization on every poll. Retain the existing distinction between baseline export and feed read permission.
2. Resolve the selector once and poll from that boundary. Compare progress with the [effective commit](2026-11-26-graph-writes-through-one-log.md#one-accepted-head-before-materialization), including accepted changes beyond the table pins. If the reader cannot establish that cut, refuse before entering a wait or reporting `caught_up`. Return any progress, continuation, refusal or incomplete catch-up immediately. If idle, register for a branch wakeup and recheck accepted history before sleeping. A periodic bounded probe covers missed notifications and writers in other processes. Notifications are hints. [Share a periodic observation](#sharing-a-wakeup) only as a hint within the same serving view. Include branch lifetime as well as head. A changed or uncertain observation triggers individual checks. Never infer a waiter's result, permission or final progress from the shared observation. Release the snapshot, storage work and writer gate before sleeping. Keep the admitted request and its bounded response ownership.
3. On wake or expiry recapture current graph state under the admitted serving view and poll from the same boundary. Keep the policy admitted for this request under E6. Check the requested branch and each authoring branch under that policy before deriving changes. At a denial return completed blocks with progress only up to the denied commit, or refuse if it comes first. Each new request, including a continuation, requires fresh admission. Bound the wait by the remaining credential lifetime and refuse on expiry. Account for the wait through the last owner as described below, including after disconnect. A lost notification may increase latency only.
4. [Complete delivery](#a-reader-stops-during-delivery) before using either continuation. Require the SDK call or HTTP response to finish successfully. When reading CLI output, also require a successful exit, even for complete JSON. Stage partial blocks and follow `next_page_token` immediately with the same scope. A terminal page can carry `caught_up: false`. Poll again from its cursor after saving progress. Persist only the terminal `cursor` with the corresponding effects. On failure resume from the last durable cursor. Preserve the first-parent sequence, including a merge's net change. Use cursor equality only to detect unchanged progress. Never order cursors or graph commit ids.
5. On a retention gap or schema boundary stop at the last complete commit. For a retention gap, name the [first change that cannot be derived](#resuming-after-cleanup), even when its own snapshot survives. Echo a durable cursor only if the request supplied one. Validate a fresh mapping before atomically replacing the projection from a baseline. Surface policy denials and a changed branch lifetime to the operator. Never silently substitute a new branch of the same name.

**Branch lifetime (read:5).** For a wait from `after`, the first successful probe binds the branch lifetime. If idle, use the scoped cursor from that probe for all rechecks, including expiry. Preserve the caller’s original selector separately for gap reporting. [Repeating the commit lookup](#a-waiting-read-in-the-server) can switch to a replacement fork. Echoing an internal cursor on failure would manufacture a checkpoint. Only a completed response supplies new durable progress. To preserve continuity across separate attempts from a query, supply the original branch id too.

**After a lost write reply (E4, read:5, write:7).** `caught_up: true` means the cursor covers the requested scope through the head captured by this poll. An [earlier write can still arrive](2026-11-26-graph-writes-through-one-log.md#the-first-read-after-a-handoff). Resume the cursor normally. A writer claim or a change of admission alone emits no block.

A unique mark in history can prove the write landed. To prove absence, establish that the attempt can no longer land and check every commit since the last known head on the original graph and branch lifetime. The mark must be one that any successful execution would leave. [Native recovery](https://github.com/ModernRelay/omnigraph/pull/1840) would exclude late arrival from earlier admissions once the branch is settled. A filtered or incomplete result, a recreated branch or a possible no-op can leave the outcome unknown. Never resend a write on an empty poll alone. Request identity remains open (G7).

An idle waiter holds no snapshot. On wake, admit a new physical read under the same request policy and check retention again. Protect each admitted block through the last use of its inputs. Cleanup can take effect before the next block, even on the same page. A cursor, a continuation and a sleeping waiter confer no retention rights. Under [today’s cleanup rules](../user/operations/maintenance.md), drain external readers and prevent new reads during cleanup, including wakeups that could begin another page. Preserve read+reclaim as the target and G13 as the process limitation.

**Retained changes.** After the branch checks, admit a block by checking its first parent and child against one [completed release](2026-11-26-graph-writes-through-one-log.md#cleanup-authority). Protect both inputs before allowing a concurrent sweep to proceed. Apply the same test to a resumed partial block and to an empty change. A preparation preserves the previous decision. If the accepted catalog shows no completed release yet, cleanup excludes nothing. If the reader cannot establish that state or recover a referenced decision, fail the poll without returning progress. If either endpoint was released, return the completed prefix with its cursor, or a gap if the block is first. Apply this rule at every admission. Reuse the decision only while it is [known to remain current](#when-a-released-change-still-reads).

Keep the evidence needed to verify both endpoints of [each retained interval](#historical-branch-checks-after-a-flush). After opening the tables, verify each named endpoint against the captured branch lifetime. An unexpected failure to verify a retained endpoint must stop the poll without advancing progress. It proves neither release nor catch-up.

**Cost of a poll (E5).** `max_commits` bounds the forward walk for delivery. Budget [capturing the cut](#what-an-empty-poll-reads) separately, including branch resolution, history reads and the first-parent index. Count this work on the first check and each recheck against the same deadline. Reuse a cut only after establishing that its complete accepted incarnation still applies. When a branch advances, reuse first-parent links only within the same graph and branch lifetime after proving how the new cut joins them. Budget the retention check and acquisition of both pins at each block admission. Finish an admitted block under its existing protection. Budget retained state across waiters and [catalog reads on wake](2026-11-26-graph-writes-through-one-log.md#folding-from-a-held-predecessor). In a 64-reader trial, all cache policies needed zero entry bodies at a fixed head. After one append, the same readers needed 64 or 960 body reads depending on what they kept and reused. Charge key selection, decoded images, retained batches and speculative reads to the active poll. [Combine lookups](#recovering-the-previous-image) only within the authorized range, commit limit and remaining work and memory budgets. Prefetch never advances a continuation. On exhaustion refuse the operation. An unfinished search proves neither absence nor catch-up.

### Wait admission and cancellation

Keep the [read observer](../../crates/omnigraph-server/src/operations.rs) and [graph request](../../crates/omnigraph-server/src/serving.rs) through the last producer and response owner as [ingress](../../crates/omnigraph-server/src/ingress.rs) does today. A sleeping request still occupies a response slot and delays draining its serving epoch. Releasing the graph request while retaining its handle would let the epoch drain around an active user of that handle.

Limit how many observers can belong to requests that entered a wait. Reserve the process and graph allowances together before registering a wake. Hold both until the last producer and response owner releases the observer, including after wakeup. This leaves observer headroom against stalled responses from admitted waiters. Initial probes and immediately ready pages still compete as ordinary reads. A configured limit of zero disables positive waits before the first probe. Refuse excess waits using the existing capacity error and retry advice. Initially offer positive waits on HTTP GET only. A waiting MCP call would also hold input capacity. Keep the MCP read immediate pending a separate admission test.

Signal the sleeping task on client disconnect, serving epoch closure, process shutdown or credential expiry. Dropping the result receiver alone leaves the owned task running. Stop scheduling probes and let an active engine operation finish under its owners. Release every owner on its last use. A separate pool would free ordinary read capacity at the cost of another bounded response and cancellation protocol.

The [serving view](../../crates/omnigraph-server/src/serving.rs) owns cancellation. Once closed it stays closed to that wait. A successor with unchanged bindings can share the count of outstanding requests so a later drain includes older readers. Give it a fresh cancellation signal. Resetting the old one [can revive a cancelled wait](#a-waiting-read-in-the-server).

Use one handoff for all successful wait responses. When the HTTP layer takes the prepared result, check the view and deadline in the same critical section that orders admission against closure. Finish asynchronous preparation first, including reserving a stream and preparing its first frame. If closure wins, refuse without progress. If handoff wins, the response can finish under its existing owners. A disconnect can still interrupt delivery. The consumer saves progress only after complete delivery, and the next request requires fresh admission.

### Matching an entity

Start with the [current scope](../../crates/omnigraph/src/changes/model.rs) and apply a condition locally. For a future served condition, use a deterministic typed GQ predicate on a **single entity image**. Evaluate it separately on each present image under its schema. A missing image never matches, including for `is null`. For a present image only true matches, as in read:10. Include a change if either image matches. Preserve its original operation and authorized images so consumers can distinguish an update from a deletion. Keep the completed commit boundary even if nothing matches.

| Before matches | After matches | Replica action |
|---|---|---|
| No | No | Advance without a row effect |
| No | Yes | Install the after image |
| Yes | Yes | Replace the projected row |
| Yes | No | Remove the projected row |

For replica semantics install the same projection at baseline, include every operation, validate endpoints and apply all transitions at a commit together. Bind the predicate, supplied parameters, stable type and property identities and evaluation version to the projection. A pushed predicate must also be part of cursor and page scope. A schema change that invalidates the binding requires a new baseline. A condition on events such as a crossing from one specific value to another needs both images. Leave it to the caller. Traversals, rankings, aggregates, clock reads and external functions cannot in general be maintained from one entity's images. Use a wider projection with its dependencies or recompute at the commit.

### Destination contract

For a dedicated state replica, store projected rows and the source cursor in one transaction. The stage is then the durable consumer. Reconcile the destination from that stage on restart even if polling yields no changes. A cursor in staging certifies only the stage. Report downstream completion separately after verifying the target. An operation filter omitting deletes cannot maintain a full replica.

Keep the set of managed types with the projection, including types with zero rows. Key staged entities by type and logical id and keep directed endpoints. Two edges can have the same endpoints. Under [write:5](../dev/contract.md), `overwrite` replaces only the types present in the input. When a managed type becomes empty, clear it explicitly. If several edits must appear together, prepare them on a branch, verify the complete projection and publish one merge against the intended target head. Refuse if no valid staging order or safe publication exists. Compare every managed type, including the empty ones, before declaring success.

Before reporting delivery, settle earlier writes that can still reach the destination. This applies even when the new projection already matches. A target head condition excludes an older request only after that head has changed. A skipped write or successful no-op can leave the old condition true. On handoff drain the old publisher and its outstanding writes, or recover the exact pending operation under a protocol that rules out a later effect. If neither is possible, keep downstream completion uncertain. The stage can continue to record source progress within its own limits.

For a shared destination, require an explicit identity mapping, endpoint and constraint validation, and one publication per upstream transaction when transaction fidelity is requested. For [complete mapped rows](#loading-the-after-images) use `replace`. For keyed patches use `upsert`. It keeps omitted properties on a match, so send explicit null to clear a nullable property. Neither mode removes absent keys. Account for deletes separately. Refuse unsupported mixes and oversized transactions before writing. A lost reply to an unguarded mutation requires reconciliation. Use `--if-commit` to check the observed `graph_commit_id`. A [recreated branch](2026-11-26-graph-writes-through-one-log.md#when-a-name-selects-a-different-branch) can have the same head. If the write must reach the branch that supplied the read, require that lifetime in the same comparison. Until the destination supports it, exclude recreation throughout the operation or refuse the transfer. Defer a new apply route until an atomic mixed-write contract and retry semantics exist.

The [first identified operation under review](2026-11-26-graph-writes-through-one-log.md#user-and-operational-behavior) covers an inline mutation on an existing branch. An HTTP experiment with the current `/mutate` handler returned a successful no-op. After an intervening insert, resending the same body with the same `Idempotency-Key` published a change. In the [WAL trial](2026-11-26-graph-writes-through-one-log.md#recovering-the-first-mutation-answer), recording the no-op with its original head preserved the answer through takeover. Omitting the receipt after a committed upsert let the same request publish a second time. A receiver can converge on the same rows while adding an extra commit. Keep the source cursor in the destination journal. Never infer replay support from a successful HTTP status or apply it to a load by analogy.

If the destination later supports identified writes, journal the target deployment, graph and branch lifetime, the exact mapped request and a fresh `request_id` before the first submission. Reuse that binding on retry. A state replica may need several writes for one source commit. Give each a distinct identity. Transactional delivery requires a single target publication. A successful no-op can have a [durable receipt](2026-11-26-graph-writes-through-one-log.md#a-receipt-checkpoint-at-an-unchanged-head) without producing a feed block. An unchanged head cannot certify how far the destination has progressed. After a lost reply, a later refusal alone cannot settle the earlier attempt. Advance the delivery checkpoint only after confirming every preceding target outcome. A request id proves neither source coverage nor destination equivalence. The first connector must work without this proposed capability.

### Progress across several commits

A terminal cursor certifies a prefix that can span several blocks. Never attach that cursor to each block as its independent resume position. For a transactional sink processing one commit at a time, prefer one complete block per read. For a batched transfer, persist the ordered blocks and terminal cursor together before applying any block. Track the confirmed prefix by position within that immutable batch. Record the exact pending proposal for the next block before attempting publication. Replace the prior delivery cursor only when every block has been accounted for. A crash must leave either the old position and a replayable proposal or the new position. A source acknowledgement after staging certifies only the durable stage.

A filtered empty block still advances the confirmed prefix. Record its disposition in the journal without inventing a target write. If an input is expected to produce an effect and instead produces none, stop and reconcile. Distinguish that case from an explicit mapping to no effect. Permit one ordered publisher per destination stream. A worker that loses its journal reservation must never publish its own alternate proposal. On restart resolve the recorded proposal before preparing another one.

### Mixed transactions

For a fixed mapping with stable keys, use [merge proposals](../user/branching/index.md) before introducing a new destination operation. A mutation can be constructive or destructive under write:1. Stage the operations on a dedicated branch and validate the final delta. The intermediate states must themselves be legal. An unrepresentable transaction needs a refusal. Keep the branch private to authorized workers. Its commits are real and observable to anyone with access.

Before publication persist the exact destination proposal id, selected source and destination lifetimes, mapping, source commit and corresponding progress together. Verify the proposed parents against the intended staging and target heads. Use one pending operation per ordered stream unless earlier gaps are tracked. After a lost reply, retry [publication by that id](../../crates/omnigraph/src/db/omnigraph.rs) under current policy. Never recompute a merge by source name to resolve uncertainty. Advance the durable cursor only after confirming publication of the intended proposal and all preceding effects. If the proposal or history is unavailable, stop and reconcile. If the target moved before publication, revalidate the mapping and conflicts before a new attempt.

This costs staging commits, branch permissions, journal recovery and cleanup. It avoids inserting connector state into the visible graph. The two stores still have separate transactions. A durable pending record bridges a lost response only while the outcome remains verifiable. A no-change result has no new target commit to use as a receipt. For the first connector use existing publication operations. A direct incremental operation would avoid staging and branch permissions but would need to define simultaneous constraint validation, conditional publication and recovery for mixed changes. Compare it against staging on served workloads before adding a public route.

Choose the write path by ownership and available input first. A dedicated replica with a complete image and exclusive writer can replace a whole supplied type. On a shared branch, build a proposal against a verified base. If each intermediate state is valid, stage the delta in bounded operations. Otherwise a complete replacement on the staging branch may work. It must include every unaffected row of each replaced type at the fork, including rows outside the projection. Without that image or a legal staging order, refuse before touching the target. Validate the actual proposed delta and parents, including after unrelated target changes. A branch merge cannot protect rows omitted from the fork image by mistake.

### Recovering a proposal after the target moves

**Separate publication from continuity.** Resolve the recorded proposal id first. A later head in the same target lifetime is consistent with two different histories. The proposal may have become its ancestor, or the target may have advanced first and excluded it. Check the recorded parents and the accepted target history. Only the first history accounts for the proposed change. A refusal by itself leaves an earlier uncertain attempt unresolved.

Bind progress to the destination lifetime. A successful reply settles publication on the original target. Before continuing, verify that the delivery stream still names that lifetime. If it was retired, stop the stream. Establish and verify a baseline for any replacement even if it inherited the same commit.

Stage a merge at source revision 140 into a divergent named target. In a separate process, leave the source alone, update it to 999, delete it or reuse its name at revision 777. In two more cases advance the target, alone or with the source. Try the saved id, exit before returning the outcome, append to the target and retry the id. Repeat on the chain and branch log, with both [lineage lookup strategies](2026-11-26-graph-writes-through-one-log.md#merge-publication-during-a-handoff).

All 16 proposals with an unchanged target published revision 140 and returned the same id and parents on retry. Each produced one target update block. The eight proposals whose target moved first failed the initial precondition and stayed absent on retry. Every final read saw exactly the two expected blocks, including the later append.

**A successful retry can refer to a retired target.** In 32 further runs, exit before submission or after publication. Delete the target. Leave it absent, recreate it at the original parent with or without a surviving fork, or recreate it from the fork. Retry by id before and after a successor where possible. All 16 published ids returned the original answer. All 16 unsubmitted proposals were refused. Eight successful answers referred to a change absent from the replacement. Four more referred to a merge the replacement inherited. None wrote to the replacement. All 24 replacements rejected the old feed cursor. Local file graphs retained the original evidence. Remote delivery and the effect of collecting that evidence remain open.

### Candidate destination input

For sparse mixed transactions, test a typed **change set** as an input to the existing publisher. Each mapped identity appears once with an insert, update or delete. Check existence against one named base, validate constraints on the complete result and refuse a missing endpoint. Require explicit changes for incident edges that would otherwise dangle. This preserves unrelated edges and makes a missing part of a mapping visible. Some source transactions will require extra reads or refusal.

Keep publication independent of the input. Immediate publication suits a caller prepared to reconcile a lost reply. With `as commit`, journal the returned id before `commit publish` and use the same recovery procedure as for a staged merge. A lost reply before the proposal id is saved can still leave an abandoned proposal. This does not settle G7.

A connector-specific endpoint would hide staging for one client but would duplicate publication and recovery rules. Extending ordered mutations would force a definition of which intermediate rows a delete sees under write:1. A change set needs only final-state validation, at the cost of rejecting repeated identities and losing statement order. Evaluate it alongside load under write:3, write:5 and write:6 before choosing a public spelling. The existing load modes cannot express these per-row operations.

## Invariants

Preserve [one graph publication and coherent reads](../dev/invariants.md). Every poll derives its answer from accepted history. For the same retained cut, scope, permissions, position and budgets, moving the flush boundary must leave [every page](#reading-across-a-flush) unchanged. Compare the complete cause, ordered images, block boundaries and continuation, including an empty filtered block. A page token issued before a flush must finish the same cut afterward. A boundary cursor may observe subsequent commits. A compacted head, checkpoint or claim alone produces no event. A Lance shard tail, dataset delta or table version cannot establish graph ancestry or the actor's access to an authored commit. Require the same behavior on the current manifest and the proposed [graph log](2026-11-26-graph-writes-through-one-log.md). No persistent queue, subscription registry or consumer lease is required.

## Compatibility and reversibility

This is a breaking proposal. Today's CLI calls the read `changes poll`, accepts `--start after:K` and defaults to now. Its baseline returns `snapshot_commit_id` and `resume_cursor`. Translate those fields once in a client adapter. Map an explicit historical `--after K` to the old start syntax. The shipped CLI cannot enforce the proposed branch id on an initial read. Refuse that option on a legacy server. A complete baseline followed by a pinned query is viable only when both export and historical access are authorized. An ordinary unpinned query followed by a fresh start can skip changes. Do not emulate a server wait by repeatedly starting from now.

Use the next incompatible [HTTP contract](../dev/versioning.md#wire-compatibility) for the selector rule, result shapes and read semantics. Update the [operation inventory](../../crates/omnigraph-api-types/src/operations.rs), OpenAPI, SDK, CLI and MCP schemas together. Keep the GET route. Replace `changesPoll`, `changes poll` and `changes_poll` with `changesRead`, `changes read` and `changes_read` respectively. Keep the streaming baseline outside MCP. Validate the two page outcomes explicitly. Test cursor interoperability before a rolling upgrade. If scope or encoding changes, refuse incompatible cursors and require a new baseline. A new CLI spelling alone cannot justify invalidating saved progress.

Use the [existing discovery and response checks](../../crates/omnigraph-cli/src/graph_http.rs) on every HTTP request. Discovery cannot guarantee capacity on the server handling the read. Make waits part of the contract with explicit refusal when disabled or outside limits. Require the exact contract on the request and response. A mismatch, unknown field or malformed response stops the attempt. Never strip a selector, lifetime guard or commit budget. A client choosing immediate polling can repeat a supported request from the same durable boundary with the same guards. MCP discovers its own schema through `tools/list`.

## Alternatives

A baseline is a complete replacement and needs an atomic install. The name distinguishes that requirement from a general snapshot or export. A read is finite even when it waits. `poll` describes a repeated client strategy and `watch` suggests an open stream. Use `read` for the single operation. A client can implement a watch by repeating it. The cost is a CLI migration and another request for each bounded response. One cursor field serves both producers because the next call consumes either identically. Keep the distinct page token because committing it would risk losing half a commit.

A query could mint a feed cursor directly. That would bind filters at the server earlier but would also add filter selection and cursor issuance to query execution. The observed head can serve the feed, a conditional write and a request base. The cost is a second field on branch reads and responsibility for preserving the selected scope until the first cursor arrives.

Starting from a feed boundary and querying its historical snapshot works for callers with both permissions. The [server](../../crates/omnigraph-server/src/handlers.rs) resolves snapshot access against the historical branch. An inherited head may be readable on the fork but refused as a snapshot. Requiring this path would exclude authorized branch readers.

Immediate polling alone is deployable and simpler but spends requests while idle. A separate streaming route reduces repeated headers but adds framing, reconnect, backpressure and policy lifetime rules. A broker may fan out to many destinations once a consumer has durably staged each block. Making broker offsets authoritative would require another mapping across graph histories. Start with the optional wait and measure idle request savings before adding another transport.

## Evidence and tests

**Writer restart (E1, E4, read:5).** Save the cursor before the write, interrupt the writer and let a sibling append first. With the same branch lifetime, projection, permissions and retention, replay must reproduce the delivered prefix in order, with the same commit ids and images. Later commits may follow. Resume from the last completed boundary and verify that the next commit follows its exact parent.

The [spill experiment](2026-11-26-graph-writes-through-one-log.md#a-visible-append-can-still-get-a-refusal) found two different commits at one position on the same branch lifetime. Preserve the last verified cursor on a disagreement. A failed head check alone proves neither recreation nor a need to reinstall the baseline. A writer can also receive a refusal for a commit the feed already contains. Derive the feed from accepted commits independently of replies, including after takeover. Keep physical log positions out of the API.

**Replica contents (read:5, read:6, read:7).** In the [shared-base experiment](2026-11-26-graph-writes-through-one-log.md#when-a-change-feed-misses-an-update), a synthetic writer made two consecutive commits refer to sibling table versions. A consumer durably applied each returned block and reached `caught_up=true` with one stale row. An empty block can legitimately represent maintenance or a filter. The reader must prove which rows changed before advancing. Test immediate and waiting reads by installing a baseline, applying one complete block at a time, reopening from the stored cursor and comparing the replica with an independent export at the same commit. Include a real update followed by an empty maintenance block. If a consumer already saved incorrect state, replay from an earlier retained cursor with its matching state or install a new baseline.

At `b66557a2df45`, a served [change feed](../../crates/omnigraph-server/tests/integration/data_routes.rs) rejected each of `after`, `branch_id`, `wait_ms` and `max_commits` as an unknown parameter with HTTP 400. Omitting the selector after a write returned an empty caught-up page. The saved cursor delivered the missing commit. The existing `start=after:K` returned no block after that commit. Sending the next contract number to the existing server returned `api_contract_mismatch` with its current contract.

In a separate run, retaining 128 successful feed responses exhausted the default read observers. The next read received 429 while a load committed. Releasing one response restored reads. Keeping just one response prevented a serving transition from draining until release. Dropping a result receiver with a paused read producer still held the only observer in a one-slot runtime. The observer was released when that producer finished. These probes used immediate reads and controlled pauses. They establish ownership costs. They do not qualify a waiting server.

A second probe used real immediate HTTP reads with a simulated wait allowance. With allowances of 1, 16 and 64, releasing a slot at response creation let 128 held bodies accumulate in every case. The next immediate read got 429. Holding the slot through the body limited the backlog to 1, 16 and 64 respectively. Each immediate read then got 200. All six runs returned to zero observers after dropping the bodies. These values test the ownership rule. They are not default limits.

In 20 controlled schedules, combine five commit placements, a sent or missing notification and a matching or empty filter result. A commit between the idle probe and registration caused no observed wake, even when sent. The recheck saw it in all four cases. A commit after the last probe appeared on the next request. All schedules returned the expected block and cursor on replay within three probes plus that next request where necessary. Each probe had separate admission. The schedule used a watch channel outside the server and measured no wall-clock waiting, cancellation latency or sustained fan-out.

Two local shallow clones of a frozen base each accepted both the base cursor and the left clone’s cursor captured before divergence. The same read returned value 11 on one and 22 on the other. A cursor advanced past a left-only commit failed on the right. An independently initialized graph refused the original cursor. The standalone Bruin fixture also refused a changed local source path before applying a compatible cursor and preserved both the original checkpoint and destination. This tests connector routing separately from engine lineage.

A served test changed 24 keyed entities in one overwrite. It covered every transition among absence, null, 10, 18 and 21 except absence to absence. A second property forced a real update even when the tested value stayed equal. For five GQ predicates, including negation and null tests, a local fold of the HTTP feed's two images matched both the before and after query memberships in all 120 cases. Keeping after-matches alone left 28 stale memberships across those predicates. A sixth query traversed an unchanged edge to an entity whose age crossed 18. The returned source node entered the result without appearing in the change block. This rules out general query maintenance from a predicate on the returned entity alone.

A separate test copied an entire idle cluster with an achieved deployment. Both local [read authorities](../../crates/omnigraph-cluster/src/graph_read.rs) validated. Both copies simultaneously held independent graph admission with equal writer generations, ledger ids and root names. From an identical cursor each accepted one different insert and delivered it on the next read. Relocating one copy preserved its advanced cursor and rejected its sibling's. Removing and redeploying a peer graph retained the ledger id and changed the peer root name. Its old cursor failed. This exercises local cluster admission. It makes no claim that a managed control plane assigns both copies the same incarnation.

A local CLI probe forked a branch, captured its baseline, deleted it and recreated it at the same parent. The baseline commit ids were identical. The original cursor was refused for a different branch incarnation. The new cursor and a start after the shared commit both succeeded. A query that needs continuity must capture the branch lifetime with its commit.

A disposable engine test at `d2c9f3a0` ran the same fork history through the chain and graph log publishers in separate processes. The log counter advanced by ten in the log process and stayed at zero on the chain. Main had no fingerprint lifetime id. The recreated fork retained the same effective commit with a different lifetime id. Both the existing reader and a newly opened reader rejected the old cursor before and after the first replacement write. A new cursor and a start after the shared commit both delivered that write. This tests sequential replacement using fingerprints and polls. It does not test a simultaneous replacement during query capture or a served branch precondition.

On both catalogs at `b66557a2df45` with this branch's experimental retry fix, a [warm poll](../../crates/omnigraph/src/db/omnigraph.rs) followed a separate writer's takeover and rejected a cursor after branch recreation at the same parent, even in the former holder's process. Poll and baseline both refused when the store denied access. Under the [warm read controls](2026-11-26-graph-writes-through-one-log.md#targeted-prototypes), a query could still return cached rows. When a different graph replaced the local directory behind an open handle, all four warm polls returned no blocks and `caught_up`. Fresh processes rejected the same cursors as belonging to another graph. This replacement bypasses managed admission. Check the selected root independently of the branch cursor.

A standalone Bruin Python asset exercised the installed CLI against two temporary local graphs. It used ingestr between SQLite databases and reconciled one keyed node type into a dedicated graph. It verified empty filtered progress, a delete between polls, replay and scope refusal, interrupted baseline and staging, restart before and after destination publication, deletion of the last row, reinsertion, retention refusal after cleanup and schema refusal. Both refusals were followed by a fresh baseline. Four child processes exited abruptly at the snapshot, stage transaction, transfer and destination boundaries. Waiting was a client loop. These checks establish state convergence for that fixture only. They exercised neither a native ingestr driver nor the proposed HTTP wait.

In a graph fixture, two nodes and two parallel edges had just three distinct id strings. A node and an edge shared one. JSON stored as SQLite text preserved `9007199254740993` and `18446744073709551615`. Binding the latter as a SQLite integer failed. The transfer also preserved both signed 64-bit limits, UTC milliseconds, null transitions and two canonically equivalent but byte-distinct keys. Python's `splitlines()` broke a valid JSON string containing U+2028. Reading physical JSONL lines preserved it.

Deleting one edge and updating a node arrived in one block. After the last edge disappeared, overwriting the remaining node rows left one edge on the control target. Clearing the edge type on a branch and loading the nodes there kept both edits hidden from the target until publication of the merge proposal. The target feed then showed one block with the delete and update. Two Bruin runs reproduced these results on CLI 0.18.1 with ingestr 1.1.104 and a fixed schema.

A separate Bruin asset tested four restarts with a journaled update guarded by `--if-commit`. Start both graphs at 0. Stage source value 1, save the target head and exact request, then exit before sending it. Return the source to 0. A replacement worker advanced the durable stage and verified the target at 0. Releasing the saved request then changed the target to 1. The source cursor was caught up and returned no blocks. An explicit successful no-op before releasing the request had the same result. The old request was refused when the newer value was 2, and when recovery applied the pending update before reconciling back to 0. Reconciliation from staging repaired both divergent replicas even on an empty poll. This tests delayed dispatch against a local target, without distributed worker fencing.

A backlog of 130 single-key updates exposed an incorrect success after 128 in the first adapter. A complete page with `caught_up: false` certifies a prefix. Persist it and continue. With a one-poll budget the corrected adapter reported outstanding work, kept the prior target and resumed the final two commits on the next run. With two polls available it drained both pages. If arrivals continually exceed that budget the target can starve. A bounded replica job should publish a verified prefix with an explicit lag indication or use a fixed end cut. Neither promises continuing freshness. The fixture also detected same-count transfer corruption. Replacing the source in place with a divergent copy silently installed value 3 instead of 2.

The [ingestr position comparator](https://github.com/bruin-data/ingestr/blob/v1.1.104/pkg/strategy/cdc_state.go#L2118-L2143) at v1.1.104 ordered a control pair of PostgreSQL positions but returned equality in both directions for adjacent Omnigraph cursors. This isolated test rules out using that comparator for progress. Keep the opaque cursor with the projection.

A Bruin Python asset transported one complete commit as one SQLite row through ingestr. It mapped keyed Person and MemberOf inserts and deletes to a private staging branch on a temporary target. The direct mixed mutation was refused. Staging a uniqueness violation or missing endpoint left the branch unchanged. Publishing the merge proposal produced one target block with matching entity ids, endpoints and before and after images under the fixed type mapping. An explicit progress node added a fifth visible change. Journaling only the proposal and source progress outside the target kept the block at four. The test discarded a success reply and advanced the staging branch. Retrying the same proposal preserved the block. Merging again by name published the unrelated later write. A separate test showed that moving the target before publication caused refusal and advancing it after publication still returned the original receipt on replay. No concurrent staging writers, journal loss, retained-history expiry or general unkeyed mapping were exercised.

In ingestr v1.1.104, [the batch interface](https://github.com/bruin-data/ingestr/blob/981d6f99190e1dc794165302fb1a1e4e423e5a8a/pkg/source/source.go#L196-L219) distinguishes payload identity, progress and acknowledgement. [Destination hooks](https://github.com/bruin-data/ingestr/blob/981d6f99190e1dc794165302fb1a1e4e423e5a8a/pkg/destination/destination.go#L605-L618) also distinguish progress without rows. Preserve those distinctions. In one 64-write local run, using successive opaque cursors as LSN strings in the isolated [row comparison](https://github.com/bruin-data/ingestr/blob/981d6f99190e1dc794165302fb1a1e4e423e5a8a/pkg/destination/cdc.go#L34-L47) rejected the newer row in two of 63 adjacent pairs. This count depends on generated identifiers. Never route cursors through ordered row deduplication. The SQLite experiment bypassed that path and did not implement a native driver.

A second local probe used a complete baseline to obtain K and C. It wrote value 2 before querying K and value 3 after the query. The query returned 1 and resuming C returned 2 then 3. Starting at now afterwards missed both. Cleanup caused both historical operations to refuse. After a fork was recreated, the pinned query still read the inherited snapshot but C refused the replacement branch's first write. This exercises the pair with the shipped CLI. This probe used local graphs and no server wait.

An in-process HTTP experiment at `d2c9f3a0` extended the server's `auth_policy` fixture in a disposable checkout. The unprotected fork inherited a protected main commit. The fork reader could start the feed and query the fork (200), but querying that exact commit as a snapshot returned 403. The administrator could query the snapshot (200). Both successful queries returned the same commit id. This rules out requiring historical access for a general handoff. The proposed branch id is unimplemented.

A separate local experiment captured three source merge commits under one cursor. Each replaced one node and its keyed incident edge. Resuming at the terminal cursor after applying just the first block would skip the other two. The single-worker test killed the connector before and during proposal recording, after recording, after publication, during progress advancement and after advancement for each block. All 18 restarts preserved the expected target prefix and matching before and after images. A fourth source write remained available after completing the batch. These kills occurred between engine calls or inside SQLite transactions. They do not test server death, multiple publishers or cleanup of abandoned staging branches.

At `1b4dc8ddb5b1` the Rust SDK ran with both the chain and test log catalogs. A page returned two of three changes from commit A, with B already visible. After C landed, a reopened reader resumed the same page token twice. Default limits returned the rest of A and B. Repeating `max_commits=1` returned just the rest of A, then separate cursor reads returned B and C in order. Only C reported caught up. The [CLI](../../crates/omnigraph-cli/src/client.rs) and [HTTP handler](../../crates/omnigraph-server/src/handlers.rs) currently leave that budget unset. A row limit cannot express this guarantee.

A disposable transport prototype at `f058f13c` passed the same commit budget through the existing poll command and HTTP handler. The direct and served CLI tests agreed with one change per page and one commit per page while a second commit waited. The HTTP test split a two-row commit across requests, advanced to the next commit from the terminal cursor and counted an empty filtered block. It accepted 512 and refused zero, 513, malformed and duplicate values. OpenAPI generation passed. These checks cover the budget alone. The proposed read name, waiting and query handoff remain unimplemented.

**Branch lifetime (branch:1, branch:4).** A [branch may be listed while unavailable](2026-11-26-graph-writes-through-one-log.md#registration-and-readiness). The head and feed agreed on all 44 interrupted transitions. All 28 saved cursors refused a replacement lifetime. Preserve the typed branch state on refusal and leave the cursor unchanged.

**Schema selection (schema:1).** [Two consecutive renames](2026-11-26-graph-writes-through-one-log.md#reading-a-schema-at-the-accepted-position) preserved the public feed even when an exact schema lookup failed. Verify each commit's schema against its original type identity and name through both the catalog and the feed. An empty rename block still advances the cursor.

In the [concurrent schema trial](2026-11-26-graph-writes-through-one-log.md#when-the-schema-changes-first), the peer's first poll saw an empty commit after a pure type rename or the addition of a unique constraint. Adding an optional field returned `ChangeSchemaBoundary` with the exact schema commit and type in all 72 such schedules. A consumer cannot infer feed compatibility from a preserved type id. Stop at the last delivered cursor and establish a compatible baseline.

**Multi-table handoff (E1, read:5).** In the [three-table test](2026-11-26-graph-writes-through-one-log.md#a-visible-append-can-still-get-a-refusal) a load returned a key conflict on an edge that had already committed with its two endpoints. Across both builds, 198 single-entity pages reproduced the corresponding complete blocks after takeover, including edge endpoints and the exact parent. Only the end of the commit gives the consumer a new durable boundary. A maintenance commit can cross that boundary with no entity changes.

### Capturing the query and resuming its feed

**E1, read:2, read:5, branch:4.** A query reads a branch at commit H. A peer deletes the branch and recreates it from H. Reading after H alone can follow the replacement, even if the caller looks up the branch id immediately before polling. The caller needs the lifetime that produced the query rows.

**Writing after that read (write:3).** On [`f57abf60e`](https://github.com/ModernRelay/omnigraph/commit/f57abf60e7e3af1f8fa965ce3851fe6b8a9239a0), take the [feed witness](../../crates/omnigraph/src/db/graph_coordinator.rs) and effective H from one held catalog. Before the first mutation attempt, recreate the branch at H. Try a conditional insert and update with both catalogs. H alone let all four writes reach the replacement. Adding a lifetime looked up just before writing did the same. Comparing the original witness and H against the mutation's own capture refused all four. The old cursor was refused throughout.

In the other 60 cases all three comparisons agreed on whether to write. A claim, sibling creation and an idle branch preserved the condition. A moved head refused the mutation with or without replacement. The prototype passed the witness locally within one graph. [Binding the first attempt](2026-11-26-graph-writes-through-one-log.md#when-a-name-selects-a-different-branch) protects a retry. Only the original read can supply evidence for the interval before that attempt.

**Capture.** At `ee414fedd` use the [durable freshness check](2026-11-26-graph-writes-through-one-log.md#warm-reads-after-a-handoff) and take the existing branch witness from the coordinator that selected the query's pins. Check that witness against the poller's cut before resolving `after`. Carry the pair locally in the test. This adds no wire format.

Run both publishers, three handle states, inherited and locally written heads, and six peer actions at four boundaries. Change the branch before capture, after capture during execution, between reply and poll or after the poll has fixed its cut.

| Across 288 schedules | Outcome |
|---|---|
| Branch absent | 12 queries and 24 first polls found no branch. |
| Replacement before the poll cut but after query capture | The pair refused all 48. Ancestry alone caught 24. With an inherited head, both commit alone and a late lookup silently switched lifetimes 24 times. Twelve read a replacement's write and twelve reported idle. |
| Replacement after the poll cut | All 24 captured pages remained valid. The next cursor check refused the new lifetime. |
| Same lifetime | Takeover preserved continuity. A write after capture appeared on the first read that included it. |

**Restart.** Commit A during the query and B before its first poll. Give each three changes. Vary the budgets for changes and commits, including a filter that matches nothing. After the first page leave the branch alone, append C, delete it or replace it. Keep the old history on a fork in both removal cases. Restart in a new process. All 96 schedules agreed with the expected sequence, including 48 partial first pages. All 24 deletions and 24 replacements stopped resumption.

With four changes and two commits per page the first page held all of A and the first change of B. When C arrived, the page token finished B alone and returned `caught_up: false`. Reading from that cursor returned C. Starting over from the original pair or cursor allowed the retry to combine the end of B with the first two changes of C. The guarantee is the same complete commit prefix. Page boundaries can change.

A ranked projection needs its own invalidation rule. Adding a document can change the scores of existing documents. A rebuild alone must preserve it. The [earlier rebuild test](2026-11-26-graph-writes-through-one-log.md#ranked-reads-after-index-maintenance) predates the live-row correction in [PR 1834](https://github.com/ModernRelay/omnigraph/pull/1834).

#### When the first row changes without a commit

**E7, read:5, read:11, G14.** Adapt the [three-node match](../../crates/omnigraph-gqt/cases/v2/planner/join_order_starts_at_the_bounded_binding.gqt) from comments through their authors to Berlin. Request comment slugs. Reverse the input order independently for comments, people and the two edge types. For each of 16 layouts on each catalog, save a cursor, reopen the exact commit twice on [`f57abf60e`](https://github.com/ModernRelay/omnigraph/commit/f57abf60e7e3af1f8fa965ce3851fe6b8a9239a0), then open the same files with [`aa017ec28`](https://github.com/ModernRelay/omnigraph/commit/aa017ec28194c63413a16ead006d9394a52d08d1) after [PR 1851](https://github.com/ModernRelay/omnigraph/pull/1851). Make no writes.

The plan switched from starting at the comments to starting at the place. On each of 32 graphs, both full results contained the same four slugs. With `limit 1` alone, the first slug changed in 12 of 16 layouts on each catalog. One changed from `c4` to `c1`. Declaring the place first kept the plan's starting point and the first row stable in all 32 controls. Ordering by the unique slug before limiting always returned `c1`. Every poll returned zero blocks and the original cursor.

**Tied groups (read:1, D10).** Repeat the comparison with two Berlin authors who have two comments each. Group by author and call the count `n`. With comments declared first, `order { n desc } limit 1` changed the winner on 16 of 32 snapshots, eight per catalog. One went from `bob` to `ada`. Neither count changed. With the place declared first, the winner stayed the same in all 32 controls. Each revision reproduced its own result on a second read in a fresh process. All 128 polls returned their original cursor and no blocks.

The [planner](../../crates/omnigraph-planner/src/optimizer.rs) and [validator](../../crates/omnigraph-planner/src/validate/invariants.rs) add omitted group keys for `return distinct`. A plain aggregate sorted by count uses only the written keys. In this trial ordinary rows ordered by author and distinct authors ordered by city both kept the same first result. Writing `order { n desc, $p.name asc }` always selected `ada`. Reversing that last key always selected `bob`. The consumer can specify this order without waiting for a language decision on implicit tie-breaking.

### A reader stops during delivery

**E1, E4, E5, read:5.** On [`f57abf60e`](https://github.com/ModernRelay/omnigraph/blob/f57abf60e7e3af1f8fa965ce3851fe6b8a9239a0/crates/omnigraph/src/changes/delivery.rs#L208-L234), prepare a page with one update in A and two in B. Each update replaces a 96 KiB Blob with another of the same size. Before reading the images, let another process claim the branch and optionally commit C. Repeat on `main` and a named branch with both the manifest and the test log.

In all eight schedules the complete page delivered the original three before-and-after pairs and reported `caught_up` for its captured head B. Stop the sink after A, inside a Blob in B or after accepting every image in B but before returning from the last callback. All 24 stops returned an error without a continuation. In each schedule a fresh process reading the original cursor saw all of A and B again, plus C when present. The zero-byte collection limit refused all eight pages.

With a two-change budget the page ended inside B. Its token returned only B’s remaining change. That continuation reported `caught_up: false` in the four runs with C. The next cursor read returned C once. A claim alone produced no extra block. These tests exercise the Rust SDK on local files.

**Embedded CLI.** On the same upstream revision, split one two-row commit across two pages and optionally write a later commit between pages. The first row held either 96 KiB or 6 MiB plus 8 KiB of Blob data. The larger page went through the [disk spool](https://github.com/ModernRelay/omnigraph/blob/f57abf60e7e3af1f8fa965ce3851fe6b8a9239a0/crates/omnigraph-cli/src/output/change_page.rs#L191). The complete outputs joined the original changes in order. The next poll returned the later commit only when present.

Fail the [producer](https://github.com/ModernRelay/omnigraph/blob/f57abf60e7e3af1f8fa965ce3851fe6b8a9239a0/crates/omnigraph-api-types/src/change_json.rs#L273) after handing off the first, penultimate or last chunk of either page. The receiver rejected all 24 transfers, including eight that had handed off every byte. Then let the [JSON writer](https://github.com/ModernRelay/omnigraph/blob/f57abf60e7e3af1f8fa965ce3851fe6b8a9239a0/crates/omnigraph-cli/src/output.rs#L1980-L2001) write the closing brace and fail its final flush. In all four cases it returned an error even though the captured bytes, including the cursor, matched the successful output exactly. This failure was injected in the output writer.

**Restarting a CLI consumer.** With the unmodified CLI, write A and B together, then C. With `--limit 1` the first invocation joined both pages of the first commit. Its cursor covered A and B with `caught_up: false`. Polling that cursor delivered C. Repeat with small images or with A or B large enough to spill. With no spool space, large A gave an error document and large B left a partial document. Both exited with status 1 and neither supplied a cursor.

Save either the first completed commit or both commits in a local SQLite destination. Exit the consumer process after one row, after all rows, after writing the cursor or just after committing. Add D before restarting. Saving the cursor and rows in one transaction recovered A through D in order exactly once in all 24 schedules. Saving the cursor separately first skipped the saved prefix in six of six controls. Saving the rows separately first repeated it in six of six. All twelve still reached an empty poll at the final cursor. Check destination effects as well as progress. This result covers a single local consumer of inserts. HTTP transfer and independent downstream publication remain separate tests.

Resuming a completed read depends on coherent history. In the [two-writer log trial](2026-11-26-graph-writes-through-one-log.md#choosing-a-position-after-preparation), a poll saw a commit that a later publication skipped. The storage fix belongs at publication. Stop on a refused cursor and establish continuity before advancing.

### Reading across a flush

**E1, E7 and read:5.** Use the [five-commit group](2026-11-26-graph-writes-through-one-log.md#preserving-commit-identity-across-a-flush) with four different sequences of history limits on main and a fork. Read the staged inserts directly from the test entry before any table write. Use the base pins for schema and type identities. Feed the ordered inserts through the [image and budget logic](../../crates/omnigraph/src/changes/enumerate.rs) and the [poll loop](../../crates/omnigraph/src/changes/feed.rs). Compare each page including causes, cursor or page token and catch-up state. Resume from the exact continuation issued before materialization.

- For each group make eight reads to completion. Limit commits, changes and bytes independently, include a one-byte target, and select nodes, edges or deletes only. Each group takes 31 pages across these reads. Three pages split the last two-change commit. Empty filtered commits still advance the cursor.
- The first fixture generated the direct reader from the poll code. All 248 reference pages matched both the serial publisher and a full restore. Repeat with one poll loop selecting the source per commit. Read again in a fresh process after each of the five commits has been materialized, then compare a separate serial run. All 1,488 page comparisons and 1,104 resumes matched, including 144 mid-block resumes.
- Bind the group to the graph, genesis, normalized branch, lifetime witness and base. Recreating the fork at the same base changed only the witness in all four controls. Matching the parent alone would admit the wrong group.

**When the head moves.** Put two nodes with 385-byte keys sharing the first 384 bytes and an edge in the last commit. Insert the nodes in reverse key order. Four groups produced 140 reference pages. All 840 comparisons and 648 resumes matched across the same coverage states and serial control. After materialization, update another node, delete the first long key with its edge and reinsert that key with new data. From a fresh process resume both page tokens issued inside the original block. All eight resumes finished exactly its remaining changes and returned the old boundary with `caught_up = false`. The cursor then delivered all three later commits, including the original before-images for both deletions. Reading from the preceding boundary produced the same last block and subsequent commits.

The fixtures used a separate conditional object, an unchanged schema and no actor. The carried rows were inserts. The update and deletes used the ordinary table path. Test the carried representation with other operations, schema changes, Blobs and concurrent release.

### Historical branch checks after a flush

**E1, read:5 and reclaim:1.** In the [handoff experiment](2026-11-26-graph-writes-through-one-log.md#materialization-and-retirement), a fresh process could open the fork's final catalog and export all its rows. Yet replacing the original group at position 5 with a receipt made all 62 saved page requests fail on the fork when only the last materialization took a complete snapshot. Main answered all 62.

The [change enumerator](../../crates/omnigraph/src/changes/enumerate.rs) reopens each live named endpoint at its captured manifest version after opening the tables. It checks that version's head. A final snapshot at 15 could serve the export, while versions 7, 9, 11 and 13 still needed position 5. Even the last change required its parent at 13. A complete snapshot at 7 preserved all those checks. A snapshot during the intervening claims preserved only the later ones.

Submit each saved request independently, including mid-block tokens. Across the 16 copies that opened, 398 pages matched exactly and 98 failed at that named-branch check. Omitting the group entirely in a separate control gave the same results. Only the receipt kept the position occupied. The experiments deliberately removed needed inputs. The resulting errors identify inputs that must survive retirement.

**Move just the snapshot.** Keep the five claims and five materializations fixed. Take one complete catalog snapshot at commit 1, 2, 3, 4 or 5. The same 62 fork requests matched **62, 40, 26, 20 and 0** times respectively. Main matched all 62 in every placement. For example, a request after commit 4 needs both 4 and 5. A base at 4 serves that request. A base at 5 leaves the check on 4 dependent on the retired group. Start from the oldest required endpoint, including the parent of the first change to deliver.

**The branch being polled can differ from the branch being checked.** Fork main or the named writer after all five commits have pins. Leave one child at its inherited head and add one commit to another. Save new requests on each child with limits of one commit and one change. Compare the same inputs after replacing the parent's group. Use both history limits and the first, last and intervening snapshot schedules above.

All 24 children reopened and exported the same rows. Children of main matched all 78 pages. On children of the named writer, all 24 requests for inherited pages failed with a complete snapshot only at the last commit. The two pages for the children's own later writes still matched. A snapshot during the extra claims preserved 14 of 26 pages. The first materialization preserved all 26. Follow each endpoint to its own branch lifetime, including across an inherited head.

### Recovering the previous image

**E1, E7 and read:5.** Can the feed derive a change from a keyed replacement or deletion without storing the old row twice? Use the [mutation stager](../../crates/omnigraph/src/exec/mutation.rs) on main and a fork with 1 and 32 KiB history budgets. Insert a person and an edge in separate commits, change the person's email, upsert an existing person twice with the same value, delete the first person, reinsert that key and link it to another team. Finally delete a missing key.

Each run produced eight commits. The equal upsert advanced the cursor with an empty block. The last delete had no commit. Serialize the seven staged rows, two deleted identities and original causes. A private serial run supplied the control and the exact tables after each commit. In a new process read the remaining changes from that file, with no stored before-images. Use the same poll loop for the materialized and carried portions.

Compare nine page and filter settings at each of eight incomplete coverage positions. All 1,312 pages and 1,024 resumes matched, including 96 continuations inside a block. The cascade removed the revised person and the original edge. Reinsertion had no previous image. Keeping only the last change per key through the end of a group would lose both the intermediate value and the delete.

**Within one commit.** Run thirteen statements in nine mutations. Insert a person and edit that row, edit it twice using the first edit in the second predicate, and upsert one key twice. In place of the equal upsert, change an email and restore it in the same mutation. The [stager](../../crates/omnigraph/src/exec/staging.rs) again supplied seven final rows and two deletions. The reversal published an empty block. No intermediate value appeared in the feed. All 1,312 page comparisons and 1,024 resumes matched this run's serial control.

**Which prior rows must be read?** Add 8,192 unrelated people. For each touched identity, walk earlier changes backwards within the uncovered suffix. The first matching row supplies its value. A matching deletion establishes absence and ends the search. Pass only unresolved keys to the [ordered scan](../../crates/omnigraph/src/changes/row_compare.rs) on the exact covered table using an identity filter. With no coverage of the group, four prior rows and one deletion settled five of nine lookups. Four keys required a base probe and one returned a row. The keyed reader reproduced the same 1,312 pages.

Across the 32 whole-feed polls, scanning each touched table for every commit yielded 852,180 base rows to the comparison code. The filtered path yielded 56. [Lance store counters](../../crates/omnigraph/tests/helpers/cost.rs) include direct local table reads. Reset them after setup and measure the poll and its immediate repeat separately.

| Table reads for the same 32 polls | First reads | First bytes | Repeat reads | Repeat bytes |
|---|---:|---:|---:|---:|
| Scan each touched table for every commit | 1,924 | 25,717,562 | 1,544 | 21,724,055 |
| Filter for remaining identities per commit | 1,276 | 9,124,986 | 896 | 5,131,479 |

The filter saved table reads and bytes in 28 pairs and tied in four where only the last edge insert remained uncovered. The catalog and history counters agreed within each pair and are excluded here. These file-store measurements exclude opening the graph and reading the staged group. They measure neither latency nor remote cost.

**Should a poll combine key lookups?** Compare three methods in fresh processes. Read unresolved keys per commit, combine keys for each table up to the request's commit limit, or include the entire pending suffix for that table. Request the whole stream from the original base. For narrower requests start after the covered prefix. All 288 responses matched their materialized controls, including continuation and catch-up state.

| Request, 32 polls each | Per commit | Up to the commit limit | Whole pending suffix |
|---|---:|---:|---:|
| Whole stream | 1,276 / 9,124,930 | 1,256 / 7,972,770 | 1,256 / 7,972,770 |
| One commit | 240 / 2,345,520 | 240 / 2,345,520 | 272 / 2,542,160 |
| One byte, up to 16 commits | 272 / 2,735,575 | 296 / 2,698,567 | 296 / 2,698,567 |

Cells show Lance table reads / bytes in this separate run. Fetching the entire suffix cost more bytes in 16 one-commit cases. With a one-byte target, combining keys reduced bytes in four cases and increased them in twelve. It issued more reads overall. Keep batching optional. Bound speculation by remaining work, resident bytes and the commit limit. A byte target controls delivery and cannot by itself bound the cost of finding the next change.

These are reader tests on scalar data with a fixed schema. The serial control supplied the accepted order and identities. Keep updates and deletes on the detached path until admission, mixed representations, historical pins, retention and bounded work are demonstrated together.

### What an empty poll reads

**E1, E5, read:5.** At `ee414fedd` measure [cut construction](../../crates/omnigraph/src/db/graph_coordinator.rs), the [lineage read](../../crates/omnigraph-catalog/src/commit_graph.rs) and [delivery](../../crates/omnigraph/src/changes/feed.rs) separately. On the [cold branch fixture](2026-11-26-graph-writes-through-one-log.md#cold-reads-through-the-branch-log) limit each poll to one commit. From a handle opened on main, request a named branch. Use a fresh process per position and repeat each poll on the same handle. Compare the exact terminal cursor, block id, parent and row when present.

At depths 8, 64 and 512, resuming one commit behind by id and by cursor had identical results and counters. Starting at `Now` and resuming a caught-up cursor also matched. With the handle bound to main, both empty calls built a forward index of every first-parent link. At depth 512 the first request paid the following costs **before returning zero blocks**.

| Catalog | Active branches | Links indexed | Settled commits loaded | History reads | History bytes |
|---|---:|---:|---:|---:|---:|
| Chain | 1 | 512 | 376 | 4 | 217,794 |
| Branch log | 1 | 512 | 375 | 4 | 215,682 |
| Branch log | 8 | 512 | 2,986 | 11 | 1,676,126 |

These are local history counters, separate from opening the graph, reading the catalog and deriving a diff. When a parent was missing from the buffer and cache, `lineage()` read the settled projection across the graph. The second poll loaded no settled rows but rebuilt all 512 links for a sibling. Binding the handle with `sync_branch` first let the existing cache reuse the cut after a freshness check. In both one-branch catalogs the second empty poll built zero links. Binding also has a cost and did not remove the first history read.

**Selecting only first parents.** Build the same index with the catalog's existing `first_parent_page` reader. With eight active branches the first poll at depth 512 fetched 375 settled rows in four history operations (214,786 bytes). This avoided most sibling history. It still indexed 512 links. Repeating the call returned 375 rows from the selected extents again, this time with no additional history body bytes. Seven feed checks passed before and after the substitution, including merge ancestry, pinned continuation, sparse delivery and cursor scope.

**What the head proves.** An accepted head already names its first parent. Test that fact on the same static file graphs, reading the graph's retained genesis from the main log to verify the feed scope. Keep the branch witness from the captured coordinator. At depth 512 the head and one-behind paths needed zero and one link respectively and no settled history. Two behind, the original fallback still loaded 2,986 rows on eight active branches. All 36 first requests and their repeats matched the writer's cursor and the expected content and catch-up state. This assumes one uninterrupted graph lineage. A deployment must prove origin from its accepted graph lifetime, including after relocation and cleanup.

**Work across internal pages.** Walk 2,048 links. With 64 commits per history call the selected extents returned 12,712 lineage rows in total, counting repeats, against 1,871 in one pass. Both read 1,071,634 history bytes. On a second graph, keep just the last lookup's rows until the next miss. At the same page size, retaining them across calls reduced the count from 12,718 to 1,872. Both variants made eight history reads for 1,051,346 bytes. The scratch map held at most 374 rows in each. This bound excludes the full forward index and decoding buffers. The same effect appeared at depths 512, 1,023 and 1,024. A page size controls neither total work nor peak bytes.

**Keeping a suffix.** For a forward page of at most B commits, follow first parents backwards from the observed head to the requested boundary. Retain only the oldest B children after that boundary and one more to detect a backlog. On a continuation first locate the pinned cut, ignoring newer commits for delivery. Keep its link to the newer history for validation. Preserve the scope and lifetime checks. Never install a partial index as a complete cut.

On a 512-link branch, compare B of one and seven, 14 distances from zero to 511 by both id and cursor, both start modes and two continuations. All 66 successes matched the complete reader's blocks, cursor or page token and catch-up state. At 511 behind with B of one the reader retained two commits and still visited 511. A five-change commit split 2/2/1. After three newer commits the final fragment returned a durable cursor with `caught_up: false`. Fourteen runs with a visit limit one short returned a resource error before any table read. The limit charges visits only. History calls, bytes and elapsed time still need separate bounds.

**Draining a backlog.** Run all pages through one read-only handle on a static 512-link history. With 511 changes outstanding and one commit per page, rebuilding the sibling index visited 261,632 links. The suffix retained two commits but visited 130,816 links in all, summing the remaining distance at each call. Binding once and reusing the complete index visited 512. All three still needed 8,702 log gets for 198,389,616 bytes. For the bound handle, increasing the page to 64 reduced total history bytes from 77,558,585 to 1,460,601, including delivery. Across 27 drains, all 1,974 pages matched the complete reader.

**When the writer advances between polls.** Start on the same 512-link history. Add one commit before each of 32 polls on 12 warm readers. Compare the three methods starting at the head with a limit of one, then 255 behind with limits of one, eight and 64. All 384 pages matched the writer's blocks, cursor and catch-up state. Even the bound handle rebuilt its index at every new cut, visiting 16,912 links per reader. The suffix walked 32 at the head. At a lag of 255 and a limit of one, the suffix visited 8,192 links and fetched 11,968 settled rows counting repeats. The bound handle loaded only 376. With the limit at 64 the suffix walked 677 links and caught up on the fifth page.

**Reusing work after a single append.** Give each reader a bounded interval from the requested boundary to the head it just verified. Admit a new link only when the lifetime matches and the new head names the old head as its first parent. Remove already delivered records and rebuild on a miss. Repeat with 20 readers. All 640 pages agreed. At 255 behind and a limit of one, a capacity of 255 never held the 256 outstanding records at poll time. A capacity of 256 reduced visits from 8,192 to 287 and rows loaded for the walk from 11,936 to 373. Discarding the interval every eight polls took 1,052 visits. All three still read 18,176,192 log bytes and 6,777,540 history bytes including delivery. These capacities count records only. The fixture had one consumer per process and no concurrent release.

**Keep the next records instead of the whole backlog.** Save a contiguous prefix immediately after the consumer's boundary and a separate witness for the verified head. On a single direct append in the same lifetime, discard the consumed prefix. If the retained interval falls short of the head, require enough consecutive records for the page plus the lookahead that proves more remain. Otherwise walk again. A known head cannot fill a missing interval.

Repeat the moving-head test with 28 readers and 32 polls each. All 896 pages matched. At a lag of 255, the number of links visited depended on the page size and on how many records remained useful after each poll.

| Commit limit | 2 retained | 9 | 64 | 255 | 256 |
|---|---:|---:|---:|---:|---:|
| 1 | 8,192 | 1,052 | 287 | 287 | 287 |
| 8 | 4,720 | 4,720 | 817 | 325 | 287 |
| 64 | 677 | 677 | 677 | 353 | 287 |

Each column also needs the head witness. Clearing the 64-record prefix every eight polls raised the first row to 1,052 visits. Every capacity in the first row still read 18,173,376 log bytes and 6,836,676 history bytes. This measures repeated traversal, with no claim about latency or a production cache size.

**Does the proof survive a second writer?** After the warm reader advanced twice, change the branch from another process and compare with a fresh full reader. All 16 results matched at capacities eight and 64. A single append reused the prefix even after a writer claim. A three-commit jump required reconstruction. Deleting and recreating the fork invalidated the old cursor in all four trials, even at the same head. A newly issued cursor for the replacement worked. Both cleanup calls were refused by the experimental log collector. A cached link proves ancestry only. Recheck the availability of the required history on each poll.

**After physical cleanup.** Repeat on the supported manifest chain. Get genesis from the full lineage and measure only the answers here. Warm the reader through the second change, then have another process leave the branch still, append once or three times, or replace all rows. Keep only the latest table version in the four cleanup cases. At both capacities, the six controls without cleanup returned the expected third change. All eight reads after cleanup returned `ChangeFeedGap` with the unchanged cursor and the third change as the first unreadable commit. Four of those eight reused the recorded links. The cold reader agreed in every case.

**Across an exclusive cleanup.** Repeat the same 14 comparisons on the earlier shared log at `4b150beec`. All eight cleanup attempts with an open reader required exclusive access. Close the handle, keep only the branch identity and commit links in memory and let another process collect. Reopen before polling. All eight gaps and six successful replies matched fresh reads, including four gaps with reused links. A cache can save traversal but cannot keep a parent readable. This test drained readers before collection and leaves G13 open.

Use the head for proven recent positions. Reuse a complete index while its cut still applies and it fits the memory budget. A reader following a moving head needs a separate proof for any interval it reuses. Charge retained bytes, validation, eviction and repeated work across pages. Keep the cursor independent of this choice.

### Sharing a wakeup

**E1, E5, read:5.** Test a shared wakeup against a periodic poll per waiter. For the shared hint compare two observations of the same unfiltered `now` cursor. The control compares only the head commit. On any signal each waiter polls its own cursor and scope. All waiters still probe after registration and at expiry if idle.

Run both publishers with 1, 8 and 32 waiters, four controlled ticks and eight schedules. Include a peer commit before subscription, a missed notification, an unrelated write, a claim, same-head recreation, quiet, partial cancellation and cancellation of the whole group. Alternate unfiltered and delete-only readers. The 144 runs use real engine reads and a local test scheduler.

| 32 waiters on the branch log | Per waiter | Shared lifetime and head | Shared commit alone |
|---|---:|---:|---:|
| Quiet, tail lookups after registration and recheck | 128 | 35 | 35 |
| Peer commit at tick 2 without a signal, completion tick | 2 | 2 | 2 |
| Recreate at the same head at tick 2, refusal tick | 2 | 2 | 4 |

In the quiet case each method also paid 64 initial and recheck polls. Sharing replaced three rounds of 32 with three hints, leaving 32 final checks. One waiter saved nothing. A commit before subscription reached all readers on recheck, including an empty block for each delete-only scope. All 366 cancelled tasks released their test permits. The other permits stayed held through the simulated response and all 1,968 were returned.

This measures calls on a file store. The counters cover `LogStore::newest_position` in the reader process. The shared probe used a single local read context. The [server trials](#a-waiting-read-in-the-server) exercise individual owners and serving transitions. Test sustained fan-out and deadlines before setting limits.

### A waiting read in the server

**E4, E5, read:5, read+reclaim.** A disposable extension to the [GET handler](../../crates/omnigraph-server/src/handlers.rs) used the [engine feed](../../crates/omnigraph/src/changes/feed.rs), file graphs and the existing server integration fixtures at `8c387d055` combined with `ac87934a8`. Requests used loopback HTTP or the same router in process. A test channel supplied notifications. The seven server trials ran again with `9de878658`. All 100 recorded checks agreed apart from elapsed times.

**Progress.** Compare an immediate read with a positive wait by cursor and by commit. All 72 comparisons matched across six row limits, three commit limits and two filters. A filtered commit with no rows advanced the cursor without sleeping. Wake a reader with a three-row commit and return the first row. Finish the same page token before and after a second commit. Both replies contained the same two remaining rows and cursor. Only the first said `caught_up: true`. The next read delivered the new commit once.

**Missed wakes.** Publish before registration, during registration, before sleeping, at expiry or after the last check. Cross both selectors and filters with a sent or missing hint. All 40 schedules matched immediate reads at the selected heads. The eight late commits appeared on the next call. Omitting the recheck let a reader sleep with work already available. Most expiry steps used a barrier. A separate unhinted write arrived on the three-second periodic probe within a fifteen-second wait. Eight readers awakened by one hint each returned the same block.

**Before the writer gets its reply (read:2).** [PR 1874](https://github.com/ModernRelay/omnigraph/pull/1874) lets ordinary reads on a claimed branch skip a head probe when the owner knows the latest version and its publications have settled. A feed poll still probes. At `9de878658`, pause a manifest publication after it becomes visible. With and without a claim, the writer and a warm reader saw the same block before the reply. A fresh reader matched it afterwards. Drop the next write’s reply after publication. Resuming by cursor or by commit returned that write once. These checks use the same writer throughout. The [old owner after takeover](2026-11-26-graph-writes-through-one-log.md#warm-reads-after-a-handoff) remains a separate case.

**What to keep from the first probe.** Recreate a fork from its original parent while the reader sleeps. Resolving `after` again returned 200 on the replacement both when it was empty and when it had a new write. Reusing the first probe’s scoped cursor refused both with 400. That substitution alone changed a different answer. After two writes and chain cleanup keeping one version, the waiting read from a commit echoed its internal cursor in a 410. The immediate read echoed none. Preserving the original selector separately restored the same gap and cursor behavior for both selectors.

**Who owns a wait.** All three router cancellations and three HTTP disconnects during sleep returned their slots without another probe. With 126 of 128 observers otherwise occupied, hold one byte from a woken response. Releasing its wait allowance at handler return let a second waiter in and the next ordinary read got 429. Holding the allowance through the byte gave the waiter 429 and the ordinary read 200. The outcome held with either process or graph capacity exhausted. Disconnect, view closure and shutdown during an engine probe each kept the observer until the probe returned.

**Closing a view.** Close and restore unchanged bindings before the old task resumes. Resetting a shared cancellation signal let all four old waits succeed. A signal specific to the old view stopped all four, and new reads succeeded. A subsequent drain still waited for a byte from the predecessor. With a deferred Blob, closing after [stream preparation](../../crates/omnigraph-server/src/export_transport.rs) defeated a check made only at probe completion. Checking again after preparation caught both closures. A response handed off first finished its 22 frames and held the drain through its last byte. The handler can still finish before the HTTP layer takes the result.

**One handoff for every body.** Pause [HTTP ingress](../../crates/omnigraph-server/src/ingress.rs) after the handler returns. Close the view, close and reopen it, or stop the process. Repeat for an empty page, ordinary rows and a streamed Blob. With only the handler checking closure, all nine responses returned 200. When ingress took the response under the [process admission lock](../../crates/omnigraph-server/src/operations.rs), all nine returned 503. Moving closure just past that decision let all nine finish. All 27 drained. The lock covered only the decision. Dropping a refused response and doing I/O happened outside it.

**Two deadlines.** With a 1,500 ms request deadline and 750 ms reserved for the last check, a 30-second wait returned the ordinary empty result after 754 ms. In a separate trial the reader took the expiry path when a thirteenth hint was already pending after the 450 ms idle deadline. Holding the initial check, registration recheck, final check or prepared Blob past the request deadline gave four 503 responses without progress. Each retained one observer until the work finished. Retrying from the supplied cursor found the Blob commit.

The trials used a standalone serving view. The timing and capacities are test inputs. Concurrent stress, delivery to slow clients, policy reload, writer takeover and remote storage remain open.

### Resuming after cleanup

**read:5, read:7, reclaim:1.** A consumer can resume **after** the oldest surviving snapshot even if the feed can no longer produce the change **to** that snapshot. The change also needs the preceding state. When commit 287 was the oldest of four retained snapshots, a cursor after 286 reported 287 as the first unreadable change. A cursor after 287 delivered 288.

Use the [two-spill prototype](2026-11-26-graph-writes-through-one-log.md#linked-history-through-a-second-cleanup) on `4b150beec`. Append two rows per commit for 290 commits. Save each boundary and a page token after the first row of the next commit. In a new process at each stage, test every start from 1 through 289 with [one commit per page](../../crates/omnigraph/src/changes/model.rs). Compare a cursor, an explicit start after that commit and the page token. Run once on main and once on a named branch.

| Stage | Starts that delivered the next commit | Starts that returned a gap |
|---|---|---|
| Before cleanup | 1–289 | None |
| Keep the last four | 287–289 | 1–286 |
| Replace the eligible log bodies | 287–289 | 1–286 |
| Append once more and repeat cleanup | 288–289 | 1–287 |

All three selectors agreed on the boundary. The 1,782 successful reads returned the expected parent, child, rows, final cursor and catch-up flag. Each resumed page finished exactly the original pair of rows. All 5,154 gaps named the correct next commit and returned the input cursor only for a cursor request. These are immediate engine reads on local files. Repeat across wait, wakeup and transport pagination before enabling the proposed interface.

#### When a released change still reads

**read:5, read+reclaim, reclaim:1, G13.** On the manifest chain keep the newest three of 18 inserts. Incidental file retention changes what [today's poll](../../crates/omnigraph/src/changes/feed.rs) can return. An open stream protected the files for commit 1 and another protected commit 2. A new poll after 1 returned 2 even though the [completed decision](../../crates/omnigraph-catalog/src/cleanup_release.rs) excluded both and a fork at either refused. Finish the second stream and sweep again. The same cursor now reported a gap at 2. Both streams finished with the exact original rows. [The WAL trials](2026-11-26-graph-writes-through-one-log.md#what-survives-a-release) use the same build.

**No open readers.** Publish twelve empty loads after a nonempty seed. Each advances the graph commit and leaves all 64 rows in place. Keep three commits and restart. Every one of the twelve blocks still read. With an insert at each step except 2, 5, 8 and 11, the engine returned blocks 2, 5, 8, 11 and 12. Only 11 and 12 still had both endpoints. A cursor and an explicit start agreed on main and on a named branch, unfiltered, filtered to edges or filtered to deletes. Checking the completed decision first returned just 11 and 12 in both workloads. This matters even for a consumer that would receive zero rows.

**Cleanup between blocks.** Append three rows per commit. Hold the seed and commits 1, 2, 3 and 15 open. Pause a poll after it admits and completes block 1, finish cleanup and ask for the rest. Separately try each of the 18 changes from a saved cursor, an explicit start and a token after its first row. Repeat on both branches. The three selectors agreed at every position.

| Prototype admission rule | Blocks delivered on a fresh one-block request | Last block in the paused poll | Decision loads for 18 uninterrupted blocks / across cleanup |
|---|---|---:|---:|
| Open the files | 1–3, 16–18 | 3 | 0 / 0 |
| Check each child | 16–18 | 1 | 18 / 2 |
| Check both endpoints against the poll’s initial decision | 17–18 | 3 | 1 / 1 |
| Reload for each pair | 17–18 | 1 | 18 / 2 |
| Reuse until a local sweep takes exclusive access | 17–18 | 1 | 1 / 2 |

The last variant replaced a process-local marker under the [existing sweep gate](../../crates/omnigraph/src/db/write_queue.rs). Each admission checked it under the shared gate before pinning its inputs. The counts measure calls to load the decision. A call can require several storage requests. The test used immediate engine polls on local files. It leaves served waits and cross-process exclusion open.

**Cleanup during admission.** Stop a poll for block 2 after checking the decision and before acquiring either pin. The collector's request for exclusive access waited. After the poll pinned both snapshots and released the shared gate, the sweep ran before the poll read the rows. Both snapshots survived. A fresh poll from the same cursor already got a gap at 2. The admitted poll returned the three rows, or the remaining two on a page token, with a cursor after 2. It stopped before 3.

Cancel before pinning and the first sweep removes both old pins. Cancel after pinning, or finish normally, and the next sweep removes them. All eight schedules agreed on main and a named branch. The shared gate only needs to cover the decision and pin acquisition here. The pins must outlive the gate.

**Can an older change survive below the floor?** Keep the newest three of 18 commits and create two real forks. With forks at 2 and 3, the collector retained both bases. The prototype admitted changes 3, 17 and 18. Move the second fork to 4 in a fresh run. Both forks still exported their exact rows, but only 17 and 18 were readable as changes. Change 4 needed the released parent at 3. A single low watermark would lose the first case. Treating the interval between retained bases as readable would invent the missing history in the second.

The other writer exited before cleanup. On main and a named branch, try all 18 positions by cursor, explicit start and partial page token. Check with a reader holding 1, after it finished all 67 rows and a second sweep ran, and after restart. All 648 starts agreed with the completed decision for the two endpoints. The reader's pin never made change 2 eligible.

### Destination measurements

A local CLI experiment with Omnigraph 0.18.1 on macOS arm64 compared three existing paths. Each run began with a fresh keyed type containing a string and an integer. Each published one insert, one delete and the updates shown. All 72 runs checked every final row and one complete target block with the expected ids, operations and values. Times are median milliseconds from the first write command through target publication. They include CLI startup, branch creation and staging where applicable. Input materialization, journal I/O, source reads, verification and branch deletion are excluded.

| Rows | Updates | Runs per path | Full overwrite | Staged merge | Staged proposal and publish |
|---:|---:|---:|---:|---:|---:|
| 100 | 1 | 6 | 36 | 168 | 187 |
| 10,000 | 1 | 6 | 49 | 174 | 200 |
| 100,000 | 1 | 6 | 256 | 158 | 187 |
| 100,000 | 10,000 | 3 | 211 | 581 | 613 |
| 250,000 | 1 | 3 | 489 | 151 | 191 |

The large update used two staged keyed loads. At 250,000 rows the overwrite supplied 13,777,791 JSONL bytes against 103 for the staged load plus a delete statement. With branch deletion included, the proposal took 221 ms at that size. CLI statistics counted 40 logical storage puts for that path and 11 for overwrite. The extra requests can matter on remote stores. The trial counts and ranges do not establish a routing threshold. Direct overwrite erased an unrelated write in a separate stale-image control.

A cyclic reassignment of unique integers succeeded in one keyed load at 8,192 rows. At 8,193 the [keyed load bound](../../crates/omnigraph/src/storage_layer.rs) refused it. Both first chunks of an 8,192 plus one partition violated uniqueness. Every changed row needs the next row to release its value, so no nonempty proper subset of these final replacements is legal. An overwrite on a staging branch followed by proposal publication succeeded in one target block. A second run preserved a disjoint target insert made after the fork. This tests one type and constraint. It does not authorize blind replacement of a shared projection.

### Loading the after-images

**E2, E4, write:2, write:5, G6.** Using the [CLI at `f57abf60e`](https://github.com/ModernRelay/omnigraph/blob/f57abf60e7e3af1f8fa965ce3851fe6b8a9239a0/crates/omnigraph-cli/src/commands/transfer/args.rs#L17-L22), clear a nullable property on A, insert C and either keep or delete B in one commit. Give the destination an extra row Z of the same type that must survive. Poll one change per page. Load the two after-images as returned, with the null omitted or with it explicitly set. Compare the whole destination with the intended result, repeat the load and check the target feed.

| Mode | Result for these inputs |
|---|---|
| `append` | Refused the existing A. C stayed absent. |
| `replace` | Cleared A's property in all three mappings. Kept B and Z. |
| `upsert` | The feed supplied an explicit null. Keeping it cleared the value. Omitting it left the old value. Kept B and Z. |
| `overwrite` | Removed both B and Z. A separate type stayed intact. |

No mapping reproduced the transaction that deleted B while preserving Z. Across the 24 cases, all 18 successful replays kept the same rows and each added a commit with an empty change block. Use the source identity and a durable record of delivery to recognize a replay. Comparing final rows alone cannot detect an extra commit.

### Can a mixed write reuse proposal recovery?

A test-only Rust prototype at Omnigraph revision `1b4dc8ddb5b1` resolved three disjoint keys on a pinned table, staged typed rows through the [merge writer](../../crates/omnigraph/src/exec/merge.rs), validated the candidate and used the conditional graph publisher. It could publish immediately or return an unpublished commit without a staging branch. Each trial inserted, updated and deleted one row on a fresh local graph. Four rotations per size gave these median milliseconds through publication.

| Initial rows | Full overwrite | Staged merge proposal and publish | Typed immediate | Typed proposal and publish |
|---:|---:|---:|---:|---:|
| 100 | 12.77 | 112.54 | 30.84 | 48.71 |
| 10,000 | 125.49 | 276.43 | 34.26 | 53.11 |
| 100,000 | 1,117.91 | 1,687.32 | 45.24 | 60.64 |

All 48 trials checked every final row and exactly one caught-up feed block with the expected ids and operations after reopen. All 12 typed proposals returned the same receipt on a second publication by id. A separate proposal left the head unchanged and failed the [proposal lifetime check](../../crates/omnigraph-catalog/src/unpublished.rs) after an intervening write. A uniqueness conflict and an injected error after detached writes each left the previous head and rows intact.

This supports testing a change set with existing proposal recovery. These in-process Linux debug builds used prepared typed inputs against JSONL and a delete query for staging. They exclude journal writes, cleanup, retries and verification. Do not compare these times with the CLI trials or infer WAL performance. The fixture covers one keyed node type. Before exposing an interface, test multi-type constraints, edge identity, schema changes, budgets, real crashes and policy changes, then compare served release builds with equivalent input decoding.

### Can one Lance merge implement a change set?

At table scope, yes for the tested disjoint keys. A PyLance 15.0.0 probe on V2.2 merged an update and an insert with three treatments of unmatched target rows. Keeping them deleted nothing. Deleting them all lost an unrelated row. A predicate selecting just the intended key produced the required result. With and without stable row ids all six detached commits left the base unchanged. Each transaction reported `Update`. With stable row ids the delete delta returned zero, two and one ids respectively.

The [writer guard](../../crates/omnigraph/tests/forbidden_apis.rs) forbids this delete arm in the engine. The [candidate scan](../../crates/omnigraph/src/changes/candidate_scan.rs) requires durable proof before omitting the delete pass on an update. A mixed transaction cannot carry that proof. Keep the existing detached rewrite path. Reconsider the single-merge optimization only with typed key selection, final graph validation and a demonstrated complete fallback or explicit delete coverage through every reader. Compare the cost of finding unmatched target rows as well as the number of writes.

### Remaining tests

Make the [served trials](#a-waiting-read-in-the-server), [engine schedules](#capturing-the-query-and-resuming-its-feed) and [wake tests](#sharing-a-wakeup) permanent in the server integration suites `data_routes`, `auth_policy` and `openapi`. Test the commit budget on every continuation, including an empty filtered block and a server that ignores the parameter. Require identical complete blocks and terminal progress for immediate and waiting reads of each fixed history. Commit between query capture and response delivery, and again before the first feed read. Require both commits in order. Recreate the branch at the same head and require both the original pair and the old cursor to fail. Test the same cases for a fork reader denied historical access. Inject a commit before registration, between registration and recheck, during sleep and at expiry. Drop every wakeup. Require zero skipped commits, zero unauthorized images, zero leaked permits after cancellation, and no busy loop. Test continuation, fork inheritance, merge, deletion and recreation, policy reload, failed final probe, schema refusal and cleanup. Compare staged state with a new pinned export after every restart.

## Rollout

The standalone adapter exercises baseline translation and explicit selectors over the existing protocol. First expose the existing commit budget and test continuation through both transports. Next expose and test the observed head on branch queries and the corresponding feed precondition, including a fork with different snapshot permissions. Then test waiting and refusal under an exact shared contract, update OpenAPI and the CLI together, and measure idle and saturated workloads. Keep polling available independently of any graph log migration.

## Unresolved questions

- Can the managed issuer and the direct operator enforce one active assignment through copy, rollback, concurrent routing and relocation? Test each transport using an old credential and an unbound cursor as controls.
- Which limits on cut construction, waiting and the end-to-end deadline preserve immediate read capacity and prompt drains under fan-out, deep history, cold starts, missed notifications and slow storage?
- Which deterministic single-image GQ expressions can share the compiler and evaluation path across baseline and feed at bounded cost? Test schema boundaries, edge closure and paging before adding a served selector.

## Decision log

- 2026-12-25. Proposed a bounded wait on the existing poll after a local round trip. Kept destination transaction fidelity separate from state replication.
- 2026-12-25. Revised the proposed interface after separating initial state, exact identity, durable progress and incomplete transport. Supersedes retaining the poll verb, the implicit start, two cursor names and cursor-only waiting. Requires explicit starting intent and a versioned transition. A branch recreation probe rules out an id-only query handoff.
- 2026-12-25. Superseded the query opt-in as the first implementation. Capture the feed boundary before running a pinned query. The local experiment verified the ordering with a baseline. The decision on branch-only readers depends on the policy test.
- 2026-12-25. The served fork test supersedes the proposed start-at-now commit field. Use the branch lifetime and commit captured with the query. The baseline remains the initial state transfer for a full replica.
- 2026-12-25. Reuse branch lifetime and effective commit as values. Keep publisher guards, cursors, page tokens and consumer checkpoints distinct. A shared-prefix cursor passed on two writable clones and yielded different suffixes.
- 2026-12-25. Prefer the existing commit budget for transactional delivery. Batch only with durable ordered progress. Keep typed change sets experimental and reuse proposal publication for recoverable writes.
- 2026-12-26. Decouple retry identity from a commit window. Keep source progress and destination outcomes separate even if the target can recover an identified no-op.
- 2026-12-26. Require an exact contract for the new read. Preserve the current request lifetime, bound the share occupied by waiting requests through the last producer and response owner and test cancellation separately from receiver drop. Start with immediate reads on MCP.
- 2026-12-26. Bind strict continuation to an independently verified deployment and the applied graph lifetime. A copied cluster shared every tested internal identifier through its first divergent write.
- 2026-12-26. Filter by membership on either present image. Leave general query maintenance and event-specific conditions outside the first transport.
- 2026-12-26. Require settlement of earlier destination writes before reporting delivery even when the new projection matches. A stale conditional update succeeded after a no-op with an unchanged head.
- 2026-12-28. Add [replay across a writer restart](#evidence-and-tests) to the immediate and waiting read criteria. A commit observed before its writer receives a reply must remain replayable under the same access and retention conditions.
- 2026-12-29. Check the [resumed replica](#evidence-and-tests) against an independent export. A cursor can reach the correct commit after a reader missed a row.
- 2026-12-29. Test the [same retention boundary](#resuming-after-cleanup) with a cursor, an explicit commit and a page token. A partial change gives no durable progress.
- 2026-12-30. Test the [observed branch and commit](#capturing-the-query-and-resuming-its-feed) across reuse and restart. Share only [wakeup hints](#sharing-a-wakeup). Keep each waiter's scoped poll and final check.
- 2026-12-30. Check the [saved proposal](#recovering-a-proposal-after-the-target-moves) after target advancement and name reuse. Bind delivery progress to the destination lifetime even on a successful retry.
- 2026-12-30. Separate the cost of [building the cut](#what-an-empty-poll-reads) from the commit budget. Measure equivalent positions, repeated polls and branch binding.
- 2026-12-30. Compare [backlog delivery](#what-an-empty-poll-reads) on a static branch and one advancing before every poll. Require fresh evidence before reusing earlier work.
- 2026-12-30. Require [page continuity through a flush](#reading-across-a-flush). Separate [reuse of first-parent links](#what-an-empty-poll-reads) from the proof that the records are still readable.
- 2026-12-30. Check [the previous image](#recovering-the-previous-image) against the effective parent at every coverage boundary. Require an accepted head before reporting catch-up and recheck retention after reopening.
- 2026-12-30. Include [historical branch checks](#historical-branch-checks-after-a-flush) in the dependencies of a retained change.
- 2026-12-30. Separate [feed progress](#read-protocol) from resolving a lost write reply. Keep the cursor independent of writer recovery.
- 2026-12-30. Require [complete delivery](#a-reader-stops-during-delivery) before using a continuation. Check replay after the last image and output failure after the closing brace.
- 2026-12-30. Test [complete rows and keyed patches](#loading-the-after-images) with an explicit null, a missing property, a delete and a replay. A repeated load can publish an empty change block.
- 2026-12-30. Check the [observed branch lifetime](#capturing-the-query-and-resuming-its-feed) for a destination write. A replacement can refuse an old cursor while accepting a write conditioned on the original commit.
- 2026-12-31. Require a total order for a reproducible [limited projection](#when-the-first-row-changes-without-a-commit). Even with an explicit sort by count, a change of plan can select a different tied group while the cursor stays put.
- 2027-01-01. Check the completed release at [each block admission](#when-a-released-change-still-reads). A pinned file can outlive the right to start another read of the change.
- 2027-01-01. Bind a wait to the first observed branch lifetime. Preserve the supplied checkpoint for errors. [Order response handoff against closure](#wait-admission-and-cancellation) and keep a closed view’s cancellation separate from the count of draining responses.
