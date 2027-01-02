# Remote Graph Operations

Managed env/file/exec and `oauth_client_credentials` profiles keep exchanged
credentials only in invocation memory; ordinary resource access and credential
export need no OS store. They still verify identity with the control plane.
Human/store profiles, and explicit `cluster token` for providers other than
OAuth, require secure custody; OAuth `cluster token` reports issuance metadata
without persisting anything. There is no plaintext or provider fallback.

Remote commands address an `omnigraph-server`; the server executes the graph
operation and the CLI only receives its HTTP response. Network failure can hide
a successful publication, so retry decisions must use graph evidence rather
than the transport status alone.

## Address the graph

Add a server target with `auth: {provider: token, source: {store: {}}}` using
[operator configuration](https://github.com/ModernRelay/omnigraph/blob/main/docs/user/cli/targets.md), then install it:

```bash
printf '%s\n' "$TOKEN" | omnigraph credentials set --target production --stdin
omnigraph query get_person --target production --graph knowledge \
  --params '{"email":"ada@example.com"}' --json
```

`--target NAME` selects a registered resource; otherwise `defaults.target` applies.
`--graph` or its `default_graph` selects the graph. Remote inline URLs and Unix
socket targets are unsupported. A server target's own `auth` provider (for a
managed target, its pinned profile) is the only credential source. Do not use deployment `--config` on data commands. Folder metadata never
routes operations; diagnostics go to stderr.

## Successful write receipts

With `--json`, a successful effectful data `mutate` or `load` returns `commit` with
the exact `graph_commit_id` and metadata published by that attempt. A successful
mutation that matches nothing, or whose updates assign no Blob and change no value, returns `"commit": null`.

GQ branch statements are different: inspect `outcome`. Creation/deletion return
null commits despite their branch effects. A merge returns the exact commit it
published, or `"commit": null` when the target was already up to date. See
[branch statements](changes.md#branch-statements).

Persist the receipt with downstream state when a workflow needs an audit or
resume position. Do not infer the published commit by listing history after the
write; another actor may commit in between.

## A 504 means the outcome is unknown

A gateway can time out after the server has published. A `504` therefore does
not prove success or failure:

1. Do not immediately repeat the write.
2. Inspect the target branch and the intended entity effect.
3. Retry only when that evidence proves the original attempt did not land.

Use server addressing for the checks too:

```bash
omnigraph commit list --target production --graph knowledge \
  --branch main --json
omnigraph export --target production --graph knowledge \
  --branch main --type Person > /tmp/people.jsonl
```

For `load --from <base> --branch <review>`, inspect the review branch rather
than assuming branch creation means the load landed. Strict inserts of unkeyed
nodes and edges can duplicate on a blind retry. A repeated keyed `insert` or `load --mode append` refuses an existing id.
Use `upsert` for partial edits and `replace` for complete rows.
Verification
is still safer when the requested value matters.

## Conditional mutations

When a mutation is derived from returned rows, protect it with the commit pinned
to those rows:

```bash
omnigraph query find_person --target production --graph knowledge --json
omnigraph mutate update_person --target production --graph knowledge \
  --params '{"name":"Ada"}' --if-commit <graph_commit_id> --json
```

An intervening branch commit makes the condition fail. HTTP returns `412` with
`precondition_failure: {expected, actual?, branch}`. The CLI exits `4` if the command
had no earlier effects. A direct command whose `--claim` advanced the writer
epoch before the mismatch exits `2`, and so does a mutation that created its
branch with `--from` before the mismatch. Re-read the `branch` the failure
names before choosing a new condition. Fetching a head id after the read does
not close the race. With `--from`, a missing branch is created by the write;
see [a branch created by its first write](changes.md#a-branch-created-by-its-first-write).

Over HTTP, beside the `Omnigraph-Http-Api: 1` header every graph request
needs, send the raw id in the `Omnigraph-If-Graph-Commit` header to
`POST /graphs/{graph_id}/mutate/if-graph-commit` or
`POST /graphs/{graph_id}/queries/{query_name}/if-graph-commit`. For a stored mutation,
include `"expect_mutation": true` in the JSON body. The plain routes reject the
header. Never fall back to the unconditional route after a refusal.

## Typed failures and recovery

- A `429 Too Many Requests` can mean the server is busy streaming exports,
  baselines or change pages. Honor `Retry-After` and retry a refused read
  from the same position. A write refused at admission did not start.
  The CLI marks this case with exit `75` and a `disposition` whose
  `action` is `retry`, only when no earlier step of the command took effect.
- Before a response starts, HTTP queries stop on disconnect or after
  30 minutes (`503 service_unavailable`). MCP reads have a 30-second deadline.
  A deployment can interrupt reads of the affected graph (`503 graph_unavailable`).
  Honor `Retry-After` and retry the read when the graph is ready. A lost write
  response still requires reconciliation before any replay.
- A managed NDJSON `load` automatically retries a native HTTP `408`
  `request_timeout` up to twice when the server confirms `effects: none`,
  `action: retry`. If uploads routinely exceed the server's 30-second default
  body deadline, use smaller incremental batches. After a lost response,
  inspect the target branch before resubmitting a batch.
- Structured `read_set_conflict` means the branch was recreated or its schema
  changed while the write prepared, or another process kept overtaking it. A
  write merely overtaken by another write, an update or delete included,
  reruns on the new head instead. Refresh and reconsider the operation; an
  unchanged retry need not succeed. Use `--if-commit` to refuse a write when
  the head moved. Commit conflicts use generic `conflict`,
  so HTTP `409` alone does not identify a retryable case.
- A load refused before its first effect (a malformed, unknown or invalid row,
  a missing edge endpoint, a `load csv` source the external Blob policy refuses)
  answers `400` `bad_request` with `effects: none` and `action: fix`, on
  `/load`, `/load/ndjson` and `/mutate` alike: correct the input. After a
  `from` fork of a missing branch the same refusal is `effects: partial`.
  The write does not undo the fork. Someone else may have deleted it.
- `key_conflict`: an append or strict insert found an existing id. Decide
  whether that entity is the intended one; do not silently turn the operation
  into an upsert.
- `staged_object_expired` (HTTP `409`, `action: retry`, `effects: none`): a
  write that stalled between staging and publishing for about seven days, or
  whose staged file (including a Blob sidecar) the store no longer holds,
  was refused before it published.
  Send the same request again; it stages fresh files.
- `writer_fenced` (HTTP `409` with `writer_fenced: {held?, read?, current,
  admission?, current_admission?}`): the branch's writer epoch refused the
  writing process, because another process claimed the branch or the serving
  one holds no claim there. Nothing was written and the same request to the
  same process is refused again. The one exception is a `branch delete`
  refused with `effects: partial`: it already ended the branch, which lists as
  `deleted (retirement pending)`. A cluster server claims each graph's `main`
  before it serves writes. `current_admission` means a later cluster
  admission took over: the answering server has closed write admission on
  every graph, so send new work to the current server and look up earlier
  work by its original id. No HTTP route claims a branch; an operator claims
  `main` with `--claim` on a direct command after stopping the server
  ([cluster](cluster.md)). Report the refusal to the operator and do not
  retry. A process another one replaced can answer reads from before the
  claim until a write of its own is refused.
- `branch_exists` (HTTP `409`): `branch create` named a branch that exists, a
  not-ready one included, or a name that is a `/`-path ancestor or descendant
  of a live or not yet retired branch (`review` blocks `review/x`, and
  `review/x` blocks `review`). Pick another name, or `branch delete` the holder.
- `branch_deleted` (HTTP `409`): the branch was deleted under the operation,
  or its retirement is pending after an interrupted delete. Nothing was
  written; `branch list --detailed` shows `deleted (retirement pending)`, and
  the next `branch delete` of the name finishes it.
- `branch_not_ready` (HTTP `409`): the branch's create wrote no tree. Reads and
  writes refuse until `branch delete` removes it; a new `branch create` then
  starts the name again.
- `recovery_required` (HTTP `503` with `recovery_required.operation_id`):
  when it identifies an already published schema apply,
  the table pins and accepted schema contract are durable together; only the
  process view may still need refresh. Reopen the graph read-write or restart
  its server rather than replaying the change. Follow the error message's
  remedy; do not replay the write.

The effect-free conflict details are distinct from a lost response or a recovery
requirement. Neither HTTP `409`/`503` nor a CLI failure exit is a universal retry
signal. On data-plane commands, exit `1` means nothing started, exit `2` that
effects are unknown or partial, exit `4` a failed condition such as a
precondition or `--as` assertion, exit `75` a busy refusal that may be retried
after `Retry-After`, and exit `64` a refused command line. Managed `cluster
plan`/`apply` keep their own mapping (refusal `2`, local deadline `5`); managed
lifecycle commands (`cluster create`, `delete`, `undo-delete`, `operation`)
exit `4` for recovery required.

## macOS credential-store failures

If an upgrade triggers repeated Keychain prompts, stop automatic retries. Record
the redacted operation/category/OSStatus and installed version; inspect signing
metadata with `codesign -dv --verbose=4 "$(command -v omnigraph)"`, not credential
exports. Ad-hoc builds lack upgrade-stable code identity, and distinct entries
can share a service label. Do not reset the Keychain, loosen item ACLs, or switch
credential sources implicitly. Stable release signing and access-error diagnosis
are separate requirements; successful approval of one item proves neither.

## Read large output safely

Redirect large schemas and exports to a file before inspecting them so an agent
or terminal output cap cannot silently truncate the result:

```bash
omnigraph schema show --target production --graph knowledge > /tmp/schema.pg
wc -l /tmp/schema.pg
```

For ordered downstream consumption and durable cursors, use
[commit changes and change feeds](changes.md) instead of polling commit lists.
