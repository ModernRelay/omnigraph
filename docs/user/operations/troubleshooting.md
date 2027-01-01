# Troubleshooting

CLI failures include a human-readable message. Add `--json` where supported to
receive structured fields suitable for automation. Every HTTP error the server
answers, an unknown route, a method the route does not serve and a malformed
body, query string or path parameter included, uses a JSON body with `error`,
`code`, `disposition` and optional details for conflicts, limits, Blob ranges,
external sources, or recovery. A malformed request is `400`, a body without a
JSON content type `415`. MCP tool calls report the same body beside the HTTP
status ([MCP](mcp.md#results-and-errors)).

Do not parse human-readable error text when a structured field is present.

## Server discovery

Remote graph commands first make an anonymous `HEAD /healthz` request to the
configured service root. Discovery sends neither the data bearer token nor URL
Basic-auth credentials; reverse proxies must allow that public probe. A timeout
or connection failure is reported with a credential-safe cause category and
means the data request was not sent. HTTP discovery refusals retain their status.

## HTTP errors

The `ErrorCode` schema in `openapi.json` lists each code together with its HTTP status.

| Status | Meaning | Usual action |
|---:|---|---|
| 400 | Invalid request, query, schema, configuration, or external-Blob policy, including an update that must carry a stored external Blob reference the policy does not admit | Correct the request; retrying unchanged will fail again. For a stored reference, assign that property in the same update (a new value or null), or admit its base in the policy |
| 401 | Missing or invalid bearer token. `WWW-Authenticate` says which: `error="invalid_token"` when the server refused the token sent, and `resource_metadata` when the server accepts OAuth sign-in | Supply a token configured by the server. The CLI sends a token only to the server it is keyed to; see [server credentials](../cli/index.md#use-a-server) |
| 403 | The resolved actor is not authorized (`forbidden`), or a valid OIDC token's subject is not in the server's admission file (`not_admitted`) | For `forbidden`, change policy or use an authorized identity. For `not_admitted`, signing in again cannot help: the server's operator must admit the identity |
| 404 | Graph, query, branch, entity, or route is unavailable | Check the name and applied cluster revision; stored-query denials may also appear as 404 |
| 405 | The path is served, but not with this method (`method_not_allowed`) | Use a method the `Allow` header lists |
| 408 | The request body did not arrive before its deadline (`request_timeout`) | Send the request again; nothing was admitted |
| 409 | Concurrent change, duplicate ID, merge conflict, existing resource, incompatible full-text index, a branch whose writer epoch refuses the writing process (`writer_fenced`), a write whose staged file `cleanup` may have collected (`staged_object_expired`), a `branch create` of a name a branch holds (`branch_exists`), a branch that was deleted (`branch_deleted`) or whose create wrote no tree (`branch_not_ready`), or a commit no branch can start at (`branch_start_refusal`) | Inspect structured details; not every conflict is retryable. A not-ready branch is removed by `branch delete`; a deleted branch's retirement is finished by the next `branch delete` |
| 410 | Required change-feed history was reclaimed, or a completed cleanup release excludes a fork or merge input (`snapshot_released`) | Capture and durably install a new baseline, then resume from its terminal cursor; choose a retained input for a fork or merge |
| 412 | Blob entity-tag or graph-commit precondition failed (`precondition_failed`), or `Omnigraph-If-Actor` named another actor than the credential (`actor_mismatch`) | For `precondition_failed`, refresh the Blob ETag (a Blob write's `blob_precondition_failure` names the current one), or re-read the branch and retry the mutation with its current graph commit. For `actor_mismatch` nothing ran: use the named actor's credential or correct the header; retrying unchanged fails again |
| 413 | Request or operation exceeded a bounded resource limit (`payload_too_large`) | Split or reduce the operation using the reported limit. Blob limits are listed in [Blob limits](../blobs.md#limits) |
| 415 | The body's content type is not one the route accepts (`unsupported_media_type`) | Send JSON with `Content-Type: application/json`, or the type the route names |
| 416 | Blob byte range is outside the value (`range_not_satisfiable`) | Use the returned length to choose a valid range |
| 424 | An allowed external Blob source could not be read | Restore source availability or correct its URI/credentials |
| 429 | Server or per-actor admission limit reached, including busy [response streams](../deployment.md#admission-limits) | Honor `Retry-After` and check the whole-command disposition below. Retry a refused change page from the same position |
| 500 | Server or stored-data integrity failure | Check server logs; do not assume partial success. A Blob delivery, change-route or streamed-response failure logs its error class (`error_variant`, and `storage_kind` for a storage failure), never its storage path; see below |
| 503 | Admission is closed, the server's OIDC identity snapshot has expired, or the graph is not served (`service_unavailable`, `graph_unavailable`, both with `Retry-After`), or a published schema change requires completion (`recovery_required`) | Inspect the structured error; generic 503 is not permission to repeat a write |

A `GET` or `HEAD /blob` 500 logs `error_kind="blob_pre_header_internal"` with a
`stage`. `target` is a failure resolving a snapshot target for a policy-gated
request. `cell` is any failure of the engine's Blob read, including the branch
or snapshot resolution the engine does itself. `transport` is the server's own
refusal before headers, logged with `error_variant="unclassified"`. A managed
Blob body that fails after the headers logs the byte range under one of
`blob_payload_read` (with the error class), `blob_payload_short_read` (with
the returned and expected byte counts) or `blob_payload_permit_closed`.

A change route (`GET /changes`, `POST /changes/baseline`,
`GET /commits/{commit_id}/changes`) answers an internal failure with a fixed
500 and logs `error_kind="change_route_internal"` with `error_variant`,
`storage_kind` and `manifest_kind`. A change route that requires recovery logs
the `operation_id` the 503 reports. An export or change-baseline response that
fails after its 200 headers ends with an incomplete body and logs
`error_kind="served_stream_failed"` with `stream` (`export` or
`change_baseline`) and the same error class. None of these logs carries the
error's message, which can hold object URIs or credentials.

A graph-head `412` includes `precondition_failure` with `expected`, `actual`
when available, and the `branch` whose head was compared: the write's branch,
or the base a mutation named with `from` while its branch did not exist. A change-feed `410` includes `change_feed_gap`; retrying
the same cursor cannot recover its missing history.

A `400` that refuses a query includes `diagnostic`: the stable code (`Q…`
parse, `T…` typecheck), `position` (`line`, `column`, `byte`) for a parse
refusal or `stage` (and `expression` when known) for a later one, `expected`,
and `fix` when one exists. Act on the fix; a retry of the same source fails
the same way. See [Diagnostics](../queries/diagnostics.md).

## Failed data-write commands

Every server error body, and every CLI data-write and read failure, carries a
`disposition`: `effects` is `none`, `partial` or `unknown`, and `action` is
`fix`, `refresh`, `retry`, `recover` or `reconcile`. The server decides it for
the request it answered by the first row that matches:

| Error | `effects` | `action` |
|---|---|---|
| Any error before the request submitted a write | `none` | the refusal's own |
| A write whose completion the server could not settle; `code` becomes `outcome_unknown` unless the action is `recover` | `unknown` | `reconcile`, or `recover` |
| A refusal before the write started (`401`, `403`, `412`, `429`, `api_contract_mismatch`, `actor_mismatch`), a refusal the engine gives before its one publication, with or without details (a malformed, unknown or invalid row, a missing edge endpoint, a source or Blob URI the external Blob policy refuses, a merge, key, read-set or dataset-version conflict, a writer-epoch refusal, a resource limit, an external Blob source, a query diagnostic), or a failure the engine proved published nothing, such as a storage failure before publication; `code` is kept | `none`, or `partial` when an earlier step of the write published, such as a load that forked its missing branch | the refusal's own |
| Any other error after a write, one the engine cannot type as a refusal, which may follow its publication; `code` is kept | `unknown` | `reconcile`, or `recover` |

A refusal's own action follows its code: `recover` for a recovery intent or a
full-text index to build, `retry` for `too_many_requests`,
`service_unavailable`, `graph_unavailable`, `request_timeout`,
`staged_object_expired`, `cancelled` and `deadline_exceeded`, `fix` for
`unauthorized`, `not_admitted`, `bad_request`, `api_contract_mismatch`,
`actor_mismatch`, `not_found`, `method_not_allowed`, `unattached_cannot_publish`,
`branch_start_refusal`, `snapshot_released`, `payload_too_large`,
`unsupported_media_type`, `range_not_satisfiable` and `result_too_large`, and
`refresh` for the rest: `forbidden`, `precondition_failed`, `conflict`,
`writer_fenced`, `branch_exists`, `branch_deleted`, `branch_not_ready`,
`external_blob_source`, `change_feed_gap` and `internal`. A write the server
could not settle answers `500`. `cancelled`, `deadline_exceeded` and
`result_too_large` come only from [MCP](mcp.md) and carry no HTTP status.

The CLI reports the server's disposition when that request was the command's
only effectful one, and otherwise its own account of the whole command, so a
lost response is `unknown` with `reconcile`. A read command changes nothing, so
its failure has `effects: none`; `branch merge --dry-run` is such a read. A reply
that contradicts its request (a merge receipt for another branch, a dry-run answer
saying no dry run ran) is `unknown` with `reconcile` whatever the command. JSON
mode writes the failure to stdout, or to stderr when part of the result, such as
a streamed page, already reached stdout. Stdout then keeps the bytes already written, which can end inside an
unfinished object, as for `diff`, `branch diff`, `commit changes` and
`changes poll` with `--json` when they follow every page, and the failure
document is on stderr. Human mode prints the `disposition` line on stderr. A
target refusal on these commands, such as a target that holds no graph
(`not_found`, `effects: none`), exits 1 with `action: fix`. HTTP failures also
retain `http_status` and, when present, the original `retry_after` string.

This includes `commit publish` and `commit drop`, as well as their `mutate`
statement forms. If a response or result output is lost, inspect the commit's
current state before another attempt; an output failure does not undo the write.
The same applies to `load`, `blob put`, `blob clear` and `schema apply`: a closed
output pipe or failed result flush can follow a successful write. The CLI exits with a failure
and does not repeat the operation. If stdout cannot carry a JSON failure, stderr
reports the undelivered diagnostic and its disposition, and the exit still
follows it.

For the data commands the CLI classifies (queries, reads, `load`, `mutate`,
branch, commit, schema and Blob commands, and aliases), the
exit follows from the disposition:

| CLI exit | What to do |
|---:|---|
| 0 | The operation succeeded or was a no-op. A merge can separately report a source-deletion failure without losing its successful result. |
| 1 | `effects: none`: the command changed nothing. Inspect the action and details, correct the cause and run it again. |
| 2 | `effects: unknown` or `partial`: the command may have had effects, or an earlier step of it did. Read the target, and reconcile or recover as `action` says, before another attempt; a conflict, resource limit, incomplete response or lost connection does not by itself permit repeating the write. |
| 4 | A condition you set did not hold, with no earlier command effects: a verified write precondition or an `--as` assertion. Re-read the branch and choose a new precondition deliberately. |
| 75 | `effects: none` with `retry`: the server refused before starting, as when the actor is busy. Honor `Retry-After` and bound any caller retry. |
| 64 | The argument parser refused the command line before anything ran (`EX_USAGE`); an addressing refusal inside a command, such as two scope flags, exits 1. |

Maintenance commands (`init`, `optimize`, `index build`, `index rebuild`,
`cleanup`), `cluster`, `policy`,
`target`, `credentials`, `mcp`, `studio` and the managed commands keep their own exits for now:
their exit 1 does not by itself say that nothing changed, so read their report;
`mcp` answers each relayed request with its own disposition.

A served write refused with `401` `unauthorized`, `403` `forbidden` or `400`
`api_contract_mismatch` exits 1 with `effects: none`, and `action: refresh` for
the policy denial and `fix` for the others. The server answers these before it admits the write:
bearer authentication, then the API contract header, then policy. Fix the
credential, the policy grant or the client before running the command again.
If a server target with `auth: {provider: anonymous}` receives a 401, the CLI
adds `missing_credential` with `target`, `auth: "anonymous"` and a setup `hint`.
A missing credential for a token or exec provider refuses locally before any
HTTP request. The server's `error` text is unchanged.
The status counts only with its matching `code` in a response that carries the
server's API contract header: a bare `403` from a proxy stays `unknown` with
`reconcile`, and a refusal that also reports recovery work stays `recover`.

`fix` means correct the credential, input, path or client; sent unchanged, the
command fails the same way. `refresh` means read the current state and decide
again; it does not grant automatic replay. `partial` effects mean an earlier
step stands although the failing one wrote nothing; read the target before
deciding. `recover` means finish the reported recovery obligation.
`reconcile` means establish the original operation's outcome before another
attempt. Only `retry` with exit 75 grants the bounded retry described above; the
CLI performs no automatic retry.

The disposition covers the entire command. A later refused subrequest cannot
undo an earlier branch creation, load or publication. An embedded write's own
refusal says what the engine did, projected as a server would project it: a
policy refusal precedes every publication, a `load --from` fork included, so it
has `effects: none` on both planes, as does a `load csv` source over a storage
root. After a fork that published, a typed refusal has `effects: partial` on
both planes, and an error the engine cannot prove wrote nothing has `unknown`. A
`load --from` onto a branch that already exists forks nothing. A `branch delete`
that ended the branch and then failed at a step that wrote nothing has
`effects: partial` too, on its own and as the deletion step of a merge: the
branch lists as [retirement pending](../branching/index.md) until a delete
finishes it. Any later failure, such as rendering a committed receipt, stays
`unknown`.
Disconnecting an admitted HTTP write does not cancel it: the server keeps
running the original operation, and a lost response can leave the caller's
outcome unknown. There is no durable request-result lookup in this release.

## Conflicts

A `409` is not one universal retry signal:

- A read-set or version conflict means another writer changed an input. Inspect
  the whole-command disposition and re-read before deciding on a new operation.
- A key conflict means the ID already exists. To change a keyed row, use
  [`upsert` for partial edits or `replace` for a whole row](../mutations/index.md#insert-and-update-identity).
- A merge conflict requires an explicit resolution on one branch before
  merging again.
- A full-text incompatibility includes
  `full_text_index_rebuild_required: { "index": "…", "reason": "…" }` with
  `code: "conflict"`. This condition persists until an operator rebuilds the
  affected branch's indexes; do not automatically retry the same query. Follow
  the [full-text upgrade procedure](upgrade.md#full-text-index-upgrade).
- A full-text index with no part at the query's snapshot includes
  `full_text_index_required: { "index": "Type.property" }` with
  `code: "conflict"`. It persists until the branch's index is built
  (`omnigraph index build --target <target> --branch <branch>`); do not retry
  the same query. See
  [Search indexes](../search/index.md#indexes).
- “Already initialized” means the target already contains a graph. Choose a new
  root or deliberately use the command's destructive option when appropriate.
- `code: "writer_fenced"` means the branch's [writer epoch](#writer-epoch)
  refused the writing process. Repeating the request to that process is
  refused again.

### Writer epoch

Each branch carries a writer epoch, a number that starts at
0. A claim raises it by one and makes the claiming process the branch's
owner; a claim by the process that already holds the epoch writes nothing.
From then on, every publication to the branch, which is how a mutation, a
load, a merge into the branch and a schema apply land, is refused unless the
writing process holds the branch's current epoch. A process whose own claim
another process has since replaced is refused like one that never claimed.
The owner serves reads of a held branch its handle is bound to from its own
last publication, without checking the branch first. So a replaced owner can
keep answering reads from before the claim until a write of its own is refused.
The refusal is HTTP 409, `code: "writer_fenced"` and
`writer_fenced: { "held": …, "read": …, "current": … }`: `current` is the
branch's epoch, `held` the refused process's own and absent when it holds
none, `read` the epoch a refused claim read. If the branch proves that a
later cluster admission took over, `current_admission` names its generation
and `admission` names the refused handle’s generation when present. The
displaced server closes write admission across its graphs. Deleting
the branch is not refused: an owner whose branch another process deleted
keeps answering reads from the deleted branch until its own next write
there.

A cluster server claims each graph's `main` before opening it to writes.
A successor that claims `main` preserves graph commits that landed before
its claim. The storage precondition rejects a delayed publication that
arrives afterward. If a writer reports `writer_fenced`, inspect
`branch list --detailed` through the successor. Its `writer_epoch` is the
epoch on that branch, and `held` says whether the answering process holds it.

For intentional direct maintenance on a stopped cluster, use `--claim`
on the publishing command. It runs under the actor's
[`branch_claim`](policy.md#actions) permission. The claim ends with that
command's process. A new admission must claim again. A standalone engine
can claim a branch explicitly through `Omnigraph::claim_branch_writer`.
A recreated branch starts at epoch 0.

Writes are atomic at the graph-commit boundary. A normal validation, conflict,
or limit error does not mean that a subset became visible. When
`recovery_required` identifies an already published schema change, its table
pins and accepted schema contract are durable together; only the process
view may still need refresh. Reopen the graph read-write or restart its
server before considering any retry.

## Storage-format mismatch

This build requires graph storage v20, schema IR v5 and cluster ledger v5.
It refuses incompatible records. Keep the original root intact. Use the
originating build to resolve outstanding operations and export each branch
you need, then [rebuild](upgrade.md#rebuild) at a fresh root. The destination
starts new history.

Do not edit internal metadata or copy files from individual backing datasets
between graph roots.

## Cluster failures

- Run `cluster validate` before `plan` or `apply`.
- Apply refuses existing unmanaged roots and missing managed graphs that remain
  declared. Restore authoritative data to keep a missing graph, or remove its
  declaration to delete it; see [deployment boundaries](../clusters/index.md#deployment-boundaries).
- A server restarted after a crash takes over its predecessor's leased S3 lock
  once the predecessor's heartbeats have been silent for a lease and a half
  (45 seconds by default). A lock with no lease (on a local or Azure root, or
  held by a direct CLI writer) requires prior-owner and accepted-I/O quiescence, exclusion of other
  admissions/unlocks, and its exact ID; follow
  [ownership transfer](../deployment.md#writer-topology).
- Directory boot reads `cluster.yaml` to resolve storage, but served graph,
  query, and policy resources come from applied state. Submit configuration
  changes with `cluster apply --target` for live activation.
- Retired `__cluster/recoveries/*.json` evidence blocks serving and writer
  admission for the entire cluster. Keep the root intact. Use the original
  build to reconcile interrupted operations before [cutover](upgrade.md#cluster-cutover).
- `recovery_sidecar_read_error` means Omnigraph could not list
  `__cluster/recoveries/`. Serving and writer admission stay blocked until
  Omnigraph can check for evidence. Follow the reported storage error to
  restore access, then check again.
- By default one graph that cannot open is quarantined while healthy graphs
  serve. Use `--require-all-graphs` when partial startup is unacceptable.
- `external_blob_base_overlaps_storage_root`: an `external_blobs` base lies
  inside, or contains, the cluster storage root that holds every graph and the
  applied state. For a new declaration, move the base to a sibling prefix before
  applying. Correct existing external-Blob bindings in the desired configuration
  and apply them. An invalid applied binding keeps its graph blocked;
  if every graph is blocked, startup fails with `cluster_no_healthy_graphs`. See
  [External Blob references](../clusters/config.md#external-blob-references).
- `invalid_storage_root` or `target_invalid` with "an s3 path must name one
  object key": the `s3://` root is refused before any request. When the
  message names two keys (a space, a non-ASCII letter, a brace, a quote, a
  trailing space, or an escape Lance decodes, such as `%41`), Omnigraph and
  Lance would split its objects. When it says the root names no key (a query,
  a fragment, an empty segment, a trailing control character), choose a plain
  prefix. When it names another spelling (a dot segment, `%2e%2e` included, a
  port, user information, a tab or newline), use that one. For a cluster an earlier release created at such a root, see
  [S3 roots that name two keys](upgrade.md#s3-roots-that-name-two-keys).
- `external_blob_storage_root_uncomparable`: the cluster storage root is
  spelled with a path component an external Blob base cannot express (a
  backslash, or a percent sign in a local path), so a base of the same storage
  kind cannot be proven to lie outside it. Moving the base does not help:
  correct the declaration or remove the allow-list before applying. Graph roots
  remain fixed. Validation refuses the base, and an invalid applied
  binding keeps the graph blocked, as for an overlap.

See [Operating a cluster](../clusters/index.md).

## Maintenance failures

If `optimize`, `index build`, `index rebuild` or `cleanup` cannot
write or flush its output, the CLI returns a failure without repeating the
operation. An output failure does not undo completed work. Inspect the graph's
state before another attempt.

- Recovery required: reopen the graph read-write or restart its server. If the
  graph has incompatible records, use the original build for recovery.
- Foreign versions: `cleanup` lists Lance commits Omnigraph did not write
  under `foreign_versions`; no read or write uses them. See
  [foreign versions](cleanup-foreign-versions.md).
- Cleanup row with `error`: the collector's trace of that table did not
  finish, so nothing of that table was deleted; fix the named cause and
  rerun. Other tables are collected and the command exits 0.
- Azure admission failure: inspect the lease owner before using the admission
  tool's break-glass flow.

See [Maintenance](maintenance.md) and [Deployment](../deployment.md).

## Useful diagnostics

```bash
omnigraph version
omnigraph snapshot --target ./graph.omni --json
omnigraph commit list --target ./graph.omni --json
omnigraph cluster status --target ./company-brain --json
```

For server requests, retain the HTTP status, response body, request path,
timestamp, and server logs. Redact bearer tokens and storage credentials before
sharing diagnostics.

## Lance cache limits

Each open graph has its own Lance index and metadata caches, and neither is
bounded by the server's admission limits. These process-wide environment variables
set their capacities when a graph is opened; sizes are integer bytes, and invalid
numbers warn and use the default. Zero is valid and retains nothing. The retained total is the capacity times the
number of open graphs. They bound what the caches retain, not process RSS.

| Variable | Default | Resource |
|---|---:|---|
| `OMNIGRAPH_LANCE_INDEX_CACHE_BYTES` | 6442450944 (6 GiB) | Opened index data, per graph |
| `OMNIGRAPH_LANCE_METADATA_CACHE_BYTES` | 1073741824 (1 GiB) | File and table metadata, per graph |

The engine builds a vector index as one partition, about the size of the
property's vectors, and a partition larger than the index cache is not retained.
Each `nearest` then reads it again, which can cost more memory and latency than
the cache saves. Size the index cache above the vector properties you query
regularly.
