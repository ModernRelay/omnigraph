# Managed data access

This guide covers data credentials for an existing managed cluster. Complete
[managed login and cluster selection](reference.md#managed-cluster-commands)
first; data authority is separate from that control-plane session.

After configuring a complete managed target and supplying its selected profile's
credential (login for an `omnigraph` profile), run:

```bash
omnigraph graphs list --target production --discovery
omnigraph query find_person --target production --graph knowledge --params '{"name":"Alice"}' --json
omnigraph mutate add_person --target production --graph knowledge --params '{"name":"Alice"}' --json
```

The target references a profile for API, organization and one auth provider, and
pins cluster ID, incarnation and data endpoint. See [operator configuration](targets.md). A graph operation requires `--graph` or that target's
`default_graph`. Discovery lists graph IDs; it never selects one.

The CLI acquires a missing or expired data credential before submitting the
operation. Human profiles and stored-token profiles use the OS secure store.
Explicit env/file/exec profiles instead keep exchanged credentials only in the
current invocation's memory; they do not probe the OS store or select this path
after a store failure. Managed-target credential export follows the same rule.
External sources still require control-plane identity verification and exchange.
Authentication refresh never replays a submitted mutation.
`cluster token --target production --ttl 1h` is explicit persistent credential
administration and requires the OS secure store, even with an external source.

The issuer must support identity credentials and admit your principal to the
selected cluster. The credential proves who you are and which cluster you
can connect to; it contains no graph or action permissions. The cluster's
applied [Cedar policy](../operations/policy.md) supplies those permissions.
For the example's stored queries, it must permit `invoke_query` plus `read`
or `change`. Ad-hoc query and mutation source uses `read` or `change`
respectively. Control-plane admin or apply permission does not confer graph
permission.

Apply graph policy grants, revocations and binding changes through the cluster
configuration workflow; editing a source file alone has no effect. Changes use the
[cluster configuration workflow](../clusters/index.md#deploy-without-restarting);
identity credentials do not bypass its ownership or permission checks.

Issuance takes no `--graph`; choose a graph on the
operation that needs it. `--ttl` requests a lifetime: seconds or an `s`, `m`, `h`, or `d`
suffix, one hour by default, between 60 seconds and 24 hours.
The service can issue a shorter credential than requested (Omnigraph's
managed service currently issues at most 300 seconds), and the result's `expires_at`
reports the lifetime it actually issued. Issuer clock tolerance is
30 seconds; a credential is never accepted after its stated expiry.
`--json` and human output contain metadata only, never the signed credential.

## Discover graphs

With a cached identity credential, `graphs list --target production --discovery`
shows every graph ID and display name in the server's applied inventory,
including graphs that failed to open. It does not reveal availability,
storage locations, schema, stored queries, or graph contents. A display name
currently equals its graph ID. Listing a graph does not grant access to it;
an absent policy or unknown policy actor still denies protected operations.

Use `--discovery` for this minimal inventory on either managed or standalone
server targets. Without it, `graphs list` requests graph metadata and requires
`graph_list` policy permission. The CLI does not guess the credential type from
its appearance. A server without discovery support, or an incompatible static
credential, refuses without falling back to another inventory.

## Cached access and routing

New human sessions can renew for 30 days from login. Refresh and repeated login
preserve saved deadlines, including older shorter sessions; provider inactivity
or revocation can end them sooner. Rotation stays in OS custody: the CLI saves
each refresh token the identity provider returns before the API verifies the
new access token, and authorizes no operation with a new access token until the
API verifies it for the profile's principal. Access JWTs last at most 15
minutes, independently of graph credentials. No graph operation is replayed to
repair authentication.

Transient renewal and identity-verification failures receive bounded retries
within one command. A renewal that still cannot finish keeps the saved sign-in
and defers that step. The local wait varies between half and all of a window
that starts at 2 seconds and doubles with each failed command up to 2 minutes.
A longer `Retry-After` from the identity provider or API takes precedence.
If that wait reaches the sign-in deadline, the CLI requires a new sign-in at expiry.
Every later command of the profile honours the deferral; meanwhile the access
token the API last verified keeps serving requests until it expires, and a new
selection verifies it again unless the API itself asked to wait. After the
deferral, a command verifies a saved new access token or retries the exchange
with the newest saved refresh token, which the provider either accepts or
refuses. Only a refusal (`login_required`), an elapsed sign-in deadline, or a
changed verified identity needs `login` again; none of these is covered by the
older token. For a deferred step, `renewal` gives the `stage`
(`exchange` or `verify`), HTTP `status`, `attempts`, `retry_at` and any provider
request ID. Check `recovery.action` before deciding how to proceed.

- `wait_for_renewal` means the CLI saved the session. Wait until
  `renewal.retry_at` before expecting another attempt.
- `login_at_expiry` means the wait reaches the sign-in deadline. Sign in
  again at that time.
- `login` means interactive sign-in is needed. A timeout selecting an
  organization during device login can return `refresh_outcome_unknown`
  with this action and no saved retry.

In a graph command's JSON error, read the managed failure's top-level
`type` and optional `recovery` and `renewal` fields. The `error` string is
a human message. Older versions embedded a JSON document in that string.
Additional diagnostics such as `secure_store` appear under `managed_details` when present.
An absent `recovery` means the CLI has no sign-in action to recommend.
Use the command's `disposition` to decide whether to repeat a write.

For commands without a graph disposition, a managed sign-in recovery
message goes to stderr by default. With `--json`, the failure document
goes to stdout. A required login exits 2. When reporting a saved
deferral, the exchange stage exits 2 and verification exits 1. The initial
failure keeps its own exit status. Both stages can report `wait_for_renewal`, so use
`recovery.action` to choose the next step. A secure-store failure is reported
as such, and the saved sign-in keeps the newest tokens the store accepted.

Use an upgraded CLI consistently for a profile. This release reads sessions
saved by earlier releases and saves them in a new format at their next renewal
or login; earlier releases refuse that format rather than misread it. Before
deliberately downgrading, log out using the newer binary, then sign in with
the older one. Cache contents are never silently deleted.

Data credentials belong to the selected profile and resource binding,
including endpoint and incarnation. They remain separate from control sessions;
there is no plaintext cache or control-token fallback at the graph endpoint.
Use [credential export](targets.md#manage-credentials) to explicitly release a
cluster-bound data token to another process through a pipe.

Managed and standalone access use the shared served graph client: query/mutation,
load, schema reads, access introspection, stored-query catalogs, branches,
snapshots, history, export, Blob operations, change feeds and the stdio MCP
bridge remain subject to server capabilities and policy. Direct-only
maintenance, schema changes and root administration do not acquire storage
access. `--as` remains refused on managed targets.

A valid data cache must match the captured endpoint, incarnation and identity.
A cached human sign-in or unchanged stored-token profile can support data access
during a control outage until expiry or signing-trust retirement. Replacing or
removing a stored token invalidates its cache generation. External env/file/exec
profiles require control verification and invocation-only exchange; do not assume
universal control-plane independence. Missing or expired access uses only the
selected provider; auth never falls back or replays an uncertain write.

Managed JSON requests refuse redirects and allow at most 10 seconds to connect.
The default limits are 30 seconds per request and 8 MiB per response.
The GQ `branch diff` statement uses both defaults. When comparing branches
with large Blob images, use the `branch diff` CLI command. Like the other
[change commands](../branching/changes.md#receiving-large-change-images),
it allows 300 seconds per page request, including the download, and has
a separate budget for encoded images.

`changes baseline` and `export` stream their output under the 30-second
request deadline. Branch merges and previews allow 300 seconds through both
the CLI command and the GQ statement. Managed loads have the bounds below.

`blob put` and `blob clear` use the 30-second default, including upload time.
The CLI sets no total request deadline for `blob get` or `blob stat`. It never
retries a lost write response automatically.

Use `commit list --target production --branch main --graph knowledge --json`
and `commit show COMMIT_ID --target production --graph knowledge --json` to
inspect native lineage after an uncertain write. Commit identity, parents and
actor attribution are evidence; a timeout alone never proves that a mutation
failed to commit.

An explicit `--target staging` selects staging independently of source directories.
Configuration and cached credentials cannot silently reroute an invocation.
Preserve original recovery evidence when changing targets or credentials.

## macOS Keychain access failures

An upgrade can change the executable identity trusted by a Keychain item.
Ad-hoc signing does not provide a stable identity across builds. Stable release
trust requires consistent Developer ID signing and a fixed signing identifier;
an existing item approved for an ad-hoc build can still require authorization
when moving to a signed release. Several items can share the same service label,
so approving one item does not approve every session and data-cache entry.

Inspect the installed executable without reading credentials:

```bash
codesign -dv --verbose=4 "$(command -v omnigraph)"
codesign -d -r- "$(command -v omnigraph)"
```

On a secure-store failure, retain the operation, classified reason and numeric
OSStatus when present, together with `omnigraph version`. Do not export secrets
to diagnose it. An authorization failure alone does not prove that a password
is wrong, a keychain is locked, or a credential is missing. Do not repeatedly
approve prompts, delete or reset the keychain, allow all applications, or disable
signature checks as a workaround. Report repeated prompts to the maintainer.
See Apple's [code identity requirements](https://developer.apple.com/documentation/technotes/tn3127-inside-code-signing-requirements).

## Clear a credential

`cluster token --target production --clear` forgets that cluster's persistent local data
entry independently of its control session. Do not combine `--clear` with
`--graph` or `--ttl`. Clearing is not server revocation: copies remain usable
until expiry or signing-key retirement. `logout --profile work` clears the
selected local session and its derived data cache, then requests provider-session revocation;
`provider_revocation_confirmed` reports its outcome. Copies of issued data
credentials can remain valid remotely until expiry or signing-key retirement.

Local clearing does not require network transport. Logout also removes local
custody when the configured CA is unavailable or proxy selection fails, reporting
remote revocation as unconfirmed rather than retaining the session.

## Bulk loading

Use the ordinary `load` syntax with the selected target, an explicit
graph and mode. The native CLI sends the exact UTF-8 NDJSON body to the
authenticated data endpoint; it does not write storage directly.

```bash
omnigraph load --target production --graph knowledge --data batch-01.jsonl --mode append --branch review --from main --json
omnigraph load --target production --graph knowledge --data batch-02.jsonl --mode append --branch review --json
```

Use [`--check`](../mutations/load-check-and-report.md#check-a-load-without-writing)
to validate a batch without writing. If the cluster lacks the check route,
the CLI stops. Every load, including a check, requires `change` for that graph.
`--from` also requires `branch_create` if the target branch is missing.
Applied Cedar policy owns target change permission and the base-to-target
creation permission.
Identity credentials add no action ceiling. `invoke_query` is not required for loading.
Review and merge use the existing branch operations and their separate
permissions; a load does not merge its target branch.

One managed load accepts at most **32 MiB (33,554,432 bytes)** of input. The
CLI checks this before sending the request. Incremental `append`, `upsert` and `replace`
also retain the engine's **8,192 rows and 32 MiB per keyed table** bounds, plus
**32 MiB across retained keyed batches** and a separate parsed-payload estimate
across types. Strict loads check projected in-memory size too. The NDJSON byte
bound does not prove that a batch fits those
[engine limits](../mutations/index.md#limits-and-conflicts).
Split prepared `append`, `upsert` and `replace` inputs into suitable batches, preserving
endpoint dependencies and recording each batch's returned commit. Blob values carry
their own [limits](../blobs.md#limits).

`overwrite` also refuses when the IDs it removes exceed **32 MiB per
operation**, summed over all touched types. Each removed ID is charged its UTF-8
length plus 24 bytes, so the allowance holds 671,088 IDs of 26 bytes, the
length of a generated ID. Entities loaded without a `@key` and without an
explicit `id` get a new generated ID on every load, so overwriting them removes
every committed ID of that type. A delete and the edges it cascades to draw on
the same allowance. No setting changes it. An overwrite cannot be split; a
delete can be split into several commits.

The server allows **30 seconds by default** to receive the entire request
body ([server settings](../deployment.md)). Use smaller `append`, `upsert` or `replace`
batches if uploads approach this deadline. When the server returns HTTP 408
with `request_timeout` and confirms `effects: none`, `action: retry`, the
CLI retries the identical batch up to twice with backoff. Attempts and
receipt download share a **300-second deadline**, with at most **10 seconds
to connect** and **8 MiB of response data**. Redirects are refused.

A lost response, interrupted connection or invalid receipt can follow a
committed load or a newly created branch. The CLI returns that error
immediately. Preserve the batch and target and inspect the branch before
retrying. `--from` is not an idempotency key. A success receipt's
`commit.actor_id` records the authenticated actor.

These managed bounds apply only to managed targets. Direct and server targets
use their own credential and transport contracts.
