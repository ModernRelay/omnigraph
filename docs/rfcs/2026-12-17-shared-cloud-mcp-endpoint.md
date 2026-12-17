---
rfc: "2026-12-17-shared-cloud-mcp-endpoint"
title: "Shared MCP endpoint for Omnigraph Cloud"
track: maintainer
status: draft
implementation: not-started
authors:
  - Claude Code
created: 2026-12-17
updated: 2026-12-17
discussion: null
supersedes: []
superseded_by: []
blocked_on:
  - Confirm that the control plane's cluster ids are unique across organizations, which the `<cluster>/<graph>` id form needs.
  - Confirm that the authorization server can issue an access token for the router's resource that names a person and no organization.
  - Review of the router's implementation in the control-plane service, whose code is not in this repository.
---

# RFC: Shared MCP endpoint for Omnigraph Cloud

## Summary

Omnigraph Cloud serves one MCP endpoint for every customer at
`https://platform.omnigraph.dev/mcp`. It is a router. It signs the person in
with the existing identity provider, finds the cluster that a call names, gets
a short-lived credential bound to that one cluster, sends the call to that
cluster's own `/mcp`, and returns the cluster's answer unchanged. Each cluster
keeps every check it makes today: authentication of the forwarded credential,
the applied policy, the 30-second deadline, the 96 KiB read budget and the
error envelope. The router adds no permission and decides no graph operation.

Each cluster's own endpoint,
`https://<cluster-id>-<incarnation>.graphs.platform.omnigraph.dev/mcp`, stays
as it is, and existing connections keep working. The decision this RFC asks
for is where Cloud's MCP clients connect, and the contract the router keeps.
The router is code in the control-plane service, which is not in this
repository. Nothing in `omnigraph-server` or `omnigraph-mcp` has to change for
it to work.

Contract: keeps E4, E5, E6 and read:2 of [the contract](../dev/contract.md).
No change to graph operations, storage formats, HTTP admission or the MCP
surface of `omnigraph-server`.

## Motivation

Today a person connects Claude to Omnigraph Cloud by copying their cluster's
MCP URL from the console's **Connect** tab and pasting it into Claude
([Connect Claude to Omnigraph Cloud](../user/operations/claude.md)). Every
customer has a different URL. The two directories that list MCP servers treat
that as an exception:

- **Claude.** The submission portal says that per-customer URLs are supported
  for partner servers only and add to review time. The
  [authentication guide](https://claude.com/docs/connectors/building/authentication.md),
  under "Servers with per-customer URLs", says that a listing which uses
  multiple URLs or a URL pattern "can be published only once it has the
  **Verified** label, and its review takes longer". Anthropic-held client
  credentials are tied to exact server URLs, so they cannot be used with a URL
  pattern either.
- **OpenAI.** One plugin directory serves ChatGPT and Codex. Its
  [review guide](https://developers.openai.com/plugins/deploy/app-review.md)
  expects one universal MCP URL and allows template URLs only for trusted
  developers.

With one shared URL, both listings are routine submissions, and a person can
connect from the directory with no URL to find or paste. An issue or a local
change cannot do this. It moves Cloud's MCP traffic through a new component
that every customer shares, so the decision and the boundary it keeps need a
durable record.

## User and operational behavior

### Connecting

A person opens Omnigraph in the Claude directory or the OpenAI plugin
directory, or adds `https://platform.omnigraph.dev/mcp` as a custom connector
or with `claude mcp add --transport http omnigraph https://platform.omnigraph.dev/mcp`.
The client signs in through `https://login.platform.omnigraph.dev`. There is
no cluster URL to paste.

A cluster is reachable through the router only if its organization enabled
MCP access for it. That is the same setting that shows an MCP URL on the
**Connect** tab today. The router does not open MCP access to a cluster whose
administrators have not enabled it.

### Choosing a graph

`graphs` lists the graphs of every cluster the person can reach, across all of
their organizations. Each graph has the id `<cluster>/<graph>`: the control
plane's cluster id, one `/`, and the cluster's graph id. Cluster ids contain
only letters, digits, `_` and `-`, and graph ids contain only letters, digits
and `-` (`crates/omnigraph-config/src/ids.rs`), so the first `/` splits the
id without ambiguity. Every other tool already takes `graph`, so the cluster
travels in that argument and no tool gains a new one.

| Person has | What they see |
|---|---|
| One cluster | `graphs` lists `c1/brain`, `c1/work`. Every call names one of them |
| Several clusters in one organization | `graphs` lists the graphs of each cluster, and each entry also names its cluster |
| Several organizations | `graphs` lists every organization's clusters, and each entry also names its organization |
| No reachable cluster or no graph | `graphs` succeeds with an empty list and a `setup` link to the console, as a server with `--mcp-setup-url` does today |

The id always has the cluster in it, also for a person with one cluster. A
bare graph id is refused with `400 bad_request`, and the message names the
qualified ids it could mean. The router never guesses: a call that works for a
person with one cluster would otherwise start to fail when they join a second
cluster.

Each `graphs` entry keeps `graph_id` and `display_name` and adds
`cluster_id`, `cluster_name`, `organization_id` and `organization_name`. Two
clusters can each have a graph called `brain`, and these fields tell them
apart. `graphs` takes two optional filters, `organization` and `cluster`,
because the 96 KiB read budget applies to the merged list too. A list over
the budget is refused with `result_too_large`, and the message names those
filters.

A `graphs` answer is never silently partial. A cluster that cannot be listed
within the deadline, for example because it is restarting or upgrading, is
named in `unavailable` with its cluster id and the cluster's error body. The
other clusters' graphs are still returned.

### Calls, answers and errors

A call to a tool other than `graphs` goes to the one cluster its `graph`
names. The router changes only the `graph` argument, from `c1/brain` to
`brain`. The cluster answers as it would if the person had connected to it
directly, and the router returns that answer unchanged. Ids inside the
answer, such as `graph_id` in an `access` report, are the cluster's own.

The router refuses a call itself only for the reasons below. Each refusal uses
the cluster's error envelope (`isError`, `status` and an `error` body with
`code` and `disposition`) and an existing error code, so a client handles a
router refusal and a cluster refusal the same way.

| Case | Answer |
|---|---|
| No credential, or one the router does not accept | HTTP 401 with `WWW-Authenticate: Bearer resource_metadata="https://platform.omnigraph.dev/.well-known/oauth-protected-resource/mcp"`, and `error="invalid_token"` when a credential was refused. The body is not read |
| A bare graph id, or a malformed one | `400 bad_request`, `effects: none` |
| A cluster or graph the person cannot reach | `404 not_found`, the answer the cluster gives for a hidden graph, so the router does not disclose that a cluster exists |
| The cluster credential cannot be issued, or the cluster cannot be reached before the call is sent | `503 service_unavailable` with `Retry-After`, `effects: none` |
| The call was sent and its answer was lost or did not arrive in time | `outcome_unknown` with `effects: unknown` for a tool that can write; `deadline_exceeded` or `service_unavailable` with `effects: none` for a read |
| A cluster's 429, policy denial, 412 or any other answer | Unchanged |

The router never sends a call again. A write whose answer was lost has an
unknown outcome, and the model follows the instructions it already has: read
the target and replay a `mutate` with `if_graph_commit`.

### Limits

The router keeps the cluster's limits and adds none that a direct connection
does not have:

| Limit | Router | Cluster, unchanged |
|---|---|---|
| Request body | 64 KiB, refused before it is forwarded | 64 KiB |
| Successful read | No budget of its own: the cluster's answer is sent as it is | 96 KiB, text copy included |
| Wait for one call | 45 seconds in total, credential issuance included. The cluster's own 30-second answer arrives first | 30 seconds, and a write continues after it |
| Concurrent calls | Bounded for each person and in total. A cluster's `too_many_requests` passes through | 16 tool executions |

The 45-second total is the stdio bridge's wait (`omnigraph mcp`), and it is
below the 60-second request timeout of common clients.

### Operators

Cloud runs the router. A customer administrator still controls what each
person can do through the cluster's applied policy, and whether MCP is enabled
for each cluster. Nothing about self-hosted servers changes:
[MCP](../user/operations/mcp.md) keeps describing a server's own endpoint.

## Design

### The resource and sign-in

- MCP is served at `https://platform.omnigraph.dev/mcp` over Streamable HTTP,
  with JSON responses and no sessions, as every cluster serves it
  (`crates/omnigraph-mcp/src/lib.rs`: `legacy_session_mode = false`,
  `json_response = true`). Each POST carries its own bearer credential and is
  authenticated again. No session stores an actor.
- Protected-resource metadata is served at
  `https://platform.omnigraph.dev/.well-known/oauth-protected-resource/mcp`,
  the location RFC 9728 §3.1 derives for this resource. It contains
  `resource: "https://platform.omnigraph.dev/mcp"` exactly, because Claude's
  guide requires `resource` to equal the URL the user enters, and
  `authorization_servers: ["https://login.platform.omnigraph.dev"]`. The
  existing root document at `/.well-known/oauth-protected-resource` keeps
  describing the control-plane API. The router's resource is a separate
  audience, so a token for one is refused by the other.
- The authorization server is the existing one. Its metadata already
  advertises `client_id_metadata_document_supported: true`, `none` in
  `token_endpoint_auth_methods_supported`, a `registration_endpoint`, S256
  PKCE, `offline_access` and the token-exchange grant. Claude chooses Client
  ID Metadata Documents only when both of the first two are present, and
  falls back to dynamic registration otherwise.
- Redirects: `https://claude.ai/api/mcp/auth_callback` for claude.ai, Claude
  Desktop and mobile; a loopback redirect on any port for Claude Code and
  Codex; and ChatGPT's redirect as its client metadata names it.
- The router accepts an access token only if the cluster's OIDC admission
  would accept a token like it
  ([the token](../user/operations/identity-trust-files.md#the-token)): RS256,
  the exact issuer, `aud` exactly the router's resource, `exp` at most 300
  seconds after `iat`, a `client_id`, and no `act` or `impersonator`. A token
  for the router is therefore no weaker than a token for a cluster.
- The token names a person and no organization. The router reads the person's
  organizations from the control plane for each call. If the authorization
  server can only issue a token that is bound to one organization, the router
  serves that one organization until it can (`blocked_on`).

### Routing one call

1. **Answer locally what names no graph.** `initialize`, `ping`,
   `tools/list`, `resources/list`, `resources/templates/list`, the
   `best-practices` resources, `graphs` and `omnigraph://graphs`, and `health`
   without `graph` are answered by the router. A stateless cluster needs no
   `initialize` before a call: the server's MCP tests send `tools/call` on its
   own (`crates/omnigraph-server/tests/integration/mcp.rs`).
2. **Resolve the target.** Split `graph` at its first `/`. Check each part
   with the existing rules (`is_managed_id`, `graph_id_violation`). Find the
   cluster among the person's organizations and their MCP-enabled clusters
   (`/v1/organizations`, `/v1/clusters`, `/v1/clusters/{cluster_id}`,
   `/v1/clusters/{cluster_id}/status`). A cached copy of this directory is
   only a hint: credential issuance is the authority, so a stale copy cannot
   reach a cluster the person has left.
3. **Get a credential bound to that cluster.** The router uses the version-2
   identity credential that `POST /v1/clusters/{cluster_id}/tokens` issues,
   the one the CLI and its `omnigraph mcp` bridge already send to a
   cluster's `/mcp` (`crates/omnigraph-cli/src/managed/data.rs`). It names
   the cluster, its incarnation and its endpoint, its actor is the same
   `principal:<id>` the person has on a direct connection, and it carries no
   permission. The router asks for a short lifetime, at most 300 seconds, and
   keeps the credential in memory, keyed by subject, cluster and incarnation,
   until shortly before it expires. On the exact `credential_near_expiry`
   refusal it renews once, as the CLI does; no graph effect has been sent at
   that point.
4. **Authenticate the issuance as the person.** The router has no standing
   credential that can issue for any principal. It exchanges the caller's
   own access token (RFC 8693, `subject_token` set to the MCP token) for a
   control-plane token of the same subject in the cluster's organization, and
   requests the cluster credential with that token. The authorization server
   and the control plane, not the router, decide that this person may reach
   this cluster.
5. **Forward.** Send one POST to the cluster endpoint that the issuance
   attests for that cluster and incarnation. Use HTTPS with verified
   certificates, follow no redirect, and send the person's
   `MCP-Protocol-Version`. The body is the client's JSON-RPC message with
   only `graph` rewritten. For a resource, the router rewrites
   `omnigraph://graphs/<cluster>/<graph>/…` to `omnigraph://graphs/<graph>/…`.
6. **Return.** Send the cluster's status, body and `Retry-After` back
   unchanged. If the client disconnects, the router drops the forwarded
   request, which is how a stateless cluster learns of a cancellation. The
   cluster finishes work it owns, as it does for a direct client.

`graphs` uses steps 2 to 5 once for each reachable cluster, with at most 16
clusters in flight and within the same 45-second wait. It calls each
cluster's own `graphs`, which for an identity credential uses
`GET /graphs/discovery`. That route admits every identity and discloses only
ids and display names.

### Tool catalog

The router serves **one fixed catalog**, not the target cluster's.
`tools/list` names no graph, so no single cluster's catalog is the right one
for a person with several clusters. A catalog that changes as clusters
upgrade would also change a list that both directories review.

- The catalog is the `omnigraph-mcp` catalog of one server release, which
  Cloud names as its MCP floor, with two changes: `graph` is described as the
  qualified id from `graphs`, and `health` takes an optional `graph`. Without
  `graph`, `health` reports the router. With `graph`, it is forwarded to that
  graph's cluster. `graphs` declares the added fields and filters.
- The catalog is derived from `omnigraph-mcp` (`tools()`, `instructions()`
  and the resource list), never copied by hand. If the router is written in
  Rust, it builds the catalog from the crate. Otherwise this repository
  publishes the catalog of each release as a generated artifact, as it does
  `openapi.json`, and the router serves that artifact with the changes above.
- A cluster below the floor is not routed. `graphs` names it in `unavailable`
  with the reason, and a call to it gets `503 service_unavailable`.
- A cluster above the floor answers every call with its own handler. A tool
  that the floor lacks is not listed until Cloud moves the floor, which it
  does once every MCP-enabled cluster runs that release or later.
- A call that the floor's schema admits must be one that every later release
  accepts: for input, catalogs change only by addition (a new tool, or a new
  optional argument). A check in this repository pins that rule (see
  Evidence and tests). A release that needs to break it says so in its
  release note, and Cloud moves the router's catalog before the clusters.
- The resource templates keep their names and take the qualified id:
  `omnigraph://graphs/{+graph}/schema` and
  `omnigraph://graphs/{+graph}/branches`. RFC 6570 reserved expansion
  (`{+graph}`) keeps the `/` in `c1/brain` as it is, where simple expansion
  would encode it as `%2F`. The router also accepts `%2F`, decoded once. A
  cluster's own parser takes the graph id up to the first `/`
  (`crates/omnigraph-mcp/src/resources.rs`), so a qualified URI must never
  reach a cluster unrewritten.
- The router negotiates only MCP protocol versions that the floor supports.

### What the router keeps

The router stores and logs no request or result body: no query source, no
parameters, no rows, no load data. It keeps cluster credentials in memory only
and never writes them anywhere. The person's refresh token stays with their
client: the router sees only access tokens, which last at most 300 seconds.
Its log records, for each call, a request id, the principal, the `client_id`,
the tool name, the target cluster and graph ids, the status, the error code,
the byte counts and the durations. That is enough to trace a misroute, and it
holds no graph content.

### Changes to the Claude guide

When the router is generally available,
[Connect Claude to Omnigraph Cloud](../user/operations/claude.md) changes in
the same pull request as that release:

- The introduction and **Privacy and data flow**: "Omnigraph runs no service
  between them" and "Claude connects straight to your cluster's `/mcp`
  endpoint over HTTPS. Omnigraph runs no proxy in between" are replaced. The
  new text says that Claude connects to `https://platform.omnigraph.dev/mcp`,
  which forwards each call to your cluster and stores or logs no request or
  result. It also says that every permission check stays on the cluster.
- "Claude receives a short-lived token that works only for that one cluster"
  becomes: Claude's token works only for the shared endpoint, and the
  endpoint uses a separate short-lived credential for each cluster.
- **Before you start** no longer needs the cluster's MCP URL. Enabling MCP
  access for a cluster still applies.
- **Connect**: the directory listing connects with no URL. The custom
  connector and the `claude mcp add` command use the shared URL. Connecting
  to one cluster's own URL stays, as a separate section.
- **Team and Enterprise**: each member sees the graphs of every cluster they
  can reach, named `<cluster>/<graph>`.
- **Troubleshooting**: the "Claude rejects the URL" row goes. New rows cover a
  graph id without its cluster, and a cluster that `graphs` names as
  unavailable.

The console's **Connect** tab follows the same change. The agent skill names
no Cloud MCP URL today, so it needs no change.

### Directory listings

- **Claude.** The listing changes from per-customer URLs to a Universal URL.
  After the automated scan, it can publish with the Community label, and it
  no longer needs the Verified label. Anthropic-held client credentials
  become possible, because they are tied to an exact URL. Client ID Metadata
  Documents already work.
- **OpenAI.** The plugin becomes a universal plugin for ChatGPT and Codex.
  OpenAI's domain verification challenge is served on `platform.omnigraph.dev`,
  where its submission form says.

Both reviews look at the tool list and its annotations, so a change to the
router's catalog is a change to the reviewed listing.

## Invariants

- **10. Trust is established at the boundary and enforced at the engine.** The
  cluster's server stays the boundary that resolves a bearer credential to an
  actor. The router turns a verified token into a credential for the same
  principal, and only by presenting that person's own token. No argument,
  header or claim lets a client name a principal, and the router sends no
  `Omnigraph-If-Actor` or other actor header. Policy is still enforced on the
  cluster, at the engine, for every write.
- **11. Failures and resource use are bounded and observable.** The router's
  wait, input size and concurrency are bounded. It never sends a call again.
  A lost answer of a write is `outcome_unknown`, and a `graphs` answer names
  each cluster it could not list. Credential issuance is renewed once, only
  on a refusal that proves nothing was sent.
- **12. One source of truth, cheaply derived.** The router keeps no copy of
  graph lists, catalogs, memberships or policy that could drift. The catalog
  is derived from `omnigraph-mcp`. The directory cache is a hint, and
  issuance and the cluster are the authorities. The router caches no result.
- **9. Query semantics are typed structures.** The router rewrites one typed
  JSON argument and one resource URI prefix. It does not parse or build GQ.
- **Invariants 1 to 8** are unaffected. The router opens no storage and
  publishes nothing. Every graph change still goes through the cluster's
  handlers and its one publication door.

Deny-list. "A cloud-only correctness fix or a separate cloud fork of the
engine" does not apply. The router is cloud-only, but it is not a
correctness path: a call behaves the same through the router and directly,
and the differential test in Evidence and tests holds that. "Silent retries,
partial results, swallowed errors" is covered by the error table and the
`unavailable` field. The router is not "a shadow source of truth" for the
reasons under invariant 12.

Contract. E6 keeps: the cluster resolves the caller from the credential, and
a client cannot name itself. E4 keeps: the router never makes up a success,
and a lost answer is `outcome_unknown`. E5 keeps: every wait is bounded, and
no answer is cut off and presented as complete. read:2 keeps: nothing is
cached, so a read through the router sees every commit acknowledged before it
began. The Doors definition does not change. The router relays the HTTP
server's MCP surface, as `omnigraph mcp` does, and is not a new way into a
graph.

## Compatibility and reversibility

- No storage, wire or engine change. Clusters already accept the router's
  credential on `/mcp`, because the stdio bridge sends that credential there
  today.
- Per-cluster MCP URLs, and the per-cluster OIDC resource tokens that Claude
  holds for them, keep working. A person can move to the shared URL when it
  suits them, or never.
- Today the cluster's `access` report and `policy decision` log line name the
  MCP client's `client_id`. The version-2 identity credential has no
  `client_id` claim, and its claims are parsed strictly
  (`crates/omnigraph-server/src/data_tokens.rs`). Through the router, the
  cluster therefore does not see which client made a call, and the router's
  own log is the only record of it. Adding the claim is a credential format
  change, and an older cluster would refuse it (see Unresolved questions).
- Reverting means removing the router and moving the directory listings back
  to URL patterns. No graph data or policy depends on the router. The
  listings are the expensive part to revert, because each move is a new
  review.

## Alternatives

- **Do nothing.** Keep per-cluster URLs. Every listing stays a partner or
  Verified exception, and every person has to find and paste a URL.
- **A per-cluster URL pattern in both directories.** For example
  `https://[a-z0-9-]+\.graphs\.platform\.omnigraph\.dev/mcp`.
  Claude supports patterns for partner servers only, publishes such a
  listing only with the Verified label, and reviews it for longer. OpenAI
  allows template URLs only for trusted developers. Anthropic-held client
  credentials cannot be used with a pattern. The person still has to paste a
  URL.
- **A local stdio plugin only.** Package `omnigraph mcp` as a plugin for
  Claude Code and Codex. This serves no client that cannot start a process:
  ChatGPT on the web, claude.ai and Claude on mobile. It also needs the CLI
  installed and signed in. It stays useful in addition to the shared URL, not
  instead of it.
- **An HTTP redirect from the shared URL to the cluster's URL.** The resource
  identifier must equal the URL the person entered (RFC 9728 §3.3 and Claude's
  guide), and after a redirect the cluster's metadata names the cluster's
  own resource, so a strict client refuses it. The redirect would also need to
  know the person before sign-in. A bearer token must not follow a redirect
  to another host, and the CLI follows no redirect at all.
- **One cluster per connection, chosen at sign-in.** The consent screen picks
  a cluster, and the token is bound to it. Ids need no cluster part. But a
  client allows one connector for each URL, so a person with two clusters
  could reach only one of them.
- **Exchange the MCP token directly for the cluster's OIDC resource token.**
  The cluster would see the same token type as on a direct connection, its
  `client_id` included. But an exchanged token that names the router carries
  `act`, which the cluster's admission refuses. Dropping `act` makes the
  router invisible to the cluster and leaves an impersonated token that looks
  issued to the client. Changing the cluster's admission is a larger change
  than using the credential the cluster already accepts.
- **Proxy the target cluster's `tools/list`.** `tools/list` names no graph.
  An intersection of several clusters' catalogs would change between
  sessions as clusters upgrade, and both directories review a fixed list.

## Risks

- **A new multi-tenant component in the data path.** A router outage stops
  every Cloud MCP connection that uses the shared URL, even when every
  cluster is healthy. Each call also gains a hop and, now and then, a
  credential issuance. The router is deployed and scaled on its own, apart
  from the control plane's other routes. Per-cluster URLs stay available as
  a fallback.
- **A call routed to the wrong tenant.** Two defects would have to come
  together. Issuance succeeds only for a cluster that the person can reach,
  and the cluster refuses a credential for another cluster or incarnation. So
  the more dangerous defect is credential confusion: one person's call sent
  with another person's cached credential. The credential cache is keyed by
  the verified subject, the cluster and the incarnation. The subject comes
  from the verified token alone, and each answer goes back only on its own
  HTTP exchange, with no shared result cache. Evidence and tests requires a
  cross-tenant suite for this.
- **Tokens in one place.** The router sees every user's access tokens and
  holds their cluster credentials for up to 300 seconds. It holds no refresh
  token and no standing credential that can issue for an arbitrary principal.
  An attacker who takes over the router can still act as each person whose
  calls pass through it during that time. The router runs with its own
  credentials, has no access to signing keys or control-plane secrets beyond
  issuance, and its issuance is audited.
- **A different server version on each cluster.** This is handled by the
  floor and by additive catalogs. A mistake is a typed refusal from the
  cluster, never a wrong answer.

## Evidence and tests

The router's own tests belong to the control-plane service. Before acceptance,
it needs:

- A **cross-tenant suite**: two organizations, people in one or both, clusters
  with the same graph ids, concurrent calls from different people, and expiry
  of cached credentials. Every call must reach only the cluster its `graph`
  names, with the caller's own credential.
- A **differential test**: the same sequence of calls through the router and
  directly to the cluster, for the same principal, must give identical
  answers except for the rewritten `graph` and the router's own `graphs`.
- **Sign-in flows** for claude.ai's callback, Claude Code's and Codex's
  loopback redirects, and ChatGPT, with Client ID Metadata Documents and with
  dynamic registration, plus a check of the metadata's `resource` against
  Claude's requirement.

In this repository:

- **Credential binding.** `identity_profile_preserves_bindings_and_rejects_permissions`
  (`crates/omnigraph-server/src/data_tokens/tests.rs`) already refuses a
  credential for another cluster or incarnation. The router's safety depends
  on it, so it is named here as the owner and not duplicated.
- **Catalog compatibility.** Extend the owner of
  `mcp_tool_list_describes_every_tool`
  (`crates/omnigraph-server/tests/integration/mcp.rs`) with a pinned catalog:
  tool names, annotations and input schemas. Add a check that refuses a
  removed tool, a removed argument or a newly required argument without a
  release-note entry. Today nothing pins the input schemas across releases.
- **A generated catalog artifact**, if the router is not written in Rust,
  regenerated and checked as `openapi.json` is.

## Rollout

1. **Discovery only.** Register the router's resource with the authorization
   server. Serve the metadata, and answer `/mcp` with 401 and its challenge.
   This is safe on its own: nothing can be called.
2. **Catalog check in this repository.** Pin the catalog and its additive
   rule, and publish the artifact if one is needed.
3. **Router for internal organizations.** Serve reads and writes for the
   Omnigraph team's own organizations, with the cross-tenant and differential
   suites green. `implementation` moves to `in-progress`.
4. **General availability.** Open the router to every organization. Change the
   Claude guide and the console's **Connect** tab in the same release.
   Per-cluster URLs keep working.
5. **Directory listings.** Submit the Claude listing with a Universal URL and
   the OpenAI universal plugin, with the domain challenge.
   `implementation` moves to `complete`.

## Unresolved questions

- Are cluster ids unique across organizations? If they are not, the id becomes
  `<organization>/<cluster>/<graph>`, and resource templates change to match.
- Should the version-2 identity credential carry the MCP client's `client_id`,
  so the cluster's `access` report and policy log name the client through the
  router too? That is a credential format change and needs its own decision
  and rollout order: clusters first, then issuance.
- In which language is the router written? This decides whether it builds its
  catalog from `omnigraph-mcp` or from a published artifact.

## Decision log

- 2026-12-17: Drafted. Proposes one router at `platform.omnigraph.dev/mcp`
  with qualified graph ids, a fixed catalog at a release floor, and the
  version-2 identity credential issued by `/v1/clusters/{cluster_id}/tokens`
  for each cluster. Per-cluster endpoints are unchanged.
