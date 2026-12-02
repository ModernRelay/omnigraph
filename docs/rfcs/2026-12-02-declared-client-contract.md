---
rfc: "2026-12-02-declared-client-contract"
title: "Declared client contract"
track: maintainer
status: draft
implementation: not-started
authors:
  - ragnorc
created: 2026-12-02
updated: 2026-12-05
discussion: https://github.com/ModernRelay/omnigraph/issues/1629
supersedes: []
superseded_by: []
blocked_on:
  - "A maintainer decision to amend the exact-match paragraph of docs/dev/versioning.md (Wire compatibility) and, with it, to reopen the choice of a mandatory HEAD /healthz preflight recorded in the HTTP admission RFC (2026-09-30-v012-http-admission.md): from one release-tied value matched exactly, after a probe, to integer ranges the request itself is checked against."
  - "The form of the GQ language header in the GQ 3 pull request (#1316); this RFC assumes `Omnigraph-Gq: <integer>`, absent meaning GQ 2."
---

# RFC: Declared client contract

The design record behind it, with the evidence, the per-client reading and the earlier revisions, is the companion
[design record](assets/2026-12-02-declared-client-contract-design.md); its section "Revision 3" is current where it differs
from the sections it supersedes. This RFC states the decision and what it commits Omnigraph to.

Contract: changes Boundary, Versions; decides D26; keeps E4, E6.

## Summary

Clients cannot tell what a server serves. The `Omnigraph-Http-Api` value has been `0.14` since v0.14.0 while v0.15.0 to
v0.17.1 shipped 19 commits whose subject carries the breaking marker `!` (benchmark, CLI, storage, MCP, policy and HTTP
changes; [classified one by one](assets/2026-12-02-declared-client-contract-breaking-commits.md)) under it. Studio, the CLI,
`omnigraph-ts`, `omnigraph-python` and the control plane each fall back to reading the package version.

**The request carries everything it relies on, and the server that executes it refuses anything it does not understand
before any effect.** The earlier revision of this RFC had a client read a declaration, decide, then send. That leaves a gap
between the check and the act, and the stamp, digest and routing rules it needed to patch the gap were more machinery than
the problem. Here there is no gap to patch. Five rules:

1. **Evolve by addition.** Servers only add. Clients ignore unknown response fields and treat unknown enum values and error
   codes as `Unknown`, keeping the raw value. Servers **reject unknown request fields and parameters.**
2. **One integer per surface a peer chooses across, admitted as a range.** The surfaces are the API envelope
   (`Omnigraph-Api`), the GQ language (`Omnigraph-Gq`), the storage format (the range already in `internal_schema`) and the
   CLI JSON protocols (the integers already in `protocols`). The client sends the version it was built for; the server
   answers in it or refuses with its range.
3. **Requirements travel with the request.** Anything a request depends on is either a new field or route, which an old
   server already rejects, or a name in an `Omnigraph-Require` header, for behaviour that changes nothing in the request's
   shape. The server refuses an unknown name with 400 before graph work.
4. **A behaviour change is opt-in or a version bump.** Either the new behaviour is requested by name and the old stays the
   default, or the integer moves. There is no third kind. This is the granularity rule.
5. **Proof is real binaries against each other.** The release manifest and a cross-version matrix (each client against the
   last N servers, and the reverse) are the core. `oasdiff` guards rule 1. The support window is whatever the matrix runs.

The legacy `Omnigraph-Http-Api: 0.14` header is **envelope 0**, served for the deprecation window. Clients send envelope `1`;
servers admit `[0, 1]`. The first transition is therefore an ordinary deprecation, not a reset.

What does not change: storage formats; the engine; MCP's own protocol (it carries the same requirement names in request
metadata); authentication precedence; the no-echo rule for refused header values.

## Motivation

**A version on the wire shape cannot carry behaviour, and most of what changed was not shape.** A partial, field-level
inventory of the net `openapi.json` change from `v0.14.0` to `main` (inputs recorded by commit id; the script is [a partial
inventory](assets/2026-12-02-declared-client-contract-openapi-net-diff.py), not a classifier) finds no operation, parameter or
property that existed at `v0.14.0` removed, retyped or newly required. The change is 3 added operations, 11 added schemas, 7
added enum values, and optional additions. Between adjacent releases there are two shape-class changes the net diff hides
because the elements did not exist at `v0.14.0`: `BranchDetailOutput.head` and `updated_at` became nullable in `v0.17.0`
(#1504), and the #1562 revert removed three optional response properties and one schema in `v0.17.1`. Of the 19 `!` commit
subjects in `v0.14.0..v0.17.1`, three changed `openapi.json`; the others are CLI, policy, MCP, schema, storage, bench and
operator changes. That count does not establish 19 behavioural HTTP breaks, and this RFC does not claim it. What it
establishes is that the value `0.14` stayed fixed across changes of every kind. A number tied to the release cannot carry
behaviour; behaviour needs a name the request can state.

**Every client holds a compile-time constant and none reads the server.** `omnigraph-ts` and `omnigraph-python` derive the
contract from the pinned spec and fail closed. Studio and the control plane type `"0.14"` by hand. Each reports a mismatch
in terms of its own value only. Studio decides behaviour with a hand table of "first release that serves it" that cannot
express a revert.

**Nothing tests a client against a real server across releases.** `omnigraph-ts` and `omnigraph-python` run end-to-end
against one pinned release; Studio's live suites are `#[ignore]`d and CI runs none; the control plane's weekly conformance job
runs `suites: []`. The pins have drifted: `omnigraph-python` at 0.16.0, Studio at 0.15.0 for its OpenAPI pin and compiler,
the managed cloud at 0.17.1.

**The managed cloud runs mixed versions with no undo.** Each cluster runs its own server, upgraded by hand. GQ 3 (#1316) is
described in og-control-plane#282 as replacing the language in v0.18.0 without a compatibility mode; a cluster could reach it
before Studio can open it.

An issue or a local fix is not enough: fixing the constant leaves the next breaking changes to ride under the next value.

## User and operational behavior

**Sending.** Every protected request carries `Omnigraph-Api: 1` (the version the client was built for), `Omnigraph-Gq: N` when
it carries query text, and `Omnigraph-Require: a.b, c.d` when it relies on a named behaviour. There is no preflight: the
request is the check. A server that cannot honour any of the three refuses with 400 `api_contract_mismatch` **before graph
work and before any effect**, so a refusal is always safe to act on.

**Refusing.** After authentication, the server:

- requires exactly one of `Omnigraph-Api` (a canonical decimal integer of 1 or more) and the legacy `Omnigraph-Http-Api`
  (exactly `0.14`, which is envelope 0), whose version is in its range, and answers in that version (the legacy header for a
  legacy request);
- admits `Omnigraph-Gq` only inside its GQ range (absent means GQ 2, fixed forever as the only language that existed before
  the header; a server that no longer admits 2 refuses a request without it);
- admits only names it understands in `Omnigraph-Require`.

The 400 body carries `api_contract: { min, max, deprecated }` for a version refusal and `unknown_requirements: [...]` for
names, and never echoes the received value. A client prints it with the direction it can derive: its versions all below the
server's `min` means the client is older; all above `max` means it is newer; anything else is `unknown`, naming both ranges.

**Discovery is a convenience.** `GET /healthz` (public, `no-store`; additive fields on an open object) lists what the build
understands, for an interface that greys out features. A request never depends on having read it.

```json
{ "status": "ok", "version": "0.18.0", "source_version": "…", "internal_schema_version": 19,
  "api": { "min": 0, "max": 1, "deprecated": [0] },
  "gq": { "min": 2, "max": 2 },
  "internal_schema": { "writes": 19, "serves": [14, 19] },
  "requirements": ["schema.unique.scalars_only", "writes.card_minimum_on_every_write"] }
```

`omnigraph version --json` prints the same fields for the CLI build and keeps `protocols{…}`. The document describes the
build, never operator configuration, a graph or a credential.

**Deprecation.** An envelope version listed in `api.deprecated` stays admitted for at least two released minors and 60 days
after the release that first lists it, announced by a `deprecation` changelog fragment. Only then may `min` rise (`api=retire`).
Adding a version keeps the previous one served (`api=add`).

**A contributor changing public behaviour** adds a trailer to the one-bullet fragment:

```markdown
- A non-zero `@card` minimum now counts every source node a write inserts or updates; see the [schema guide](…).
<!-- compat: surface=pg api=unchanged requirements=+writes.card_minimum_on_every_write -->
```

`api=` is `unchanged`, `add` or `retire`. A change that is neither opt-in by name nor additive needs `api=add` or `api=retire`.
The lint reads the diff, never the title or a `skip-changelog` label; it checks bookkeeping and that the names are well
formed, and cannot prove a behaviour change was noticed. The matrix is what catches that.

## Design

### The envelope and the names never overlap

The **envelope** is the integer in `Omnigraph-Api`. It covers only what every request depends on: the headers, authentication,
the error shape and the framing (JSON, NDJSON, Arrow, Blob). It never carries behaviour. A **requirement** is a name in
`Omnigraph-Require`: a behaviour the server understands that changes nothing in the request's shape. The granularity rule
separates them: a change either is requested by name, with the old behaviour staying the default, or it moves an integer.

Two lines on names. A name is never reused for another behaviour, and removing a name is an envelope bump, because a client
that sent it was relying on it. Names are dotted lowercase (`[a-z][a-z0-9_]*(.[a-z][a-z0-9_]*)+`), one grammar in Rust and in
CI. The table is only the names this build understands, each with a one-line summary.

### Why `Omnigraph-Require` is safe, and what ships when

`Omnigraph-Require` protects a client only because the server that receives it checks it. Every server from envelope 1 on
does. A server before envelope 1 (the `0.14`-exact servers, v0.14.0 to v0.17.1) refuses any request that carries `Omnigraph-Api`
and no legacy header, before graph work, so an envelope-1 request, with its requirement names, never runs on a server that
would ignore them. A matrix test proves this on genuine binaries. The header therefore **must ship in envelope 1**: adding it
in a later envelope would leave envelope-1 servers that ignore it.

### The legacy header is envelope 0

Envelope 0 is the `Omnigraph-Http-Api: 0.14` header shape. The server admits it for the deprecation window and answers in the
legacy header. Envelope 0 promises the envelope only: headers, authentication, error shape and framing. It never promised the
behaviours that changed under the value `0.14`, and it does not promise them now; a client that needs one sends envelope 1 and
the name. This is why the move is a deprecation and not a reset: no client loses a server on the day envelope 1 ships, and a
client that still sends `0.14` keeps working until `min` rises.

### Evolve by addition

Servers only add: a field, an enum value, a route, an optional parameter. Clients ignore unknown response fields and treat
unknown enum values and error codes as `Unknown`, keeping the raw string; a decode failure is a typed incompatibility, never
"unreachable". Servers **reject unknown request fields and parameters**, which is what makes a new field a requirement the
request carries by itself. Whether that is true of every request body, query parameter and header today is not assumed: an
audit of every request type is part of the implementation pull request, with a test that enumerates them. `oasdiff` guards
this rule in CI: a removed or retyped response element, a narrowed request element and a newly required one are errors; an
added optional element is not.

### One integer per surface

| Surface | Integer | Who chooses | State today |
|---|---|---|---|
| API envelope | `Omnigraph-Api`, range `api{min,max}` | every client | this RFC |
| GQ language | `Omnigraph-Gq`, range `gq{min,max}` | clients that send query text | this RFC; the form of the marker in query files belongs to #1316 |
| Storage format | `internal_schema{writes,serves}` | the server refuses what it cannot open | exists |
| CLI JSON protocols | `protocols{studio,target,credential,access}` | wrappers and Studio's CLI gate | integers exist; the check widens from equality to membership |

Same shape, same rule: send what you were built for; the server answers in it or refuses with its range, before effects.

### Discovery: the table and its derived views

One table in `omnigraph-api-types` holds the envelope range, the deprecated versions, the GQ range and the requirement
names. `/healthz`, `omnigraph version --json`, the `openapi.json` header parameters and the docs derive from it. The table
holds no history and no lifecycle: it is the names this build understands.

### Transport and outcome

A request that was sent and whose response was lost has an unknown outcome. That is a transport case, not a versioning one.
It is settled from history and never resent, as the [HTTP admission RFC](2026-09-30-v012-http-admission.md) already says
("effects classified as unknown ... does not prove non-execution or authorize replay"). Identifying the original of a
retried write is the request-id work that the [server state RFC](2026-11-29-server-state-transitions-and-recovery.md) leaves
open (its "Missing ordinary write receipt" row, [issue #513](https://github.com/ModernRelay/omnigraph/issues/513)) and that
[RFC 0068](0068-graph-commit-record.md) reserves an `idempotency_key` field for. Versioning adds nothing to it.

### How past breaks would have gone

Each fact below was read from `git log`, the tags and `changelog.d`; unknowns are marked.

| Break | What happened | Under these rules |
|---|---|---|
| **#1544 and #1562**, graph discovery | `GET /graphs` was filtered to the graphs a caller can read (#1544, v0.17.0), then restored (#1562, v0.17.1), and three optional response fields and a schema were removed again. | The filter is a behaviour change to an existing request: opt-in by name, the unfiltered listing staying the default, or a bump. As an opt-in, a mistaken filter costs the name, and removing the name is a bump: the cost of a bad opt-in is real, which argues for shipping behaviour opt-in for a release before changing a default. The removal of the three fields would not have been allowed inside envelope 1 (rule 1). |
| **`?detailed=true` branch list** (#1012, v0.15.0) | A new optional query parameter, `branch list --detailed`. | A new parameter is a requirement the request carries by itself: a server that rejects unknown query parameters refuses it with 400 where an old server would silently return the short list. Whether the v0.14 server rejected unknown query parameters is **not verified**; the audit settles it. |
| **Card minimum on every write** (#1212, v0.15.0) | `@card` minimums now count every written source node; writers that load nodes before edges break (`card-minimum-counts-written-sources.breaking.md`). | A change in how an existing request is judged, with no shape change: requested by name (`writes.card_minimum_on_every_write`) with the lax check staying the default, or a bump. A client that relies on the strict check names it and is refused, not silently accepted, by a server that lacks it. |
| **GQ 3** (#1316, open) | Replaces the language; the control plane's tracking issue describes no compatibility mode. | A second integer on its own surface: `Omnigraph-Gq: 3`. A server that carries both compilers admits `[2, 3]`; one that does not admits `[3, 3]` and refuses a GQ 2 request, with its range, before any work. Either way no client sends text a server will misparse. The cost is the server carrying both compilers until the integer moves. |
| **`--as` for direct cluster writes** (#1423, v0.16.0) | Direct CLI writes to a cluster graph obey the applied policy and need `--as`. | Not a peer question: a direct write contacts no server. The rules do not apply and the breaking fragment is the whole record. The served `--as` (the `Omnigraph-If-Actor` header, since 0.14) is the other half: a header that changes behaviour but not shape is exactly what a requirement name is for, and since every envelope-1 server enforces it, no name is needed. |

### What it trades away

- **The server carries both behaviours until a bump.** An opt-in leaves the old behaviour as the default, and a server that
  admits two integers serves both until the lower one is retired.
- **A requirement is found by refusal** unless the client reads `/healthz`. A client that wants to grey out a feature before
  trying it reads the document; a client that does not just tries and is refused before any effect.
- **There is no negotiation of response shape.** A client does not ask for a response in another shape; it is answered in the
  envelope version it sent or refused.
- **Dropping the mandatory preflight changes a decision already recorded.** The HTTP admission RFC chose a credential-free
  `HEAD /healthz` before every request, at the cost of one round trip. Here that probe may remain only as an optional
  credential check. **This is for Andrew to decide; this RFC does not decide it.**

### Proof: the release manifest and the cross-version matrix

Rules 1 to 4 are promises; the matrix is the evidence. It folds in the draft
[cross-version compatibility as a matrix over a support window](https://github.com/ModernRelay/omnigraph/pull/1511) (#1511,
drafted by ragnorc), which is to be closed in its favour. Its ideas are adopted as the core of this section:

- **A manifest of release rows** (`compat/releases.json`, with the predecessor registry `.github/predecessors.toml`). Each row
  records the binary's version on each surface the matrix tests: its envelope range, its GQ range, its storage format and the
  requirement names it understands. A provisioning step proves each value on the real binary, so a row cannot claim what its
  binary does not report.
- **The matrix runs real binaries against each other, both ways.** Each client (the CLI, `omnigraph-ts`, `omnigraph-python`,
  Studio) runs its live suite against the last N servers in the manifest, the newest build (`edge`) and the managed pin. The
  current server runs against the last N clients, and the current CLI against older servers. **The support window is whatever
  the matrix runs**; nothing else states it.
- **Required cells.** A new client against an old server is refused before effects (an envelope-1 request with
  `Omnigraph-Require` against a genuine `0.14`-exact server returns 400 and runs nothing). An old client against the new
  server succeeds in the deprecation window (a `0.14` client against a server admitting envelope 0). A request with an
  unknown name, an unknown field and an unsupported GQ version is refused before effects.
- **One workload per route**, written in each row's dialect, with the route taken from the candidate's own report, as #1511
  specifies, so no second table of routes exists. The GQT corpus is its second workload, and the GQ language axis uses its
  sanctioned-differences table.
- **Coverage is a check.** A checker requires a row for every release that wrote a format or an envelope version in the window.
  Pull requests run the oldest and newest rows; a nightly job runs them all. No cross-version case is `#[ignore]`d.
- **`oasdiff` guards rule 1 only.** It classifies `openapi.json` changes with an ID-level policy; envelope-header parameter
  diffs are admission changes and never justify anything.

#1511's narrower proposal for the storage window's lower edge (a bridge release in place of conversion routes) stays with that
document's storage decisions; this RFC takes its matrix, not that edge.

### The control plane and the managed cloud

The control plane must not depend on any one client: several clients talk to the cloud. A pin bump (`conformance/upstream.yaml`)
is gated on the **server's own conformance suite**, published with each release: the discovery document, envelope and GQ
range admission, requirement refusal, and unknown-field rejection. Clients run their compatibility suites against the
candidate separately and report; their results do not gate the pin. The control plane relays each cluster's `/healthz`
document, never typed in, with `server.pending` carrying a queued successor's. The control-plane work is og-control-plane#282.

## Invariants

- Admission and the checks of `Omnigraph-Gq` and `Omnigraph-Require` happen after authentication and before graph lookup, body
  decoding or execution. A refusal never carries an effect (HTTP admission RFC, kept).
- The header is a protocol discriminator, never authentication or permission, and never echoes what the client sent.
- **Invariant 13, evidence matches the boundary.** This is a protocol decision; the evidence is the measured diff, the
  history above and the cross-version matrix, which is the compatibility and refusal evidence the invariant asks for.

## Compatibility and reversibility

The envelope range is additive: `[0, 1]` admits every client built for `0.14` and every client built for `1`. Nothing is refused
on the day it ships; envelope 0 is retired only through the deprecation window, and a client that still sends `0.14` then
learns the range from the refusal. A server before envelope 1 refuses an envelope-1 request, so a new client against an old
server fails closed with that server's own refusal; the matrix proves it. Rollback to a server before envelope 1 strands envelope-1
clients the same way, and follows the storage rollback rules, not this RFC. Reverting this RFC returns to the exact-match
value; the cost is every client's constant.

## Alternatives

| Alternative | Why not |
|---|---|
| **A dotted `0.N` identifier tied to the release minor** (the first revision, and #1630) | A release-coupled number conflates shape with behaviour: it moves every release minor or not at all, so it either refuses compatible clients or rides under unrelated breaks, as `0.14` did. |
| **An exact accepted set** | Equality cannot grow into a window; the first widening would need a coordinated release of every client. |
| **Read a declaration, decide, then send, with a response stamp and a capability digest** (the second revision) | The gap between check and act is the problem. The stamp, digest, routing invariant and stamp-driven unknown outcome only patch it, and a mandatory preflight pays a round trip to do so. The request carrying its requirements has no gap. |
| **A capability registry with lifecycle** (status, holder, immutable promise text) | It existed to keep a read-then-send decision honest across versions. With requirements carried by the request, the table is only the names this build understands; a name is never reused and its removal is an envelope bump. |
| **Fix the drift only** (keep `0.14`, bump to `0.18`) | A hand constant again with no rule tying a break to it. |
| **Date-versioned API with a per-account pin** | A per-request version axis through the whole engine. |
| **Hash file per surface and unit, `/compat` route** (the draft `2026-09-14-compatibility-surfaces`) | Heavy for the cases present; `oasdiff` classifies the one surface with a machine-readable document. |
| **A `/capabilities` or `/version` route** | One more concept. `/healthz` is the discovery route. |
| **Script-enforced compatibility-owner approval** (review, finding 1) | A script cannot verify approval; code owners review claims. |

## Evidence and tests

**Done.** The partial field-level inventory of the `openapi.json` change per adjacent release pair and net, reproducible from
immutable commit ids recorded in the output header ([script](assets/2026-12-02-declared-client-contract-openapi-net-diff.py),
[output](assets/2026-12-02-declared-client-contract-openapi-net-diff.out.txt)); the [19 `!` commit
subjects](assets/2026-12-02-declared-client-contract-breaking-commits.md) classified by surface; the survey of the clients in
design record sections 1.2 and 1.3. The script does not see descriptions, `deprecated` flags or behaviour and is not the
classifier; `oasdiff` is, in CI.

**Required before acceptance** (none of it exists yet):

| Test | Owner |
|---|---|
| Envelope admission by range, with a one-value and a two-value range: missing, duplicate, both-header, non-canonical and out-of-range values refuse before graph work; the response answers in the version asked (the legacy header for a legacy request); the refusal names the range and echoes nothing | `omnigraph-server` `auth_policy` |
| `Omnigraph-Require` and `Omnigraph-Gq`: an unknown name, a malformed list and an out-of-range GQ version refuse with 400 before graph work, and the body names `unknown_requirements`; a known name proceeds | `omnigraph-server` route tests |
| Unknown request fields and parameters are refused on every request type (the audit, enumerated) | `omnigraph-server` and `omnigraph-api-types` tests |
| One table: `/healthz`, `version --json`, the `openapi.json` parameters and the docs agree with it | the `openapi` tests and the documented-values test |
| An old server refuses a new client; a new server serves a legacy client in the window; both on genuine binaries | CLI `integration/crossversion_*` through a predecessor row |
| Manifest: generated from release artifacts, validated, a row proven on its binary; coverage check | the release workflow and the manifest's own tests |
| Client matrices: each client's live suite against the rows it speaks, `edge` and the managed pin | each client repo's CI |
| Server conformance suite published with the release, runnable against a candidate | the Omnigraph release workflow; the control plane's pin gate |

Evidence the design cannot supply from the repository: the managed gateway's real behaviour, and whether two tags of
`omnigraph-compiler` link in one Studio binary.

## Rollout

1. **Envelope range and requirements.** The table, the range `[0, 1]` with `0` deprecated, `Omnigraph-Require` and
   `Omnigraph-Gq`, the unknown-field audit and the discovery document, with the matrix and the manifest in the same
   sequence. This is the release that must contain `Omnigraph-Require` (it ships in envelope 1).
2. **Clients send 1.** The CLI, `omnigraph-ts`, `omnigraph-python` and Studio release versions that send envelope 1. Each
   runs its live suite against the manifest rows it speaks before it releases.
3. **The window.** Envelope 0 stays admitted for at least two released minors and 60 days after the release that lists it
   as deprecated. The managed cloud upgrades clusters one at a time through the pin gate above, staging first.
4. **Retire.** `api=retire` raises `min` once the window has elapsed and the matrix no longer runs a client that sends `0.14`.

Rollback of a cluster after new-format writes is a separate storage operation. `implementation` moves to `in-progress` with
step 1.

## Unresolved questions

1. **The preflight.** Dropping the mandatory `HEAD /healthz` reopens a choice in the HTTP admission RFC. For Andrew.
2. **GQ absent header.** This RFC fixes "absent means GQ 2" so a moving range cannot reinterpret old text; #1316 may prefer a
   marker in the query text instead.
3. **MCP and stdio request metadata.** The carrier of the requirement names on MCP and stdio JSON (a metadata key) is not
   decided here; it must carry the same names as the header.
4. **Deprecation-window lengths** (two released minors and 60 days) against the release cadence and the managed cloud's
   per-cluster upgrade lag, neither of which was measured.
5. **SDK package scheme.** Keep "package major.minor equals the server minor", or decouple now that the manifest states the
   support window.
6. **Whether the v0.14 server rejected unknown query parameters,** which decides how the `?detailed=true` row above reads; the
   audit settles it.

## Decision log

- 2026-12-02: Drafted. Chose declaration with client-side set membership over a server-side window, on the measured absence of
  shape breaks since 0.14 and the cost of serving two behaviours. Kept a dotted release-minor identifier.
- 2026-12-03: Revised after an independent review (item by item in the pull request thread). Adopted: an honest description
  of the lint, a rule on the diff rather than on titles, one capability registry with lifecycle and immutable promises, a
  deployment invariant and CLI capability checks for mixed profiles, a separate admission comparison, an ID-level severity
  policy with fixtures, four mismatch kinds with direction only for ordered sets, reset prerequisites, and a narrower and
  reproducible measurement. Not adopted, with reasons in Alternatives: a server-checked request-requirement header, and
  script-enforced owner approval.
- 2026-12-04: Revised toward a simpler design after a first-principles review. The release-tied dotted contract identifier and
  its ordering, second-break and reset-with-manifest rules are replaced by an integer envelope version with a real
  `[min, max]` range, answered in the version asked, with a deprecation-window policy (two released minors and 60 days). The
  non-overlap rule with capabilities and the granularity rule are stated. The discovery document is one table-generated
  object with the GQ language list and a capability digest. Every response is stamped with version, build and digest, which
  resolves mixed fleets and makes an unknown outcome a check. The live cross-version suite and the release manifest are
  moved into this sequence and block the reset. The control plane's pin gate rests on the server's own conformance suite and
  does not depend on Studio. Direction is derived from ranges. The 0.18 reset becomes the move from `0.14` to envelope 1.
- 2026-12-05: Revised to **the request carries its requirements.** Revision 2 had a client read a declaration, decide, and
  then send, which leaves a gap between check and act; it needed a response stamp, a capability digest, a routing invariant,
  a mandatory preflight and a stamp-driven unknown outcome to patch the gap. Now the request carries the integer of each
  surface it chooses across and the names it relies on, and the server that executes it refuses what it does not understand
  before any effect, so discovery is only a convenience for interfaces. Adopted: evolve by addition with servers rejecting
  unknown request fields; one integer per surface (envelope, GQ language, storage, CLI protocols) as a range; the
  `Omnigraph-Require` header, which must ship in envelope 1; opt-in-or-bump as the granularity rule; the legacy `0.14` header
  as envelope 0 so the first transition is a deprecation and not a reset; the cross-version matrix of #1511 as the proof.
  Removed: the stamp and digest, stamp verification, the routing invariant, the mandatory preflight, the capability
  registry's lifecycle, the reset, and the `missing_capabilities` and `discovery_failed` kinds. `unknown_outcome` is kept only
  as the transport and idempotency case. Flagged for the maintainer, not decided: the reopened preflight choice.
