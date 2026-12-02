---
rfc: "2026-12-02-declared-client-contract"
title: "Declared client contract"
track: maintainer
status: draft
implementation: not-started
authors:
  - ragnorc
created: 2026-12-02
updated: 2026-12-02
discussion: https://github.com/ModernRelay/omnigraph/issues/1629
supersedes: []
superseded_by: []
blocked_on:
  - "A maintainer decision to amend the exact-match paragraph of docs/dev/versioning.md (Wire compatibility) and the admission decision from 'no negotiation framework' to 'declaration, with the client choosing by set membership'."
  - "The form of gq_language in the GQ 3 pull request (#1316); this RFC assumes a string, absent meaning GQ 2."
---

# RFC: Declared client contract

The design record behind it, with the evidence, the prior-art survey, the per-client reading and the full PR sequence,
is the companion [design record](assets/2026-12-02-declared-client-contract-design.md); this RFC states the decision and what it commits Omnigraph to.

Contract: changes Boundary, Versions; decides D26; keeps E4, E6.

## Summary

Clients cannot tell what a server serves. The `Omnigraph-Http-Api` value has been `0.14` since v0.14.0 while v0.15.0 to
v0.17.1 shipped 19 breaking (`!`) commits under it, among them #1423 (direct cluster writes need `--as`) and #1544/#1562
(graph discovery changed, then reverted). Studio, the CLI, `omnigraph-ts`, `omnigraph-python` and the control plane each
fall back to reading the package version, and none of them can say which side of a mismatch is old.

This RFC adopts one rule and three mechanisms.

*A server declares. A client decides. CI proves.*

1. **Declaration.** One table in `omnigraph-api-types` declares the HTTP contract the server speaks and the set it
   accepts, the GQ language, the served storage range, and a sorted set of **capabilities**: named, client-visible
   rules. `GET /healthz`, `omnigraph version --json`, the contract header, the `openapi.json` header enum and the docs
   derive from it.
2. **Client decision.** A client reads the declaration and applies two set-membership rules: its contract is in the
   server's accepted set, and every capability it requires is present. A failure is one typed error that names both sides,
   the direction and the remedy. The server still admits statelessly and exactly.
3. **Proof.** `oasdiff` classifies every `openapi.json` change. Every `!` fragment names its **surface** and its
   **capability delta**, and CI checks the delta against the capability table's diff. Clients run live suites against
   every release that can face them, taken from a release manifest, plus `edge` and the managed pin.

The exact-match admission decision is kept in effect: today `http_accepts` has one element, and the server serves one wire
shape. What changes is that the discovery rule is set membership, so widening the window later is a server change that
every client already understands. N/N-1 serving is **not** adopted, with a stated reopen trigger.

The HTTP contract moves to `0.18` once, as a declared **baseline reset** with the first declaration. It is not a shape
break and does not wait for GQ 3: the GQ language is `gq_language`.

What does not change: storage formats; the engine; MCP's own negotiated protocol; authentication precedence; the
no-echo rule for refused header values; the one-header-exactly rule; `HEAD /healthz` as the CLI's credential-free probe.

## Motivation

**The contract number measures shape, and shape is not what broke.** I classified the net `openapi.json` change from
`v0.14.0` to `main` field by field (operations, parameters, schema properties, required sets, enum values). Nothing was
removed, retyped or newly required. The change is 3 added operations, 11 added schemas and 7 added enum values
(`AccessAction:maintain`; six `ErrorCode` values). From `v0.17.0` to `v0.17.1`, the #1562 revert removed three response
properties and one schema. The 19 breaks that shipped under `0.14` were semantic: policy, status codes, discovery rules
and the CLI. A procedure of "bump the number when the document shows a break" would not have caught either incident in
the brief. No number on the wire shape can carry behaviour; behaviour needs its own declaration.

**Nothing ties a breaking change to anything a client can read.** A `!` PR and its `*.breaking.md` note are free text with
no field for the surface they break. `versioning.md` says "upgrade CLI, server and integrations together" and offers no
way to see whether that happened.

**Every client holds a compile-time constant and none reads the server.** `omnigraph-ts` and `omnigraph-python` derive the
contract from the pinned spec and fail closed. Studio and the control plane type `"0.14"` by hand (the control plane also in
Go). All four report a mismatch in terms of their own value only; only Studio's error variant carries the served value, and
it names no direction and no remedy. Studio decides behaviour with a hand table of "first release that serves it" that
cannot express a revert, and keeps the compatibility statement in seven hand-written places.

**Nothing tests a client against a real server across releases.** `omnigraph-ts` and `omnigraph-python` run end-to-end
against one pinned release, and the README claim that package `X.Y.*` works with servers `>=X.Y.0, <X.(Y+1).0` is checked
by no job. Studio's live suites are `#[ignore]`d and CI runs none; its matrix (#189) is open. The control plane's weekly
conformance job runs `suites: []`. The pins have drifted: `omnigraph-python` at 0.16.0, Studio's OpenAPI pin and compiler
at 0.15.0, the managed cloud at 0.17.1.

**The managed cloud runs mixed versions with no undo.** Each cluster runs its own server, upgraded by hand, one way once a
format-18 graph exists. The cluster resource carries no server version. GQ 3 (#1316) replaces the language in v0.18.0
"with no compatibility mode"; a cluster could reach it before Studio can open it.

An issue or a local fix is not enough. Fixing the constant (the current #1630) leaves the next 19 breaks to ride under
`0.18`, and the cause of the drift is the absence of a rule, not an oversight.

## User and operational behavior

**A client meeting a server.** At connection time the client discovers (CLI: `HEAD /healthz` as today). If the response
header equals one of the contracts the client speaks, it proceeds. If not, it fetches `GET /healthz`, decides by
membership in `http_accepts`, and on failure raises:

```text
error[api_contract_mismatch]: this server speaks Omnigraph HTTP contract 0.14 (release 0.17.1);
this omnigraph 0.18.2 speaks 0.18. The server is older than this client: upgrade the server to
0.18 or later, or use omnigraph 0.17. No request was sent.
```

The same content, in each client's idiom, appears in `omnigraph-ts`, `omnigraph-python`, Studio and the control plane.

**A server refusing a request.** A protected request whose header value is not in `http_accepts` is refused 400
`api_contract_mismatch` before graph work, as now. The body gains an optional `api_contract: { served, accepts }`. The
refusal does not echo the received value.

**`GET /healthz`** (public, `no-store`, additive fields on an open object):

```json
{ "status": "ok", "version": "0.18.0", "source_version": "…", "internal_schema_version": 19,
  "http_contract": "0.18", "http_accepts": ["0.18"], "gq_language": "3.0",
  "internal_schema": { "writes": 19, "serves": [14, 19] },
  "capabilities": ["…sorted names…"] }
```

`omnigraph version --json` prints the same fields and keeps `protocols{…}`. `omnigraph-server --version` is unchanged in
form. The document describes the build, never operator configuration.

**A contributor making a breaking change** adds a trailer to the one-bullet fragment:

```markdown
- Direct writes to a cluster graph now need `--as ACTOR` when a policy is installed; see the [upgrade guide](…).
<!-- compat: surface=cli contract=unchanged capabilities=+cli.direct_write.requires_actor -->
```

CI refuses a `!` PR with no trailer, refuses a delta that does not match the capability table's change, refuses a shape
break with `HTTP_CONTRACT` unchanged, and refuses a contract change that is neither a shape break nor the declared reset.
A change with no client-visible rule says `capabilities=none:<reason>`.

**A release** publishes one row in `compat/releases.json` (generated from the artifact's own `version --json`). The SDK
READMEs, Studio's tested set, the control plane's pin gate and the clients' CI matrices read it.

**An operator running the managed cloud.** The control plane shows each cluster's `server` declaration, and
`server.pending` when a successor image is queued. A pin bump is refused until the first-party clients' compatibility jobs
are green on the candidate.

**Deprecation.** A wire element is removed or incompatibly changed no sooner than the later of one released minor and 14
days after the release that shipped it marked deprecated.

## Design

### Identity: what a version identifies

A declared identity exists for a surface when a peer must choose between versions of it and the cases exist today.

| Surface | Declared identity |
|---|---|
| `http` | `http_contract`, `http_accepts` |
| `gq_language` | `gq_language` |
| `cli_json` | the existing `protocols{studio,target,credential,access}`; consumers widen equality to membership |
| `storage_format` | `internal_schema{writes,serves}`, declared for observation and the managed gate; no client chooses by it |
| `pg_language`, `cluster_yaml`, `policy` | none; named by `surface=` in fragments |

### The one source

A `compat` module in `omnigraph-api-types` owns `HTTP_CONTRACT`, `HTTP_ACCEPTS`, `GQ_LANGUAGE` and `CAPABILITIES`
(`name`, `surface`, `summary`, optionally `deprecated_in`, sorted). `HTTP_API_CONTRACT` and its header constant
([`lib.rs:34-36`](../../crates/omnigraph-api-types/src/lib.rs)) become views of it. The header enum in `openapi.json`
derives from `HTTP_ACCEPTS`, `HealthOutput` and `VersionOutput` share one struct, and the existing OpenAPI golden test
covers the result. The documented-values test that #1630 adds stays.

### The HTTP contract identifier

Keep `0.N`, ordered numerically on (major, minor), defined as *the release minor that first served this wire*. It moves
only when CI classifies a shape break (an `oasdiff` ERR on base-vs-head `openapi.json`, with the severities below), or
once as the declared **baseline reset** (a fragment line `contract=reset`, accepted while `releases.json` has no declaring
row). It does not move for behaviour (a capability), the GQ language (`gq_language`), storage, or because a release
shipped.

The baseline reset is justified by the measurement in the Motivation: every client now in use was built before any
declaration existed and cannot read one. Moving to `0.18` with the declaration makes them refuse with a message instead of
running on a server whose behaviour they cannot verify, after four releases of unverified change.

### Admission and discovery

The server admits a protected request whose single header value is in `HTTP_ACCEPTS`. With one element this is today's
exact match, unchanged in precedence, timing and refusal. The response header names the contract the response conforms to.

The client computes `usable = speaks ∩ http_accepts`, sends the highest element, and re-does it on reconnect and when a
response header differs from what it sent. Empty means the typed mismatch, whose direction comes from numeric order.

Set membership is chosen now rather than later because a client built with equality bakes the wrong rule in: `/healthz`
carries no request header, so a server that later accepts two contracts answers discovery with its newest, and every
equality-built client would fail against a server that would have admitted it. Membership costs one array and one
comparison now and a coordinated client release across every first-party client later.

### Capabilities

1. A name states a client-visible rule, never a release or a PR.
2. A name's meaning never changes. An incompatible change removes the name and adds a new one. Removal is the break
   signal, so a client that required the name refuses instead of running on a rule that is gone.
3. Presence means the rule holds; absence promises nothing.
4. A capability describes the binary, never its configuration.
5. Names are dotted lowercase, sorted in the table and in the document.
6. A capability that no client can use does not exist. A new optional response field needs none; a route or request
   parameter a client must detect before sending does.

### Tolerant decoding (R1 to R8), mandatory for first-party clients

R1 ignore unknown fields in a response. R2 decode a server-extensible enum's unknown value to `Unknown(raw)`, keeping the
raw string. R3 require only the fields used. R4 classify an unknown `ErrorCode` by status class and the body's
`disposition`; an unreadable write refusal stays an unknown outcome. R5 a decode failure is an `IncompatibleResponse` naming
route and field, never "unreachable". R6 never infer a capability from the `version` string; for a server that predates the
declaration use the frozen legacy table. R7 send an optional request feature only when its capability is present. R8
writes stay strict: an answer without the header, or a refusal that does not parse, is an unknown outcome settled from
history and never resent.

A new value in a server-extensible response enum is therefore non-breaking by the contract. `ErrorCode` and `AccessAction`
gain the `Unknown` fallback three other enums already have.

### Client requirement tables

Each client keeps one module with a row per capability: `requires`, `uses(feature, fallback)` or `ignores(reason)`. A CI
check fails when the tested set contains a capability with no row.

### Enforcement

1. **Shape (Omnigraph PR).** `oasdiff changelog` over base-vs-head `openapi.json`, severities set by R1 to R3 (a response enum
   value added is INFO). ERR with `HTTP_CONTRACT` unchanged fails; a changed value with no ERR and no reset fails; an
   additive operation or parameter with an empty capability diff comments without blocking.
2. **Fragment and capability lint (Omnigraph PR).** The trailer above; its capability delta must equal the table's
   base-vs-head diff in both directions.
3. **Cross-version client tests.** Each client's live suite runs against every row of `compat/releases.json` whose
   contract it speaks, plus the newest `edge` and the managed pin. The managed pin and the newest release block; older rows
   and `edge` report until two weeks of nightlies are stable. Omnigraph runs the reverse nightly: the SDK and Studio `main`
   suites against `edge`, required (or waived in writing) before a minor is tagged. The predecessor registry (#1507, #1511)
   gains an `http_contract` field beside `storage_format` and `gq_language`, and one negative test that an older CLI
   against the new server fails with the typed mismatch before sending.
4. **Managed pin gate (control plane).** A bump of `conformance/upstream.yaml` requires a manifest row, the first-party
   compatibility jobs green on the candidate, and the control plane's client constant (generated from the pinned
   `omnigraph-api-types`) accepted by the candidate's `http_accepts`.

### GQ 3 and the managed cloud

GQ 3 is one table row (`gq_language = "3.0"`) and `surface=gq` fragments, not a contract change. A client that builds or
checks query text reads it and picks a compiler; no dialect is sent (a server speaks one, and a request field would be
additive and optional if a server ever accepts two). The control plane relays the declaration per cluster from the data
endpoint's own `/healthz`, never typed in, with `server.pending` for a queued successor; the gateway must pass `/healthz`
through with the header and body, pinned by a conformance test.

## Invariants

- **Invariant 12, one source of truth cheaply derived.** The `compat` module is the only place a contract, language or
  capability is declared; every other view derives from it. This removes today's hand constants and prose copies.
- **Invariant 8, integrity failures are loud.** A mismatch is a typed refusal before effects; a client does not decode what
  it cannot place (R5).
- **Invariant 10, trust at the boundary.** Admission remains header validation after authentication. The declaration is
  public and describes the build, not the configuration or any graph; it grants nothing and the header is still a
  discriminator, never permission.
- **Invariant 13, evidence matches the boundary.** This is a protocol decision; the evidence is the measured diff, the
  existing consumers, and a cross-version matrix that is itself the compatibility and refusal evidence the invariant asks for.
- No deny-list item applies: there is no second source of truth, no process-local lock, no cloud-only path, and no
  compatibility alias.
- **Contract line.** Changes **Boundary, Versions**: "A client and a server speak one HTTP contract version, and a mismatch
  is refused before anything runs" becomes: a server declares the contract it speaks and the set it accepts; a client uses a
  contract in that set; a mismatch is refused before anything runs, with a typed error naming both sides. **Decides D26**:
  error codes are an open set (clients tolerate unknown codes by R4); query syntax is identified by `gq_language`; the
  export encoding is out of scope and stays undecided. Keeps E4 (an unknown outcome is never resent) and E6 (the server
  resolves the caller; the header grants nothing).

## Compatibility and reversibility

**Wire.** Additive on `/healthz`, `version --json` and the refusal body; one value change on the header (`0.14` to `0.18`).
A `0.14` client sending `0.14` to a `0.18` server is refused as today, now with a body that names the server's contract. A
`0.18` client against a `0.14` server fails discovery with the typed mismatch before sending. Against a server older than
the first declaration (0.12 to 0.17.1) a client uses its frozen legacy table, keyed by release, seeded in `releases.json`.

**Migration.** Clients built before the declaration have no migration except upgrading; they cannot read it, and the reset
exists to make that failure explicit rather than silent. Per client, what a user does: CLI, upgrade with the server;
`omnigraph-ts`, `@modernrelay/omnigraph@^0.18`; `omnigraph-python`, `>=0.18,<0.19`; Studio, update (the updater exists), and a
managed cluster is not moved before a speaking Studio ships; the control plane, move the pin and its client together.

**Support boundary.** Pre-stable, the server accepts exactly one contract. A client may speak more than one and choose by
discovery; Studio can, the SDKs are lockstep.

**Reversibility, by part.**

| Part | Cost to reverse |
|---|---|
| Window width, severities, the 14-day floor, tested-set size, client strictness for optional features | A line |
| Capabilities and the table | Reversible while clients are few; each added row is cheap to keep and a row removed is a break by rule 2 |
| JSON key names in `/healthz` | Forever once clients read them (additive extension stays free); hence minimal keys |
| Discovery by set membership | Forever for clients built with it; hence chosen now |
| The `0.N` identifier form | Forever; kept as is to avoid a second value change after 0.18 |
| The reset to `0.18` | One-way for pre-declaration clients, by intent |

**Reopen trigger for N/N-1 serving.** A first-party client cannot move within one release of a server (measured by the
matrix lag in `releases.json`), or a managed customer pins a cluster more than one minor behind the clients it uses.
Widening is then `HTTP_ACCEPTS = [N-1, N]` plus a bounded response-shaping module and its tests; no client protocol change.

## Alternatives

| Alternative | Why not |
|---|---|
| **Fix the drift only** (bump to 0.18, keep exact match and equality discovery; the current #1630) | The value is again a hand constant with no rule tying a breaking change to it; the next 19 breaks ride under `0.18`. Gives a client nothing to say but its own value. Fails the evidence in the Motivation. |
| **N/N-1 admission now** | The measured breaks are behavioural; a server that accepts N-1 shapes serves shapes that were never the problem. Serving N-1 behaviour is a per-request behaviour switch through the engine (Stripe's change modules), which pre-stable work cannot pay for. It multiplies the matrix, the `openapi.json` documents and the translation code, for shape breaks that have not occurred since 0.14. The free part (membership discovery) is adopted. |
| **Date-versioned API with a per-account or per-cluster pin** (Stripe, GitHub, Azure) | Same cost as N/N-1, plus a per-request version axis through the whole engine. With one server version per cluster, a typed refusal replaces it. |
| **Bump the contract on every behavioural break** | A number cannot carry behaviour, and bumping on every `!` would refuse working clients on perfectly compatible servers (a 0.19 server with no wire change refusing 0.18 clients). |
| **Contract number equals the release minor, always** | Same flaw; it is also what #1630's body currently assumes. The identifier equals the minor that first served the wire. |
| **Hash file per surface and unit, `/compat` route, `(major, minor)` per surface** (the draft `2026-09-14-compatibility-surfaces`) | Heavy for the cases present: `oasdiff` already classifies the one surface with a machine-readable document, capabilities carry behaviour, and the draft's mixed-version behaviour "remains an unaccepted alternative". Its surface names and its deprecate-before-remove rule are adopted; the rest is superseded when this is accepted. |
| **Capabilities derived from `openapi.json` (operation ids, fields)** | Covers shape only, which tolerant readers already receive; the behaviours that hurt are not in the document; it would duplicate a 600 KB spec into a response. Can be added later as derived data. |
| **A client-sent dialect for GQ** | A server speaks one dialect (GQ 3 has no compatibility mode), so the request field would have one acceptable value. Additive and optional if a server ever accepts two; reversible, so not decided. |
| **A new `/capabilities` or `/version` route** | One more concept. `/healthz` already is the discovery route (`no-store`, admission decision) and already carries `version` and `internal_schema_version`. |
| **Versioned identities for PG, `cluster.yaml` and policy now** | No peer chooses between versions of them today; the surface names in fragments carry classification without a declared identity. |
| **Greasing the discovery document** (PostgreSQL's reserved version) | Guards against middleboxes interpreting a handshake; ours is plain JSON and a header. Revisit if the managed gateway rewrites it. |
| **Do nothing** | Studio's hand table and prose copies already caused a closed PR (#179) and a missed break (#184); the next break repeats it. |

## Evidence and tests

**Done.** The net `openapi.json` classification and the per-pair results are in the design record section 1.2 with the script
([`assets/2026-12-02-declared-client-contract-openapi-net-diff.py`](assets/2026-12-02-declared-client-contract-openapi-net-diff.py), output in [`.out.txt`](assets/2026-12-02-declared-client-contract-openapi-net-diff.out.txt)). The survey of the four clients and the control plane's client, and of eight systems'
primary sources, is in the design record sections 1.3 and 3. The script is field-level only; `oasdiff` replaces it in CI.

**Required before acceptance** (this is an RFC; none of it exists yet):

| Test | Owner |
|---|---|
| A table-derived document test: `/healthz`, `version --json`, the header, the `openapi.json` enum and the docs agree with `compat` | `omnigraph-server` `openapi` and `auth_policy` owners; the doc-equality test #1630 adds |
| Admission by membership, with a one-element and a two-element `HTTP_ACCEPTS` (the second only in a test): missing, duplicate and unsupported refuse before graph work; authentication precedence holds; the refusal body names `served` and `accepts` and echoes nothing | `omnigraph-server` `auth_policy` |
| CLI discovery: header equal proceeds without a body fetch; header differs fetches `/healthz`, decides by membership, raises the typed error; no data request is sent | CLI `graph_http` unit tests and `cli_data` |
| Fragment lint: a `!` fragment without a trailer fails; a delta that does not match the table diff fails in both directions; `none` requires a reason | the fragment-check script's own tests |
| Contract rule: a shape break with an unchanged value fails; a changed value with no break and no `reset` fails | CI job tests over fixture `openapi.json` pairs |
| Capability table: sorted, unique, dotted lowercase, no row that names a release or a PR | `omnigraph-api-types` unit test |
| Cross-version: an older CLI against the new server fails with the typed mismatch before sending | CLI `integration/crossversion_*` via a predecessor row with `http_contract` |
| Client matrices: each client's live suite against the manifest rows it speaks, the managed pin and `edge` | each client repo's CI |
| Client requirement coverage: a capability in the tested set with no row fails | each client's CI |
| Gateway pass-through: the control plane's data endpoint answers `/healthz` with the header and the full body | control-plane conformance |

Evidence the design cannot supply from the repository: the managed gateway's real behaviour (needs a live cluster), the
`oasdiff` severity-file syntax and deprecation-check names (read before wiring), and whether two tags of
`omnigraph-compiler` link in one Studio binary.

## Rollout

1. Land this RFC as a draft; get the maintainer decision named in `blocked_on`; add its row to the registry in
   `docs/rfcs/README.md`.
2. **Omnigraph:** `feat(api-types)!: one table declares the contract, language and capabilities` (the declaration and the
   typed refusal body); `feat(api-types)!: open enums for ErrorCode and AccessAction`; `ci:` the classification and the
   fragment lint (advisory, then blocking after one release); `feat(cli)!:` membership discovery and typed messages;
   `ci(release):` the manifest and its seeded rows; `docs:` rewrite **Wire compatibility** in `versioning.md`, amend the
   admission decision, change `contract.md` Boundary, Versions and decide D26, and mark the 2026-09-14 draft superseded.
3. **Clients** (parallel after the declaration): `omnigraph-ts` and `omnigraph-python` read the declaration, raise the typed
   mismatch and run the matrix (Python also catches up from 0.16.0 and gates its release workflow); Studio takes its open
   matrix (#189) and pins (#190), then the decoding rules, one `compat` module, the declaration-driven profile and the
   mismatch states; the control plane relays `server` facts per cluster, versions its own document, tests the gateway and
   generates its client constant from the pinned source.
4. **The reset:** #1630 rebased onto the declaration and re-founded as `feat(server)!: reset the HTTP contract to 0.18`,
   released as 0.18.0 with the declaration. It does not merge first and does not wait for GQ 3.
5. **Managed cloud:** the control-plane pin gate before any cluster moves to 0.18; clusters upgrade staging then production,
   one at a time, with `server.pending` visible.

Dependencies and the full PR table are in the design record section 9. Each Omnigraph PR carries its own contract line, its
skill and doc updates, and its `changelog.d` note with the new trailer once the lint exists.

## Unresolved questions

1. **Admission wording.** May the exact-match paragraph be amended as in `blocked_on`? The server still admits statelessly
   and exactly; only the client's discovery rule and the declared window change.
2. **The reset.** Is the baseline reset accepted as a one-time exception to "move the contract only on a classified shape
   break"?
3. **Stored-query and `.gq` dialect marker.** Not decided here; belongs to the GQ 3 pull request (a leading pragma is the
   cheapest candidate).
4. **The 14-day floor** at a 6-to-11-day release cadence.
5. **SDK package scheme.** Keep "package major.minor equals the server minor" now that the support claim is derived from
   the manifest, or decouple.
6. **#1624's analyzer change** (the English full-text analyzer now indexes negation): a capability, or
   `capabilities=none:<reason>`? A maintainer's call on whether any client branches on it.
7. **Capability change inside one connection.** Detected only on reconnect or on a differing contract header; a
   `Omnigraph-Capabilities-Digest` response header is the cheap fix if it bites.

## Decision log

- 2026-12-02: Drafted. Chose declaration with client-side set membership over a server-side window, on the measured
  absence of shape breaks since 0.14 and the cost of serving two behaviours. Kept the `0.N` identifier form, defined as the
  release minor that first served the wire. Named the baseline reset as the one exception to "move only on a classified
  shape break". Left N/N-1 serving unbuilt with a reopen trigger.
