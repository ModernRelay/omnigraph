---
rfc: "2026-12-02-declared-client-contract"
title: "Declared client contract"
track: maintainer
status: draft
implementation: not-started
authors:
  - ragnorc
created: 2026-12-02
updated: 2026-12-03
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
v0.17.1 shipped 19 commits whose subject carries the breaking marker `!` (benchmark, CLI, storage, MCP, policy and HTTP
changes; [classified one by one](assets/2026-12-02-declared-client-contract-breaking-commits.md)) under it, among them #1423 (direct cluster writes need `--as`) and #1544/#1562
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
3. **Proof.** `oasdiff`, pinned, with an ID-level severity policy and fixtures, classifies every `openapi.json` change.
   Every breaking or behaviour-changing fragment names its **surface** and its **capability delta**; CI checks the delta
   against the capability registry's diff, checks that each active capability names an existing conformance test, and
   refuses a changed promise or a reused name. This proves that the record is consistent and that evidence exists; it
   cannot find a behaviour change nobody recorded, so a compatibility-owner review of every `none` decision stays part of
   the rule. Clients run live suites against the releases that can face them, taken from a release manifest, plus `edge`
   and the managed pin.

The exact-match admission decision is kept in effect: today `http_accepts` has one element, and the server serves one wire
shape. What changes is that the discovery rule is set membership, so widening the window later is a server change that
every client already understands. N/N-1 serving is **not** adopted, with a stated reopen trigger.

The HTTP contract moves to `0.18` once, as a declared **baseline reset** with the first declaration. It is not a shape
break and does not wait for GQ 3: the GQ language is `gq_language`.

What does not change: storage formats; the engine; MCP's own negotiated protocol; authentication precedence; the
no-echo rule for refused header values; the one-header-exactly rule; `HEAD /healthz` as the CLI's credential-free probe.

## Motivation

**The contract number measures shape, and most of what changed was not shape.** A partial, field-level inventory of the
net `openapi.json` change from `v0.14.0` to `main` (inputs recorded by commit id; the script is [a partial
inventory](assets/2026-12-02-declared-client-contract-openapi-net-diff.py), not a classifier) finds no operation,
parameter or property that existed at `v0.14.0` removed, retyped or newly required. The change is 3 added operations, 11
added schemas, 7 added enum values (`AccessAction:maintain`; six `ErrorCode` values), and optional additions to existing
schemas and one optional query parameter. Between adjacent releases there are two shape-class changes the net diff hides
because the elements did not exist at `v0.14.0`: `BranchDetailOutput.head` and `updated_at` became nullable in `v0.17.0`
(#1504), and the #1562 revert removed three optional response properties and one schema in `v0.17.1`. Of the 19 `!` commit
subjects in `v0.14.0..v0.17.1`, three changed `openapi.json`; the others are CLI, policy, MCP, schema, storage, bench and
operator changes. That count does not establish 19 behavioural HTTP breaks, and this RFC does not claim it. What it does
establish: the number `0.14` stayed fixed across changes of every kind, and a procedure of "bump the number when the
document shows a break" would have caught the `v0.17.0` and `v0.17.1` shape changes only if run per release, and none of the
behaviour changes. A number on the wire shape cannot carry behaviour; behaviour needs its own declaration.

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

An issue or a local fix is not enough. Fixing the constant (the current #1630) leaves the next breaking changes to ride under
`0.18`, and the cause of the drift is the absence of a rule, not an oversight.

## User and operational behavior

**A client meeting a server.** At connection time the client discovers (CLI: `HEAD /healthz` as today). A client that
needs nothing beyond the wire contract proceeds when the response header equals a contract it speaks. A request that
depends on a capability (the CLI's `--as` on a served write depends on `http.if_actor_header`) first reads a fresh
`GET /healthz` declaration and checks the capability before it dispatches; a header that differs from every contract the
client speaks sends it to the same read, which decides by membership in `http_accepts`. On failure it raises:

```text
error[api_contract_mismatch]: this server speaks Omnigraph HTTP contract 0.14 (release 0.17.1);
this omnigraph 0.18.2 speaks 0.18. The server is older than this client: upgrade the server to
0.18 or later, or use omnigraph 0.17. No request was sent.
```

The same content, in each client's idiom, appears in `omnigraph-ts`, `omnigraph-python`, Studio and the control plane.
The error has four kinds, because the cases differ in what is known about effects:

| `kind` | When | Request sent? | Direction |
|---|---|---|---|
| `discovery_failed` | The probe could not establish a contract (transport, status, no or malformed header, unreadable declaration). HEAD has no body, so a HEAD-only failure carries the header's value alone. | No | From the header if present |
| `refused` | A server answered 400 `api_contract_mismatch` with a server-authored `api_contract { served, accepts }`. | Yes, with no effect (refused before graph work) | From the two sets |
| `unknown_outcome` | A response after dispatch lacks, repeats or contradicts the contract header, or a refusal does not parse. | Yes; effects unknown, never resent | None |
| `missing_capabilities` | The contract is accepted but a required capability is absent. | No | None; lists the absent names |

Direction is derived only when the two sets are wholly ordered (every client contract below every accepted one means
the client is older; every one above means it is newer). Disjoint or interleaved sets, say client `{0.18, 0.20}` against
server `{0.19}`, report `unknown` and name both sets; upgrade advice then comes from the accepted contracts and the
tested-release manifest, not from arithmetic. An unsupported GQ dialect is a separate diagnostic, not a contract
mismatch. The refusal body is part of the `ErrorOutput` and of the `ChangeErrorOutput` projection, so change routes
carry it too.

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

**A contributor changing public behaviour** adds a trailer to the one-bullet fragment:

```markdown
- Direct writes to a cluster graph now need `--as ACTOR` when the graph has an applied policy; see the [upgrade guide](…).
<!-- compat: surface=cli contract=unchanged capabilities=+cli.direct_write.requires_actor_under_policy -->
```

`surface=` is a comma list. The check runs on the diff and on the fragment kinds, never on the title or a waiver label:

- a trailer is required on every added or changed `*.breaking.md` and `*.changed.md` fragment, and on any PR that
  touches `openapi.json`, the capability registry or the contract constant, including a PR labelled `skip-changelog`;
- each `+name` or `-name` must match the registry's base-vs-head change in both directions, and the named row's surface
  must be among the fragment's surfaces;
- `contract=bump` or `reset` requires `http` among the surfaces and the matching change of the constant;
- `capabilities=none:<reason>` is allowed only with `contract=unchanged` and is reviewed by the compatibility owners
  (a code-owner entry on the registry, the lint and the policy files), because it is the one decision a script cannot
  verify;
- every active capability names its conformance test (`path::fn`), and the lint checks that the file exists and defines it.

This is a bookkeeping and evidence check, and the RFC describes it as one: it proves the record is consistent, that a
capability change is written down, and that a test is named. It cannot prove that a behaviour change was noticed. The
lint and the shape job run on the merge path, not advisory.

**A deployment.** A client's discovery and the requests that follow must reach the same compatibility profile: one build,
or builds with the same declaration. A gateway or rollout that spreads one client's traffic over replicas with different
declarations breaks this, because a probe can reach a replica that holds a capability while a write reaches one that does
not, and both answer with the same contract. A rollout or rollback is complete for a route only when no mixed pool serves
it; the managed control plane routes a cluster to one build at a time and drains before it admits the next profile.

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

A `compat` module in `omnigraph-api-types` owns `HTTP_CONTRACT`, `HTTP_ACCEPTS`, `GQ_LANGUAGE` and the capability
registry (below). `HTTP_API_CONTRACT` and its header constant
([`lib.rs:34-36`](../../crates/omnigraph-api-types/src/lib.rs)) and the module's `HTTP_CONTRACT` are one literal: the
release tooling and the documentation check already read it from `lib.rs`, so the module names it rather than redefining it. The header enum in `openapi.json`
derives from `HTTP_ACCEPTS`, `HealthOutput` and `VersionOutput` share one struct, and the existing OpenAPI golden test
covers the result. The documented-values test that #1630 adds stays.

### The HTTP contract identifier

Keep `0.N`, ordered numerically on (major, minor). It identifies a **release baseline**: *the release minor that first
served this wire*. It is not a count of distinct served shapes, so these follow:

- It moves for a wire-shape break, and a shape break is classified from the payload only. The admission identifier (the
  `Omnigraph-Http-Api` header parameter's enum, which derives from `HTTP_ACCEPTS`) is compared separately and never counts
  as the ERR that justifies a bump; otherwise a bump would justify itself by removing the old value from its own enum.
  A (non-reset) bump needs a payload-shape ERR against the last released contract.
- It is compared against the last shipped contract (the value on `main` at the base of the pull request), and an edge build
  promises nothing between releases. A second break inside the same unreleased minor therefore needs no new value: the
  minor in development already differs from every shipped one. A break after a minor has been released goes to the next
  minor; a released minor never receives a break in a patch release (CI refuses a shape ERR whose base value equals the
  latest released contract unless the head value is higher).
- It does not move for behaviour (a capability), the GQ language, storage, or because a release shipped.
- The **baseline reset** is a fixed transition, `0.14` to `0.18`, in release `0.18.0` only. The check is history-backed:
  it accepts a `contract=reset` fragment only when the base value is exactly `0.14` and the head value exactly `0.18`.
  After it lands the base value is `0.18`, so a second reset cannot pass, and it does not depend on a manifest being empty.

The baseline reset is justified by what the evidence supports and no more: `0.14` stayed fixed across five releases while
changes of every kind shipped, so a server cannot be told from the builds before it; every client in use was built before
any declaration existed and cannot read one. Moving to `0.18` with the declaration makes them refuse with a message instead
of running on a server whose behaviour they cannot verify. It is not claimed to repair a measured wire break.

### Admission and discovery

The server admits a protected request whose single header value is in `HTTP_ACCEPTS`. With one element this is today's
exact match, unchanged in precedence, timing and refusal.

**While the set has one element** `accepts` equals `[served]`, a compile-time assertion enforces it, the response header
is that one contract, and a client that needs nothing beyond the wire contract may proceed when the header matches.
**Before the set is widened** the server must, for each element, implement one request and response codec, stamp
the response (success and refusal alike) with the contract that selected it, and pass a real-server matrix test of every
supported client pairing, including a write. An accepted request value is no evidence that a generated client decodes the
response: client support derives from implemented codecs and tested artifacts, not from the accepted set. The OpenAPI
header enum stays the request set until then; a separate response-header description is added with the first widening.

The client computes `usable = speaks ∩ http_accepts`, sends the highest element, and re-does it on reconnect and when a
response header differs from what it sent. Empty means the typed mismatch (kinds and direction above).

Set membership is chosen now rather than later because a client built with equality bakes the wrong rule in: `/healthz`
carries no request header, so a server that later accepts two contracts answers discovery with its newest, and every
equality-built client would fail against a server that would have admitted it. Membership costs one array and one
comparison now and a coordinated client release across every first-party client later.

### Capabilities

One registry, in `compat`, owns every row: `name`, `surface`, `status` (`Active` or `Retired`), `summary` (the immutable
promise) and `test` (the conformance test). The declaration lists the sorted `Active` names, a derived view.

1. A name states an observable decision a consumer makes, including its condition, never a release or a PR. A rule that
   holds only under a condition carries the condition in the name and the promise: the CLI's `--as` rule is
   `cli.direct_write.requires_actor_under_policy`, "a direct write to a graph with an applied policy is refused as
   `forbidden` unless `--as` names an actor the policy admits".
2. A name's promise and surface never change. A change that is not identical retires the name (the row stays, `Retired`)
   and registers a new one. A client that required the retired name refuses: removal from the declaration is the break
   signal. A row is never deleted, so a name cannot be reassigned; a retired name returns only with the identical
   promise and surface (restoration on revert), and its test.
3. Presence means the rule holds; absence promises nothing.
4. A capability describes the binary, never its configuration. A rule that exists only under an operator-chosen condition
   (an installed policy) is a capability only if the condition is part of the promise, as in rule 1; otherwise it stays
   behind authenticated routes. A row's `surface` says which binary holds the rule: a server lists the rows of the
   surfaces a server enforces, the CLI's `version --json` lists the `cli` rows, so a document never lists a rule its
   binary cannot keep.
5. Names are dotted lowercase with one grammar (`[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)+`), checked by the same rule in the
   Rust unit test and in the lint, and sorted in the registry and the document.
6. A capability that no client can use does not exist. A new optional response field needs none; a route or request
   parameter a client must detect before sending does.
7. **Ownership.** The registry, the lint and the policy files have code owners; additions, retirements and restorations
   are reviewed by them. Each consuming code path in a client references its requirement by a constant generated from
   the registry, so a rename or retirement fails the build of every client that depends on it. A client table of
   `ignores(reason)` entries proves only that a capability was classified; the call-site reference is the evidence that
   code declared what it relies on.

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

1. **Shape (Omnigraph PR, merge path).** A pinned `oasdiff` runs over base-vs-head `openapi.json` with an **ID-level
   severity policy** in the repository, and the job fails on unreviewed breaking classes:
   - removal of an optional response field (the #1562 class), narrowing of a response enum, removal or narrowing of a
     request field, parameter or value, an operation removed, a status or media type removed or changed, a retype, and a
     newly required request element are ERR. The policy overrides the tool's defaults where those are INFO, and promotes
     the breaking-class WARNs the tool reports (required-field removal, body type change). Deprecation satisfies a notice
     requirement; the later removal still gets a classification, and the floor (the later of one released minor and 14
     days after the release that shipped the deprecation) is checked against release tags and their dates, not PR time.
   - A response enum **addition** is INFO only for enums listed in an extensible-enum file, meaning schemas whose
     supported consumers pass tolerant-decoding tests. That list is empty today: `ErrorCode` and `AccessAction` are closed
     in the Rust consumers until the open-enum change lands. An unlisted addition is review-required and fails without a
     compatibility trailer.
   - Remaining WARNs are listed in the PR comment and need acknowledgement by a trailer. Fixtures replay the pinned binary
     on #1562, deprecation then removal, request narrowing, response widening, and status and media changes.
   - The admission enum is compared separately (see the identifier rules). ERR with the value unchanged fails; a changed
     value with no payload ERR and no `reset` fails; an additive operation or parameter with an empty capability diff
     comments without blocking.
2. **Fragment and capability lint (Omnigraph PR, merge path).** The rules in "A contributor changing public behaviour",
   plus the registry checks: a promise or surface never changes, no row is deleted, a retired name keeps its promise,
   a restoration is identical, and each active row's test exists. It proves bookkeeping consistency and evidence
   presence. Each capability's conformance test runs in the ordinary test suite and is part of the release gate.
3. **Cross-version client tests.** Each client's live suite runs against every row of `compat/releases.json` whose
   contract it speaks, plus the newest `edge` and the managed pin. The managed pin and the newest release block; older rows
   and `edge` report until two weeks of nightlies are stable. Omnigraph runs the reverse nightly: the SDK and Studio `main`
   suites against `edge`, required (or waived in writing) before a minor is tagged. The predecessor registry (#1507, #1511)
   gains an `http_contract` field beside `storage_format` and `gq_language`, and one negative test that an older CLI
   against the new server fails with the typed mismatch before sending.
4. **Managed pin gate (control plane).** A bump of `conformance/upstream.yaml` requires a manifest row, the first-party
   compatibility jobs green on the candidate, and the control plane's client constant (generated from the pinned
   `omnigraph-api-types`) accepted by the candidate's `http_accepts`. Green jobs on a candidate do not by themselves prove
   that shipped clients reach every live, pending or rollback cluster: the gate also qualifies the deployed client versions
   against the live and pending build identities (below).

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

**Mixed profiles.** Same-contract builds can differ in capabilities, so the wire check alone does not fence a request to the
replica that a probe reached. The deployment invariant (a route reaches one compatibility profile) and the CLI's fresh
declaration read for capability-dependent requests are the two guards; a server-side requirement check is deferred
(Alternatives).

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
| **Fix the drift only** (bump to 0.18, keep exact match and equality discovery; the current #1630) | The value is again a hand constant with no rule tying a breaking change to it; the next breaking changes ride under `0.18`. Gives a client nothing to say but its own value. Fails the evidence in the Motivation. |
| **N/N-1 admission now** | The measured breaks are behavioural; a server that accepts N-1 shapes serves shapes that were never the problem. Serving N-1 behaviour is a per-request behaviour switch through the engine (Stripe's change modules), which pre-stable work cannot pay for. It multiplies the matrix, the `openapi.json` documents and the translation code, for shape breaks that have not occurred since 0.14. The free part (membership discovery) is adopted. |
| **Date-versioned API with a per-account or per-cluster pin** (Stripe, GitHub, Azure) | Same cost as N/N-1, plus a per-request version axis through the whole engine. With one server version per cluster, a typed refusal replaces it. |
| **Bump the contract on every behavioural break** | A number cannot carry behaviour, and bumping on every `!` would refuse working clients on perfectly compatible servers (a 0.19 server with no wire change refusing 0.18 clients). |
| **Contract number equals the release minor, always** | Same flaw; it is also what #1630's body currently assumes. The identifier equals the minor that first served the wire. |
| **Hash file per surface and unit, `/compat` route, `(major, minor)` per surface** (the draft `2026-09-14-compatibility-surfaces`) | Heavy for the cases present: `oasdiff` already classifies the one surface with a machine-readable document, capabilities carry behaviour, and the draft's mixed-version behaviour "remains an unaccepted alternative". Its surface names and its deprecate-before-remove rule are adopted; the rest is superseded when this is accepted. |
| **Capabilities derived from `openapi.json` (operation ids, fields)** | Covers shape only, which tolerant readers already receive; the behaviours that hurt are not in the document; it would duplicate a 600 KB spec into a response. Can be added later as derived data. |
| **A client-sent dialect for GQ** | A server speaks one dialect (GQ 3 has no compatibility mode), so the request field would have one acceptable value. Additive and optional if a server ever accepts two; reversible, so not decided. |
| **A new `/capabilities` or `/version` route** | One more concept. `/healthz` already is the discovery route (`no-store`, admission decision) and already carries `version` and `internal_schema_version`. |
| **Versioned identities for PG, `cluster.yaml` and policy now** | No peer chooses between versions of them today; the surface names in fragments carry classification without a declared identity. |
| **Greasing the discovery document** (a reserved version number) | Guards against middleboxes interpreting a handshake; ours is plain JSON and a header. Revisit if the managed gateway rewrites it. |
| **A request-level requirement header the server checks** (the request names the capabilities it depends on; the receiving server refuses before graph work if it lacks one). Codex review, finding 2 | It would close the mixed-profile gap at the replica that actually handles the write, and it is the strongest answer. Not adopted now: it is a new request header and refusal path on a surface with exact admission, for a hazard that a routing invariant (one profile per client route, drain before admitting a new profile) prevents without touching the wire, and the repository has no case today where one route spans two profiles. Reopen if a measured mixed-profile incident survives that invariant, or if the managed gateway cannot guarantee it. Until then the CLI re-reads the declaration for capability-dependent requests, which narrows but does not eliminate the window. |
| **Executable conformance cases as release gates for every promise** (Codex finding 1, in full) | Adopted for every active capability: each names a test, the lint checks that it exists, the suite runs it. Not adopted: a separate release-gate harness beyond the ordinary suite, and script-enforced compatibility-owner approval, which a script cannot verify and a code-owner entry on the registry covers. The RFC states that the lint proves bookkeeping and evidence presence only. |
| **Do nothing** | Studio's hand table and prose copies already caused a closed PR (#179) and a missed break (#184); the next break repeats it. |

## Evidence and tests

**Done.** A partial field-level inventory of the `openapi.json` change, per adjacent release pair and net, reproducible from
immutable commit ids recorded in the output header ([script](assets/2026-12-02-declared-client-contract-openapi-net-diff.py),
[output](assets/2026-12-02-declared-client-contract-openapi-net-diff.out.txt)); the [19 `!` commit
subjects](assets/2026-12-02-declared-client-contract-breaking-commits.md) of `v0.14.0..v0.17.1` classified by
consumer-visible surface; the results in the design record section 1.2. The survey of the four clients and the control
plane's client, and of the compatibility mechanisms of other systems, is in design record sections 1.3 and 3. The script
is a partial inventory (it does not see descriptions, `deprecated` flags, `oneOf` branches other than string enums, or
behaviour) and is not the classifier; `oasdiff` is, in CI.

**Required before acceptance** (this is an RFC; none of it exists yet):

| Test | Owner |
|---|---|
| A table-derived document test: `/healthz`, `version --json`, the header, the `openapi.json` enum and the docs agree with `compat` | `omnigraph-server` `openapi` and `auth_policy` owners; the doc-equality test #1630 adds |
| Admission by membership, with a one-element and a two-element `HTTP_ACCEPTS` (the second only in a test): missing, duplicate and unsupported refuse before graph work; authentication precedence holds; the refusal body names `served` and `accepts` and echoes nothing | `omnigraph-server` `auth_policy` |
| CLI discovery: header equal proceeds without a body fetch; header differs fetches `/healthz`, decides by membership, raises the typed error; no data request is sent | CLI `graph_http` unit tests and `cli_data` |
| Fragment lint: a breaking or changed fragment without a trailer fails; a PR touching `openapi.json` or the registry with `skip-changelog` still needs one; a delta that does not match the registry diff fails in both directions; `none` needs a reason and `contract=unchanged`; a row's surface must be in the fragment's surfaces; an active row with a missing test fails | the fragment-check script's own tests |
| Registry identity: a changed promise or surface, a deleted row, a reused retired name and a non-identical restoration each fail; one name grammar in Rust and in the lint | `omnigraph-api-types` unit test and the script's tests |
| Contract rule: a payload-shape ERR with an unchanged value fails; the admission-enum change alone never justifies a bump; a changed value with no payload ERR and no `reset` fails; the reset passes only as `0.14` to `0.18`; a break against an already released minor needs a higher value | CI job tests over fixture `openapi.json` pairs, run on the pinned `oasdiff` |
| Severity policy: fixtures for the #1562 class (optional response-field removal), deprecation then removal, request narrowing, response widening on a listed and an unlisted enum, status and media changes, and the WARN promotions | the classifier's tests over the pinned binary |
| Mismatch kinds: `discovery_failed`, `refused`, `unknown_outcome` and `missing_capabilities` are distinct; direction is unknown for disjoint sets; the refusal body appears in `ErrorOutput` and `ChangeErrorOutput` | CLI unit tests, `openapi` tests |
| Capability-dependent requests re-read the declaration; a same-contract server without the capability is refused before dispatch | CLI `graph_http` unit tests |
| Mixed profiles: a mixed-replica write and a rollback exercise, one replica advertising the capability and one lacking it, behind a gateway; the write must be refused or routed consistently, never half-applied | a deployment-level qualification in the control plane's conformance suite, not reproducible in this repository |
| Cross-version, in both directions, on genuine predecessor binaries: an older CLI against the new server fails with the typed mismatch before sending; the new CLI against a pre-declaration server fails closed or uses a verified legacy row | CLI `integration/crossversion_*` via a predecessor row with `http_contract` |
| Client matrices: each client's live suite against the manifest rows it speaks, the managed pin and `edge` | each client repo's CI |
| Client requirement coverage: a capability in the tested set with no row fails | each client's CI |
| Gateway pass-through: the control plane's data endpoint answers `/healthz` with the header and the full body | control-plane conformance |

Evidence the design cannot supply from the repository: the managed gateway's real behaviour (needs a live cluster), and
whether two tags of `omnigraph-compiler` link in one Studio binary.

## Rollout

1. Land this RFC as a draft; get the maintainer decision named in `blocked_on`; add its row to the registry in
   `docs/rfcs/README.md`.
2. **Omnigraph:** `feat(api-types)!: one table declares the contract, language and capabilities` (the declaration and the
   typed refusal body); `feat(api-types)!: open enums for ErrorCode and AccessAction`; `ci:` the classification and the
   fragment lint (on the merge path from the first release that ships them); `feat(cli)!:` membership discovery, capability
   requirements and typed messages; `ci(release):` the manifest and its seeded rows; `docs:` rewrite **Wire
   compatibility** in `versioning.md`, amend the admission decision, change `contract.md` Boundary, Versions and decide
   D26, and mark the 2026-09-14 draft superseded.
3. **Clients** (parallel after the declaration): `omnigraph-ts` and `omnigraph-python` read the declaration, raise the typed
   mismatch and run the matrix (Python also catches up from 0.16.0 and gates its release workflow); Studio takes its open
   matrix (#189) and pins (#190), then the decoding rules, one `compat` module, the declaration-driven profile and the
   mismatch states; the control plane relays `server` facts per cluster, versions its own document, tests the gateway and
   generates its client constant from the pinned source.
4. **The reset** (#1630, folded into the implementation) takes effect in release `0.18.0` and ships only when every
   prerequisite below is met. The in-tree value does not by itself make a build a release: the release workflow refuses a
   stable tag whose contract the manifest has not qualified, and a build from the tree that is not a release is `edge`.
   - candidate-artifact qualification: genuine predecessor binaries, both directions, including a write;
   - published SDK releases that speak `0.18`, built from `edge`, available before `0.18.0`, and their live matrices green
     against the candidate;
   - Studio's overlap decision recorded (open the previous contract in the same build, or a documented cutover), and its
     compiler path qualified per dialect including stored queries;
   - control-plane gateway conformance (`/healthz` passes through with header and body) and the pin gate green;
   - a rollout and rollback rehearsal for each managed cluster class against the live and pending build identities, with
     the deployed client versions checked; rollback after new-format writes is a separately qualified storage operation;
   - where a deployment has a single contract and no overlap, the documented coordinated cutover and its interruption.
5. **Managed cloud:** the control-plane pin gate before any cluster moves to 0.18; clusters upgrade staging then production,
   one at a time, with `server.pending` visible and carrying the pending build's declaration (contract, accepted set,
   capabilities and GQ language), which is what a client needs to decide whether it can still reach the cluster.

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
- 2026-12-03: Revised after an independent review (item by item in the pull request thread). Adopted: an honest description
  of the lint (bookkeeping and evidence presence, with owner review of `none`), a rule on the diff and fragment kinds
  rather than on titles and waivers, one capability registry with lifecycle and immutable promises, a deployment invariant
  and CLI capability checks for mixed profiles, a release-baseline definition of the identifier with a fixed reset
  transition and a separate admission comparison, an ID-level severity policy with fixtures, four mismatch kinds with
  direction only for ordered sets, the singleton rules for the response stamp, reset prerequisites, and a narrower and
  reproducible measurement. Not adopted, with reasons recorded in Alternatives: a server-checked request-requirement header,
  and script-enforced owner approval.
