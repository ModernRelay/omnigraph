---
rfc: "2026-12-02-declared-client-contract"
title: "Declared client contract"
track: maintainer
status: draft
implementation: not-started
authors:
  - ragnorc
created: 2026-12-02
updated: 2026-12-04
discussion: https://github.com/ModernRelay/omnigraph/issues/1629
supersedes: []
superseded_by: []
blocked_on:
  - "A maintainer decision to amend the exact-match paragraph of docs/dev/versioning.md (Wire compatibility): from one release-tied contract value matched exactly to an integer envelope range the server accepts and a discovery document the client decides from."
  - "The form of gq_languages in the GQ 3 pull request (#1316); this RFC assumes a list of strings, [\"2\"] today."
---

# RFC: Declared client contract

The design record behind it, with the evidence, the prior-art survey, the per-client reading and the PR sequence, is the
companion [design record](assets/2026-12-02-declared-client-contract-design.md); its section "Revision: envelope version"
is current where it differs from the sections it supersedes. This RFC states the decision and what it commits Omnigraph to.

Contract: changes Boundary, Versions; decides D26; keeps E4, E6.

## Summary

Clients cannot tell what a server serves. The `Omnigraph-Http-Api` value has been `0.14` since v0.14.0 while v0.15.0 to
v0.17.1 shipped 19 commits whose subject carries the breaking marker `!` (benchmark, CLI, storage, MCP, policy and HTTP
changes; [classified one by one](assets/2026-12-02-declared-client-contract-breaking-commits.md)) under it, among them #1423
(direct cluster writes need `--as`) and #1544/#1562 (graph discovery changed, then reverted). Studio, the CLI,
`omnigraph-ts`, `omnigraph-python` and the control plane each fall back to reading the package version, and none of them can
say which side of a mismatch is old.

*A server declares. A client decides. CI proves.* The decision has five parts.

1. **An envelope version.** The release-tied contract value `0.N` is replaced by a small integer, `Omnigraph-Api: 1`,
   decoupled from release numbers. It covers only what every request depends on and that existing shapes are not
   removed or retyped. **Everything behavioural is a capability; the envelope never carries behaviour.** Any other
   behaviour change stays compatible or bumps the envelope. The `0.18` "reset" of #1630 becomes the one-time move from
   `0.14` to envelope `1`.
2. **A range.** The server accepts any version in `[min, max]` and answers in the one the client asked for. Before 1.0 the
   range may hold one value. The mechanism and a deprecation-window policy exist now.
3. **One discovery document**, generated from one table in `omnigraph-api-types`: build version, envelope range, GQ
   language versions, storage range, capabilities. `/healthz`, `omnigraph version --json`, the headers, the `openapi.json`
   parameter and the docs derive from the table.
4. **A stamp on every response**: the envelope version, the build and a digest of the capability set that served it.
   Clients verify after the fact, which resolves mixed fleets and turns "outcome unknown" into a check.
5. **CI proves it**, with the live cross-version client suite as part of this sequence, not a later item: a release
   manifest of the last N releases plus `edge`, run by each client. It is the only mechanism that catches undeclared
   behaviour drift.

What does not change: storage formats; the engine; MCP's own negotiated protocol; authentication precedence; the no-echo
rule for refused header values; the one-header-exactly rule; `HEAD /healthz` as the CLI's credential-free probe; the
server's exact, stateless admission.

## Motivation

**A version on the wire shape cannot carry behaviour, and most of what changed was not shape.** A partial, field-level inventory of the
net `openapi.json` change from `v0.14.0` to `main` (inputs recorded by commit id; the script is [a partial
inventory](assets/2026-12-02-declared-client-contract-openapi-net-diff.py), not a classifier) finds no operation,
parameter or property that existed at `v0.14.0` removed, retyped or newly required. The change is 3 added operations, 11
added schemas, 7 added enum values (`AccessAction:maintain`; six `ErrorCode` values), and optional additions to existing
schemas and one optional query parameter. Between adjacent releases there are two shape-class changes the net diff hides
because the elements did not exist at `v0.14.0`: `BranchDetailOutput.head` and `updated_at` became nullable in `v0.17.0`
(#1504), and the #1562 revert removed three optional response properties and one schema in `v0.17.1`. Of the 19 `!` commit
subjects in `v0.14.0..v0.17.1`, three changed `openapi.json`; the others are CLI, policy, MCP, schema, storage, bench and
operator changes. That count does not establish 19 behavioural HTTP breaks, and this RFC does not claim it. What it does
establish: the value `0.14` stayed fixed across changes of every kind, and a procedure of "bump the number when the
document shows a break" would have caught the `v0.17.0` and `v0.17.1` shape changes only if run per release, and none of the
behaviour changes. A number tied to the release cannot carry behaviour; behaviour needs its own declaration.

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

An issue or a local fix is not enough. Fixing the constant (the former #1630) leaves the next breaking changes to ride under
`0.18`, and the cause of the drift is the absence of a rule, not an oversight.

## User and operational behavior

**A client meeting a server.** The client discovers (CLI: `HEAD /healthz` as today, which carries the stamp headers). A
client that needs nothing beyond the envelope proceeds when the stamped `omnigraph-api` value is one it speaks. If it is
not, or the client needs a capability, it reads `GET /healthz` once (bounded in size and time, checked against the probe and
against itself) and computes `usable = speaks ∩ [min, max]`. It sends the highest usable version and checks every
capability it requires against `capabilities`. A request that depends on a capability (the CLI's `--as` on a served write
depends on `http.if_actor_header`) reads the document before it dispatches. On failure the client raises one typed error
that names both sides:

```text
error[api_contract_mismatch]: this server accepts Omnigraph API versions 1 to 1 (release 0.18.0); this omnigraph 0.17.2
speaks the legacy contract 0.14. The CLI is older than the server: upgrade omnigraph to a release that speaks API version 1.
No request was sent.
```

The same content, in each client's idiom, appears in `omnigraph-ts`, `omnigraph-python`, Studio and the control plane. The
error has four kinds, because the cases differ in what is known about effects:

| `kind` | When | Request sent? | Direction |
|---|---|---|---|
| `discovery_failed` | The probe could not establish a version (transport, status, no or malformed stamp, unreadable or contradictory document). HEAD has no body, so a HEAD-only failure carries the stamp's value. | No | From the ranges, when both are known |
| `refused` | A server answered 400 `api_contract_mismatch` with a server-authored `api_contract { min, max, deprecated }`. | Yes, with no effect (refused before graph work) | From the ranges |
| `unknown_outcome` | A response after dispatch lacks, repeats or contradicts a stamp (version, or capability digest when the operation required capabilities), or a refusal does not parse. | Yes; effects unknown, never resent | None |
| `missing_capabilities` | The version is usable but a required capability is absent. | No | None; lists the absent names |

Direction exists only when the two ranges are wholly ordered: every version the client speaks below the server's `min` means
the client is older; every one above the server's `max` means it is newer. Interleaved or mixed sets report `unknown`, name
both, and upgrade advice comes from the discovery document and the tested-release manifest, not from arithmetic. An
unsupported GQ dialect is a separate diagnostic. The refusal body is part of `ErrorOutput` and of the `ChangeErrorOutput`
projection, so change routes carry it too.

**A server refusing a request.** A protected request must carry exactly one `Omnigraph-Api` header whose value is a
canonical decimal integer (no sign, no leading zeros) in `[min, max]`. Anything else is refused 400 `api_contract_mismatch`
before graph work, after authentication as today. The body carries `api_contract: { min, max, deprecated }` and never
echoes the received value. An old client sending `Omnigraph-Http-Api: 0.14` carries no `Omnigraph-Api` header and is
refused the same way; the old header is not read.

**`GET /healthz`** (public, `no-store`; additive fields on an open object; `HEAD` returns the headers only):

```json
{ "status": "ok", "version": "0.18.0", "source_version": "…", "internal_schema_version": 19,
  "api": { "min": 1, "max": 1, "deprecated": [] },
  "gq_languages": ["2"],
  "internal_schema": { "writes": 19, "serves": [14, 19] },
  "capabilities": ["…sorted names…"], "capabilities_digest": "9f2c4a7b1e03d855" }
```

`omnigraph version --json` prints the same fields for the CLI build (its own capabilities) and keeps `protocols{…}`. The
document describes the build, never operator configuration, a graph or a credential.

**Every response is stamped.** Success, error and discovery responses carry `omnigraph-api: <version>` (the version the
request named; for a request that named none, such as discovery, the range's `max`), `omnigraph-build: <build version>` and
`omnigraph-capabilities: <digest>`, where the digest is the first 16 hex digits of SHA-256 over the sorted names the server
declares, joined by newlines. MCP and OAuth metadata keep their own protocols and carry no stamp. A client checks the stamp
on the response it receives: a version other than the one it sent is an `unknown_outcome`; an operation that required
capabilities also checks the digest against the one its discovery read returned, and a difference is an `unknown_outcome`
that names the build that answered. The client then discovers again. A write whose outcome is unknown is settled from
history and never resent. Section "Mixed fleets" below says what the stamp does and does not guarantee.

**A contributor changing public behaviour** adds a trailer to the one-bullet fragment:

```markdown
- Direct writes to a cluster graph now need `--as ACTOR` when the graph has an applied policy; see the [upgrade guide](…).
<!-- compat: surface=cli api=unchanged capabilities=+cli.direct_write.requires_actor_under_policy -->
```

`surface=` is a comma list. `api=` is `unchanged`, `add` (a version joins the range), `retire` (the range's `min` rises) or
`reset` (the one-time move below). The rules are in Enforcement; they read the diff and the fragment kinds, never the title
or a `skip-changelog` label.

This is a bookkeeping and evidence check, and the RFC describes it as one. It cannot prove that a behaviour change was
noticed; the cross-version suite is what catches undeclared drift.

**A deployment.** A client's discovery and the requests that follow must reach the same compatibility profile: one build,
or builds with the same declaration. A rollout or rollback is complete for a route only when no mixed pool serves it; the
managed control plane routes a cluster to one build at a time and drains before it admits the next profile. The stamp
verifies this invariant after the fact; it does not enforce it.

**A release** publishes one row in `compat/releases.json`, generated from the artifact's own `version --json`. The SDK
READMEs, Studio's tested set, each client's CI matrix and the control plane's pin gate read it.

**Deprecation.** When envelope version N+1 ships, N stays served for at least **two released minors and 60 days** after the
release that first lists N in `api.deprecated`. The listing stays in the discovery document for the whole window, and a
`deprecation` changelog fragment announces it. Removal (`min` rises, `api=retire`) is accepted only after the window has
elapsed, checked against release tags and their dates, not PR time. Capabilities follow the same rule: a promise is retired
by marking its row `Retired`, with the same notice. Before 1.0 the range may hold one value, and a version may be replaced
rather than joined (`api=reset`) only by the transition named below.

## Design

### Envelope version and capability: the two never overlap

| | Envelope version (`Omnigraph-Api`) | Capability |
|---|---|---|
| Answers | Can this client talk to this server at all? | Does this server keep this promise? |
| Covers | Request headers, authentication, the error body shape and codes' status class, framing and content negotiation, and that the shapes already served are not removed or retyped | One observable promise a client can choose to depend on, with its condition |
| Moves | Rarely, on an incompatible change; joins or leaves a range under the deprecation window | Added, or retired by `Retired`; never changes meaning |
| Read by | Admission (server) and discovery (client) | A client's `requires` / `uses` table and its call sites |

**The granularity rule.** A capability is a promise a client can choose to depend on. Any other behaviour change stays
compatible (an additive field or value that tolerant readers ignore) or bumps the envelope. There is no third kind of change:
"behaviour that matters but is not a capability" is either made a capability, or made compatible, or is a break. The
envelope does not grow behavioural cases, and a capability never encodes a wire shape. This rule keeps the number small and
rare, and it is why the measured pattern (behaviour changing under a fixed value) cannot recur unrecorded.

### The one source

A `compat` module in `omnigraph-api-types` owns `API_MIN`, `API_MAX`, `API_DEPRECATED`, `GQ_LANGUAGES` and the capability
registry (below). The header names and the text of the current version are constants beside it. The `Omnigraph-Api`
parameter's enum in `openapi.json` derives from the range, the discovery document is one struct that `/healthz` and
`version --json` share, the response stamp derives from the same constants and the registry, and the existing OpenAPI golden
test covers the result. A documented-values test keeps every doc and skill statement equal to the constants.

### Admission: a range

The server admits a protected request whose single header value parses as a canonical integer in `[API_MIN, API_MAX]`,
after authentication and before graph resolution or body work, and answers in that version. Precedence, timing and the
no-echo rule are unchanged. A compile-time assertion checks `API_MIN <= API_MAX` and that the deprecated set lies inside the
range. The server serves every version in the range, so adding a version needs, for that version, one implemented request
and response codec and a real-server matrix test of every supported client pairing including a write; a test enumerates
`API_MIN..=API_MAX`. An accepted request value is no evidence that a generated client decodes the response: client support
derives from implemented codecs and tested artifacts, not from the range.

Pre-stable, `[1, 1]`: admission is today's exact match with an integer. N/N-1 serving is therefore a data change plus the
codec for the older version, not a protocol change, and every client already reads a range.

**The identifier is not a release.** `1` identifies an envelope epoch, decoupled from the package and storage versions. A
release can ship without changing it and the number says nothing about the release. That removes the identifier rules the
dotted form needed (an ordering by release minor, a rule for a second break inside an unreleased minor, a base-value
comparison against the latest release): there is no "unreleased minor" in an integer that releases do not set.

**The reset.** `0.14` stayed fixed across five releases while changes of every kind shipped, so a server cannot be told from
the builds before it, and every client in use was built before any declaration existed and cannot read one. Release
`0.18.0` moves the header from `Omnigraph-Http-Api: 0.14` to `Omnigraph-Api: 1`, once. It is not claimed to repair a
measured wire break: it makes every pre-declaration client refuse with a message instead of running unverified, and it
decouples the identifier from GQ 3, which is `gq_languages`. The check is history-backed: `api=reset` passes only when the
base still carries the legacy `0.14` value and the head's range is exactly `[1, 1]`; after it lands the base differs, so a
second reset cannot pass. It needs no manifest state.

### Discovery document

One table-generated document on public `GET /healthz` (shown above), never typed in. `HealthOutput` stays one flat schema so
generators and `oasdiff` read one object; the CLI's `version --json` serves the same struct with its own capabilities.

### Stamps and mixed fleets

Same-envelope builds can differ in capabilities, so the version check alone does not fence a request to the replica a probe
reached. Two guards: the **routing invariant** (a route reaches one compatibility profile) prevents the case, and the
**stamp** detects it after the fact: if a write needing capability X was answered by a build whose digest differs from the
discovery read's, the client reports `unknown_outcome` naming that build and re-discovers. A request-level requirement
header the server checks is not adopted (Alternatives). A capability change inside one connection shows on the next
response, not only on reconnect.

### Capabilities

One registry, in `compat`, owns every row: `name`, `surface`, `holder` (server, CLI or both), `status` (`Active` or
`Retired`), `summary` (the immutable promise) and `test` (the conformance test). The declaration lists the sorted `Active`
names the binary holds, a derived view.

1. A name states an observable decision a consumer makes, including its condition, never a release or a PR. The CLI's
   `--as` rule is `cli.direct_write.requires_actor_under_policy`, "a direct write to a graph with an applied policy is
   refused as `forbidden` unless `--as` names an actor the policy admits".
2. A name's promise and surface never change. A change that is not identical retires the name (the row stays, `Retired`) and
   registers a new one. A client that required the retired name refuses: removal from the declaration is the break signal.
   A row is never deleted, so a name cannot be reassigned; a retired name returns only with the identical promise, surface
   and a test (restoration on revert).
3. Presence means the rule holds; absence promises nothing.
4. A capability describes the binary, never its configuration; a rule that exists only under an operator-chosen condition is
   a capability only if the condition is part of the promise. A row's `holder` says which binary declares it, so a document
   never lists a rule its binary cannot keep.
5. Names are dotted lowercase with one grammar (`[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)+`), checked by the same rule in the Rust
   unit test and in the lint, and sorted in the registry and the document.
6. A capability that no client can use does not exist. A new optional response field needs none; a route or request
   parameter a client must detect before sending does.
7. **Ownership.** The registry, the lint and the policy files have code owners. Each consuming code path in a client
   references its requirement by a constant generated from the registry, so a retirement fails the build of every client that
   depends on it. A client table of `ignores(reason)` entries proves only that a capability was classified.

### Tolerant decoding, mandatory for first-party clients

Ignore unknown fields in a response; decode a server-extensible enum's unknown value to `Unknown(raw)`, keeping the raw
string; require only the fields used; classify an unknown `ErrorCode` by status class and `disposition`; a decode failure is
an `IncompatibleResponse` naming route and field, never "unreachable"; never infer a capability from the `version` string
(a server that predates the declaration gets the frozen legacy table); send an optional request feature only when its
capability is present; writes stay strict: an answer without a valid stamp, or a refusal that does not parse, is an unknown
outcome settled from history and never resent. A new value in a server-extensible response enum is therefore non-breaking
within an envelope version; `ErrorCode` and `AccessAction` gain the `Unknown` fallback three other enums already have.

### Enforcement

1. **Shape (Omnigraph PR, merge path).** A pinned `oasdiff` runs over base-vs-head `openapi.json` with an ID-level severity
   policy in the repository. ERR: removal of an optional response field (the #1562 class), narrowing of a response enum,
   removal or narrowing of a request field, parameter or value, an operation removed, a status or media type removed or
   changed, a retype, a newly required request element; the policy overrides the tool's INFO defaults where those apply and
   promotes the breaking-class WARNs (required-field removal, body type change). A response enum **addition** is INFO only
   for enums in an extensible-enum file (schemas whose supported consumers pass tolerant-decoding tests; empty today, since
   `ErrorCode` and `AccessAction` are closed in the Rust consumers until the open-enum change lands); an unlisted addition is
   review-required and needs a trailer. Remaining WARNs need acknowledgement by a trailer. A non-envelope ERR fails unless
   the PR adds an envelope version (`api=add`) or is the reset. The `Omnigraph-Api` parameter's enum is compared separately
   and never justifies an addition on its own. Fixtures replay the pinned binary on #1562, deprecation then removal, request
   narrowing, response widening on a listed and an unlisted enum, and status and media changes.
2. **Fragment and capability lint (Omnigraph PR, merge path).** On the diff and the fragment kinds, never on a title or a
   waiver label:
   - a trailer is required on every added or changed `*.breaking.md` and `*.changed.md` fragment, and on any PR that
     touches `openapi.json`, the capability registry or the range constants, including a PR labelled `skip-changelog`;
   - each `+name` or `-name` must match the registry's base-vs-head change in both directions, and the named row's surface
     must be among the fragment's surfaces;
   - `api=add`, `retire` or `reset` requires `http` among the surfaces and the matching change of the range constants;
     `api=retire` only after the deprecation window; `api=reset` only from the legacy `0.14` to `[1, 1]`;
   - `capabilities=none:<reason>` is allowed only with `api=unchanged` and is reviewed by the compatibility owners (a
     code-owner entry on the registry, the lint and the policy files), because it is the one decision a script cannot verify;
   - registry: a promise or surface never changes, no row is deleted, a retired name keeps its promise, a restoration is
     identical, and every active row's test (`path::fn`) exists in a file that defines it.
3. **Cross-version client suite, in this sequence.** The release manifest `compat/releases.json` lists the last N releases
   plus `edge`. Each row records the release, channel, `api {min, max}`, `gq_languages`, `internal_schema`, the capability
   names and digest, and `declared` (false for releases before the declaration, whose range is the legacy `0.x`). A release
   workflow step generates a row from the artifact's `omnigraph version --json`; CI validates the file. Each client runs its
   live suite against every row whose range intersects what the client speaks, plus the newest `edge` and the managed pin.
   Omnigraph runs the reverse canary (the SDK and Studio `main` suites against `edge`) and a negative test through
   `.github/predecessors.toml` rows: an older CLI against the new server fails with the typed mismatch before sending. The
   managed pin and the newest release block; older rows and `edge` report until two weeks of nightlies are stable. This is the
   mechanism that catches drift no capability recorded, and it blocks the reset release.
4. **Managed pin gate (control plane).** The control plane must not depend on any one client: several clients talk to the
   cloud. A bump of `conformance/upstream.yaml` requires the server's own declared-contract conformance suite, run against the
   candidate: the discovery document, the envelope range admission and the response stamps, and each declared capability's
   promise through its named conformance test, published as a runnable artifact with the release. The first-party clients run
   their own compatibility suites against the candidate separately and report; those reports do not gate the pin. The gate
   also qualifies the live and pending build identities (below) and the gateway's pass-through of `/healthz` and the three
   stamp headers.

### GQ 3 and the managed cloud

GQ 3 is one table value (`gq_languages` gains `"3"`) and `surface=gq` fragments, not an envelope change. A client that builds
or checks query text reads the list and picks a compiler; no dialect is sent (a request field would be additive and optional
if a server ever accepts two). The control plane relays the declaration per cluster from the data endpoint's own `/healthz`,
never typed in, with `server.pending` carrying the queued successor's declaration.

## Invariants

- **Invariant 12, one source of truth cheaply derived.** The `compat` module is the only place an envelope range, language or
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
  is refused before anything runs" becomes: a server declares the envelope versions it accepts and answers in the one the client asked for; a client uses a
  version in that range; a mismatch is refused before anything runs, with a typed error naming both sides. **Decides D26**:
  error codes are an open set (clients tolerate unknown codes by R4); query syntax is identified by `gq_language`; the
  export encoding is out of scope and stays undecided. Keeps E4 (an unknown outcome is never resent) and E6 (the server
  resolves the caller; the header grants nothing).

## Compatibility and reversibility

**Wire.** Additive on `/healthz`, `version --json` and the refusal body; the header changes name and kind once
(`Omnigraph-Http-Api: 0.14` to `Omnigraph-Api: 1`), and every response gains three headers. An old client sending the old
header to a new server is refused with a body that names the server's range; a new client against a `0.14` server fails
discovery with the typed mismatch before sending. Against a server older than the first declaration (0.12 to 0.17.1) a client
uses its frozen legacy table, keyed by release, seeded in `releases.json`.

**Migration.** Clients built before the declaration have no migration except upgrading; the reset exists to make that failure
explicit. Per client, what a user does: CLI, upgrade with the server; `omnigraph-ts`, the release that speaks envelope 1;
`omnigraph-python`, the release that speaks envelope 1 (it also catches up from the 0.16 pin); Studio, update, and a managed
cluster is not moved before a speaking Studio ships; the control plane, move the pin and its constant together.

**Support boundary.** Pre-stable, the range holds one value. A client may speak more than one and choose by discovery;
Studio can, the SDKs are lockstep.

**Reversibility, by part.**

| Part | Cost to reverse |
|---|---|
| Window lengths, severities, tested-set size, client strictness for optional features | A line |
| Capabilities and the table | Reversible while clients are few; a row removed is a break by rule 2 |
| JSON key names in `/healthz` and the three stamp header names | Forever once clients read them; additive extension stays free, hence minimal keys |
| The envelope as an integer range | Forever for clients built with it; hence chosen now, while one value costs nothing |
| The reset to envelope 1 | One-way for pre-declaration clients, by intent |

**Reopen trigger for serving N-1.** A first-party client cannot move within the deprecation window of a server (measured by
the matrix lag in `releases.json`), or a managed customer pins a cluster more than one minor behind the clients it uses.
Serving N-1 is then adding the version to the range with its codec and matrix test; no client protocol change.

## Alternatives

| Alternative | Why not |
|---|---|
| **A dotted `0.N` identifier with an exact accepted set** (the previous revision of this RFC, and #1630) | A release-coupled number conflates shape with behaviour: it moves on every release minor or not at all, so it either refuses clients on compatible servers or rides under unrelated breaking changes, as `0.14` did. It forced rules about ordering by release, second breaks inside an unreleased minor and the base value to compare. An integer decoupled from releases removes those rules and still lets the range widen. |
| **Bump the contract on every behavioural break** | A number cannot carry behaviour, and bumping on every `!` would refuse working clients on compatible servers. Behaviour is a capability. |
| **Contract number equals the release minor, always** | The same flaw. |
| **Fix the drift only** (keep `0.14`, bump to `0.18`, exact match) | A hand constant again with no rule tying a breaking change to it; gives a client nothing to say but its own value. Fails the evidence in the Motivation. |
| **N/N-1 serving now** | The measured breaks are behavioural, and a server that accepts N-1 shapes serves shapes that were never the problem. This revision builds the mechanism (a range, answering in the asked version, the deprecation policy) and serves one value; adding the older version needs a codec and a matrix test and has a reopen trigger. |
| **Date-versioned API with a per-account or per-cluster pin** | A per-request version axis through the whole engine. With one server version per cluster, a typed refusal replaces it. |
| **Hash file per surface and unit, `/compat` route** (the draft `2026-09-14-compatibility-surfaces`) | Heavy for the cases present: `oasdiff` already classifies the one surface with a machine-readable document, and capabilities carry behaviour. |
| **Capabilities derived from `openapi.json`** | Covers shape only, which tolerant readers already receive; the behaviours that hurt are not in the document. Can be added later as derived data. |
| **A client-sent dialect for GQ** | A server speaks one dialect (GQ 3 has no compatibility mode). Additive and optional if a server ever accepts two; reversible, so not decided. |
| **A new `/capabilities` or `/version` route** | One more concept. `/healthz` already is the discovery route. |
| **Versioned identities for PG, `cluster.yaml` and policy now** | No peer chooses between versions of them today; `surface=` carries classification. |
| **A request-level requirement header the server checks.** Codex review, finding 2 | It would close the mixed-profile gap at the replica that handles the write. Not adopted: a new admission input on a deliberately stateless server. The routing invariant prevents the case and the response stamp detects it after the fact. Reopen on a mixed-profile incident that routing could not prevent. |
| **Script-enforced compatibility-owner approval; a separate release-gate harness for every promise** (Codex finding 1) | Each active capability names a test, the lint checks it exists and the suite runs it. A script cannot verify approval, so code owners review `none` claims; a separate harness duplicates the suite. |
| **Greasing the discovery document** | Guards against middleboxes interpreting a handshake; ours is plain JSON and a header. Revisit if the managed gateway rewrites it. |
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
| A table-derived document test: `/healthz`, `version --json`, the stamp headers, the `openapi.json` enum and the docs agree with `compat` | `omnigraph-server` `openapi` and `auth_policy` owners; the documented-values test |
| Admission by range, with a one-value and a multi-value range (the second only in a test): missing, duplicate, non-canonical and out-of-range values refuse before graph work; authentication precedence holds; the response answers in the version asked; the refusal body names `min`, `max` and `deprecated` and echoes nothing | `omnigraph-server` `auth_policy` |
| CLI discovery: a stamp the client speaks proceeds without a body fetch; any other stamp, or a required capability, reads the document once, decides by range and capabilities and raises the typed error; no data request is sent | CLI `graph_http` unit tests and `cli_data` |
| Fragment lint and registry: a breaking or changed fragment without a trailer fails; a changed promise or surface, a deleted row, a reused retired name and a non-identical restoration each fail; one name grammar in Rust and in the lint; the severity policy replays on the pinned binary (the #1562 class, deprecation then removal, request narrowing, response widening listed and unlisted, status and media changes); a capability-dependent request re-reads the document; a PR touching `openapi.json` or the registry with `skip-changelog` still needs one; a delta that does not match the registry diff fails in both directions; `none` needs a reason and `api=unchanged`; a row's surface must be in the fragment's surfaces; an active row with a missing test fails | the fragment-check script's own tests |
| Envelope rule: a non-envelope shape ERR with the range unchanged fails; the range's enum change alone never justifies an addition; `api=reset` passes only from the legacy `0.14` to `[1, 1]`; `api=retire` fails inside the deprecation window | CI job tests over fixture `openapi.json` pairs, run on the pinned `oasdiff` |
| Mismatch kinds: `discovery_failed`, `refused`, `unknown_outcome` and `missing_capabilities` are distinct; direction is unknown for interleaved ranges; the refusal body appears in `ErrorOutput` and `ChangeErrorOutput` | CLI unit tests, `openapi` tests |
| Mixed profiles: a mixed-replica write and a rollback exercise, one replica advertising the capability and one lacking it, behind a gateway; the digest stamp must make the client report `unknown_outcome` and the write must be refused or routed consistently, never half-applied | a deployment-level qualification in the control plane's conformance suite, not reproducible in this repository |
| Cross-version, in both directions, on genuine predecessor binaries: an older CLI against the new server fails with the typed mismatch before sending; the new CLI against a pre-declaration server fails closed or uses a verified legacy row | CLI `integration/crossversion_*` via a predecessor row with `api` |
| Stamps: every response of every route but MCP and OAuth metadata carries the three headers; a client that sees a different version or capability digest after dispatch reports `unknown_outcome` | `omnigraph-server` route tests; CLI unit tests |
| Declared-contract conformance suite: published with the release, runnable against a candidate, covering the document, range admission, stamps and each capability's named test | the Omnigraph release workflow; the control plane's pin gate |
| Client matrices: each client's live suite against the manifest rows it speaks, the managed pin and `edge`; the manifest is generated from release artifacts and validated in CI | each client repo's CI; the Omnigraph release workflow |
| Gateway pass-through: the control plane's data endpoint answers `/healthz` with the document and the three stamp headers | control-plane conformance |

Evidence the design cannot supply from the repository: the managed gateway's real behaviour (needs a live cluster), and
whether two tags of `omnigraph-compiler` link in one Studio binary.

## Rollout

1. Land this RFC as a draft; get the maintainer decision named in `blocked_on`; add its row to the registry in
   `docs/rfcs/README.md`.
2. **Omnigraph, one sequence, in this order:**
   1. `feat(api-types)!: one table declares the envelope range, language and capabilities`: the declaration, the integer
      header, range admission, the three stamp headers, the typed refusal body;
   2. `ci:` the classification and the fragment lint on the merge path, with the extensible-enum and severity policies;
   3. `ci(release):` the manifest `compat/releases.json`, its generator in the release workflow, the seeded rows and the
      predecessor-row field, and the declared-contract conformance suite as a release artifact;
   4. `feat(cli)!:` range-and-capability discovery, stamp verification and the typed failure kinds;
   5. `feat(api-types)!: open enums for ErrorCode and AccessAction`;
   6. `docs:` rewrite **Wire compatibility** in `versioning.md`, amend the admission decision, change `contract.md`
      Boundary, Versions and decide D26, and mark the 2026-09-14 draft superseded.
3. **Clients** (parallel after step 2.1, each running the manifest matrix as part of its own landing, not afterwards):
   `omnigraph-ts` and `omnigraph-python` send the header from a generated constant, cache the discovery document, expose
   capabilities, raise the typed error, decode tolerantly and verify the stamp (Python also catches up from 0.16);
   Studio extends its `compat` module (stage 1) with the declaration and the two-compiler spike for GQ; the control plane
   relays `server` facts, versions its own document, tests the gateway, generates its constant from the pinned source and
   gates the pin as above.
4. **The reset** (the former #1630, folded into the implementation) takes effect in release `0.18.0` and ships only when
   every prerequisite below is met. The in-tree value does not make a build a release: a build from the tree that is not a
   release is `edge`.
   - the manifest, the cross-version client suites and the negative CLI test are live and green on the candidate;
   - candidate-artifact qualification: genuine predecessor binaries, both directions, including a write;
   - published SDK releases that speak envelope 1, built from `edge`, available before `0.18.0`;
   - Studio's overlap decision recorded (open the previous contract in the same build, or a documented cutover), and its
     compiler path qualified per dialect including stored queries;
   - control-plane gateway conformance (document and stamps pass through) and the pin gate on the server's conformance
     suite green;
   - a rollout and rollback rehearsal for each managed cluster class against the live and pending build identities, with the
     deployed client versions checked; rollback after new-format writes is a separately qualified storage operation;
   - where a deployment has a single version and no overlap, the documented coordinated cutover and its interruption.
5. **Managed cloud:** the control-plane pin gate before any cluster moves to 0.18; clusters upgrade staging then production,
   one at a time, with `server.pending` visible and carrying the pending build's declaration.

Dependencies and the PR table are in the design record. Each Omnigraph PR carries its own skill and doc updates and its
`changelog.d` note with the trailer.

## Unresolved questions

1. **Admission wording.** May the exact-match paragraph be amended as in `blocked_on`? The server still admits statelessly and
   exactly; the identifier is an integer range and the client's discovery rule is range membership.
2. **The reset.** Is the move from `0.14` to envelope 1 accepted as a one-time exception, shipped in 0.18.0?
3. **Stored-query and `.gq` dialect marker.** Not decided here; belongs to the GQ 3 pull request.
4. **Deprecation window lengths** (two released minors and 60 days) against the release cadence and the managed
   cloud's per-cluster upgrade lag, neither of which was measured for this revision.
5. **SDK package scheme.** Keep "package major.minor equals the server minor", or decouple now that the support claim is
   derived from the manifest.
6. **#1624's analyzer change** (the English full-text analyzer now indexes negation): a capability, or
   `capabilities=none:<reason>`?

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
