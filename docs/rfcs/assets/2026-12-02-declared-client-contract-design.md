# Omnigraph client contract: versioning and compatibility design

Date: 2026-12-02. Status: design proposal. Nothing was filed, opened or posted in the run that produced this
document. The companion RFC is [the declared client contract RFC](../2026-12-02-declared-client-contract.md).

Revisions read (permalinks in this document are to these):

| Repo | Revision |
|---|---|
| Omnigraph, [`ModernRelay/omnigraph`](https://github.com/ModernRelay/omnigraph) | `288c52e0` (the revision the Studio report cites); `origin/main` was `2a84c713c` when I fetched `openapi.json`; PR #1630 head `819b60a` |
| `omnigraph-ts` | `9128abc` |
| `omnigraph-python` | `b2c0640` |
| Studio, `ModernRelay/omnigraph-studio` | `2584a4b` |
| Control plane, `ModernRelay/og-control-plane` (private) | `7dade1c` |
| Studio compatibility report (box `studio-compat`, `/src/compat-report.md`) | dated 2026-12-02; read in full |

Method and limits are in [section 12](#12-method-limits-and-what-is-unverified). Two things to know first. I could not find
"the N/N-1 range comment" on #1629: the API listed zero comments on it at the time of reading, so N/N-1 is evaluated here as
a candidate from the task statement, not from the comment's text. And I did not build or run any client against any server;
what is measured is stated as measured, the rest is read from code.

---

## Revision 3: the request carries its requirements

This revision (2026-12-05) removes the read-then-send gap. In the revision below, a client read a declaration, decided, and
then sent; between the check and the act a replica could differ, so the design added a response stamp, a capability digest,
a routing invariant and a stamp-driven unknown outcome, and kept a mandatory preflight. Revision 3 moves the safety to where
the effect is: the request carries every integer and name it relies on, and the server that executes it refuses anything it
does not understand before any effect. Discovery (`GET /healthz`) lists the same table for interfaces that grey out
features; it is a convenience.

| Revision 2 (envelope version) | Revision 3 |
|---|---|
| The server declares, the client reads, decides and then sends | The request carries its integers and names; the server refuses before effects |
| One integer, the envelope, with capabilities for behaviour | One integer per surface (API envelope, GQ language, storage format, CLI protocols), each admitted as a range; names in `Omnigraph-Require` for behaviour that changes nothing in the request's shape |
| A reset: `0.14` to envelope 1 | The legacy `Omnigraph-Http-Api: 0.14` is envelope 0, served for the deprecation window; the first transition is a deprecation |
| Stamp (`omnigraph-api`, `omnigraph-build`, `omnigraph-capabilities`), digest and stamp verification | Removed; a response is answered in the version the request named, and nothing is verified after the fact |
| Routing invariant for mixed fleets | Removed; the replica that executes the request is the one that checks it |
| Mandatory `HEAD /healthz` before every call | Removed (optional credential probe only); flagged for the maintainer, because it reopens a choice in the HTTP admission RFC |
| Capability registry with status, holder, immutable promise | The table is only the names this build understands, each with a one-line summary; a name is never reused, and removing one is an envelope bump |
| Failure kinds `discovery_failed`, `refused`, `unknown_outcome`, `missing_capabilities` | The server's own 400 refusal (`api_contract`, `unknown_requirements`); `unknown_outcome` stays only as the transport and idempotency case, outside versioning |
| Behaviour change: add a capability | Behaviour change: opt-in by name, or an integer moves; no third kind |
| Proof: lint plus a release manifest and live suites | Proof is real binaries against each other: the manifest and the cross-version matrix (folding in the draft matrix RFC, #1511), with `oasdiff` guarding only the evolve-by-addition rule |

The measurement in section 1.2, the client survey in 1.3, the prior-art survey in 3 and the per-repo reading in 7 remain
evidence. The RFC states the current decision and the walk-through of past breaks (#1544/#1562, `?detailed=true`, the card
minimum, GQ 3, `--as`); this document does not repeat it.

---

## Revision: envelope version (current; supersedes what follows where it differs)

Revision 3 above supersedes this section where they differ. This revision (2026-12-04) replaced the release-tied dotted contract identifier with a small integer **envelope version** and
a real range. Everything below this section was written for the dotted identifier; where it differs, this section governs.
The measurement in section 1.2, the client survey in 1.3, the prior-art survey in 3 and the per-repo reading in 7 stay as
evidence.

**What changes**

| Was (sections 0, 5.2 to 5.4, 5.6, 5.8, 5.12, 6) | Is |
|---|---|
| `Omnigraph-Http-Api: 0.N`, the release minor that first served the wire, ordered numerically | `Omnigraph-Api: <integer>`, decoupled from releases; covers request headers, authentication, error body shape, framing, and that served shapes are not removed or retyped |
| `HTTP_ACCEPTS`, a set that is one element today | `[API_MIN, API_MAX]` with `API_DEPRECATED`; the server accepts any canonical integer in it and answers in the version the client asked for |
| `/healthz` fields `http_contract`, `http_accepts`, `gq_language` | `api {min, max, deprecated}`, `gq_languages` (a list), `capabilities`, `capabilities_digest`, with `internal_schema` as before |
| The response header `Omnigraph-Http-Api` on ordinary responses | Three headers on every response but MCP and OAuth metadata: `omnigraph-api`, `omnigraph-build`, `omnigraph-capabilities` (first 16 hex digits of SHA-256 over the sorted names) |
| `api_contract {served, accepts}` on the 400 body | `api_contract {min, max, deprecated}`; the code `api_contract_mismatch` is unchanged |
| Direction from numeric order of two identifiers, then from sets | From ranges only: all client versions below `min` is client-older, all above `max` is client-newer, otherwise unknown |
| Fragment field `contract=unchanged\|bump\|reset` | `api=unchanged\|add\|retire\|reset` |
| Second break in a minor, base-value comparison, "latest released contract", reset with an empty manifest | Not needed: an integer that releases do not set has no unreleased minor. `api=add` adds a version; `api=retire` only after the window; `api=reset` only from the legacy `0.14` to `[1, 1]` |

**The rule that keeps the two apart.** The envelope answers "can this client talk to this server at all"; a capability answers
"does this server keep this promise". A capability is a promise a client can choose to depend on. Any other behaviour change
stays compatible or bumps the envelope; there is no third kind. The envelope never carries behaviour, a capability never
encodes a wire shape, and neither moves for a release, GQ language or storage.

**Deprecation window.** When version N+1 ships, N stays served for at least two released minors and 60 days after the
release that first lists N in `api.deprecated`; the listing stays in the discovery document for the whole window and a
`deprecation` fragment announces it. `api=retire` is checked against release tags and their dates.

**Stamps close the mixed-fleet gap after the fact.** The routing invariant (section 5.12, R-2) still prevents a mixed pool
from serving one route. The stamp adds a check: a client that sent version v and required capabilities compares the
response's version with v and its digest with the discovery read's; a difference is `unknown_outcome` naming the answering
build, and the client discovers again. This replaces the prose "outcome unknown" with a test a client can run.

**The live cross-version suite is part of the sequence.** The manifest of section 5.9 (last N releases plus `edge`, each row
with `api {min, max}`, `gq_languages`, the capability names and digest, `declared`) and each client's live suite against it
ship with the declaration and block the reset; they are the only mechanism that catches undeclared drift. Omnigraph runs
the reverse canary and a predecessor-row negative test (an older CLI against the new server fails typed before sending).

**The control plane does not depend on Studio.** Several clients talk to the cloud. A pin bump (`conformance/upstream.yaml`)
gates on the server's own declared-contract conformance suite (the document, range admission, stamps and each capability's
named test, published with the release), the gateway's pass-through of `/healthz` and the three stamp headers, and the live
and pending build identities. The first-party clients run their compatibility suites against the candidate separately and
report; the reports do not gate the pin. The control plane's item 4 of its own issue (og-control-plane#282) says the same.

**PR sequence (replaces the order in section 9 for the Omnigraph rows).** O1 the table, integer header, range admission,
stamps and typed refusal; O2 CI (classification, lint, merge path); O6 manifest, its generator and the conformance-suite
artifact (moved up: before the client work lands, and a prerequisite of the reset); O5 CLI range-and-capability discovery,
stamp verification and the failure kinds; O4 open enums; O3 policy text; O7 the reset as the move from `0.14` to envelope 1 in
release 0.18.0, folded into O1 for review and shipped last. Clients follow O1 with the matrix in their first PR.

**Where the superseded text still helps.** Section 5.5 (surfaces beyond HTTP), 5.6's tolerant-reader rules R1 to R8 and the
registry rules of 5.12 remain current, with "contract" read as "envelope version" and `http_accepts` as `api {min, max}`.

---

## 0. Recommendation (one page)

> **Superseded where it differs** by [Revision: envelope version](#revision-envelope-version-current-supersedes-what-follows-where-it-differs): the contract is an integer envelope version with a range, not a dotted release-minor identifier.

**The idea.** *A server declares. A client decides. CI proves.* Three verbs, applied to every surface, replace the one
verb (*match*) the contract uses today.

1. **A server declares** what it speaks, from one table in `omnigraph-api-types`: the HTTP contract it speaks and the set it
   accepts, the GQ language, the storage range it serves, and a sorted set of **capabilities** (named client-visible rules).
   The table derives `/healthz`, `omnigraph version --json`, the `Omnigraph-Http-Api` header, the `openapi.json` header
   enum and the docs. Declaration is descriptive; admission stays stateless.
2. **A client decides.** It reads the declaration once per connection and applies two rules, both as set membership:
   *its contract is in the server's accepted set* (admission), and *every capability it requires is present* (behaviour).
   It never compares version strings. A failure is a typed error that names both sides, the direction and the remedy.
3. **CI proves.** A PR cannot change the contract silently: `oasdiff` classifies the `openapi.json` diff, a `!` changelog
   fragment must name its **surface** and its **capability delta**, and the delta must equal the capability table's diff.
   Clients run live end-to-end suites against every release that can be a server for them, taken from a release manifest,
   plus `edge` and the managed pin.

**What I recommend adopting now (the irreversible parts):**

| Decision | Choice |
|---|---|
| What a version identifies | The **wire shape** of HTTP only (`http_contract`). Other surfaces get a declared identity only where a peer must choose between versions: `gq_language`, the CLI `protocols`, the storage range. Policy, `cluster.yaml` and PG are named in changelog fragments but not versioned. |
| Behavioural change | A **capability** is added, removed or renamed. A capability name's meaning never changes; an incompatible change removes the name. Removal is the break signal. |
| Admission | **Exact today, as a set**: the server declares `http_accepts` (today one element), the client checks membership at discovery. N/N-1 is a data change to `http_accepts` plus the server code to serve two shapes; it is **not built**, with a stated trigger to reopen. |
| Contract identifier | Keep `0.N`, ordered numerically, defined as *the release minor that first served this wire*. It moves **only** when CI classifies a shape break, or once as the declared **baseline reset** below. |
| Client decoding | Eight written tolerant-reader rules (5.6), tested against the first and the latest tested server. |
| Deprecation | Remove or retype a wire element no sooner than the later of one released minor and 14 days after it shipped marked deprecated. |
| In-flight bump (#1630) | Keep the move to `0.18`, but re-found it: it is the **baseline reset** that makes every client built before the declaration refuse rather than run unverified, it lands **with** the declaration, and it is not a shape break (section 2.2 measures this). GQ 3 is `gq_language`, not a contract bump. |

**The finding that shapes the design.** A partial field-level inventory of the `openapi.json` change between `v0.14.0` and
`main` (inputs recorded by commit id; script and output in [`evidence/`](.)) finds **no operation, property, parameter or
type that existed at `v0.14.0` removed, retyped or newly required; the changes are 3 added operations, 11 added schemas,
7 added enum values and optional additions.** Between adjacent releases two shape-class changes exist that this net view
hides: `BranchDetailOutput.head` and `updated_at` became nullable in `v0.17.0` (#1504), and the #1562 revert removed three
optional response properties and one schema in `v0.17.1`. In `v0.14.0..v0.17.1` there are 19 commit subjects carrying `!`
under the unchanged value `0.14`; three changed `openapi.json` ([classified](2026-12-02-declared-client-contract-breaking-commits.md)).
So the drift was mostly not a failure to bump a number that a shape diff would have demanded: most of those commits are CLI,
policy, MCP, schema, storage and operator behaviour, which no number on the wire shape can carry. Capabilities can. The
count does not show 19 behavioural HTTP breaks and is not used as if it did. That is why "bump the contract more
carefully" would have caught the two release-pair shape changes only if run per release, and none of the behaviour changes,
and why a range (N/N-1) of the same wire shape would not have either.

**What it costs and trades away.** A server never serves an old shape: a client one contract behind is refused with a good
message, not served. Clients that want to span a break carry both shapes themselves (Studio can; the SDKs are lockstep).
One table to maintain, one trailer line on each `!` fragment, one CI job pair. The wire gains four additive fields and one
typed error body.

**Order of work.** Declaration and typed error first (Omnigraph O1, then clients read it), CI enforcement second, the
`0.18` baseline reset **together with** the first declaring release, the control-plane gate before any managed cluster
takes 0.18. PR sequence with dependencies: [section 9](#9-pr-sequence-and-dependencies). Migration: [section 10](#10-migration-for-todays-clients).

---

## 1. What exists today

### 1.1 The declared state

| Fact | Where |
|---|---|
| The contract is one hand-set string constant: `HTTP_API_CONTRACT = "0.14"`, header `omnigraph-http-api`. | [`omnigraph-api-types/src/lib.rs:34-36`](https://github.com/ModernRelay/omnigraph/blob/288c52e0eb8be72dc4c4703d154677f2b493a614/crates/omnigraph-api-types/src/lib.rs#L34-L36) |
| The server requires exactly one header value equal to it on protected routes, else 400 `api_contract_mismatch`, before graph work. Responses carry it, except `/mcp` and OAuth metadata. `/healthz`, `/readyz`, `/openapi.json` are public and need no header. | [`http_contract.rs:88-120`](https://github.com/ModernRelay/omnigraph/blob/288c52e0eb8be72dc4c4703d154677f2b493a614/crates/omnigraph-server/src/http_contract.rs#L88-L120) |
| The refusal message names the expected value and nothing else; it echoes no untrusted input. | `http_contract.rs:31-36` |
| `/healthz` returns `status`, `version`, `internal_schema_version`, `source_version?`. No contract, no language, no capabilities, no served range. | [`lib.rs:2400-2411`](https://github.com/ModernRelay/omnigraph/blob/288c52e0eb8be72dc4c4703d154677f2b493a614/crates/omnigraph-api-types/src/lib.rs#L2400-L2411), `handlers.rs:70-76` |
| `omnigraph version --json` has `http_contract`, `protocols{studio,target,credential,access}`, `internal_schema{writes,serves[lo,hi]}`. | [`commands/local/output.rs:18-70`](https://github.com/ModernRelay/omnigraph/blob/288c52e0eb8be72dc4c4703d154677f2b493a614/crates/omnigraph-cli/src/commands/local/output.rs#L18-L70) |
| The CLI sends `HEAD /healthz` before every data request, credential-free, five-second bound, and refuses unless the response header equals its constant. Its three failure messages name only the CLI's own value. | `graph_http.rs:237,263,274,564,590` |
| `openapi.json` `info.version` is the package version; the contract header is a one-value enum on each protected operation. | `http_contract.rs:129-270`; `openapi.json` |
| The decision: "Upgrade CLI, server and integrations together … No old-client fallback or negotiation framework is supported." | [`versioning.md:444-466`](https://github.com/ModernRelay/omnigraph/blob/288c52e0eb8be72dc4c4703d154677f2b493a614/docs/dev/versioning.md#L444-L466); accepted RFC [`2026-09-30-v012-http-admission.md`](https://github.com/ModernRelay/omnigraph/blob/288c52e0eb8be72dc4c4703d154677f2b493a614/docs/rfcs/2026-09-30-v012-http-admission.md) |
| The contract statement: "A client and a server speak one HTTP contract version, and a mismatch is refused before anything runs. Nothing is promised across releases for error codes, query syntax or the export encoding (`D26`)." | [`contract.md`](https://github.com/ModernRelay/omnigraph/blob/288c52e0eb8be72dc4c4703d154677f2b493a614/docs/dev/contract.md), Boundary, Versions; open decision D26 |
| The breaking-change convention: PR title `!`, plus `changelog.d/<slug>.breaking.md`, one bullet of ≤400 characters. The note has no field for the surface it breaks. | `CONTRIBUTING.md` (Pull Requests); `docs/dev/documentation.md` (Release notes) |
| 62 `.breaking.md` fragments and 42 `!` commits, v0.8.1 to v0.17.1; the contract changed in 3 of 11 releases (0.12, 0.13, 0.14). | Studio compat report §2.3 (reproduced, not re-derived) |

### 1.2 The drift, measured

The header said `0.14` for v0.14.0, v0.15.0, v0.16.0, v0.17.0 and v0.17.1 and says it on `main`. Between those, 19 commit subjects carrying `!`
 shipped (report §2.3; [classified one by one](2026-12-02-declared-client-contract-breaking-commits.md)), among them #1423 (direct cluster writes need `--as`, a CLI and policy behaviour) and
#1544/#1562 (graph discovery changed, then reverted, with three behaviours across four releases under one value).

The net `openapi.json` change was inventoried mechanically (field-level: operations, parameters, request and response
schema properties, required sets, enum values, status codes and media types). It is a **partial inventory**, not
`oasdiff` and not a classifier; the CI design in 5.8 uses `oasdiff`. It reads each `openapi.json` by immutable commit id,
and the output file records the ids (`v0.14.0` `60bfd19d`, `v0.15.0` `373834b4`, `v0.16.0` `00b8cca8`, `v0.17.0` `0b4fb96c`,
`v0.17.1` `5b40a68f`, `main` `9742fbdb`).

| Pair | Operations removed | Properties removed or retyped | Newly required | Enum values removed | Added |
|---|---|---|---|---|---|
| `v0.14.0` → `main` | 0 | 0 / 0 | 0 | 0 | 3 operations, 11 schemas, 7 enum values (`AccessAction:maintain`; `ErrorCode:` `branch_deleted`, `branch_exists`, `branch_not_ready`, `not_admitted`, `staged_object_expired`, `writer_fenced`), 1 optional query parameter, optional properties |
| `v0.14.0` → `v0.17.1` | 0 | 0 / 0 | 0 | 0 | as above, less what #1562 and later work changed |
| `v0.16.0` → `v0.17.0` | 0 | 0 / **2 retyped** (`BranchDetailOutput.head`, `.updated_at`: now nullable, #1504) | 0 | 0 | see output |
| `v0.17.0` → `v0.17.1` (the #1562 revert) | 0 | **6 removed** across operation and schema views (`GraphDiscoveryOutput.actor_id`, `.client_id`, `.visibility`) + schema `GraphVisibility` | 0 | 0 | 0 |

The `v0.14.0`-relative net view hides the two release-pair shape changes because the elements did not exist at `v0.14.0`
(`BranchDetailOutput` and the three discovery fields were added after it; `git show d3a354e79^:openapi.json` has no
`visibility`, and #1544 adds it and #1562 removes it). Verified with git: the contract constant is `"0.14"` at `v0.14.0`,
`v0.15.0`, `v0.16.0`, `v0.17.0` and `v0.17.1`; there are 19 subjects with a breaking `!` marker in `v0.14.0..v0.17.1`
and three of them changed `openapi.json` (#1504, #1544, #1562).

Source: [`openapi-net-diff.out.txt`](2026-12-02-declared-client-contract-openapi-net-diff.out.txt), produced by
[`openapi-net-diff.py`](2026-12-02-declared-client-contract-openapi-net-diff.py); the commits are classified in
[`breaking-commits.md`](2026-12-02-declared-client-contract-breaking-commits.md).

Reading, with its limits: relative to what a `0.14` client could already decode, the HTTP shape only grew; between releases
there were two shape-class changes that the net view cannot show; and most of the 19 subjects are not HTTP changes at all.
The premise of the design is the weaker, supported one: **the number stayed fixed across changes of every kind, and a
number on the wire shape cannot carry behaviour.** It does not rest on a claim that the 19 subjects were 19 behavioural
HTTP breaks.

### 1.3 What the clients do (all four hold a compile-time constant)

Sources: the SDK and control-plane survey run for this task, plus Studio report §1.

| Client | Where the contract value comes from | Decoding | On mismatch | Release tie | Live-server CI |
|---|---|---|---|---|---|
| `omnigraph-ts` | Generated from the pinned `openapi.json`: exactly one enum value of the header parameter (`scripts/gen-version.ts:34-44` → `version.gen.ts`). A past bug derived it from the server minor and sent `0.15`, which "every 0.15 server refuses" (`CHANGELOG.md:108-110`). | Tolerant: `snakeToCamel(JSON.parse)`, no runtime schema validation; unknown error code falls back to the status class (`errors.ts:225-235`). | `ApiContractError` on a wrong response header (`transport.ts:304-316`) and on a failed `HEAD /healthz` (`:358-376`). Messages name only the SDK's value, and cannot tell a mismatch from a TLS failure. | Package `X.Y.*` is "expected to work against `>=X.Y.0, <X.(Y+1).0`" (`README.md:37-41`); pinned server 0.17.1 | `e2e.yml` on every PR, **one** pinned server. The range claim is checked by no job. |
| `omnigraph-python` | Generated the same way (`scripts/generate.py:52-70` → `_version.py`). Three hand-typed copies in prose. | Tolerant TypedDicts; `ErrorCode` a `Literal` for typing only; unknown codes fall back (`_errors.py:285-300`); three branch error codes missing. | `ApiContractError` on header (`_transport.py:249-264`) and discovery (`:314-336`); generic message. | Package version must equal the server's minor (`generate.py:33-45`); **pinned 0.16.0**, README range stale | `e2e` against one pinned release. The release workflow runs no tests. |
| Studio `graph_client` | **Hand-written** `"0.14"` (`graph_client.rs:20-35`), repeated in about a dozen docs; the pinned spec is v0.15.0. | Tolerant: no `deny_unknown_fields`; 17 `#[serde(other)]` enums that **discard the raw value**; required `HealthOutput.version`, `internal_schema_version`, so a reshaped health answer reads "Unreachable". | The only client with a typed served-contract: `ContractMismatch { served }` ("The server speaks contract 0.18; Studio speaks 0.14"), no direction, no remedy. | One contract across releases 0.14 to 0.17.1; a hand table `FEATURES` maps features to "first release that serves it" (`server_features.rs:48-117`). | None today. #189 (matrix v0.14.0 to v0.17.1, reporting-only) and #190 (pins to 0.17.1) are open. |
| Control-plane `og-native-client` | **Hand-written** `API_CONTRACT = "0.14"` (`lib.rs:28-29`), plus a separate Go copy (`public_route.go:436-442`). Nothing ties it to `conformance/upstream.yaml`. | Tolerant on responses (no `deny_unknown_fields`); decode failure is the opaque `Error::InvalidResponse`. | `Error::ContractMismatch`, which never says what the server spoke (`lib.rs:558-565`); the check runs before the status check. | Pinned by exact commit (`upstream.yaml`: 0.17.1); PR #256 moves managed clusters off 0.16.0 | Weekly conformance with `suites: []`: it runs no upstream test. |

Common facts that matter for the design:

- **No client reads a capability, a language or a range.** Studio reads `version` from `/healthz` and does release
  arithmetic; ts and python read nothing from `/healthz` except the header.
- **Strict decoding is rare and mostly correct**: the only strict spots are Studio's required health fields and
  closed enums in two SDKs that already fall back by status class.
- **The mismatch message never names the server's side.** Only Studio carries it, in one error variant.
- **Single-sourcing is half done.** ts and python derive the constant from the spec; Studio and the control plane do not.

---

## 2. What has to be true afterwards

### 2.1 Requirements, from the evidence

1. A client can learn, before sending a request, what a server speaks and what rules it applies. (Gap G1 in the Studio
   report: no machine-readable behaviour statement.)
2. A change that alters what a client observes cannot reach `main` without a recorded surface and a recorded capability
   decision. (Drift: 19 `!` commit subjects under one value.)
3. A mismatch tells the user which side is old, what stops working, and what to do. (All four clients today name only
   their own value.)
4. A client survives a server change that is additive, and fails closed, with a typed error, on one that is not.
5. CI exercises real clients against real servers across the releases that can face each other, including the managed pin.
   (Zero of four have such a matrix; Studio's is open.)
6. The managed cloud, where every cluster runs its own version and upgrades are manual and one-way once a format-18 graph
   exists, cannot receive a server version a first-party client cannot open. (Studio report §3, §5.6.)
7. GQ 3 (#1316), a break in the query language with "no compatibility mode", has a place in the design that is not the
   wire contract.

### 2.2 What the contract number is for

The number answers one question: *will this server parse my request and will I parse its response?* That is **shape**.
It was bumped on shape in 0.12 (introduced), 0.13 (four routes removed, one field newly required) and 0.14 (13 operations
added, four removed, six newly required). It stopped moving when shape stopped breaking (section 1.2) while behaviour kept
breaking. The conclusion that falls out is not "the number must follow behaviour" (it cannot: behaviour is not
enumerable in a header) but "the number is the wrong tool for behaviour, so give behaviour its own".

**The baseline reset.** There is still a reason to move to `0.18` now, and it is not shape. Every client in section 1.3 was
built before any declaration existed. None can check a capability. If the server adds a declaration under `0.14`, those
clients keep running against servers whose behaviour they cannot verify, after four releases of unverified change and with
GQ 3 and more in flight. Moving to `0.18` makes them **refuse, with a message, instead of guess**. That is a one-time reset
that marks the epoch at which declaration begins. It is correct to call it a reset, label it so in the fragment, and not
claim a shape break the diff does not show. After it, a contract change needs a shape break (CI-classified) and the
declaration carries the rest.

---

## 3. Prior art, and what fits this product

Primary sources, read for this task. The product: clients are a CLI (shipped with the server), SDKs (npm, PyPI), a desktop
GUI that connects to arbitrary servers, MCP, and a managed cloud where **each cluster runs its own server version**,
upgraded manually and one way. Release cadence is 6 to 11 days per minor (v0.15.0 on 2026-11-09, v0.16.0 on 11-20, v0.17.0
on 11-26) with a daily `edge` build.

| System | Mechanism and rules (source) | Fits Omnigraph? |
|---|---|---|
| **Stripe** | Dated versions; per-account pin; `Stripe-Version` per request; "ignore unfamiliar fields and event types"; SDKs pin the version current at SDK release; server walks each response back through "version change modules" ([api-versions](https://docs.stripe.com/api-versions), [blog](https://stripe.com/blog/api-versioning)). No stated support window found. | **Pin-per-caller and SDK-embeds-version: yes.** Server-side down-conversion modules: no. One server version per cluster means a shim layer is liability for a case (old client against new server) we can instead make a typed refusal. Cost is paid by every server on every break. |
| **GitHub REST** | `X-GitHub-Api-Version` date; at least 24 months support after a newer version; then `410 Gone`; the page lists what is breaking (remove or rename, make required, retype, remove enum values, add validation, change auth) and what is not ([versions](https://docs.github.com/en/rest/about-the-rest-api/api-versions), [breaking](https://docs.github.com/en/rest/about-the-rest-api/breaking-changes)). | **The classification list: yes** (it is what `oasdiff` encodes). The 24-month window: no, pre-stable with 6-to-11-day minors. A `410`-like typed refusal for an unsupported version: yes. |
| **Kubernetes** | alpha/beta/stable tiers; element removal only by a new group version; deprecation durations by tier; **kubectl within ±1 minor of the apiserver**; objects must round-trip between versions without loss ([API versions](https://kubernetes.io/docs/reference/using-api/#api-versioning), [deprecation](https://kubernetes.io/docs/reference/using-api/deprecation-policy/), [skew](https://kubernetes.io/releases/version-skew-policy/)). | **The skew window as a client-side number and the "remove only after N releases and M days, whichever is longer" form: yes.** Conversion machinery: no. Tiers: Omnigraph is wholly pre-stable. |
| **gRPC / protobuf / `buf breaking`** | Adding fields and enum values is wire-safe; unknown fields preserved; categories FILE, PACKAGE, WIRE_JSON, WIRE chosen per consumer layer ([protobuf](https://protobuf.dev/programming-guides/proto3/#updating), [buf](https://buf.build/docs/breaking/rules/)). | **The per-consumer-layer category idea: yes** (SDK generated code vs raw JSON clients need different strictness). It has no discovery, so it only supplies enforcement. |
| **Broker-declared version ranges** (a common streaming-protocol design) | Client asks the server for `(ApiKey, MinVersion, MaxVersion)`, uses the highest both support, re-asks after reconnect; two-way compatibility; client fails locally when the server is too old. | **The closest model: the server declares, the client chooses, per connection.** The set-valued `http_accepts` and the client's membership check are this, minus per-API granularity (Omnigraph has one wire shape per release, not 70 independently versioned APIs). |
| **LSP** | No version handshake; `ClientCapabilities` / `ServerCapabilities`; "ignore unknown properties"; do not fail on unknown enum values ([spec](https://microsoft.github.io/language-server-protocol/specifications/lsp/3.17/specification/#initialize)). | **Capabilities as the behavioural unit: yes.** Weakness it names for itself: no audit trail and no deprecation clock, which the CI half of this design supplies. |
| **Database wire protocols** (common designs) | A major.minor version; a counter-offer when the server does not support the requested version; old middleware keeps the old default; a minor version skipped because a proxy lied; a reserved version number for greasing. | **Lessons, not mechanism.** A proxy or gateway can lie about the version (the managed gateway is such a layer; test it). Greasing: not adopted, section 11. |
| **Graph database binary handshakes** (a common design) | A handshake with several preference-ordered proposals, each a range within a major; the server picks; a newer manifest returns version ranges **and a capability bitmask** in one exchange. | **Shape matches ours exactly** (a graph database, version plus capabilities in one exchange), but a binary handshake is stateful. Our analogue is `/healthz`, stateless. |
| **oasdiff** | `breaking` / `changelog`; levels ERR (definite), WARN (cannot be confirmed from the spec), INFO; `--fail-on`; `--severity-levels` to re-level a check ([docs](https://github.com/Tufin/oasdiff/blob/main/docs/BREAKING-CHANGES.md)). | **Enforcement: yes.** The WARN tier ("cannot prove safe") is the right level for our "tolerant reader" enum additions. Not read: the severity-file syntax (verify before wiring). |
| **Google AIP-180/185/126, Azure** | Source, wire and semantic compatibility within a major; no renames or retypes; enums documented as frozen or growing; Azure: typed `MissingApiVersionParameter` / `UnsupportedApiVersionValue` errors; extensible enums handled as strings ([AIP-180](https://google.aip.dev/180), [Azure](https://github.com/microsoft/api-guidelines/blob/vNext/azure/Guidelines.md)). | **The typed error for a missing or unsupported version: yes** (we already have `api_contract_mismatch`; it needs a body). **Extensible enums as strings: yes**, our rule R2. |

**Orthogonal primitives** (this is what the design composes, from the survey): *identity* (what do I speak), *discovery*
(how does a peer learn it), *negotiation* (who picks), *enforcement in CI*, *deprecation window*, *client tolerance*. Systems
differ in which they pick for each, and the choices are independent. Stripe and GitHub choose a client pin plus server
conversion; several database and streaming protocols and LSP choose server declaration plus client choice. Omnigraph's constraints (one
shipping server per cluster, clients we control) select the second family.

---

## 4. The design space

The engineering lens, applied as asked: state the specific form and the general form, argue each, decide on evidence.
The general form wins only if the tree has the cases it serves today and it leaves fewer concepts than the specific one.

### 4.1 Specific form: fix the drift, keep exact match

Bump the constant to `0.18` (this is PR #1630), regenerate, update the duplicated prose, keep the exact-match decision.

- **For.** It ships this week and needs no new concept; it is accepted policy ([`versioning.md:461-466`](https://github.com/ModernRelay/omnigraph/blob/288c52e0eb8be72dc4c4703d154677f2b493a614/docs/dev/versioning.md#L461-L466)).
  #1630 already single-sources the constant and adds a test that docs spell the same value.
- **Against.** It repeats the failure by construction. After the bump the value is again a hand-maintained constant; the
  next breaking commits ride under `0.18`. The measurement in section 1.2 says why: nothing in the number tracks behaviour,
  and there is no rule that ties a `!` PR to the number. It also gives a client that sees a mismatch nothing to say beyond
  its own value, and it makes Studio, which today spans 0.14 to 0.17.1 under one contract, unable to open any pre-0.18
  cluster the day a 0.18 cluster exists.
- **Liability after five more changes like these:** five more silent behaviour breaks, five more per-release Studio prose
  copies, and one more bump when a person remembers.
- **Trades away:** any machine-checkable statement of what a server serves.

### 4.2 General form: declared capabilities, a range, mechanical detection, tolerant clients, a deprecation window

I take the components separately, because they are orthogonal and the lens judges each on its own cases.

**G1. Server-declared capabilities.**
- *Cases today:* the six rows of Studio's `FEATURES`, two of them behaviours no wire document shows
  (`CardMinimumOnEveryWrite`, `UniqueOnScalarsOnly`); the `--as` rule (#1423); the discovery rule (#1544/#1562);
  GQ language (#1316); `gq`, CLI, storage ranges. Four consumers read versions today (Studio, CLI `graphs list` reports "an
  older server's listing as `unfiltered`", the SDKs through their READMEs, the control plane).
- *For:* one source of truth per fact; cheap derived views; fixes the class (behaviour changed under an unchanged number);
  a revert removes a name, with no arithmetic (Studio's table cannot say "served in 0.17.0, not 0.17.1"); works for edge
  builds and forks, where `version` arithmetic fails.
- *Against:* it is a list that can rot, which only enforcement (G3) prevents; one more concept for Omnigraph to own; it is
  descriptive only if no one negotiates on it.
- *Verdict:* **adopt.** The cases exist now and it **removes** concepts: it replaces Studio's version table, the CLI's
  version sniffing and seven prose copies of a floor.

**G2. A supported version range, with N/N-1 admission by the server.**
- *For:* it is the standard answer to a fleet that upgrades at different times (Kubernetes ±1, Stripe's long pins). It
  would keep an N-1 client working through a managed upgrade window. It is cheap to state.
- *Against, on evidence:*
  1. It buys nothing against the breaks that happened. The measured breaks (section 1.2) are behavioural; a server
     accepting contract N-1 serves N-1 *shapes*, which were never the problem. A server that served N-1 *behaviour* would
     be Stripe's version-change modules, a per-request behaviour switch through the whole engine, which pre-stable work
     cannot pay for and which `invariants.md` (no compatibility aliases, one publication door) argues against.
  2. It multiplies what CI proves: an `openapi.json` per accepted contract, a translation of every response, a matrix of
     (client contract × server contract × behaviour).
  3. Shape breaks are rare (the contract moved in 3 of 11 releases, never after 0.14), so the benefit of the window is
     rare too, while its liability is paid on every change.
  4. The cost of a break can be paid where it is cheapest. A **client** that wants to span a break can carry two decoders
     and pick by discovery (Studio can; the SDKs are lockstep and need not). The server stays single-shape.
- *Verdict:* **do not build N/N-1 serving now. Adopt the part of the range that is free and irreversible:** the discovery
  rule is *membership in a server-declared set* (`http_accepts`), with today's value a singleton. See 5.3 for why this
  cannot be deferred and what it costs. The server-side window stays a data change plus work, with a stated reopen trigger
  (section 11). This is the same call the accepted admission RFC made ("no negotiation framework"), narrowed to what
  evidence supports, and it fixes the one thing that RFC could not see: a client must be able to say which side is old.

**G3. Mechanical breaking-change detection.**
- *Cases today:* 42 `!` commits and 62 fragments with no surface field; an OpenAPI golden test that detects change but not
  breakage; `openapi.json` diffs nobody classifies.
- *For:* it is the only thing that keeps G1 honest, and it is the cheapest piece (an off-the-shelf tool plus a lint).
- *Against:* it detects shape, not behaviour. By itself it would have flagged none of the behaviour changes among the 19 `!` subjects (and, run only on a net diff from `v0.14.0`, neither release-pair shape change).
- *Verdict:* **adopt, as two checks**: `oasdiff` for shape (blocks a missing contract bump, warns on additive changes that
  clients may want to detect), and a **fragment lint** that forces every `!` to name its surface and its capability delta,
  verified against the capability table's diff. The second is the check that targets the actual failure.

**G4. Tolerant decoding rules for clients.**
- *Cases today:* Studio's `#[serde(other)]` drops the raw value; its required health fields make a reshaped answer read
  "Unreachable"; `ErrorCode` is closed on the Rust side and gains a code nearly every release; Python's `_BY_CODE` misses
  three codes.
- *For:* it is what lets additive changes need no versioning at all; every surveyed system leans on it; it is free for
  clients that already decode tolerantly.
- *Against:* "tolerant" without a written rule is a habit, not a contract; unknown enum values can mask a break.
- *Verdict:* **adopt as a written, tested rule set** (5.6) that the server's own classification relies on (a new enum
  value in a response is INFO, not ERR, *because* the rule is mandatory).

**G5. A deprecation window.**
- *Cases today:* two `deprecated` fragments; no written rule for the wire; #1544/#1562 removed what it had added within a
  day.
- *For:* it turns a surprise into a warning; oasdiff can check it mechanically.
- *Against:* with 6-to-11-day minors a window measured in releases alone is nearly meaningless to humans.
- *Verdict:* **adopt with both measures**: the later of one released minor and 14 days, the Kubernetes form.

### 4.3 Decision, by the lens

| Lens | Specific form | General form as chosen |
|---|---|---|
| One source of truth, cheap derived views | A constant plus prose copies (the test in #1630 polices the copies) | One table; `/healthz`, `version --json`, header, `openapi.json` enum, docs, release manifest and client legacy tables all derived |
| Cases as data | Version arithmetic in code | Capability names and `http_accepts` are table rows |
| Correct by construction | A bump is a human memory | A `!` PR without a surface and a matching capability delta cannot merge; a client's requirement set is a table with a coverage check |
| Conceptual integrity | One idea (match), unable to express behaviour | Three verbs (declare, decide, prove) applied to every surface; two orthogonal primitives (identity, capability) |
| No speculative generality | Wins | Only components with cases today are built; the N/N-1 server window and per-surface versions for PG/policy/`cluster.yaml` are not; greasing is not |
| Evidence before irreversible protocol decisions | Cheapest to reverse | The irreversible parts are few (below) and each rests on a measurement or an existing consumer |

**The irreversible parts**, and the evidence for each: (1) discovery is membership in a declared set (a client built with
equality bakes the wrong rule in; see 5.3); (2) the JSON key names in `/healthz` (clients read them forever); (3) the
capability naming rule; (4) the error body shape; (5) the contract identifier's form. Everything else (window widths, CI
severities, the tested-set size) is data or policy and changes with a line.

---

## 5. The design

### 5.1 What a version identifies

Seven compatibility surfaces appear in the repo's draft RFC (`2026-09-14-compatibility-surfaces.md`): `http`, `cli_json`,
`gq_language`, `pg_language`, `cluster_yaml`, `policy`, `storage_format`. They are two different things, and conflating them
is how the draft grew heavy.

| Surface | Who exchanges it with a peer that must choose | Declared identity? | Mechanism |
|---|---|---|---|
| `http` | Every client, every request | **Yes**: `http_contract`, `http_accepts` | Admission at discovery and per request; `oasdiff` classification |
| `gq_language` | Every client that builds or checks query text: Studio, agents, CLI users with stored queries | **Yes**: `gq_language` (id from #1316, `"3.0"`; absent means GQ 2) | A client picks a compiler by it; the server judges text and refuses a wrong dialect with a compile error |
| `cli_json` | Wrappers and Studio's CLI gate (`protocols{studio,target,credential,access}`) | **Yes, as is**: the four integers stay, moved under one `protocols` block already present | Studio widens its check from `== 2` to membership |
| `storage_format` | Only the server (it refuses what it cannot open) | **Declared for observation**: `internal_schema{writes,serves[lo,hi]}`, already in `version --json`, added to `/healthz` | A managed-cloud gate needs it (a one-way change); no client chooses by it |
| `pg_language` | Studio's offline parse | No identity now | Fragments name it; revisit when a namespaces RFC (#1015) or polymorphism (#884) lands and a client must choose |
| `cluster_yaml`, `policy` | An operator, through `cluster apply`, which validates | No identity | Fragments name them; `apply` refuses what it does not accept |

The rule that produced the table: **a surface gets a declared identity when a peer must choose between versions of it and
the cases exist today; otherwise it gets a name in changelog fragments and nothing else.** That keeps four declared
identities (three of which exist) and drops three.

### 5.2 Who declares, from what single source

> **Superseded where it differs** by [Revision: envelope version](#revision-envelope-version-current-supersedes-what-follows-where-it-differs): the contract is an integer envelope version with a range, not a dotted release-minor identifier.

One module in `omnigraph-api-types`, `compat`, owns every declared fact (the crate already owns `HTTP_API_CONTRACT`, the
`build` module and `ErrorCode`):

```rust
pub mod compat {
    pub const HTTP_CONTRACT: &str = "0.18";            // what this build speaks; moves per 5.4
    pub const HTTP_ACCEPTS: &[&str] = &[HTTP_CONTRACT];   // the window: today one element
    pub const GQ_LANGUAGE: Option<&str> = None;        // Some("3.0") when #1316 lands
    pub struct Capability { pub name: &'static str, pub surface: Surface, pub summary: &'static str }
    pub const CAPABILITIES: &[Capability] = &[ /* sorted by name; a unit test enforces it */ ];
}
```

Everything else is derived from it:

| Derived view | How |
|---|---|
| `Omnigraph-Http-Api` response header | `HTTP_CONTRACT` |
| `openapi.json` header parameter enum | `HTTP_ACCEPTS` (today the existing one-value enum) |
| `GET /healthz` and `omnigraph version --json` | The same struct, serialized by both |
| The `omnigraph-server --version` text | `version_report` already prints the contract line; it gains the capability count |
| Docs and the agent skill | The value is checked by the existing test `documented_contract_values_equal_the_constant` that #1630 adds; the capability list is generated into one reference page |
| The release manifest (5.9) | `omnigraph version --json` of each release artifact |
| Clients' legacy tables | Seeded once from the manifest rows below the first declaring release |

A capability is a row, not code. `surface` is the changelog surface tag (`http`, `cli`, `gq`, …), so a fragment's
`surface:` and a capability's `surface` come from the same enum.

### 5.3 How a client learns it, and what the server accepts

> **Superseded where it differs** by [Revision: envelope version](#revision-envelope-version-current-supersedes-what-follows-where-it-differs): the contract is an integer envelope version with a range, not a dotted release-minor identifier.

**Learning it.** Three channels, one structure:

| Channel | Carries | Used by |
|---|---|---|
| Response header `Omnigraph-Http-Api: <HTTP_CONTRACT>` on every ordinary response (as today) | The contract this response conforms to | Every client, every response; the cheap per-request check |
| `GET /healthz` body | The full declaration: `http_contract`, `http_accepts`, `gq_language`, `internal_schema{writes,serves}`, `capabilities`, plus the existing `version`, `source_version`, `internal_schema_version` | Clients that need more than the header: on a mismatch, and once per connection for capabilities |
| `omnigraph version --json` | The same struct, plus `protocols{…}` | Wrappers and Studio's CLI gate |

`HEAD /healthz` stays the CLI's credential-free discovery probe (it reads the header). The body is fetched only when it is
needed: on a header that differs from the client's value (to decide membership and to build the message), and once per
connection by clients that use capabilities. `/healthz` stays `Cache-Control: no-store`. It describes the **build**, never
the **configuration**: a capability that depended on operator configuration (an auth mode, a policy) would make the
unauthenticated document disclose it and would make the set vary per deployment; that information stays behind
authenticated routes.

**Document shape** (additive fields on an open object, so no existing reader breaks):

```json
{ "status": "ok", "version": "0.18.0", "source_version": "…", "internal_schema_version": 19,
  "http_contract": "0.18",
  "http_accepts": ["0.18"],
  "gq_language": "3.0",
  "internal_schema": { "writes": 19, "serves": [14, 19] },
  "capabilities": ["graphs.discovery.identity", "writes.card_minimum_on_every_write", "…"] }
```

(These keys follow #1629's proposal and the existing `version --json` spelling. Names such as the capabilities shown are
illustrative; section 5.4 fixes the naming rule.)

**What the server accepts.** Exact, stateless, unchanged in behaviour: a protected request is admitted if its single header
value is in `HTTP_ACCEPTS`. Today `HTTP_ACCEPTS` has one element, so the check is `value == HTTP_CONTRACT`. The refusal
stays a 400 `api_contract_mismatch` before graph work, and gains a body (5.6). The response header echoes the contract the
response is shaped by, which equals the request's. Authentication precedence, the single-header rule and the no-echo of
untrusted values are unchanged.

**The client rule, and why it must be set membership now.** At discovery a client computes
`usable = client.speaks ∩ server.http_accepts`. If `usable` is empty it raises the typed mismatch. Otherwise it sends the
highest element. It does this once per connection and re-does it on reconnect (a common rule: the information is valid for
the connection) and whenever a response header differs from what it sent.

Why this cannot wait for the day a window exists: suppose clients are built with equality (`response header == mine`)
and the server later accepts `{0.18, 0.19}`. `/healthz` carries no request header, so it answers with the server's current
contract `0.19`. Every equality-built client then fails discovery against a server that would have accepted it. Membership
costs one array and one comparison now; equality costs a coordinated client release across every first-party client later.
This is the single place where the "general form" is cheaper than the specific one at the moment of choice, and the
reason it is not postponed to 1.0.

**For how long the server accepts an old contract while pre-stable: none** (`HTTP_ACCEPTS` is one element). The window is a
declared value, so widening it is a server change that the clients already understand, not a protocol change. The trigger to
reopen is in section 11.

**What a managed cluster does.** Nothing different: the cluster's server declares. The control plane relays the
declaration (5.10).

### 5.4 Capabilities and the contract identifier

> **Superseded where it differs** by [Revision: envelope version](#revision-envelope-version-current-supersedes-what-follows-where-it-differs): the contract is an integer envelope version with a range, not a dotted release-minor identifier.

**Capability rules** (each is checkable by CI or by a unit test):

1. **A name states a client-visible rule, never a release or a PR** (`graphs.discovery.identity`, not `from_1562`).
2. **A name's meaning never changes.** If a rule changes incompatibly, the old name is removed and a new name added,
   in the same release or after a deprecation (5.7). Removal is the break signal: a client that required the name now
   refuses, loudly, instead of running on a rule that is gone. There is no revision number, because a number is another thing
   to compare.
3. **Presence means the rule holds; absence means nothing is promised.**
4. **A capability describes the binary, not its configuration** (5.3).
5. **Names are dotted lowercase, sorted in the table and in the document.**
6. **A capability that no client can use does not exist.** Additive wire shape that tolerant readers simply receive (a new
   optional field) needs none; a new route or parameter a client must *detect before sending* does (the server refuses an
   unknown request field, so a client must not send it to a server that lacks it).

**Contract identifier.** Keep `0.N`. Define it as **the release minor that first served this wire**. Order is numeric on
(major, minor), so a client knows direction (`0.14 < 0.18`: the client is older, upgrade the client). The identifier
moves in two cases only:

- **a shape break**, which CI computes (`oasdiff` ERR on the base-vs-head `openapi.json`, with the tolerant-reader
  severities of 5.8); the PR must set `HTTP_CONTRACT` to the release minor in development, and the check refuses a
  value that is not;
- **the declared baseline reset**, once, in the first declaring release (section 2.2), carried by a fragment line
  `contract: reset (first declaration)`. The check accepts it only when `releases.json` has no declaring row.

It does **not** move for behaviour (capability), for GQ language (`gq_language`), for storage (`internal_schema`), or
because a release shipped. This matches history (0.12, 0.13, 0.14 were shape breaks), keeps the value meaningful to a human
("what release do I read?") and removes the coupling in #1630's body that a contract bump should wait for GQ 3.

### 5.5 Surfaces beyond HTTP: GQ, PG, CLI, storage, policy, MCP

- **GQ.** `gq_language` is an identity of the same kind: the client reads it, the server judges text. The server speaks one
  dialect, so no dialect is *sent*; a request field would be additive and optional later if a server ever accepts two
  (reversible, so not decided now; the Studio report reaches the same view). #1316 proposes this field; under this design
  it is one `Option<&str>` row in the table. Stored queries and `.gq` files carry no marker; open question 3 in section 11.
- **CLI.** The four `protocols` integers stay (they version CLI JSON outputs Studio's gate reads). CLI behaviours a script
  depends on, such as the `--as` requirement, are capabilities in `version --json`'s `capabilities`, the same table with
  `surface: cli`. A wrapper asks instead of discovering.
- **Storage.** `internal_schema{writes,serves}` is declared for the managed-cloud gate and for operators. No client
  chooses by it.
- **MCP.** MCP keeps its own negotiated protocol and sits outside the header (`versioning.md`). Tool descriptors derive from
  the shared operation inventory (`operations.rs`), so the `openapi.json` classification governs their drift. No capability
  is added to MCP `initialize` until an MCP client needs one (no case today).
- **PG, `cluster.yaml`, policy.** Named by `surface:` in fragments; no declared identity (5.1).

### 5.6 How clients decode, and how they fail

**Typed mismatch.** One error shape in every client; this is Studio's `ContractMismatch { served }` generalised.

```text
ApiContractMismatch {
  client_speaks:   [ "0.18" ]
  server_speaks:   "0.14"                     // from the response header
  server_accepts:  [ "0.14" ]                 // from /healthz when readable
  server_release:  "0.17.1"                   // informational
  direction:       ClientNewer | ClientOlder | Unknown
  request_dispatched: false                   // the CLI and SDK already carry this (graph_http.rs)
}
```

Message template (identical content in every client; wording belongs to each):

> This server speaks Omnigraph HTTP contract 0.14 (release 0.17.1); this omnigraph-ts 0.18.2 speaks 0.18. The server is
> older than this client: upgrade the server to 0.18 or later, or use omnigraph-ts 0.17. No request was sent.

The server's 400 body gains an optional `api_contract: { served, accepts }` object on `ErrorOutput` (additive; the body
already carries `code`, `disposition` and other typed extras). It does not echo the received value, preserving the
admission RFC's rule. The CLI, the SDKs, Studio and the control plane map `code == api_contract_mismatch` **and** the
discovery mismatch to this one error, so a user never sees the generic "server discovery failed (connection, TLS, status,
or API contract)" for a contract problem. Direction comes from numeric order of the two identifiers.

**Tolerant-reader rules (normative, for every first-party client).** These are the half of the design that makes additive
change need no versioning, and the half the server's classification relies on.

| # | Rule | Closes |
|---|---|---|
| R1 | Ignore unknown fields in a **response**. Never `deny_unknown_fields` on server-to-client types. (The server may stay strict on **requests**: an unknown request field is refused, which is why a client must not send a feature the server lacks.) | n/a, keep |
| R2 | A server-extensible enum decodes unknown values to `Unknown(raw)`, **keeping the raw string**. Applies to `ErrorCode`, `AccessAction`, `GraphAvailability`, `ChangeOp` and every enum the server sends and a client does not. | Studio drops the raw value; Rust `ErrorCode` closed |
| R3 | Require only the fields you use. A field that is not used is optional in the client's type. | Studio's required `internal_schema_version` |
| R4 | An unknown `ErrorCode` is classified by its **HTTP status class and the `disposition`** the body carries; for a write, an unreadable refusal keeps the outcome `Unknown`. | Python's missing codes (benign), Studio's `Unknown` writes |
| R5 | A decode failure is **not** "unreachable" or "failed": it is `IncompatibleResponse { route, field, server release, contract }`. | Studio's `served()` mapping to `Unreachable` |
| R6 | Never infer a capability from the `version` string. Ask the declaration. If a server predates the declaration, use the **frozen legacy table** keyed by release; an unreadable `version` is shown to the user, not silently the floor. | `server_features.rs:95-108` |
| R7 | Send an optional request feature only if the server declares its capability. | Unknown request fields refused |
| R8 | Writes stay strict: an answer without the contract header, or a refusal that does not parse, is an unknown outcome to be settled from history, never resent. | Unchanged (admission RFC; Studio constitution III) |

A new value in a server-extensible response enum is therefore a non-breaking change by the contract, because R2 is
mandatory. Removing a value, or a field, or retyping either, is a break (G3).

**Client requirement tables.** A client's reliance on capabilities lives in one module as a table
`capability → requires | uses(feature, fallback) | ignores(reason)`. A CI check fails when the release manifest's tested
set contains a capability with no row, which forces a decision when one appears. That is what closes the "a client author
forgot to list a dependency" gap: a new capability cannot go unclassified, and a *removed* capability a client `requires`
refuses the connection.

### 5.7 Deprecation window

A wire element that is *removed or incompatibly changed* (an operation, a parameter, a response field, an enum value the
server sends, a capability) is first **released marked deprecated** and removed no sooner than **the later of one
released minor and 14 days** after that release. Marking:

- HTTP: `deprecated: true` in `openapi.json`; `oasdiff` has built-in checks that an element was deprecated before removal
  (verify the exact check names and the sunset-date convention when wiring; I did not read them), and the response may
  add the standard `Deprecation` header.
- Capability: the table row gains `deprecated_in`, a release; the document lists it until removal.
- Fragment: a `deprecated` fragment in the release that marks, and a `removed` or `breaking` fragment in the release that
  removes.

The 14-day floor exists because minors ship every 6 to 11 days; one release alone would be shorter than a managed upgrade.
A revert states which capability it removes (the #1562 case), and is exempt from the window only for something that was
never released (a revert inside one unreleased range).

### 5.8 How CI enforces it

> **Superseded where it differs** by [Revision: envelope version](#revision-envelope-version-current-supersedes-what-follows-where-it-differs): the contract is an integer envelope version with a range, not a dotted release-minor identifier.

Four jobs. The first two live in Omnigraph and run on every PR; the third runs in each client and nightly; the fourth in the
control plane.

**1. Shape classification (Omnigraph PR).** `oasdiff changelog` over base-vs-head `openapi.json`, with severities set by the
tolerant-reader rules (response enum value added: INFO, because R2 is mandatory; request enum value removed: ERR;
property removed, retyped, newly required, operation removed without prior deprecation: ERR). A PR comment shows
the classification. Rules: **ERR with `HTTP_CONTRACT` unchanged fails; a changed `HTTP_CONTRACT` with no ERR and no reset
fragment fails; additive operations or parameters with an empty capability diff produce a non-blocking comment** ("add a
capability if clients must detect this").

**2. Fragment and capability lint (Omnigraph PR).** The existing `changelog.d/*.breaking.md` stays one bullet. A trailer
line (an HTML comment, invisible when rendered, because the format requires the file to start with a bullet) carries the
fields:

```markdown
- Direct writes to a cluster graph now need `--as ACTOR` when a policy is installed; see the [upgrade guide](…).
<!-- compat: surface=cli contract=unchanged capabilities=+cli.direct_write.requires_actor -->
```

The lint requires, for every `!` PR: a `surface` (the seven names); `contract=` one of `unchanged`, `bump`, `reset`; and
`capabilities=` a delta (`+name`, `-name`) or `none` **with a reason** (`none:result-order-of-ranking-function`). It then
**compares the delta with the capability table's base-vs-head diff**. A fragment that claims `+x` where the table did not
gain `x` fails, as does a table change no fragment declares. This is the check aimed at the real failure: the author must
decide, in a form a machine verifies, whether the change is a capability or provably not one. `capabilities=none` is
permitted and reviewed, so the rule stays cheap for changes with no client-visible rule (the FTS analyzer change in #1624 is
the example in 5.11).

**3. Cross-version client tests (each client, nightly and on release PRs).**

- The set of servers is **data**: `compat/releases.json` (5.9). A client's matrix is every row whose `http_contract` is in
  its `speaks` set and which is not older than its declared floor, **plus** the newest `edge` build, **plus** the managed
  pin. No row is typed into a workflow.
- Each client runs its live suite against each: `omnigraph-ts` and `omnigraph-python` (extending the existing `e2e` jobs from
  one pinned server to the set), Studio (#189's matrix, reading the manifest instead of a hard-coded list), the control
  plane (`conformance` with a real suite, replacing `suites: []`).
- Blocking: the managed pin and the newest release. Reporting-only at first: older rows and `edge`. Studio's #189 plan
  (gate after two weeks of nightlies) is the template.
- **Omnigraph runs the reverse** (a downstream canary): nightly, the SDK and Studio `main` e2e suites against the `edge`
  build, so an Omnigraph PR that breaks a first-party client shows up within a day. The release PR for a minor requires the
  canary green or a recorded waiver.
- Omnigraph's own predecessor registry (`.github/predecessors.toml`, #1511) already runs older binaries beside the current
  tree; rows gain an `http_contract` field alongside `storage_format` and `gq_language`, and one negative test asserts that
  an older CLI against the new server fails with the typed mismatch before any request is sent.

**4. Managed pin gate (control plane).** A bump of `conformance/upstream.yaml` (Omnigraph version) requires: a manifest row
for the candidate; the first-party clients' compat jobs green on the candidate (Studio, ts, python); the control plane's own
client constant, generated from the pinned `omnigraph-api-types`, accepted by the candidate's `http_accepts`. This makes "the
cloud takes 0.18 before Studio can open it" a failing check.

### 5.9 The release manifest (one source for every "which servers")

`compat/releases.json`, in Omnigraph, one row per release (and the rolling `edge` row), generated by the release workflow
from `omnigraph version --json` of the built artifact and committed by the release PR:

```json
{ "release": "0.18.0", "http_contract": "0.18", "http_accepts": ["0.18"], "gq_language": "3.0",
  "internal_schema": {"writes": 19, "serves": [14, 19]}, "capabilities": ["…"], "declared": true }
```

Rows for v0.12.0 to v0.17.1 are **seeded once** with `declared: false`, `http_contract` from history, and `capabilities`
taken from Studio's `FEATURES` table (the six rows, which the report records as proven by release) — these become the legacy
tables the clients freeze. This one artifact gives: the clients' CI matrix (5.8.3), the SDK README support claim (generated:
"speaks contract 0.18; works with servers 0.18.0 to 0.19.x"), the control plane's pin gate, Studio's "tested" set, and the
release notes' compatibility block. It replaces the hand-typed floors in seven Studio files and the stale Python README
range.

### 5.10 How GQ 3 and the managed cloud fit

**GQ 3.** It is one row (`gq_language = "3.0"`) and a set of `!` fragments with `surface: gq`. It is **not** a contract
bump. A client that builds or checks query text reads `gq_language` and picks a compiler: Studio's `Dialect` seam (its
spike S8, whether two `omnigraph-compiler` tags link in one binary, decides whether a client can hold both). A GQ 2 server
refuses GQ 3 text and the reverse, with a compile error the client already renders; with the declaration the client knows
before the first query and shows the Studio report's "This server speaks GQ 3. This Studio reads GQ 2" state. The control
plane pin gate (5.8.4) is what prevents a managed cluster from reaching GQ 3 before Studio can open it. Because GQ 3 has no
compatibility mode, `gq_language` has one acceptable value per server and no dialect is sent.

**Managed cloud.** The control plane relays the declaration per cluster, from the data endpoint's own `/healthz`, never
typed in: `ClusterDetail.server { release, source_commit, http_contract, http_accepts, gq_language, internal_schema,
capabilities, observed_at }` and `ClusterView.server.release`, plus `server.pending { release }` when a `successorImage` is
queued (a one-way format change is coming). `info.version` of the control-plane `openapi.json` moves with the document,
enforced in CI. The gateway must pass `/healthz` through with the contract header and the full body (a lesson from database wire protocols:
middleware can lie), pinned by a conformance test. The control-plane client's constant is no longer typed: it imports
`omnigraph_api_types::compat::HTTP_CONTRACT` from the pinned source it already links, and the Go operator's copy is
generated from the same value. This is issue og-control-plane#282's scope, tightened.

### 5.11 In-flight work

| Change | Effect on this design |
|---|---|
| **#1316 GQ 3** | `gq_language = "3.0"`; `surface: gq` fragments; no contract bump. Lands after O1 (or adds the one row itself). |
| **#1624 Lance 15** (storage, `!`) | A `surface: storage_format` fragment; `internal_schema` range moves (the Studio report reads format 20); a one-way gate on managed clusters, shown by `server.pending`. The FTS analyzer now indexing negation (`not`) changes search results for existing queries: the lint forces a decision, and I would record `capabilities=none:…` unless a client branches on it; if a consumer must detect it, it needs `search.fts.analyzer.*`. Needs a maintainer's call, not mine. |
| **#1590 recovery RFC and its implementations** | No HTTP shape change. New refusals (`writer_fenced`, admission closed during takeover) are additive `ErrorCode` values and 503-class outcomes: tolerated under R2 and R4; no capability unless a client must know it is talking to a fenced writer. |
| **#1618 cleanup release** | Storage and recovery, `!`; the same `surface` tag rule; no wire effect found in the description. |
| **#1175 / #1586 (policy `!`)** | Today semantic, undeclared. Under the design each is a fragment with a capability delta (for example the `access` report's action vocabulary and the source-read requirement). |
| **#1511 support-window matrix (storage)** | Its "window" is the **storage** formats the binary opens, a different axis from the HTTP window here. They share the predecessor registry and its `surfaces` field; this design adds `http_contract` to it. No conflict found. |
| **`2026-09-14-compatibility-surfaces.md` (draft)** | Its surface names and its "deprecate before remove" rule are adopted. Its **hash-file mechanism** (one SHA-256 per unit, a `/compat` route, a `(major, minor)` per surface, a previous-release CLI job) is replaced: `oasdiff` already classifies the HTTP surface, capabilities carry behaviour, and the draft itself says its mixed-version behaviour "remains an unaccepted alternative" to the admission RFC. I propose marking the draft superseded when this is accepted. |

---

### 5.12 Revisions after review (supersede 5.4, 5.6 and 5.8 where they differ)

An independent review of the RFC and the implementation raised the points below. Each is decided here; the RFC states the
result. Where this section differs from 5.4, 5.6 or 5.8, this section governs.

**R-1 The lint proves bookkeeping.** An empty delta with `none:<reason>` and a `skip-changelog` label could have passed.
The rule now runs on the diff and on fragment kinds (`*.breaking.md` and `*.changed.md`; any PR touching `openapi.json`,
the capability registry or the contract constant), not on the title or a waiver. `surface` is a list, each delta item's row
surface must be in it, `contract=bump|reset` needs `http`, and `none` needs `contract=unchanged` plus code-owner review. Each
active capability names a conformance test that the lint checks for existence; the suite runs it. The design states
what is left: a behaviour change nobody records is found by review, not by the script.

**R-2 Mixed fleets.** Discovery and later requests must reach one compatibility profile (a deployment invariant: route a
client to one build, drain before admitting a new profile; rollback is a separate storage qualification). The CLI reads a
fresh declaration before any request that depends on a capability and checks the capability, so a same-contract server that
removed a capability is refused. A server-side requirement header is deferred with a reopen trigger (RFC, Alternatives).
GQ dialect follows the same invariant. A mixed-replica write test and a rollback exercise are required qualification; they
need a gateway and cannot run in this repository.

**R-3 The identifier is a release baseline.** Admission identifiers (the header enum) are compared separately from payload
shape, so a bump cannot justify itself by removing its own old value. A second break inside an unreleased minor needs no new
value; a break after a minor is released goes to the next minor. The reset is the fixed transition `0.14` to `0.18`, checked
against the base value, so it cannot repeat and does not depend on a manifest being empty.

**R-4 Severity policy.** Pinned `oasdiff` plus an ID-level policy and fixtures: optional response-field removal and response
enum narrowing are ERR (the #1562 class), breaking-class WARNs are promoted, response enum additions are INFO only for listed
extensible enums (none today), the remaining WARNs need acknowledgement, and the deprecation floor is checked against
release tags and dates. 3.x's use of "WARN" for response-enum additions means this INFO-or-review rule.

**R-5 Capability identity.** One registry with `Active` and `Retired` rows, an immutable promise and surface, a test per
active row, and rows that are never deleted; restoration only with the identical promise. Names carry their condition
(`cli.direct_write.requires_actor_under_policy`), and a row's surface decides which binary declares it. One name grammar in
Rust and in the lint. Call sites reference requirements by constants generated from the registry.

**R-6 The mismatch error has four kinds** (`discovery_failed`, `refused`, `unknown_outcome`, `missing_capabilities`), because
what is known about effects differs. A 400 refusal was dispatched but did not run; a bad response after dispatch is an
unknown outcome. Direction is derived only for wholly ordered sets (client `{0.18, 0.20}` against server `{0.19}` is
`unknown`). `served` and `accepts` are server-authored, never an echo, on `ErrorOutput` and `ChangeErrorOutput`. HEAD has no
body: its failure reports the header alone. An unsupported dialect and a missing capability are separate diagnostics.

**R-7 Reset readiness.** The reset ships only with qualification of candidate artifacts, published SDKs that speak it,
Studio's recorded overlap decision, gateway conformance and the pin gate, and a per-cluster rollout and rollback rehearsal
against live and pending build identities, plus a documented cutover where a deployment has no overlap. The lint and the shape
job are on the merge path from the reset onward, and the release workflow refuses a stable tag whose contract the manifest
has not qualified.

**R-8 The window.** While `HTTP_ACCEPTS` has one element, `accepts == [served]` (a compile-time assertion) and the fast path
is allowed only for a client with no further requirements. Widening needs, per element, a request and response codec, explicit
response stamping on success and refusal, and a real-server matrix test including a write.

---

## 6. What the in-flight contract-bump PR becomes

> **Superseded where it differs** by [Revision: envelope version](#revision-envelope-version-current-supersedes-what-follows-where-it-differs): the contract is an integer envelope version with a range, not a dotted release-minor identifier.

PR #1630, `feat(server)!: declare HTTP contract 0.18` (head `819b60a`): `HTTP_API_CONTRACT` `0.14` to `0.18`, duplicates
derived from it, a test that documented values equal the constant, `openapi.json` regenerated, docs and skill updated,
`changelog.d/http-contract-018.breaking.md`. Its body says "A `0.14` peer is refused with `api_contract_mismatch`", that GQ 3
and this bump "ship together in 0.18", and that #1629 "is not implemented here".

Under the chosen design it **keeps** the value, the single-sourcing and the doc-equality test, and changes five things:

1. **Re-founded as the baseline reset** (section 2.2), not as a shape break. The body's reason ("the value has tracked the
   release minor"; "A server cannot tell 0.14 builds from 0.15 to 0.17.1 builds") is replaced by the measured one: the
   net shape diff is additive (section 1.2), 19 `!` commit subjects of mixed surfaces shipped unverifiably, and every client predating the declaration
   must refuse rather than run unverified. The fragment carries `contract: reset (first declaration)`.
2. **Rebased onto the declaration (O1) and lands with it.** The bump alone refuses old clients and tells new ones nothing;
   with the declaration, a 0.18 client reads `http_accepts` and capabilities from day one. It must not merge first.
3. **Decoupled from GQ 3.** The "one contract break per release" argument disappears: GQ 3 is `gq_language`. If GQ 3 slips,
   the reset still ships with the declaration, and the PR is not retargeted.
4. **The mismatch becomes typed.** Its claim that a 0.14 peer is refused with `api_contract_mismatch` needs the body
   (`api_contract{served, accepts}`) and the client messages of 5.6, or the refusal tells a 0.14 client nothing but its own
   value.
5. **Gains the rows it needs:** the seeded `compat/releases.json` (5.9), the capability table's first rows (the six Studio
   features plus the `--as` and discovery rules, named once), and the fragment trailer of 5.8.2.

Its note that the CLI, Studio, `omnigraph-ts`, `omnigraph-python` and the control plane "must upgrade together" is correct
and is made operational in section 10. Its `omnigraph-python` range `>=0.18,<0.19` stays valid under the lockstep scheme of
section 9.

---

## 7. Per-repo changes

### 7.1 Omnigraph

| Item | Change | Files |
|---|---|---|
| **O1** declaration | The `compat` module; `HealthOutput` and `VersionOutput` gain the fields via one shared struct; header enum from `HTTP_ACCEPTS`; `ErrorOutput.api_contract`; the first capability rows; golden `openapi.json` | `omnigraph-api-types/src/lib.rs`, `omnigraph-server/src/{handlers,http_contract}.rs`, `omnigraph-cli/src/commands/local/output.rs`, `openapi.json` |
| **O2** CI | `oasdiff` job with a pinned version and severity file; fragment-trailer lint and capability-diff check (extending the fragment checks in `scripts/`); contract-rule check | `.github/workflows/`, `scripts/`, `docs/dev/ci.md` |
| **O3** policy | Rewrite the **Wire compatibility** paragraph of `versioning.md` (line 444 on), amend the admission RFC, state the capability and deprecation rules, change `contract.md` Boundary, Versions and **decide D26**, mark `2026-09-14-compatibility-surfaces` superseded | `docs/dev/versioning.md`, `docs/dev/contract.md`, `docs/rfcs/` |
| **O4** open enums | `Unknown` fallbacks for `ErrorCode` and `AccessAction` (#1629 item 4) | `omnigraph-api-types/src/lib.rs:2454` |
| **O5** CLI discovery | Membership rule; `HEAD` then `GET /healthz` on difference; the typed mismatch and messages replacing `graph_http.rs:237,263,274` | `omnigraph-cli/src/graph_http.rs` |
| **O6** manifest | `compat/releases.json`, generation in the release workflow, seeded rows, and `http_contract` in `predecessors.toml` | `.github/workflows/release*.yml`, `compat/`, `.github/predecessors.toml` |
| **O7** reset | #1630 rebased and re-founded (section 6) | as #1630 |
| **O8** canary | Nightly downstream job running SDK and Studio `main` suites against `edge` | `.github/workflows/` |

### 7.2 `omnigraph-ts` and `omnigraph-python`

Both are already the best of the family: the constant is generated from the spec, the failure fails closed, the e2e job
exists. Changes:

- **Read the declaration.** `client.server()` returns it (cached per connection); `SPEAKS` is generated from the spec as
  today; `capabilities` available for opt-in features (R7).
- **Typed mismatch.** `ApiContractError` carries `client_speaks`, `server_speaks`, `server_accepts`, `direction`; the
  generic discovery message is retired for contract failures. The discovery path distinguishes a mismatch from a TLS or
  network failure.
- **Matrix e2e** over the manifest rows (5.8.3), the existing pinned-server job becoming the blocking row.
- **Generated support claim.** The README range and `omnigraph.serverVersion` derive from `SPEAKS` and the manifest; the
  hand-typed `0.14` copies (python `README.md:4,30,34-45`, `__init__.py:1`, `_client.py:69`; ts `README.md:37-43`) go.
- **Python only:** catch up from 0.16.0, add the three missing branch error codes, and have the **release workflow run the
  test, e2e and drift checks** (today it only checks that the tag equals the version; ts reruns its whole gate).
- **Versioning scheme unchanged** for now (package major.minor equals the server minor; patch independent). The
  support claim is now derived, so the scheme can be revisited later without a protocol change.

### 7.3 Studio

Studio is where the general form pays most (a GUI connecting to arbitrary servers) and where most work is already open
(#189 matrix, #190 pins). Changes, in order:

1. Rebase the compat matrix (#189) onto the manifest; refresh pins (#190).
2. Decoding rules R2, R3, R5 (`Open<E>` keeps the raw value; `HealthOutput` requires only `version`; a decode failure is
   `Incompatible`, not `Unreachable`).
3. **One `compat` module** (report S4): `SPEAKS`, the capability requirement table, `OPTIONAL` features with their frozen
   legacy rows, `TESTED`, and `CLI` protocol **sets**. The floor stops being typed in seven places (a check generates or
   verifies the prose).
4. `CONTRACT` generated from the vendored spec, not hand-written (`graph_client.rs:20`).
5. **`ServerProfile` from the declaration** (report S6); `has(cap)` replaces version arithmetic, with the legacy table
   frozen for pre-declaration servers.
6. **The mismatch UX** of the report's section 5.7, with direction from numeric order and an Update Studio action.
7. **Decide the overlap.** With contract `0.14` and `0.18` having an additive shape diff between them (1.2) and tolerant
   DTOs, `SPEAKS = {"0.14","0.18"}` may be feasible with the request header chosen at discovery; this is a Studio decision,
   not a requirement, and the matrix proves it either way. If Studio declines, a 0.18 cluster is opened only by a Studio that
   speaks 0.18, which is what the control-plane gate guarantees.
8. The GQ `Dialect` seam, decided by the compiler-linking spike.

### 7.4 Control plane

C1 `server` facts on `ClusterDetail` and `ClusterView`; C2 `openapi.json` `info.version` moves with the document, enforced;
C3 a conformance test that the gateway passes `/healthz` with the header and the full body; C4 the pin gate (5.8.4);
C5 the client constant imported from `omnigraph-api-types` and the Go copy generated; C6 the typed mismatch and the
response-header check ordered **after** the status check, so an authentication failure and a contract mismatch stay
distinguishable (today the contract check precedes it, `lib.rs:545-565`, and the mismatch never says what the server spoke).

---

## 8. Managed-cloud sequencing (the part with no undo)

Per cluster, upgrades are manual and one-way once a format-18 graph exists. The order that cannot strand a user:

1. Release clients that speak the new contract (and, where a client carries both shapes, keep the old).
2. Control-plane pin gate green for the candidate (5.8.4).
3. Staging, then production cluster by cluster. `server.pending` tells clients a successor is queued.
4. The Open dialog shows each cluster's declaration before it opens, so a user on an old Studio sees
   "0.18.0 · newer than this Studio" before choosing it.
5. After the last cluster, the legacy rows below the first declaring release are frozen and never edited.

---

## 9. PR sequence and dependencies

> **Superseded where it differs** by [Revision: envelope version](#revision-envelope-version-current-supersedes-what-follows-where-it-differs): the contract is an integer envelope version with a range, not a dotted release-minor identifier.

```text
O4 open enums ─────────────────────────────────────────────┐ (independent)
O1 declaration ──┬─► O2 CI (advisory first)                 │
                 ├─► O5 CLI discovery                       │
                 ├─► O6 release manifest + seeded rows      │
                 └─► T1/P1 SDKs read it   S3,S4 Studio decode + module ─► S5 UX
O1+O5+O6 ─► O7 reset (#1630 re-founded) ─ releases 0.18.0 ─► T2/P2 SDK bumps ─► S6 profile
C1,C2,C3 ─► C4 pin gate (blocks any managed move to 0.18) ─► C5 client constant
O8 canary needs O1 and one client matrix
O3 policy lands with RFC acceptance, before O7 merges
```

| # | Repo | Title (PR-title form) | Depends on | Blocks |
|---|---|---|---|---|
| O3 | omnigraph | `rfc: a server declares, a client decides, CI proves` (this RFC) | maintainer decision to amend exact-match paragraph | O7 |
| O4 | omnigraph | `feat(api-types)!: open enums for ErrorCode and AccessAction` | none | clients' R2 |
| O1 | omnigraph | `feat(api-types)!: one table declares the contract, language and capabilities` | none | O2, O5, O6, O7, all clients |
| O2 | omnigraph | `ci: classify openapi diffs and require surface and capability on breaking fragments` (advisory, then blocking) | O1 | none |
| O5 | omnigraph | `feat(cli)!: discover by membership and name both sides on a contract mismatch` | O1 | O7 |
| O6 | omnigraph | `ci(release): publish a manifest of each release's declaration` | O1 | clients' matrices, C4 |
| O7 | omnigraph | `feat(server)!: reset the HTTP contract to 0.18` (#1630 re-founded) | O1, O5, O6, O3 | 0.18.0 release |
| O8 | omnigraph | `ci: run first-party client suites against edge nightly` | O1, a client matrix | release gate |
| T1/P1 | ts, python | `feat: read the server declaration and raise a typed contract mismatch` | O1 | T2/P2 |
| T2/P2 | ts, python | `feat!: speak contract 0.18` (python also catches up from 0.16.0) | O7 (or an `edge` build) | support claim |
| T3/P3 | ts, python | `ci: run e2e against every release in the manifest` | O6 | blocking gate |
| S1–S2 | studio | #189, #190 (open) re-pointed at the manifest | O6 | S4 |
| S3–S6 | studio | decode rules, `compat` module, UX, `ServerProfile` | O1 (S6) | open 0.18 clusters |
| S7 | studio | `spike: two omnigraph-compiler versions in one binary` | none | GQ 3 overlap |
| C1–C3 | control plane | server facts, document version, gateway pass-through | O1 | C4 |
| C4 | control plane | `ci: gate upstream pin bumps on first-party compat jobs` | C1, O6, client matrices | any managed move to 0.18 |
| C5–C6 | control plane | generated client constant; typed mismatch | O1 | none |

Nothing here is a flag day: O1 is additive, O4 and O5 are `!` only for Rust API consumers of the types crate and for the
CLI's discovery messages, and O7 is the single moment old clients start refusing.

---

## 10. Migration for today's clients

What a user of each client sees when the server moves to 0.18 (derived from the survey; I ran none of these):

| Client | Against a 0.18 server, before this design | After this design | What the user does |
|---|---|---|---|
| CLI | Refuses at discovery: "could not establish omnigraph-http-api: 0.14 …" | Names `0.18`, the release, the direction and the remedy | Upgrade the CLI with the server (they ship together) |
| `omnigraph-ts` ≤0.17 | `ApiContractError`, generic discovery message | Typed mismatch naming both sides | `npm i @modernrelay/omnigraph@^0.18` |
| `omnigraph-python` 0.16 | Same, and the README range names 0.14 | Typed mismatch; README range derived | `pip install 'omnigraph>=0.18,<0.19'` |
| Studio ≤ current | Status bar "Server speaks 0.18; Studio speaks 0.14", no direction or remedy | The direction, the remedy and an Update action; the Open dialog shows the cluster's declaration first | Update Studio (the updater exists); managed clusters are not moved before a speaking Studio ships (C4) |
| Control plane | `Error::ContractMismatch`, no served value; the operator's public-route probe fails | Typed error with both sides; constant generated from the pin | Move the pin and the client together (one change, as PR #91 did for 0.14) |

**Order for self-hosted:** server first breaks old clients, client first breaks against the old server; under exact
admission there is no safe middle for single-contract clients, which is why Studio's optional dual contract (7.3) and the
managed gate matter. **For a client built before the declaration**, there is no migration path except upgrading: it cannot
read one, and the reset exists to make that failure explicit.

**Legacy servers (0.12 to 0.17.1) from a 0.18 client:** the client reads `/healthz`, finds no `capabilities`, consults its
frozen legacy table, and (unless it speaks `0.14`) refuses with the typed mismatch.

---

## 11. Risks, trade-offs and the reopen trigger

- **A single-shape server strands one-behind clients.** True and intended pre-stable. It is paid once per shape break,
  which has not happened since 0.14. **Reopen N/N-1 serving when** a first-party client cannot move within one release of a
  server (measured by the manifest matrix lag), or a managed customer pins a cluster more than one minor behind the clients
  it uses. Widening is then `HTTP_ACCEPTS = [N-1, N]` plus a bounded response-shaping module and its tests, and needs no
  client protocol change (5.3).
- **The capability list can rot or sprawl.** Held in check by the lint (every `!` states a delta that must equal the table's
  diff), by rule 6 (no capability no client can use), and by the clients' coverage check. The evidence of volume: Studio
  needed six rows across three releases.
- **`capabilities=none` can be a lazy escape.** It requires a reason and is reviewed; the Studio incidents show the cost of
  the alternative.
- **Detecting a capability change within a live connection.** A server replaced under an open connection can change its
  set. Clients re-discover on reconnect and on a response header that differs; a same-contract capability change with no
  reconnect is not detected. Acceptable now; a `Omnigraph-Capabilities-Digest` response header is the cheap fix if it bites.
- **`/healthz` is unauthenticated.** Capabilities reveal what the build does, not how it is configured (5.3 rule 4) or
  anything about a graph. `version` is already disclosed.
- **Greasing** (reserving a version number to keep middleboxes honest) is not adopted: it guards against middleboxes ossifying a handshake, and our discovery is a plain
  JSON document with a header, which middleboxes do not interpret. Revisit if the managed gateway ever rewrites it.
- **Per-surface identity creep.** The rule in 5.1 (a peer must choose, and the cases exist) is the brake; PG, policy and
  `cluster.yaml` stay unversioned until a client must choose.

**Open questions for maintainers:**

1. May the exact-match paragraph (`versioning.md:461-466`) be amended from "no negotiation framework" to "declaration, with
   the client choosing by set membership"? The server still admits statelessly and exactly. Everything depends on this.
2. Is the baseline reset (section 2.2) accepted as a one-time exception to "bump only on a classified shape break"?
3. How do stored queries and `.gq` files declare their dialect? Not decided here; the cheapest candidate is a leading
   pragma in GQ 3, which belongs to #1316.
4. Is the 14-day deprecation floor right at a 6-to-11-day cadence?
5. Should the SDK package scheme (major.minor equals the server minor) stay now that the support claim is derived?

---

## 12. Method, limits, and what is unverified

- **Read in full:** the Studio compatibility report; #1629 body and #282 body; #1630 body and file list; the SDK and
  control-plane survey; `http_contract.rs`; `versioning.md` Wire compatibility; the admission RFC; the compatibility-surfaces
  draft (summary, user behaviour, evasion tables); the #1511 summary and Design headings; #1316 and #1624 and #1590
  descriptions; `contract.md`, `invariants.md`, the RFC format and template; release dates.
- **Measured here:** the net `openapi.json` diffs of section 1.2, with a script that is field-level only (operations,
  parameters, schema properties, required sets, enum values). It does not compare response media, status codes,
  descriptions, defaults or `additionalProperties`, so it can miss a break `oasdiff` would find; it cannot create one.
  `main` for that run was `origin/main` at `2a84c713c`; the tag diffs are exact.
- **Not found:** "the N/N-1 range comment" on #1629 (the API returned zero comments at the time) and any comment on
  og-control-plane#282.
- **Disagreement noted:** the SDK survey says a 0.18 server answers `HEAD /healthz` with a 400 to an old client. The
  admission RFC says `/healthz` is public and needs no header, and the CLI reads the response header of the discovery
  probe. I follow the RFC; the client-side message is a mismatch of the response header, not a 400. Worth one live check.
- **Unverified:** the `oasdiff` severity-file syntax and its exact deprecation-check names; whether two tags of
  `omnigraph-compiler` link in one Studio binary; whether the managed gateway forwards `/healthz` with the header and body
  (needs a live cluster; C3 settles it); Studio's contract tests against the control plane's live document; which unreleased
  fragments are already in 0.17.1; the 14-day figure (a judgment, not a measurement); that Studio's DTOs decode a 0.18
  server's additive diff (the matrix proves it).
- **Nothing was posted.** No issue, PR or comment was created; the box `studio-compat` was started to read the report and
  stopped.

---

## 13. Sources

Omnigraph (permalinks at `288c52e0`): [`versioning.md`](https://github.com/ModernRelay/omnigraph/blob/288c52e0eb8be72dc4c4703d154677f2b493a614/docs/dev/versioning.md),
[`http_contract.rs`](https://github.com/ModernRelay/omnigraph/blob/288c52e0eb8be72dc4c4703d154677f2b493a614/crates/omnigraph-server/src/http_contract.rs),
[`2026-09-30-v012-http-admission.md`](https://github.com/ModernRelay/omnigraph/blob/288c52e0eb8be72dc4c4703d154677f2b493a614/docs/rfcs/2026-09-30-v012-http-admission.md),
[`2026-09-14-compatibility-surfaces.md`](https://github.com/ModernRelay/omnigraph/blob/288c52e0eb8be72dc4c4703d154677f2b493a614/docs/rfcs/2026-09-14-compatibility-surfaces.md),
[#1629](https://github.com/ModernRelay/omnigraph/issues/1629), [#1630](https://github.com/ModernRelay/omnigraph/pull/1630),
[#1511](https://github.com/ModernRelay/omnigraph/pull/1511), [#1316](https://github.com/ModernRelay/omnigraph/pull/1316),
[#1624](https://github.com/ModernRelay/omnigraph/pull/1624), [#1590](https://github.com/ModernRelay/omnigraph/pull/1590),
[og-control-plane#282](https://github.com/ModernRelay/og-control-plane/issues/282) (private).
Clients: [`omnigraph-ts`](https://github.com/ModernRelay/omnigraph-ts), [`omnigraph-python`](https://github.com/ModernRelay/omnigraph-python),
[Studio](https://github.com/ModernRelay/omnigraph-studio) (#189, #190).
Prior art: [Stripe versions](https://docs.stripe.com/api-versions), [Stripe blog](https://stripe.com/blog/api-versioning),
[GitHub versions](https://docs.github.com/en/rest/about-the-rest-api/api-versions), [GitHub breaking changes](https://docs.github.com/en/rest/about-the-rest-api/breaking-changes),
[Kubernetes API versioning](https://kubernetes.io/docs/reference/using-api/#api-versioning), [deprecation policy](https://kubernetes.io/docs/reference/using-api/deprecation-policy/), [version skew](https://kubernetes.io/releases/version-skew-policy/),
[protobuf updating](https://protobuf.dev/programming-guides/proto3/#updating), [buf breaking rules](https://buf.build/docs/breaking/rules/),
[LSP initialize](https://microsoft.github.io/language-server-protocol/specifications/lsp/3.17/specification/#initialize),
[oasdiff breaking changes](https://github.com/Tufin/oasdiff/blob/main/docs/BREAKING-CHANGES.md), [AIP-180](https://google.aip.dev/180), [AIP-185](https://google.aip.dev/185), [AIP-126](https://google.aip.dev/126),
[Azure REST guidelines](https://github.com/microsoft/api-guidelines/blob/vNext/azure/Guidelines.md).
Evidence produced here: [`evidence/openapi-net-diff.py`](2026-12-02-declared-client-contract-openapi-net-diff.py), [`evidence/openapi-net-diff.out.txt`](2026-12-02-declared-client-contract-openapi-net-diff.out.txt).
