---
rfc: "0053"
title: "Offline data-token verification"
track: maintainer
status: accepted
implementation: complete
authors:
  - andrew
created: 2026-09-05
updated: 2026-12-04
discussion: https://github.com/ModernRelay/omnigraph/pull/633
supersedes: []
superseded_by: []
blocked_on: []
---

# RFC 0053: Offline data-token verification

> **RFC 0059 disposition:** [RFC 0059](0059-config-cli-coherency.md) replaces
> routing in Managed CLI data access. Historical: implicit folder selection,
> legacy selectors and graph-selection rules, and the issuer-selected data
> endpoint. Managed targets supply the binding and configured endpoint assertion.
> Current: offline credential verification, cluster/incarnation/principal checks,
> applied-policy authority, independent credential lifetime and local clearing,
> and bounded acquisition and requests. This accepts the replacement design;
> RFC 0059 continues to track implementation and qualification.

> The [identity and applied-policy extension](2026-09-09-identity-credentials-and-applied-policy.md#provider-native-access-and-standard-clients)
> defines identity-only credentials, automatic acquisition and an offline OAuth
> resource profile. Native signed data credentials use version 2 only.

## Summary

Accept bounded, short-lived ES256 data credentials at the existing HTTP
boundary. An operator supplies public trust at boot; the server verifies every
credential offline, derives its actor from the authenticated principal, and
requires the existing applied Cedar policy to authorize every protected
operation. An issuer cannot use this credential to bypass that policy.

The contract is generic OSS behavior. No managed-service library, network
discovery, token database, engine fork, or graph-storage format is introduced.

## Motivation

The server currently authenticates configured static bearer tokens. Managed
login establishes a different credential for the control service, which must
never be forwarded to graph endpoints. Short-lived data credentials let an
authorized caller query and mutate an existing cluster while serving remains
independent of the issuer's availability.

Identity, expiry, trust custody, and root binding are public
security contracts. They require a decision before implementation rather than
an incidental alternative authentication branch.

## User and operational behavior

An operator starts the cluster server with public trust:

```sh
omnigraph-server --cluster s3://customer/root --data-token-trust trust.json
```

The flag is optional. Without it, existing static-token, policy, and explicit
unauthenticated behavior is unchanged. With it, protected routes require a
credential even when no static tokens are configured. Public health, readiness,
and OpenAPI endpoints retain their current behavior.

Malformed, expired, wrongly scoped, or untrusted credentials never become
anonymous requests. Authentication failures are 401; action/graph denials are
403, except existing resource-hiding conventions such as stored-query denials
remaining indistinguishable from missing queries. Denial occurs before graph
lookup or effect wherever that contract applies.

Token validity is checked at request admission. Expiry does not cancel an
already admitted mutation or stream. Applied policy changes govern subsequent
protected operations with the same token. Login-session revocation can prevent
future issuance; an issued identity remains authenticated until its expiry or
the serving process restarts with trust that excludes its signing key. There
is no immediate online revocation promise.

## Design

### Signed credential

The credential is a compact JWT of at most 8,192 bytes. Its protected header is
exactly `alg: ES256`, `typ: JWT`, and `kid`, with no duplicate or unknown fields.
The signature uses JOSE's fixed-width P-256 encoding; issuers using a signer
that returns ASN.1 DER must convert it before serialization. `kid` is the
64-character lowercase hexadecimal SHA-256 of the signing public key's SPKI
DER representation.

The version 2 claims are a JSON object with these fields, without duplicates
or unknown fields:

```json
{
  "version": 2,
  "iss": "https://control.example",
  "aud": "urn:omnigraph:data:cluster-1",
  "sub": "principal-id",
  "account_id": "account-1",
  "cluster_id": "cluster-1",
  "cluster_incarnation": "incarnation-1",
  "principal_kind": "human",
  "assurance": "verified_human",
  "iat": 1788612000,
  "exp": 1788612900,
  "jti": "token-id"
}
```

`iss` is the canonical control API origin, at most 2,048 bytes, without a trailing slash, userinfo,
path, query, or fragment. HTTPS is required except exact loopback HTTP origins
for local qualification. `aud` is the exact string
`urn:omnigraph:data:<cluster_id>`, not an array. The account, cluster id, and
cluster incarnation must all equal the operator's boot trust.

`sub` is the issuer's immutable local principal id, never an email or a caller
selected actor. The server derives the Cedar actor as `principal:<sub>`.
The only valid kind/assurance pairs are `human`/`verified_human` and
`automation`/`verified_workload`. Development, self-asserted, and impersonated
credentials cannot use this profile. Principal/account/cluster/incarnation
strings and `jti` contain 1–128 ASCII letters, digits, hyphens, or underscores.
The latter is provenance,
not a persisted replay ledger: data credentials are reusable until expiry.

`iat` and `exp` are integer Unix seconds. Lifetime `exp - iat` is 60–86,400
seconds inclusive. Admission requires `now < exp`, with zero expiry leeway,
and `iat <= now + 30`. A maximum-lifetime credential issued by a clock 30
seconds ahead can therefore have 86,430 seconds remaining at admission.
Time arithmetic is checked. Other temporal claims,
including `nbf`, are unsupported in this fixed version and refuse rather than
being silently ignored. The issuer may issue a shorter token than the caller
requests according to its current permissions and configured limit.

Credentials contain no grants, roles, actions, or policy membership. Those
fields and unsupported versions refuse the whole token; a version-1 token
cannot become a version-2 identity by removing its grants.

### Public trust and root binding

The trust file is machine-written JSON, read once at boot, at most 64 KiB,
with no duplicate or unknown fields:

```json
{
  "version": 1,
  "canonical_root": "s3://customer/root",
  "account_id": "account-1",
  "cluster_id": "cluster-1",
  "cluster_incarnation": "incarnation-1",
  "issuer": "https://control.example",
  "audience": "urn:omnigraph:data:cluster-1",
  "keys": [{"kid": "<64 lowercase hex characters>", "public_key_pem": "<SPKI PEM>"}]
}
```

There are 1–4 unique keys. Each is a valid ECDSA P-256 public key and its
declared `kid` must match the SPKI digest. Identity and origin bounds match
the credential. An invalid file or any invalid key refuses startup; an
unknown request `kid` refuses without fetching anything.

`canonical_root` is nonempty and at most 4,096 bytes. Issuer and endpoint
origins are at most 2,048 bytes in addition to their containing object bounds.
The server compares `canonical_root` with the actual root selected by
`--cluster`. The Core's opt-in `RootBoundServingSnapshot` exposes the canonical
root alongside the legacy `ServingSnapshot`, from the same store and snapshot
resolution; it does not reparse configuration or reread mutable state for this
binding. Ordinary snapshot reads do not require that extra canonicalization.
Local file roots are canonical absolute paths encoded as file URIs. A
mismatched root refuses before graph engines
open. The server does not read or reinterpret a private managed identity
marker. The authority supplying trust owns verification of that identity and
the account/cluster/incarnation binding before deployment. In the managed
realization the operator uses its validated `Cluster.status.identity`; the
mount is provisioning authority, not independent evidence of storage identity.

Trust is immutable for the process lifetime. Rotation installs both old and
new public keys before the issuer starts using the new key. Keep an old key
installed for at least 86,430 seconds after its final issuance; retiring it
requires another controlled restart. A control-plane outage does not cause a
server-side call or change already loaded trust. Its offline bound is each
credential's actual remaining lifetime, bounded by 86,430 seconds including
the permitted issuance-clock skew. Expiry still has zero leeway.

### Authorization and compatibility

The bearer boundary produces an authenticated principal. The common Cedar
gate requires applied policy and an explicit permit; signed identities never
inherit the static-token no-policy read default. No policy entity is created
from a request or token. Policy bundles explicitly enroll `principal:<sub>`
through the ordinary cluster configuration and apply path.

| Existing route family | Required applied-policy checks |
|---|---|
| Query, snapshot, Blob GET/HEAD, schema/catalog, branch/commit/change-feed reads | `read` |
| Export and change-feed baseline | `export` |
| Mutate, conditional mutation, load | `change` |
| Stored query or mutation | `invoke_query`, then its inner `read` or `change` |
| Load creating a branch | `branch_create`, then `change` |
| Branch create/delete/merge | Corresponding `branch_*` action |
| Cluster schema/configuration deployment | Existing `schema_apply` and `config_manage` checks |
| Graph registry | Server `graph_list` |

Minimal graph discovery accepts every authenticated identity and carries no
policy grant. Merge's optional source deletion retains a separate policy
check: a successful merge can report denied deletion through
`branch_deleted: false` without falsely failing the durable merge.

Explicit static break-glass credentials may coexist. The existing exact
constant-time hash match runs first; a configured static credential retains
its actor mapping, including when it contains dots. An unmatched credential
then goes to the signed-token verifier. Verification failure never re-enters
static matching or becomes anonymous. Static credentials retain existing
Cedar/default-deny semantics.

### Managed CLI data access

The companion issuance API supplies a data endpoint and signed credential.
`omnigraph cluster token --managed --config DIR --ttl 1h` requests a version-2 identity
credential. TTL defaults to 3,600 seconds and must be 60–86,400 seconds.
Issuance adds no policy permissions. `--clear` instead
forgets the selected cluster's local data credential. Token command output is
metadata only, never the credential.

The CLI stores the result in a separate OS-keychain service under canonical
API origin plus cluster id. The entry contains the endpoint, credential,
expiry, key id, and cluster incarnation and is validated before use. It is separate
from the control-plane session, so ordinary data requests need no API call.
Control-plane logout remains unchanged; an issued data credential survives
until expiry or trust retirement, and local clearing is not server revocation.
Automation may use the explicit origin-bound control credential to mint into
the same keychain; unattended raw-token consumers use the issuance API.

Only implicitly addressed `query`, `mutate`, `load`, `commit list`, and
`commit show`, plus `graphs list`, consult managed context in the exact current directory. An
explicit `--server`, `--profile`, `--store`, or `--cluster` retains ordinary
addressing and command-applicability validation, without reading that context;
a positional load/commit-list URI or `commit show --uri` does the same. Every other
graph, storage, alias, or local command retains its existing handler. This does
not add managed transport support to those commands. Global `--direct` bypasses
context as before, including for cluster commands.

For these implicit data commands, absent context leaves ordinary resolution
unchanged; malformed context refuses. Valid context plus a nonempty
`OMNIGRAPH_PROFILE` or an operator `defaults.server`/`defaults.store` target
refuses with `managed_target_ambiguous` before keychain access or requests.
Even a matching-looking URL is insufficient to equate the two authentication
paths. Select the intended ordinary target explicitly, use `--direct` for
ordinary ambient resolution, or clear the competing ambient target to use
the managed folder. Merely defining profiles, presentation defaults, or a
direct actor preference does not select a target.

An unambiguous graph operation requires explicit `--graph`, rejects explicit
`--as`, and uses the separately cached data endpoint/credential; discovery
requires no graph. Missing or expired identity credentials may be acquired
before the operation. Unsupported or malformed caches refuse. No refusal
falls through to static credentials, a profile, or direct storage. Ordinary
token settings never supply managed authority. Managed reads refuse redirects and have a 30-second
deadline and 8 MiB response bound. Managed `mutate`, including ad-hoc
mutations, stored mutation invocations and branch-write statements, uses
the same 30-second request deadline with a 10-second connection bound
and the same 8 MiB response bound. Managed `commit list` and `commit show`
use the cached identity, applied `read` policy, and existing native commit
protocol, with the read deadline and response bound. They permit exact graph
lineage inspection after an uncertain write without exposing a data
credential or opening storage directly. Managed `load` uses the existing
authenticated NDJSON endpoint with `change` authority, additionally requiring
`branch_create` when it creates the target branch; the server owns Cedar
authorization, branch creation and graph publication. One managed load accepts at most
32 MiB of UTF-8 input, retains the 8 MiB response bound, and uses a 300-second
request deadline with a 10-second connection bound. The existing engine's keyed
table row and parsed-byte limits remain unchanged. A complete native HTTP 408
with code `request_timeout` and disposition `none/retry` proves that the
server refused the body before admission. Within the original deadline the
CLI may resend the same captured request twice, with backoff and any valid
`Retry-After`. An interrupted response, ambiguous refusal or unverified
receipt requires reconciliation of the target branch before another write.
Ordinary direct and profile-based loading keep their existing transport.
Cluster control dispatch and token issuance retain their existing scope
requirements. New named managed connections are a separate change.

## Invariants

Invariant 10 keeps actor identity at the authenticated server boundary and
retains every engine policy check. Invariant 11 bounds token parsing, trust,
key search, and time. Invariant 12 adds no authoritative token
database or mutable cache. Graph publication, accepted snapshots, recovery,
and direct-engine policy behavior are unchanged. No Lance-shaped behavior is
changed or relied on, and no Lance documentation domain applies to this HTTP
authentication work. No deny-list exception is requested.

## Compatibility and reversibility

Existing deployments without trust are unchanged. New credentials do not work
on old servers; they cannot degrade into static credentials. Version-1 restricted tokens, their public data types, and CLI `--actions` are
removed. Old caches refuse without replacement; `cluster token --managed` explicitly
obtains a current credential. Removing the trust flag disables signed credentials deliberately. The trust supplier must
not leave a token-only deployment in unauthenticated mode after rollback.
No graph storage, ledger, manifest, policy-file, or managed-marker format
changes. The public API gains authentication semantics, not a new graph route.

The public `ServerConfig`, `ServingSnapshot`, and `ResolvedActor` retain their
pre-data-token field shapes, including literal construction and exhaustive
destructuring. Managed embedders use additive root-bound snapshot and server
boot entry points. `ResolvedActor` is an identity projection; an opaque
`AuthenticatedActor` retains verified identity claims through authorization. The existing verifier's identity-only return remains
available; server middleware uses its authenticated-result counterpart.
Constructing a public identity, including a signed-looking scope, cannot
manufacture authenticated request authority. Callers that adopted the interim
root/trust fields migrate to the additive managed APIs described in the
[developer guide](../dev/control-plane.md#public-embedding-apis).

## Alternatives

- Online introspection or JWKS fetching adds a serving dependency and cannot
  preserve the required offline contract.
- Putting credentials in each graph's static-token store adds rotation and
  expiry state when signed credentials already bind identity and lifetime.
- Treating a signature as complete authorization bypasses Cedar and would
  grant actions or branches the graph owner never allowed.
- Importing private managed identity formats into the server couples OSS
  serving to a specific provisioning implementation; explicit boot trust
  keeps that authority outside the data plane.

## Evidence and tests

Historical version-1 qualification: the existing `auth_policy`, `multi_graph`, `stored_queries`, `boot_settings`,
`data_routes`, and `openapi` owners plus server unit tests passed 359 checks.
The eight verifier cases cover the issuer's shared golden signature,
tampering, wrong algorithms/keys/bindings, duplicate and oversized fields,
invalid curves, key fingerprints, exact time boundaries, unsupported versions,
and kind/assurance mismatches. A focused Core regression verifies that directory
and storage-URI snapshots report the same canonical root and state CAS.

That historical qualification proved the grant ceiling despite permissive Cedar policy,
Cedar denial despite a valid credential, actor-header spoofing failure,
stored-read/write double gating, cross-graph and registry isolation, and
unchanged static/unauthenticated behavior. Denied mutations leave the published
graph head unchanged. Boot coverage includes refusal before recovery opens a
graph, trust without static credentials, invalid trust, and overlapping keys.
The CLI passed 99 unit and 133 process tests; strict lint and documentation
checks passed for the implemented server and client surfaces.

Historical provider/KMS interoperability checks covered valid reads, expired
and mismatched credentials, grant ceilings, missing policy membership, and
CLI reads and writes while the issuer was unavailable. They covered one
cluster and one human principal, not a general deployment qualification.
Backup/restore, distributed writer fencing and tenant-isolation qualification
remain outside this RFC.

## Rollout

Record this public contract before code.
Implement and qualify the offline verifier, then deploy prepared trust and
policy to an existing cluster. Only then enable issuance and client access.
Keep a deliberate static break-glass path during the controlled transition.
User docs and release notes describe the flag, identity and policy boundary,
expiry, and controlled key rotation. New engine or storage behavior is out of
scope, as are full cloud provisioning, online refresh, and dynamic discovery.

## Unresolved questions

None for the bounded wire and authorization contract. Implementation and
qualification remain separate from acceptance.

## Decision log

2026-12-04: The managed CLI data-access rule that every load timeout requires
reconciliation now permits two retries within the original deadline when an
unambiguous native HTTP 408 confirms that admission never ran. A lost or
ambiguous reply still requires the caller to reconcile the branch.

2026-10-05: The maintainer requested removal of compatibility interfaces.
Native verification and CLI issuance now accept only version-2 identities;
unsupported caches/tokens refuse, and replacement remains explicit. This
amends the Summary sentence about intersecting grants; the Signed credential
version, claims example and grant-list rules; the Authorization paragraphs,
route table and filtered-registry rule; the Managed CLI `--actions`, cache,
local grant checks and load authorization sentences; and Compatibility's
retained version-1 types and selected-graph clauses. Earlier version-1 evidence
is labeled historical. Current verifier, cache, policy and route owners test
version-1 refusal and preserve identity binding and applied-policy checks;
this entry does not claim a completed qualification run.

2026-09-08: Managed queries and mutations use a bounded 30-second request
deadline. Loads retain their separate 300-second deadline. The 10-second
connection deadline, response limit, redirect refusal and disabled automatic
retries remain unchanged.
Managed commit list/show reads use cached `read` authority so callers can
inspect native lineage when a write response is lost. This adds no new
protocol, token export or automatic write reconciliation.

2026-09-07: Extended managed CLI routing to implicit `load`, preserving explicit
ordinary targets and the compatibility repair's ambiguity rules. The existing
authenticated NDJSON protocol, graph publication, and server policy owners are
unchanged. This adds a 32 MiB input bound and a separate 300-second load deadline
while retaining the 8 MiB response bound and requiring branch creation authority
for `--from`. Transport and authorization tests cover the CLI-to-server
contract; engine publication and recovery semantics remain unchanged.

2026-09-06: The compatibility repair restores the three public struct shapes
and isolates canonical-root validation in opt-in managed boot. This replaces
the Boot trust sentence naming `ServingSnapshot.canonical_root`; root binding
still comes from the same opened store and must validate before graph open.
An opaque authenticated-request value preserves signed authorization ceilings
while the public actor remains constructible. Existing CLI trust flags and
wire contracts remain unchanged; the additive APIs replace interim field-based
embedding without claiming compatibility with both conflicting literal shapes.

2026-09-06: Authorized a bounded compatibility repair independently of the
broader configuration/CLI proposal. This amendment replaces the CLI paragraph
that refused other data verbs and explicit ordinary selectors in managed
folders, and the sentence that ignored inherited profiles. Context now gates
only implicit query/mutate; competing ambient targets refuse before credential
access rather than silently selecting either destination. Existing unambiguous
managed access, offline verification, action grants and no-fallback guarantees
remain. Implementation and regression evidence for this correction must be
reported separately from the earlier interoperability qualification.

2026-09-05: Recorded the bounded offline verifier before implementation,
following the existing server policy/action audit. Managed root identity is
validated by the trust supplier; the OSS server binds that supplied trust to
the actual resolved serving root and does not import private marker formats.

2026-09-05: Accepted by the maintainer for implementation with the explicit
wire bounds, static-first exact credential matching, required Cedar permit,
and same-snapshot canonical root accessor. Issuer implementations own issuance,
admission, signing-key custody and preparation of public trust. Qualification
remains required before claiming the implementation complete.

2026-09-05: Retained the existing server graph-id grammar and reserved names.
This replaces the proposed 512-byte graph-id bound; the grant-count bound
remains 64. Managed issuance uses the intersection with Core configuration
identifiers rather than changing the independent server routing contract.

2026-09-05: Completed the bounded server and CLI implementation after the
focused regressions and provider/KMS interoperability checks above. Existing
engine and storage behavior was preserved. The
later CLI diagnostic-redaction fix is covered by its focused regression and
does not change the successfully qualified data path.

2026-10-06: Managed CLI data access and Compatibility replace the token command
spelling with `cluster token --managed`, using the explicit service mode from
[RFC 0052](0052-managed-control-plane-cli.md).
Credential format, acquisition and authorization are unchanged.
