# HTTP contract history

**Audience:** operators and client maintainers
**Authority:** the envelope version and the server declaration; the admission
rules are in [the server guide](server.md#http-contract)

## Envelope versions 0 and 1 (release 0.18)

Before 0.18 the `Omnigraph-Http-Api` header carried a dotted value that tracked
the release minor. Release 0.18 introduces `Omnigraph-Api`, a small integer
**envelope version** decoupled from release numbers, and keeps the old header as
**envelope 0** for a deprecation window. Clients send `1`; servers admit `0` and
`1` and answer in the one the request named. The first transition is an
ordinary deprecation, not a reset.

The envelope covers only what every request depends on: headers,
authentication, the error shape and framing. Envelope 0 promises exactly that
and nothing more. The 0.15 to 0.17.1 releases shipped breaking *behaviour*
changes under the value `0.14`, which never promised them, so a client that
needs a behaviour asks for it by name (below) rather than inferring it from a
version.

## The request carries what it relies on

A server refuses what it does not understand **before any effect**, so a client
never has to read anything first:

| The request says | Header | The server |
|---|---|---|
| the envelope version it was built for | `Omnigraph-Api: 1` (or `Omnigraph-Http-Api: 0.14` for envelope 0) | answers in it, or refuses with its range |
| the GQ language of its query text | `Omnigraph-Gq: 2` (absent means GQ 2) | compiles it, or refuses with its range |
| a behaviour it relies on that changes nothing in the request's shape | `Omnigraph-Require: name, name` | refuses an unknown name |
| anything else it relies on | a new field, parameter or route | refuses an unknown field or parameter |

The refusal is 400 `api_contract_mismatch` with `api_contract: {min, max,
deprecated}` and, for requirements, `unknown_requirements`. It never echoes the
received value. A server only adds: clients ignore unknown response fields and
treat an unknown enum value or error code as unknown, keeping the raw value.
The server rejects unknown request fields and query parameters.

A behaviour change is either requested by name (the old behaviour stays the
default) or the integer moves. A requirement name is never reused, and removing
one is an envelope bump. `Omnigraph-Require` is safe only because every server
from envelope 1 on checks it: a server before envelope 1 refuses an envelope-1
request outright.

## Discovery

`GET /healthz` lists what a build understands: `api` (`min`, `max`,
`deprecated`), `gq` (`min`, `max`), `internal_schema` (`writes`, and `serves` as
`[lowest, highest]`) and `requirements` (sorted names). It is for interfaces
that grey out features; no request depends on having read it, and the CLI does
not probe before it sends. A probe that names no envelope is answered in the
highest version and, while envelope 0 is served, in the legacy header too.

A removal is announced by listing the version in `api.deprecated` for at least
two released minors and 60 days before `min` rises.

Breaking changes since 0.14 that this value declares:

- Servers and CLI: a graph without a policy denies reads
  (c8dcb315), a bearer-tokens file other accounts can write
  is refused (#1324), the `principal:` actor prefix is reserved for signed
  identities (#1323), request settings are capped at the server's budgets
  (#1327), the server claims `main` under the cluster admission (#1593), and
  `/graphs` discovery changed in #1544 and was restored in #1562.
- CLI: direct writes to a cluster graph obey its applied policy and need `--as`
  (#1423), `omnigraph repair` is removed (#1372), organization role sets are
  explicit (#1200, #1179), and `bench` interleaves `--at` refs (#1439).
- Cluster and storage: control writes are fenced by admission (#1592), each
  managed graph creation gets its own storage root (#1596), branch ref files
  moved into `main`'s catalog (#1504), an `s3://` root Lance spells another way
  is refused (#1556), and Windows local roots are spelled plainly (#1603).
- Engine and schema: `optimize` is bounded and reports each table (#1275),
  `@card` minimums are enforced for every written source node (#1212), and a
  body-level `@unique` on a list or vector property is refused (#1306).
- MCP: one query tool, every tool listed under policy (#1207), and a read
  budget for results (#1526).
- Logs: an unknown publication's graph commit is its own field (#1124).

Upgrade the CLI, server, Studio, `omnigraph-ts` and `omnigraph-python`
together.

## Failures a client reports

| What happened | Effects | Reported as |
|---|---|---|
| The server understood the request's envelope, language and requirements and refused for another reason | per that refusal | the server's own error |
| The server refused the request's envelope, language or a requirement | none: refused before any work | 400 `api_contract_mismatch` with the server's range |
| The server answered only in the legacy header (it predates envelope 1) | none: it refused before any work | `api_contract_mismatch` naming the server as older |
| The response carries no envelope header | unknown | `api_contract_mismatch`, effects unknown |
| A write was sent and its response was lost | unknown | a transport failure with effects unknown; settle it from history, never resend |

The last row is a transport and idempotency case, not a versioning one; see
[recovery](../../dev/recovery.md).
