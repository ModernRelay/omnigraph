# HTTP contract history

**Audience:** operators and client maintainers
**Authority:** what each `Omnigraph-Http-Api` value declares; the admission
rules are in [the server guide](server.md#http-contract)

## Contract 0.18

Contract 0.18 is a one-time **baseline reset**, the fixed transition `0.14` to
`0.18`, shipped with the first server declaration (below). It is not a shape
break. For the elements that existed at `0.14`, the net `openapi.json` shape
between `0.14` and 0.17.1 only grew: nothing was removed, retyped or newly
required. The 0.15 to 0.17.1 releases still shipped breaking *behaviour*
changes under the value `0.14`, so a `0.14` peer cannot be told from any of
those builds. 0.18 makes every client built before the declaration refuse
rather than run unverified. It does not wait for the GQ 3 language, which is
declared as `gq_language`.

The reset is a coordinated cutover with no overlap: a server that speaks 0.18
refuses a `0.14` client, and the reverse. Upgrade the clients first or
together, as the notes below say, and do not run old and new servers behind one
route; see [Deployment](#deployment).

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

Upgrade the CLI, server, Studio, `omnigraph-ts` and `omnigraph-python` together.

## The server declaration

A server declares what it speaks; a client decides whether it can use it. The
declaration is one table in `omnigraph-api-types` (`compat.rs`). `GET /healthz`,
`omnigraph version --json`, the response header and the header enum in
`openapi.json` derive from it. It describes the build, never its configuration.

| Field | Meaning |
|---|---|
| `http_contract` | The contract this build speaks and stamps on every response. |
| `http_accepts` | The contracts a protected request may name. Today one element; the server admits exactly. |
| `gq_language` | The GQ language this build compiles. Absent means GQ 2. |
| `internal_schema` | `writes`, and `serves` as `[lowest, highest]`: the storage stamps. |
| `capabilities` | Sorted names of client-visible rules the build holds. |

A client checks two things, both as set membership: its contract is in
`http_accepts`, and every capability it requires is in `capabilities`. It never
compares version strings. When the first fails it raises one error that names
both sides and the side to upgrade. The refusing server's 400
`api_contract_mismatch` body carries `api_contract: {served, accepts}`; it never
echoes the received value.

A capability's name states a rule and never changes meaning. An incompatible
change removes the name and adds another, so removal is the signal a client
that required it refuses on. The contract identifier moves only for a shape
break CI classifies, or for the 0.18 reset; see
[Compatibility declaration](../../dev/ci.md#compatibility-declaration).

## Failures a client reports

A client names one of four distinct cases, never one generic error:

| Case | Effects | Source |
|---|---|---|
| Discovery failed (`kind: discovery_failed`) | The data request was not sent. | The CLI, from the probe. |
| Refused (400 `api_contract_mismatch` with `api_contract`) | None: the server refused before graph work. | The server's own body. |
| Unknown outcome (`kind: unknown_outcome`) | Unknown: the response after dispatch carried no trustworthy contract. A write is settled from history, never resent. | The CLI. |
| Missing capability (`kind: missing_capabilities`) | None: the request was not sent. | The CLI, from the declaration. |

`direction` (`client_older`, `client_newer`) exists only when the client's
contracts and the server's accepted set are wholly ordered; otherwise it is
`unknown` and the advice comes from the accepted contracts.

## Deployment

A client reads the declaration from one request and sends the next to a server.
Those two must reach the same compatibility profile. Route a client by build:
during a rollout or a rollback, do not serve one client route from replicas
that declare different capabilities or accept different contracts. An
operation that depends on a capability (today `--as` on a served write, which
needs `http.if_actor_header`) reads the declaration before every request; the
server does not check capabilities on requests. A rollback after new-format
writes is a separate storage operation; see
[upgrade](upgrade.md).
