# HTTP contract history

**Audience:** operators and client maintainers
**Authority:** what each `Omnigraph-Http-Api` value declares; the admission
rules are in [the server guide](server.md#http-contract)

## Contract 0.18

Contract 0.18 is the first change of the header since 0.14. The 0.15 to 0.17.1
releases and the work after them shipped breaking changes while the header still
read `0.14`, so a `0.14` peer cannot be told from any of those builds and 0.18
refuses it. The value follows the release minor: it ships with 0.18 together
with the GQ 3 query language, so clients meet one break.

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
