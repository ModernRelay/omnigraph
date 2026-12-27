# Stored-Query Registries

A **stored query** is a `.gq` query that the *server* loads, type-checks at startup, and exposes by name — without ever accepting ad-hoc query source from the client. It's how you publish a vetted, typed query surface to remote callers and MCP tools.

It is distinct from CLI `aliases:` (see [`aliases.md`](aliases.md)): an alias
is local client ergonomics; a stored query is a server-published,
policy-gated endpoint.

## Declaring stored queries (`cluster.yaml`)

Stored queries are declared in the cluster's `cluster.yaml` — every `query <name>` in the listed `.gq` files registers:

```yaml
graphs:
  <id>:
    schema: schema.pg
    queries: queries/            # discover every `query <name>` in queries/*.gq
```

`queries` also accepts an explicit file list (`[a.gq, b.gq]`) or a fine-grained `name: { file: … }` map.
An unparseable `.gq`, a query that does not type-check against the graph's desired schema, or a duplicate query name within one graph fails `cluster validate`. A relative `queries` path must stay inside the config
directory: a `..` segment fails with `config_path_escape`, and a symbolic link
on the path (or a symlinked discovered `.gq` file) fails with
`config_path_symlink`. `cluster apply` publishes them to the content-addressed catalog, and the `--target` server type-checks and serves every applied query. Every applied query is listed.

Registry files must contain only named `query` declarations: a statement
(`branch …`, `commit …`, `load csv`, `show`, `explain`) fails `lint`,
`cluster validate` and server registry loading, and a `set`/`reset` line,
which `lint` accepts, fails `cluster validate` and registry loading. A stored
query runs under the server's process defaults: the invoke body takes no
`settings` field, and `omnigraph query <name>` without `-e`/`--query` refuses
`--set`.

## CLI

```bash
omnigraph queries validate --target .             # all applied graphs
omnigraph queries validate --target . --graph dev # one graph
omnigraph queries list --target . --graph dev     # names and typed params
omnigraph queries list --target prod --graph dev --json # a server's GET /graphs/{graph_id}/queries body
```

- `cluster validate --config .` checks desired `.gq` sources before apply.
  `queries validate` instead audits the **applied** registry against each
  applied schema without restarting the server; it cannot see unapplied source
  edits. Registry drift or duplicate names quarantine the affected graph by
  default while healthy graphs serve; startup is fatal when no healthy graph
  remains or `--require-all-graphs` is set.
- At a local cluster root (`--target LOCAL_PATH`), both commands accept
  `--graph` to select one applied graph and fail on an unknown graph.
  `queries list` returns an empty list for a graph with no queries.
  The same query name can occur on multiple graphs. Each entry shows
  `[graph_id]` before its signature, even with `--graph`. In JSON, identify
  entries by the pair `graph_id` and `name`.
- `queries list` also takes a server or managed target,
  where `--graph` or the target's `default_graph` selects the graph and `--json`
  prints the route's body. Its parameters carry `kind` (`string`, `int`, `list`
  with `item_kind`, `vector` with `vector_dim`, ...). The root form uses GQ `type`.
- `queries` is distinct from `lint` — `lint` validates a single `.gq` file you point it at; `queries validate` validates the registry the server will actually serve.

## HTTP surface

| Route | Gate | Purpose |
|-------|------|---------|
| `GET /graphs/{graph_id}/queries` | `read` | Typed tool catalog of the served queries. Graph-wide (branch-independent; `read` authorized against `main`). |
| `POST /graphs/{graph_id}/queries/{query_name}` | `invoke_query` (+ `change` for a stored mutation, + `branch_create` when it names `from`) | Invoke a named query. The server supplies the `.gq` source. A stored mutation cannot target a `snapshot` (`400`). |

Send a JSON body with `expect_mutation` even for parameterless calls.
Use `false` for a read or `true` for a mutation, including conditional writes.
Missing or mismatched intent returns `400` before execution. The CLI and MCP
set this field from the verb. Optional inputs are `params` and either
`branch` (default `main`, also the write target) or `snapshot` (reads only).
A stored mutation also takes `from`, the branch a missing `branch` is created
from before the write; see [`changes.md`](changes.md).
Unknown fields, URL parameters and undeclared names inside `params`
return `400`. Omit a nullable parameter to bind null.
Branch/snapshot access stays enforced by the inner `read`/`change`
gate (`invoke_query` itself is graph-scoped, not branch-scoped). The
conditional form is `POST /graphs/{graph_id}/queries/{query_name}/if-graph-commit`; see
[`remote-ops.md`](remote-ops.md).

Stored reads share the [query result contract](queries.md#system-fields-and-result-values):
system identities use `@id`, bare node projections return objects, null fields
are omitted from JSON rows, and DateTime strings are UTC without a trailing
`Z`. A ranked stored read also carries the `ranking` object
([`search.md`](search.md#what-a-ranked-read-reports)). Check consumer expectations when upgrading the stored-query surface.

## Entity bindings

A stored query can link its inputs and outputs to node types, so a client can
feed a row of one stored read into a stored mutation without guessing from
names. Declare them after the parameter list, beside `@description`:

```gq
query open_tasks() @row_node("t.slug", "Task") {
    match { $t: Task  $t.done = false }
    return { $t.slug }
}
query close_task($slug: String) @param_node("slug", "Task") {
    update Task set { done: true } where slug = $slug
}
```

`@param_node(name, type)` names a declared parameter without the `$`;
`@row_node(column, type)` names a returned column as the result spells it (the
alias when aliased). Each takes two quoted strings, and a name is bound once
per annotation. They are checked wherever the query is (`lint`,
`cluster validate`, `queries validate`, registry load) and refused with `T63`
unless the parameter is a `String` (nullable allowed), the type is a node type
with one `String` `@key`, the column is that key of a variable bound to the
type, and the query is a read (a mutation binds parameters only). The catalog
(`GET /graphs/{graph_id}/queries`, the MCP `queries` tool, `queries list
--json`) carries them as `param_nodes` and `row_nodes`, maps from name to node
type, left out when empty; `queries list` prints them as `name -> Type`. They
describe only: execution, policy and identity never read them, and a client
must not write because a column is bound. Listing reads no schema.

## Policy gating (`invoke_query`)

- **`invoke_query`** is a per-graph Cedar action gating the whole stored-query invocation surface. Grant it like any other action (see [`server-policy.md`](server-policy.md)).
- **Stored mutations are double-gated:** the caller needs `invoke_query` to reach the query **and** `change` for the write. An actor with `invoke_query` but not `change` gets `403` on a stored mutation. A call that names `from` and a branch other than `main` also needs `branch_create` from it to that branch, whether or not the branch exists.
- **Deny == unknown:** for a caller *lacking* `invoke_query`, a denial and an unknown query name return the **same 404** (identical body) — the catalog can't be probed. A caller who *holds* `invoke_query` may still get a `403` from the inner gate for a query it can't `read`/`change`, so existence is visible to grant-holders by design.
- **Default-deny mode** (bearer tokens, no policy bundle) permits nothing
  (`read` only under the server's `OMNIGRAPH_ALLOW_READS_WITHOUT_POLICY=1`), so
  every `/graphs/{graph_id}/queries/{query_name}` call returns `404` until an
  `invoke_query` rule is configured.

## MCP exposure

Every applied query is listed in `GET /graphs/{graph_id}/queries`, which the
MCP `queries` tool returns whole (`mutation: true` marks a stored mutation).
MCP's `query` tool takes either a stored read's `name` (gated `invoke_query`,
then `read`) or GQ source in `query` (gated `read`, like `POST /query`), and
refuses a stored mutation. `mutate` runs a stored mutation when given its
`name` and no `query` (`invoke_query`, then `change`, plus `branch_create` when
the call names `from`), through the conditional
route when `if_graph_commit` is given. `/mcp` lists every tool whatever the
caller's policy; a denied call returns the route's refusal.
There is no per-query `mcp:` flag in cluster mode.

## Note on per-query authorization

The catalog is not Cedar-filtered per query: a caller with `read` but not
`invoke_query` can list a query it cannot invoke (invocation would 404).
The catalog is a discovery surface and `invoke_query` is the invocation gate.
