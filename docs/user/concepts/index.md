# Concepts

Omnigraph is a typed property-graph database. A graph contains **nodes**,
**edges**, and a schema that defines their properties and constraints. The same
graph can be queried with structured graph patterns, full-text search, and
vector search.

## Graph model

- A **node type** describes an entity such as `Person` or `Document`.
- An **edge type** connects two node types, such as `WorksAt: Person -> Company`.
- A **property** has a declared type and can be nullable.
- Constraints such as keys, uniqueness, ranges, and edge cardinality are checked
  on every write path, for every node and edge the write changes and every node
  whose edges it changes (see
  [edge cardinality](../schema/index.md#edge-cardinality)).

Schemas use the [`.pg` language](../schema/index.md). Reads and mutations use the
[`.gq` language](../queries/index.md).

## Consistency

Every query reads one consistent snapshot of the whole graph. A concurrent
write cannot become visible halfway through a query.

A mutation or load publishes its data in one graph commit or none. If you lose
the response, the commit may already be visible. Check the target branch before
retrying. [Unknown publications](../operations/storage-failures.md#unknown-publications)

[Branches](../branching/index.md) provide isolated, durable workspaces for
multi-step changes. Each change on a branch is still its own commit; merging the
branch makes the combined result visible on the target in one atomic step.

## History

Commits form a graph-wide history. You can:

- inspect commits and their actors;
- read a branch head or an earlier commit;
- compare two points in history;
- merge branches with entity-level conflict reporting.

History remains available until destructive cleanup removes the storage
versions it needs. Live branches can retain older versions, so delete branches
you no longer need.

## Storage and indexes

A graph is stored at one local, S3, or Azure Blob root. A Google Cloud Storage
root is a preview, through the embedded Rust API only. That root is the graph's
consistency and history boundary; cross-graph transactions are not supported.
See [storage](storage.md) for supported URI forms and backend configuration.

Queries can scan rows that an index does not yet cover. An incompatible
full-text index requires a rebuild before search can use it. Run
`omnigraph index status` to see coverage and the next action for each index.
[Index status](../operations/index-status.md)

## Access paths

The embedded engine, CLI, and HTTP server share the same graph semantics. The
server adds bearer authentication and Cedar authorization; direct storage
access does not pass through server authentication.

- [Quickstart](../quickstart.md)
- [CLI guide](../cli/index.md)
- [HTTP server](../operations/server.md)
- [Clusters](../clusters/index.md)
