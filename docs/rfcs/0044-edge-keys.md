# RFC 0044: Edge keys: derived edge identity

> **Archived. Do not edit.** This page records what was decided and why, at the
> time it was decided. It does not describe current behavior. To change the
> decision, propose a new RFC. The full text is in this file's Git history.

**Outcome:** accepted and shipped. It closed issue #583.

## Problem

Two branches that each inserted the same edge merged into two stored rows for
one relationship. Every edge insert received a new random id, and a merge
matches rows by id, so it saw two unrelated inserts and kept both. Nothing
failed. Ordinary traversals hid the second row, while counts, aggregates,
bound-edge traversals and exports included it.

Nodes did not have this problem: `@key` derives a node's id from its declared
key. Edges had no way to declare identity, because the schema refused `@key` on
an edge type.

## Decision

- An edge type may declare one `@key`, in the body of the type. The key must
  include both endpoints and may add scalar properties, so edges between
  different pairs of nodes can never share an id.
- The id is a pure function of the key. It uses the encoding node keys already
  use, with the endpoints first and the other members ordered by their stable
  property identity, so renaming a property does not change an id.
- The key is the only source of the id, on every way in. A load that supplies a
  different id is refused.
- A keyed edge follows the rules of a keyed node for insert, load and merge.
  Identical rows on two branches become one row. Rows that differ are a
  `divergent_insert` conflict. The merge itself needed no change.
- An edge type without a key keeps its behavior: random ids, parallel edges
  allowed, and both rows kept by a merge.
- A key can be declared only when the edge type is created. Adding, changing or
  removing one later is refused, because it would rewrite the id of every
  stored edge.
- A schema with an edge key is marked so that an older binary refuses the graph.
  Such a binary would otherwise write random ids into a keyed table.
- The storage format does not change: a derived id is an ordinary id.

The guarantee is only as strong as the identity of the endpoints. If the
endpoint type has no key, nodes created separately on two branches are different
nodes, and edges to them stay different edges.

## Rejected

- **Document `@unique(src, dst)` and stop.** It only refuses the merge, so a
  person must resolve a case where both sides agree. It also costs a lookup on
  every write and merge, and the unsafe form stays the default.
- **Collapse identical edges during a merge, with no declaration.** This guesses
  what the user meant. Two identical parallel edges can be real data, and the
  merge would be stricter than the same two inserts on one branch.
- **Remove duplicates in a pass after the merge.** Counts are wrong until the
  pass runs, and it repairs a state the write path can prevent.
- **Hash the key into the id.** This would hide key values and bound the length,
  but node keys already use plain text and one encoding everywhere is simpler.
  The accepted cost is that key values appear in ids, and so in conflict
  reports, logs and exports.
- **Key every edge type by its endpoints by default.** Deferred, not refused. It
  is the safest default and the largest break: every graph with parallel edges
  would have to opt out.

## Left out

- Adding a key to an edge type that already holds edges. That needs a migration
  that rewrites ids.
