# ADR 0028: Stable schema identity and table incarnation

> **Decision record. Do not edit.** This page records a decision as it was
> made. It does not describe current behavior. To change the decision, propose
> a new RFC.

- **Proposed:** 2026-07-14, as RFC 0028
- **Outcome:** accepted and shipped. Later decisions changed details around it.
  RFC 0040 made the names of the system columns a property of each graph. ADR
  0067 removed the recovery files. Schema contract in the manifest moved the
  accepted schema from files into `__manifest`.

## Context

The ids of types and properties were hashes of their names. A rename therefore
changed the id and looked like a drop followed by an add. The opposite case was
also wrong: a type that was dropped and created again under the same name could
not be told apart from the old one.

Conflict checks, history, retention and merge all need to know whether two
things are the same thing. If each of them worked that out in its own way, the
answers would drift apart.

## Decision

- The accepted schema stored with the graph is the only source of ids. A `.pg`
  file contains none. No id is worked out from a name, a path, a position, a
  Lance version, a Lance field id or a branch.
- Each graph has its own identity domain. An id means something only inside its
  domain. Loading an export into a new graph creates a new domain and new ids.
- Types, properties and table incarnations take their numbers from one counter
  in the graph. A number in an accepted schema is never used again.
- New ids are given out in a fixed order that does not depend on the order of
  the source file. The same schema change to the same graph always produces the
  same ids.
- The type id says which declaration this is. The incarnation says which
  lifetime of its table this is. Today both are created together. They are
  separate so that a future change can replace a table and keep its type without
  a new format.
- A rename keeps the type id, the property ids, the incarnation, the table's
  path and its history.
- Only an explicit `@rename_from` is a rename. An exact match on the name is
  used first, and the hint is then ignored. A hint is refused if it names
  something that does not exist, crosses kinds or owners, or gives one old
  declaration to two new ones. In a new graph a hint has no effect.
- A drop followed by an add of the same name is a new thing with a new id. A
  type that is added again also gets a new incarnation and a new table.
- A node property that fulfils an interface has its own id, owned by the node,
  and a link to the interface property. One property can fulfil several
  interfaces.
- Table rows in `__manifest` and table paths use the type id and the
  incarnation. The name stored beside them is only a label.
- Opening a graph never creates ids. The source is compared with the accepted
  schema by its shape, which leaves the ids out.

## Alternatives

- **Longer hashes of the name.** They collide less often, but a rename still
  changes the id.
- **Lance field ids.** They identify a column inside one physical table. They do
  not identify a type, an interface, a table's lifetime or one property across
  tables.
- **A random id for each declaration.** Planning the same change twice would
  give different ids, and collisions would need a rule. One counter in each
  graph is simpler and exact.
- **Give a dropped name its old id when it is added again.** This needs a record
  of dropped names, and a way to tell a wanted return from an unrelated type
  with the same name.
- **Add ids to existing graphs in place.** The old ids were never reliable, and
  a converter with its own crash handling would have to be maintained. Old
  graphs were exported and loaded into a new one.

## Consequences

### Left out

- Using a copy of a graph's files as a second graph that accepts writes. Both
  copies would give the same next number to different declarations.
- Renaming interfaces, and moving a property from one type to another with its
  id.
