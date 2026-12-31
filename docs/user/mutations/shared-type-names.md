# Node and edge types that share a name

A node type and an edge type may have the same name. A mutation on such a name
says which one it means: write `node:` or `edge:` before the name, as
[`load csv`](index.md#csv-loading) does.

```gq
query link($from: String, $to: String) {
  insert edge:Link { from: $from, to: $to }
}

query relabel($slug: String, $label: String) {
  update node:Link set { label: $label } where slug = $slug
}
```

`insert`, `upsert`, `replace`, `update` and `delete` take the prefix. A name
that only one of the two declares needs none: mutations on every other type
stay as they are, and the prefix is accepted there too.

## A bare shared name is refused

Without the prefix, a name that both declare is refused when the mutation is
checked, before any statement runs:

```text
T62: type `Link` is both a node type and an edge type; write `node:Link` or `edge:Link`
```

One such statement refuses the whole mutation. A prefixed name is looked up
among the types of that kind only: `edge:Tag` is `T4` when `Tag` is only a node
type, and `node:Follows` is `T1` when `Follows` is only an edge type. The
statement then follows the rules of its kind: an edge cannot be updated
(`T16`), and `upsert` and `replace` need a key (`T60`).

Reads need no prefix. A binding names a node type (`$x: Link`) and a traversal
names an edge in lowercase (`$x link $y`).

## Before you upgrade

Earlier releases ran a bare shared name on the node type without saying so. An
`insert` with `from` and `to` wrote a node when the node type declared those
properties and was refused with `T11` otherwise. A `delete` ran on nodes and
could not reach the edges.

Only a schema that declares one name as both a node type and an edge type is
affected. The two spellings do not overlap: an earlier release does not parse
the prefix, and this one refuses the bare name. So no earlier release accepts
the corrected query, and it is deployed in the same step as the binaries.

Follow [stored queries a new release refuses](../operations/upgrade.md#stored-queries-a-new-release-refuses).
Its check reports each bare shared name as `T62`. Write `node:Name` or
`edge:Name` in each reported statement.
