# Node and edge types that share a name

When both a node type and an edge type are named `Link`, write
`node:Link` or `edge:Link` in `insert`, `upsert` and `replace`. The same
prefixes work for unambiguous names but are optional there. As in
[`load csv`](index.md#csv-loading), a prefix selects only that namespace.
An unknown node type gives `T1` and an unknown edge type gives `T4`.

```gq
query link($from: String, $to: String) {
  insert edge:Link { @src: $from, @dst: $to }
}
```

The compiler resolves the name before it checks the assignments. Even an
insert with both endpoints needs the prefix on a shared name. One ambiguous
statement refuses the whole mutation before any statement runs.

```text
T62: type `Link` is both a node type and an edge type; write `node:Link` or `edge:Link`
```

### Targeting a bound variable

`update` and `delete` take a variable. On a shared name, `$x: Link` binds a
node. Bind the edge in a traversal, where `$e:link` is the edge between
the two nodes. These queries assume the edge connects two `Link` nodes.

```gq
query relabel($slug: String, $label: String) {
  match { $x: Link, $x.slug = $slug }
  update $x set { label: $label }
}

query unlink($slug: String) {
  match { $x: Link, $y: Link, $x $e:link $y, $x.slug = $slug }
  delete $e
}
```

## Before you upgrade

Older binaries could silently choose the node. In particular, `from` and
`to` may be real node properties. Verify the intended target before editing.

1. With the new CLI, run `omnigraph queries validate --target <cluster-root>`
   for stored queries. Check other `.gq` files with `omnigraph lint`.
2. Keep existing prefixes on inserts, upserts and replacements. Add a prefix
   for each `T62`. For an edge, change `from:` and `to:` to `@src:` and `@dst:`.
3. Rewrite each old `update … where` or `delete … where` as a match over the
   intended kind. In particular, translating `delete edge:Link` to a delete
   over `$x: Link` would delete nodes. Lint leaves the choice to you
   for both `delete edge:Link` and a bare `delete Link` on this schema.
   A single suggestion can move several statements, so one ambiguous
   target prevents that entire edit.
4. Validate the edited files and coordinate the stored query and binary
   upgrade. A graph with invalid stored queries is quarantined at startup.
   Startup fails when no healthy graph remains or `--require-all-graphs` is set.
