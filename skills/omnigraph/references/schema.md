# Schema Authoring & Evolution

## Contents
- Authoring (.pg files)
- Evolution (schema plan/apply)
- Supported types
- Decorators (quick reference)
- Interfaces
- Design principles
- Schema evolution in cluster mode

How to write and evolve `.pg` schemas in Omnigraph.

## Authoring (.pg files)

### Use `//` for comments

Not `#`. The compiler rejects `#` with a parse error that looks like:

```
parse error: expected schema_file
```

### Enums are inline, not standalone

The compiler does **not** accept top-level `enum Foo { ... }` blocks. Put the values inline on the property:

```pg fragment
kind: enum(product, technology, framework, concept, ops) @index
```

If the same enum appears on multiple nodes, duplicate it inline — there's no shared enum type.

### Lists contain scalars only

`[String]` and `[I32]` are fine. `[Category]` (a list of enum values) is **not** supported. Use `[String]` with query-side filtering, or use a single-valued enum property if one value is enough.

### `@embed` takes a source and optional model

```pg fragment
embedding: Vector(1536) @embed(text, model: "openai/text-embedding-3-large") @index
```

The source property is a bare name, `@embed(text)`; the quoted form
`@embed("text")` is refused when a schema is applied (a schema already
accepted with it still opens). Omit `model: …` when the embedding provider
supplies the model.

The annotation does not generate vectors on mutation or load. Supply a required
target explicitly; nullable targets may remain null. See [`search.md`](search.md).

### System identity is separate from user properties

Use `@id`, `@src`, and `@dst` for system fields in queries. Edge constraints may
name `@src`/`@dst`; no constraint may name `@id` (identity is already the row
key). Name rules depend on the graph's vintage:

- **New graphs** store system fields as `__id`, `__src`, and `__dst`,
  and may declare ordinary properties named `id`, `src`, or `dst`. Every
  property name beginning `_` is reserved.
- **Legacy graphs** (spellings kept by `omnigraph upgrade`) retain physical
  `id`/`src`/`dst` and refuse `id` and `__id` on any type, `src`/`dst` and
  `__src`/`__dst` on edges, and Lance's virtual column names (`_rowid`,
  `_rowaddr`, …). Other `_` names are still accepted there, but they block
  `schema upgrade-system-columns`.
- **All vintages:** `from` and `to` are reserved edge property names (the earlier
  endpoint assignments; writes assign `@src` and `@dst`), and
  `_distance`/`_score` are refused as property names. An edge named `In`,
  `And`, `Or`, `Not`, `Is` or `Null` is refused at admission (its triple
  would be a reserved word); the fix renames it under `@rename_from`.

Inspect `system_columns` in `schema show --json` rather than inferring the
graph vintage from the binary. Writing bare `src` in an edge constraint on a
new graph fails at `init`/`schema plan` (offline `lint` does not catch it) with
`unknown property reference 'Knows.src'; the system field is '@src'`; respell
local `.pg` files after `schema upgrade-system-columns`.

### Edge constraints go inside a body block

`@unique(@src, @dst)` on an edge goes inside `{ }`, after `@card(...)`:

```pg
edge PartOfArtifact: Chunk -> InformationArtifact @card(1..1) {
    @unique(@src)
}
```

An edge may declare `@key(@src, @dst)` (plus additional non-null scalar
properties) to derive identity from that tuple. Both endpoints are required
key members. Declare it when creating the type: adding, removing, or changing
a key on an existing edge type is refused by the planner. A repeated key fails on `insert`.
Use `upsert` to edit the edge. Without a key, repeated endpoint pairs remain
distinct edges. The derived id orders `@src`, `@dst`, then scalar members in
catalog order (not declaration order), so omit `id` rather than building it by
hand. `update $k set { … }` changes an edge's properties; its endpoints and
key are its identity, which an `update` refuses (`T93`). The property-level
`@key` shorthand is refused on edge properties.

### Lint after every edit

```bash
omnigraph lint --schema schema.pg --query queries/signals.gq
```

This validates the schema **and** the queries against it. No running repo required. Wire it into a precommit hook.

## Evolution (schema plan/apply)

### Plan before apply — always

```bash
omnigraph schema plan --schema next.pg --target ./graph.omni --json
# inspect "supported": true|false and the step list
omnigraph schema apply --schema next.pg --target ./graph.omni
```

If `supported: false`, fix the source before applying. Plan is free; run it as often as needed.

A plan with no step is a no-op: its apply publishes nothing and the stored
schema text stays as it was, even when the new text differs (a comment, an
explicit `distance: l2`). A cluster applies such a text-only change of a
graph's schema file with no graph commit: `cluster plan` marks it
`text_only`, and `omnigraph schema show` still shows the stored source.

**One-way constructs.** A binary re-parses the stored schema on every open, so
once an apply stores one of these, every binary before the release that first
reads it (0.18.0 for each of these) refuses the whole graph
until a later apply stores none of them or a backup taken before the upgrade
is restored: an explicit `distance` on a Vector (`l2` included), `@index` on a
List property,
`@index(fulltext)` with or without options, an `analyzer` or a `scorer` in it.
A plan with a step (`schema plan`, `schema apply`, `cluster plan`) names each
one under `one_way_constructs` (`construct`, `first_release`, `type_name`,
`property`, `line`, `column`; no `property` for a whole declaration's
construct) with a `one_way_note` naming the latest `first_release`; a plan
with no step names none. Nothing gates
the apply. A later apply takes one back where the schema allows it:
`@index(fulltext, …)` respelled as a plain `@index`, a non-`l2` `distance`
omitted again, or the property dropped; `@index` on a List only by dropping the
property, and an explicit `l2` never by omitting it.

Plan/apply diagnostics may carry stable codes of the form **`OG-XXX-NNN`**. When
a code is present, match it rather than the free-form message text.

**Drops reclaim nothing at apply.** Dropping a property or type removes it from
the current schema; older commits still read the dropped data until
`omnigraph cleanup` stops retaining them. A dropped type is then gone, but a
dropped property's values also stay in the table's current data files until
`omnigraph optimize` (which works on `main`) rewrites the fragments holding
them. To erase a dropped property: run `optimize` after the drop, delete every
branch created from a commit before that optimize and every tag naming such a
commit (merging a branch releases nothing), then run `cleanup` with a
retention that excludes the commits before the optimize, for example
`--keep 1 --confirm`. No flag makes a drop destructive at apply. Re-adding a
dropped name starts a new property, so historical reads never see the old
values through it. A read at an earlier commit (`--snapshot <id>`) sees the
schema accepted there under current names: a property renamed since reads,
`return { $p }` holds only the properties that commit has, and naming one it
lacks (added since, or dropped and re-added) is `T6` naming the commit. The HTTP server has no `POST /graphs/{id}/schema/apply`
route; evolve a served graph through `cluster plan` and `cluster apply`.

### Apply is main-only

`omnigraph schema apply` rejects any non-`main` branches. Delete feature branches first (`branch merge … --delete-branch` or `branch delete`); a merge alone leaves the branch live. This is deliberate: schema changes don't go through review branches. They go straight to main via `plan` + `apply`.

### Rename, don't replace

Use `@rename_from(...)` on renames so the planner emits a rename step (preserves data), not a drop+add pair (loses data):

```pg
node Account @rename_from(User) {
    full_name: String @rename_from(name)
}
```

Works on node types, edge types, and properties.

### Required properties need a backfill plan

Adding a non-nullable property to an existing node or edge type is rejected as
unsupported. Pattern:

1. Add as optional: `new_prop: String?`
2. Apply
3. Backfill via a `mutate` or `load --mode replace`
4. Promote it: change `new_prop: String?` to `new_prop: String` and apply. The
   constraints section below says when that apply is refused.

### Enum widening is a supported apply

Adding variants to an `enum(...)` property is a metadata-only migration step:
`schema plan` shows `extend enum ...`, `apply` touches no table data, and new
variants are accepted immediately on every write surface. Narrowing, renaming
a variant, or converting enum <-> `String` still refuse (OG-MF-106) — those
remain rebuild territory. Value *order* never matters (values are normalized).

### Keep `@key` stable

Changing the key field is effectively a replace — it invalidates every external reference to the node. `schema plan` refuses adding, removing, or changing `@key` on an existing node or edge type; an identity change is an export/rebuild migration, not a casual field rename.

### Constraints: `@index` and a node's `@unique` are added in place

Adding `@index` is metadata only. Changing a full-text field's profile or
`scorer` also applies in place (`schema plan` shows `change full-text
analysis`): the apply replaces the property's index with an untrained one
for the new analysis and `omnigraph index build` then builds its postings.
Every query reads the field with its profile through the exact lexical scan,
never the index, so its rows follow the new analysis at once. Writing out
`analyzer: english_v1`, or removing it, changes no index. A rename keeps
the analysis and the index. Changing a vector's `distance` is in place too (`schema plan`
shows `change vector distance`) and writes no table: `distance` and `nearest`
answer from the exact scan with the new distance until `omnigraph index build`
(or `optimize`) replaces the index; stored zero vectors are not rechecked and
drop from a field that becomes `cosine`. Adding `@unique` to a node type, and making a
nullable property required (`T?` → `T`, node or edge), first read the stored
rows under the apply's locks: a live row holding a null (OG-MF-104) or two rows
sharing a key (OG-MF-108) refuse the apply and change nothing. To add a required
or unique property to a populated type, add it nullable, load its values, then
promote it. Promotion may be combined with a `@rename_from` of the same property.
A `@unique` naming a nullable property added in the same apply needs no row
check: every stored row holds a null there, and a key with a null part is exempt.

Adding another constraint (`@key`, `@range`, `@check`, an edge `@unique`)
to an existing type, removing a constraint from a property that stays,
changing edge endpoints, raising an edge's `@card` minimum or lowering its
maximum, and adding an edge type with a non-zero `@card` minimum from an
existing node type (OG-MF-107) are refused as unsupported. Widening a `@card`
range (`@card(1..1)` to `@card(0..1)`, or lifting the maximum) is metadata
only: a count that met the old range also meets the new one. Dropping a
property drops every constraint that names only dropped properties (its own
`@index`, `@unique`, `@range` or `@check`); a drop that would remove a `@key`,
or a constraint that also names a field that stays, is refused. In-place
migrations are additions of nullable properties and types, `@index` and node
`@unique` additions, full-text analyzer and scorer changes, vector distance
changes, nullable-to-required promotion, enum widening, `@card` widening,
renames, and drops; any other tightening means a rebuild.

### `schema apply` blocks writes while running

No concurrent mutations during an apply. Plan for a short read-only window.

## Supported Types

- **Scalars:** `String`, `Bool`, `I32`, `I64`, `U32`, `U64`, `F32`, `F64`, `Date`, `DateTime`, `Blob`
- **Collections:** `Vector(N)` (fixed-size float vector; `Vector(N, distance: l2 | "cosine" | "dot")` declares the distance `distance` and `nearest` read, `l2` when omitted; a `cosine` field refuses a zero vector), `[ScalarType]` (list of a non-Blob scalar; `[Blob]` is refused)
- **Enums:** `enum(value1, value2, ...)` — inline only, values can contain alphanumerics, underscores, hyphens
- **Optional:** any type + `?` suffix (`String?`, `[I32]?`, `Vector(4)?`)

## Decorators (quick reference)

**Property-level shorthand:**
- `@key` — single-property node key
- `@unique` — single-property uniqueness constraint
- `@index` — single-property index intent, materialized for node properties by `omnigraph index build` or `optimize` (never by a write), by type: an enum or `Bool` gets a BITMAP (`=`, `!=`, `in [...]`, ranges, `is null`), a list a LABEL_LIST (`value in $x.list`), a free-text String an NGRAM (`contains`) and a BTREE (`=`, `in [...]`, ranges, `starts_with`), a number, `Date` or `DateTime` a BTREE, a vector its vector index. A String `@key` alone builds a BTREE only (`contains` on it reads the rows); `@key` with `@index` follows `@index`. Only `@index(fulltext, ...)` builds a full-text index. An index changes cost, never rows. A String property used in `match_terms` or `bm25` must carry a one-column `@index`, `@key` or `@index(fulltext)`, or the call is refused at type check (`T27`); the exact scan answers it whatever is built. An enum takes no full-text index (compare it with `=`)
- `@index(fulltext, analyzer: english_v1, scorer: none)` — a node String property's full-text index with its analysis. `analyzer` is one of `standard_v1` (lowercase only), `standard_folded_v1` (lowercase, ASCII folding) or `english_v1` (lowercase, English stemmer, English stop words, ASCII folding); none has a token-length filter. `scorer` is `bm25_v1` (default) or `none`, which keeps matching and makes `bm25` over the field `T87`. Without `analyzer` the field is `english_v1`, as is a plain `@index` or `@key` String read by `match_terms` or `bm25`, which builds no full-text index. A full-text index an earlier release built for a plain `@index` or `@key` stays in place, unread; declare `@index(fulltext)` to keep one built. An unknown profile, scorer or option is a schema error listing the admitted names; analysis is refused on interface and edge properties. See [`search.md`](search.md#analyzers)
- `@embed(source_prop)` — associates a node Vector property with a String source; does not populate it during writes
- `@description("...")` — metadata (no migration impact)

**Edge-level:**
- `@card(min..max)` — bounds the edges of the type that start at each source node (default: unbounded from zero; write an open upper bound as `@card(1..)`). A write is refused when it leaves out of bounds a source node it inserts or updates (when `min > 0`) or one whose edges of the type it adds, moves or removes, so a node with a non-zero minimum arrives in the same mutation query or load as its edges, and a `load csv` into its type cannot add one. Schema apply refuses a new edge type with a minimum from an existing node type (OG-MF-107). Nodes older versions wrote without edges are counted only when next written: keep an orphan check for them ([`schema-design.md`](schema-design.md#9-enforce-meaning-and-keep-the-rules-in-the-graph))

**Type-level (nodes/edges):**
- `@instruction("...")` — semantic hint for LLMs/operators

**Rename (nodes/edges/properties):**
- `@rename_from(OldName)` — migration-aware rename

**Group-level (inside body block):**
- `@key(prop1, prop2)` — ordered node identity tuple
- `@key(@src, @dst, prop)` — edge identity tuple including both endpoints and optional scalar members
- `@unique(prop1, prop2)` — composite uniqueness, enforced as a true tuple key at intake and merge (works on edges too: `@unique(@src, @dst)`). Members must be scalar: Blob, list and vector members are rejected at schema admission.
- `@index(prop1, prop2)` — composite index intent. Composite and edge intents are accepted but are not currently materialized as property indexes.
- `@range(prop, min..max)` — node-only inclusive numeric bounds, compared exactly; a list property bounds each element; either bound may be omitted
- `@check(prop, "regex")` — node-only String regular-expression constraint

Integer bounds must fit `I64`; `..max` is upper-only and `min..` is lower-only.
Decimal bounds use `F64`. Existing accepted schemas retain their bounds: before
restating a historical schema, write an old upper-only bound as `min..` and an
oversized integer bound as a decimal with its stored value.

## Interfaces

Supported but rarely used. Declare shared property contracts and node types implement them:

```pg
interface Searchable {
    title: String @index
    embedding: Vector(3072) @embed(title)
}

node Doc implements Searchable {
    slug: String @key
    body: String
}
```

Most schemas are fine without interfaces. Reach for them only when 3+ node types need to share a property contract.

## Design Principles

Design guidance (Gruber's criteria, identity, narrow types, edge semantics,
constraints, provenance, `GraphPolicy` rules, and designing for many agents)
lives in [`schema-design.md`](schema-design.md).

## Schema Evolution in Cluster Mode

In a cluster deployment there is **no direct `omnigraph schema apply`** — the
schema is declared (`graphs.<id>.schema:` in `cluster.yaml`) and converged:

```bash
$EDITOR schema.pg
# production is a registered server target
omnigraph cluster plan --target production --config . --json
omnigraph cluster apply --target production --config .
# the running server publishes and activates the new shape; no restart
```

With a direct-root target, `cluster apply --target ./cluster --config . --as <you>` writes storage directly: stop the server and transfer its cluster lock first (see
[`cluster.md`](cluster.md)), then start the server to serve the new shape.

Differences from direct `schema apply` (on a non-cluster store): out-of-band
schema changes on the live graph are *drift* — the next `cluster apply`
refuses with `applied_schema_drift`. Apply does not adopt drift; restore
authoritative state from verified evidence or a backup before proceeding.
Everything else in this file (`@rename_from`, backfills,
linting, enum discipline) applies unchanged to the `.pg` you edit.
