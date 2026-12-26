# Lint

`omnigraph lint` type-checks a query file against a schema (`--schema`) or a
graph (`--target`) without running it, and reports findings beside the
refusals of each query ([Diagnostics](diagnostics.md)):

```bash
omnigraph lint --query queries.gq --schema schema.pg --json
```

Each finding has a `severity` (`error`, `warning` or `info`), a `code`, a
`message` and, for a finding about a query, `query_names`. A finding that
names a non-canonical form also has `fix`, the text that replaces the form,
and `suggestion`, the same fix as byte-range edits of the source.
`errors`, `warnings` and `infos` count them; lint exits nonzero when
`errors` is not zero.

## Findings about the schema

| Code | Severity | Finding |
|---|---|---|
| `L201` | warning | a nullable property that no update query in the file sets |

## Findings about queries

| Code | Severity | Finding |
|---|---|---|
| `L219` | warning | a read named like a registry row added after Omnigraph 0.19.0: in its file every call of the name reads the read, and the row is unreachable there; rename the read to call the row |
| `L220` | warning | two single-hop triples over one edge type that meet at one node with no `!=` between their other ends or their edges, so both may match one edge (`$a knows $b, $a knows $c` binds `$b` and `$c` to one node too); write `$b != $c` if two edges are meant |
| `L221` | warning | a nullable order key uses the default null placement, which changed in GQ 3. To preserve GQ 2 order use `nulls first` ascending or `nulls last` descending |

These findings leave the choice to the author and offer no automated edit.

## Canonical forms

GQ has one spelling for each meaning, with a short list of exceptions: forms
the grammar admits that mean the same thing as another. Lint names each one
with the canonical form as its `fix`, which never changes what the query
means. The message gives the line and column where the parse tree records
them.

| Code | Written | Canonical form |
|---|---|---|
| `L203` | `count { P } > 0` | `exists { P }` |
| `L206` | `union(union(a, b), c)` | `union(a, b, c)` |
| `L207` | `$q <knows> $p`, `$p (likes \| knows) $q` | the ends of `<e>` smaller name first, `$p <knows> $q`; the members of an alternation in name order, `$p (knows \| likes) $q` |
| `L208` | `order { $p.age asc }` | `order { $p.age }` |
| `L209` | `return { $p as $p }` | `return { $p }`: no alias equal to its column's name |
| `L210` | `rrf(…, rank_constant: 60)`, `terms($q, max_edits: 0, mode: any)` | a call's options in the registry's order, those equal to their default dropped: `rrf(…)`, `terms($q, mode: any)` |
| `L211` | `bm25($pop, $d.body, terms($q, mode: any))` | `bm25($pop, $d.body, $q)` |
| `L212` | `case when c then a else b end`, `case x when v then a end` | `if(c, a, b)`, `if(x = v, a, null)`: nested `if`, a missing `else` meaning `null` |
| `L217` | `order { $p.age is null desc, $p.age }`, `order { $p.age is null, $p.age desc }` | `order { $p.age nulls first }`, `order { $p.age desc nulls last }`: an `is null` key followed by the same key, folded into its placement |
| `L218` | `$a knows{1,1} $b` | `$a knows $b`: a one-hop range is the edge |

`||`, `<>`, single quotes and keywords or function names in another letter
case are not admitted: each is refused (`Q014`) with the GQ form as its
fix ([Diagnostics](diagnostics.md)).

Two findings have the rows of a canonical form but not its meaning, since a
count compared with a number is not a test of existence; replacing them is
the author's choice:

| Code | Written | Same rows as |
|---|---|---|
| `L204` | `count { P } >= 1` | `exists { P }` |
| `L205` | `count { P } = 0` | `not exists { P }` |

## Fix

Lint reads one query file and leaves it unchanged. In `--json` output,
`fix` describes a suggested change. When the compiler can identify the
exact text to replace, `suggestion.edits` gives byte ranges in the original
source and replacement text. A diagnostic may provide guidance only.

Review the suggestion and edit the file in your editor. For example, the
suggestion for `and($a or $b, $c)` is `(($a or $b) and ($c))`, so both
alternatives still require `$c`. A `needs_review` suggestion can change
meaning. Replacing an out-of-range literal with the nearest value can
select a row, and dropping an `offset` can select many more. For filtered
`rrf` queries, check whether each filter should restrict the population
before ranking or remove targets after fusion.

Run lint again after each edit. Positions refer to the version you checked,
and fixing syntax can reveal type errors. Before running a changed write,
check which rows its `match` selects. See [Upgrading queries](upgrading-queries.md)
for changes that still compile, including the meaning of a keyed `insert`.
