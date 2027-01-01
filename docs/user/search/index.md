# Search

Omnigraph combines vector, full-text, and graph patterns in one `.gq` query.
Search expressions can filter or order a matched node set; a `limit` is required
for nearest-neighbor ordering.

## Functions

| Function | Meaning |
|---|---|
| `nearest($d.embedding, $q)` | Rank vectors by L2 distance. `$q` may be a vector or text that the configured embedding provider converts to a vector. |
| `search($d.body, $q)` | Full-text token search. |
| `fuzzy($d.body, $q [, max_edits])` | Full-text search that tolerates typing errors: up to `max_edits` edits per term. |
| `match_text($d.body, $q)` | Match a full-text query in a `match` block. |
| `bm25($d.body, $q)` | BM25 relevance score. |
| `rrf(rank_a, rank_b [, k])` | Fuse two rankings with Reciprocal Rank Fusion. The default `k` is 60. |

Search arguments use their declared types. `fuzzy` defaults `max_edits` to 2
when omitted; a supplied value must be an integer from 0 to 4,294,967,295.
`rrf` defaults `k` to 60 when omitted; a supplied value must be an integer
from 1 to 4,294,967,295. A supplied null is an error, including a nullable
parameter that was omitted from the parameter map. Query text and vectors
must also be non-null; vector elements must convert to finite F32 values.

The final ranking includes only rows that satisfy the `match` block.
Inside [hybrid ranking](#hybrid-ranking), `limit` also determines how many
vector candidates can contribute to a score.

A `bm25()` ordering reads every match before applying the final limit. Each
live text that yields at least one term on the ranked property contributes to
the corpus, even if it has no query terms. A null, empty text or text made
up entirely of stop words contributes nothing. Scores depend on the size of
the corpus, the lengths of its texts and how many contain each query term.
A write can change the scores and order of other matches. A deleted or
replaced text no longer counts. Rebuilding or optimizing an index leaves
scores unchanged. Entity identity breaks any remaining ties, even beyond
the first search candidates. When a traversal
constrains the ranked variable, the scan first takes the entities that can
satisfy the traversal's first hop: those with a neighbor over its edge, and
when the traversal is a single hop whose destination carries a property
filter, those with a neighbor the
filter keeps (`$p passageOfRevision $r` with `$r: SourceRevision {
matter_number: $m }` scores only the passages of the matter's revisions). The
scan is smaller and the rows and scores are the same; a scope that admits
more than a tenth of the type keeps the full scan. Where the scope is a
property of the ranked type itself, filter on it directly: the filter then
sits inside the ranked scan and no traversal is needed.

Each full-text arm inside `rrf()` also ranks every matching entity. When a
traversal's first hop and destination filter narrow the eligible set, the
full-text arms can use the same prefilter without changing the result.
Broad traversals keep the full scan.

## Vector search

```gq
query similar($q: Vector(4)) {
  match { $d: Document }
  return { $d.slug, $d.title }
  order { nearest($d.embedding, $q) }
  limit 10
}
```

Raw vectors are ranked with L2 distance. Vectors produced by Omnigraph's
embedding client are normalized, so L2 and cosine similarity produce the same
ordering for those generated vectors. See [Embeddings](embeddings.md) for text
queries and provider configuration.

A `nearest` scan uses a vector index only when the index ranks exactly by L2:
the IVF_FLAT index with the L2 metric that Omnigraph builds. A vector index
written another way, for example by another tool (another metric, quantized
vectors or HNSW), is not used: the scan ranks every row flat, which is exact
and reads the whole column.

IVF vector searches keep Lance's adaptive one-partition minimum and cap the
partitions a `nearest` scan reads at 20 per index delta by default. The cap
prevents Lance's centroid-distance heuristic from expanding a small search
across the entire index; larger values can improve recall at the cost of
latency and object-store I/O.

To rank every candidate exactly, set `ann_nprobes` to `0`: the scan then
searches every partition, or scores every row without the index, and the read
reports `exhaustive: true`. Under a positive cap the scan can stop with
partitions unread once it has `limit` candidates.

When several entities tie at the distance of the last place, the query's order
decides which of them `limit` keeps: the keys written after `nearest(...)`,
then the entity ids, never the order the rows were stored in. Inside `rrf(...)`
and under an aggregate the smaller ids take the last places of the `nearest`
window. A capped scan chooses among the entities it searched. The scan reads
every entity of that tie, so a tie of very many (thousands of equal vectors) can
exceed `query_memory_bytes` and is then refused.

A capped scan that returns fewer candidates than requested with partitions
left unread is rerun with the cap raised four-fold, then without a cap, until
the candidates are found or the index is exhausted. A scan that ended short
for any other reason (every matching row found, the whole type read) is not
rerun. When a traversal or a filter above the scan drops candidates and
leaves `limit` unfilled, the query asks the scan for four times, then
sixteen times, the requested candidates; a query whose survivors are rarer
than one in sixteen of the nearest candidates then runs one exact pass over
the whole type (every row with an embedding ranked, no cap), taken sooner
once a rung would cover the whole type anyway, so `limit` is
filled whenever that many survivors exist; a query whose survivors are permanently fewer than
`limit` pays that whole-type pass on every execution. A `nearest` ordering constrained by a traversal is first restricted
to the entities that can satisfy the traversal's first hop, the destination's
property filter included, when few entities
can (the same gate `rrf()` and `bm25()` use), and ranks only those. A `nearest()` arm
inside `rrf()` is a top-k window: the arm's scan widens its own cap, but a
traversal that drops the arm's rows shortens the fused answer. As with every
IVF search, a full candidate count under a cap does not make the ANN ranking
exact; the cap remains a recall/latency tradeoff.

| Setting or variable | Meaning |
|---|---|
| `ann_nprobes` ([session setting](../queries/index.md#session-settings), `request` scope; process default `OMNIGRAPH_ANN_NPROBES`) | Partition cap per index delta of a `nearest` scan; default 20, `0` searches every partition, an invalid value refuses startup |
| `OMNIGRAPH_RRF_GATE_RATIO` | Fraction of the ranked type below which a traversal-constrained `nearest` or `rrf()` prefilters its scan; default 0.10, `0` turns the gate off, an invalid value is the default |
| `OMNIGRAPH_RRF_GATE_MAX_IDS` | Largest eligible set the gate pushes into the scan; default 100000, `0` turns the gate off, an invalid value is the default |
| `rrf_plan` ([session setting](../queries/index.md#session-settings), `process` scope; process default `OMNIGRAPH_RRF_PLAN`) | `auto` (default), `force_prefilter`, or `force_postfilter`, for diagnosis. On a traversal-constrained `nearest`, `force_postfilter` can leave `limit` unfilled and `force_prefilter` ranks the eligible entities regardless of the size threshold |

## Full-text search

Use full-text functions for token search, fuzzy terms, and relevance. Use the
query language's exact `contains` and `starts_with` predicates for literal,
case-sensitive substring and prefix matching.

A full-text function needs a full-text index on its property: a one-column
`@index` or `@key` on a free-text String property of a node. The index's
analyzer folds case and stems, so `"deep"` matches `"Deep Learning"`. A call
on any other String property is refused at type checking (`T27`); for an
enum, compare its values with `=` instead. The check reads only the schema.

`search`, `match_text`, and `fuzzy` are positive predicates in `match`: use
a standalone call or compare the call to literal `true` with `=`. Other
comparisons, including `= false`, `!= true`, a Boolean parameter, and a
call on the right side, are refused at type checking (`T38`).

`fuzzy` keeps an entity when one term of its text is within `max_edits` of one
term of the query. The index's analyzer gives both lists of terms, so letter
case costs no edit, and the edits are counted on the stem: `"Introductio"` is
two edits from `introduct`, the stem of `"Introduction"`. One edit inserts,
deletes or substitutes one character, so two swapped letters are two edits. A
larger `max_edits` never drops a match, and every matching entity is returned,
whether or not the index covers it. An edit count close to a term's length
matches almost any term, so keep it at 1 or 2.

A `fuzzy` call does not search the index. It reads the property's text of every
entity that the other filters keep, so add a filter on a large type. It can
stand on either end of a traversal, and it keeps the same entities whichever
end the engine reads first. Each `fuzzy` call holds at most 256 distinct terms.
A call with more is refused (HTTP `413`, `resource_limit` naming
`fuzzy_query_terms`), even when no entity reaches it.

Separate `not` blocks may reuse a local variable name for different node
types. Each full-text call uses the index on the type and property bound
within its own block.

```gq
query relevant($q: String) {
  match { $d: Document }
  return { $d.slug, bm25($d.body, $q) as score }
  order { bm25($d.body, $q) desc }
  limit 10
}
```

`score` is the relevance the ordering used, one computation observed twice:
the projected `bm25(...)` must repeat the leading `order` key (`T33`), and
`nearest(...)` projects its distance the same way; that distance is the
squared L2 distance Lance ranks by. Without an alias the column is
`d._score` or `d._distance`. `rrf(...)` projects the fused score under the
same rule, an `F64` named `d._rrf` after the ranked binding without an
alias. A `nearest(...)` or `bm25(...)` that appears only as an `rrf` arm is
refused (`T33`), and so are the predicates `search(...)`, `fuzzy(...)` and
`match_text(...)` (`T35`). A relevance ranking orders most relevant first:
`asc` on a `bm25(...)` or `rrf(...)` order key is refused (`T54`), as any
modifier on `nearest(...)` is at parse time.

Exact String predicates remain correct without an index. A free-text index does
not accelerate equality, `starts_with`, or literal substring `contains`.

## Hybrid ranking

Reciprocal Rank Fusion combines rankings without assuming their raw scores use
the same scale:

```gq
query hybrid($vector: Vector(4), $text: String) {
  match { $d: Document }
  return { $d.slug, $d.title }
  order { rrf(nearest($d.embedding, $vector), bm25($d.body, $text)) }
  limit 10
}
```

Both arms of `rrf()` must rank the same variable. Here the two arms use
different properties of `$d` to give each document one fused score. Ranking
`$d` in one arm and `$e` in the other fails even if both are `Document`.
The type checker reports `T59` if a traversal connects them and `T21` otherwise.
Other variables can still appear in traversals and cross products.

**Changing `limit` can change the winner.** In `rrf()`, each `nearest()`
arm contributes up to `limit` candidates. Each `bm25()` arm ranks every
text match. An entity earns `1 / (k + rank)` from each arm that includes
it, with ranks starting at 1. The optional `k` controls how much each
rank contributes to the score. It does not set the candidate count.

Suppose BM25 ranks A, B, C and vector search ranks C, A, B. With `limit 1`,
only C earns a vector contribution, so C wins. With `limit 3`, A earns
both a first-place text score and a second-place vector score, so A wins.
This can happen even with exhaustive vector search.

To show a preview followed by more results, run the query once with the
largest limit you need. Display the first rows of that result and keep
the rest for later pages.

Search results sort by score, including through multi-hop traversals, with
secondary keys and the entity-id tie-break applied after the score. A fused
order sorts every row by the fused score, then the keys written after
`rrf(...)`, then every binding's id, and `limit` counts rows after that order;
an entity that fans out to several rows contributes each of them. The full
ordering contract lives on the [queries page](../queries/index.md).

When upgrading, use the new CLI to [lint query files](../queries/index.md#linting)
and check stored queries with `omnigraph queries validate --target <cluster-root>`.
If an `rrf()` ranks different variables, use one variable in both arms or
run separate queries for independent rankings. Reapply changed stored
queries and regenerate affected saved plans before replay.

## Ranking a traversal-reached binding

A search order may rank any binding of the pattern, whichever binding the
`match` block declares first, and whether or not the ranked binding is
declared at all:

```gq
query passages($matter: String, $q: String) {
  match {
    $r: SourceRevision { matter_number: $matter }
    $r hasPassage $p
  }
  return { $r.path, $p.locator }
  order { bm25($p.text, $q) }
  limit 5
}
```

The ranking starts the traversal: the query scans every `Passage`, ranks it
and keeps the passages the traversal reaches from the selected revision, in
score order. Ranking a destination therefore costs a scan of the ranked type,
however few entities the other end reaches. A `nearest()` ranking ranks the
reached entities, never a global top list that the traversal later cuts.

## What a ranked read reports

A read whose order is a search carries a `ranking` object in its JSON
envelope (`POST /query`, a stored-query call, `omnigraph query --json`, and
the metadata line of `--format jsonl`). For `hybrid` above, with
`rrf(...) as score` in `return`:

```json
"ranking": {
  "by": "rrf",
  "order": "descending",
  "exhaustive": true,
  "score_columns": ["score"]
}
```

`by` is the search function the order names: `nearest`, `bm25` or `rrf`.
`order` says which way the score ranks: `ascending` for a `nearest` distance,
where smaller is nearer, and `descending` for a `bm25` or fused score, where
larger is more relevant.

`exhaustive` says what this run did. When it is `true`, no row the search
admitted and did not return ranks above a returned row. `bm25` scores every
match, so it is always exhaustive. A `nearest` search is exhaustive when it
searched every partition of the vector index, scored every row without one,
or returned every row it admitted. It is `false` when the `ann_nprobes` cap
left partitions unsearched, so a nearer row may exist; raising the cap
searches more, and `ann_nprobes = 0` searches everything. An `rrf(...)` is exhaustive when its `nearest` arm is.

`score_columns` lists the returned columns that hold the ranking's own
score, in return order. Two columns that return one score both appear; a
column computed from the score, such as `bm25(...) > 0.0 as hit`, does not.
It is empty when the read returns no score. The object never carries a query
text, vector or other parameter value, and a read whose order is no search
has no `ranking`.

## Indexes

`@index` and `@key` declare index intent. For a single-property node declaration,
Omnigraph currently creates:

| Property | Index use |
|---|---|
| Enum, number, Boolean, Date, or DateTime | Equality, range, membership, and null filters |
| Free-text String | Full-text functions |
| Vector | `nearest` |

Node ids and edge ids/endpoints are indexed automatically. Lists and Blobs do
not receive property indexes. Composite declarations and edge-property
declarations do not currently create property indexes.

Indexes are derived performance data. A new declaration may still be pending,
and newly written entities may fall outside existing coverage. Queries remain
correct by scanning missing or uncovered data: full-text functions match the
scanned rows with the index's analyzer, and vector search falls back to an
exact scan when needed. Every write records a declared full-text index's
analyzer before its postings are built. A table version written by an older
release may hold rows and no part of the index at all; a full-text call on
it is refused before any scan with HTTP `409` and a
`full_text_index_required` detail naming `Type.property`, never answered
with a case-sensitive scan. Build the index to lift it:
`omnigraph index build --target <target> --branch <branch>`, on any branch.
Historical snapshots of that version stay refused. Run:

```bash
omnigraph optimize --target ./graph.omni
```

after a large load or merge, and on a regular maintenance cadence, to refresh
BTREE and vector coverage and compact data on `main`. Full-text coverage needs
`omnigraph index rebuild --kind full-text`; see
[Rebuild full-text indexes](../operations/maintenance.md#rebuild-full-text-indexes).
On another branch, `index build` builds the
branch's missing indexes and refreshes lagging BTREE and vector coverage; see
[Build indexes](../operations/maintenance.md#build-indexes). An empty vector property remains pending until it has a
non-null vector to index.
