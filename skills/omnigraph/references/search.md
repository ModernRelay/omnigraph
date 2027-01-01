# Search & Embeddings

## Contents
- Embeddings are schema-declared
- Offline embedding pipeline
- Search functions in queries
- The key pattern: scope first, rank second
- Model / config

Vector embeddings and text search in Omnigraph.

## Embeddings are Schema-Declared

```pg
node Chunk {
    text: String
    chunk_index: I32
    embedding: Vector(1536) @embed("text", model="openai/text-embedding-3-large") @index
    createdAt: DateTime
}
```

- `Vector(N)` — fixed-size float vector
- `@embed("source_prop", model="model-id")` — associates the vector with its
  String source and, optionally, the exact model space
- `@index` — declares derived index intent and can accelerate vector search;
  correctness falls back to an exact scan when coverage is missing

The schema says **where** embeddings live and **what** they come from. It does
not populate vectors during mutation or load. Supply required vectors in input
or prepare JSONL with the offline command. A nullable `Vector(N)?` target may
remain null even when its source text is supplied.

## Offline Embedding Pipeline

`omnigraph embed` transforms JSONL files; it does **not** mutate a graph:

```bash
omnigraph embed --input raw.jsonl --output embedded.jsonl --spec embeddings.json
```

The spec maps each type to its vector and the one source property its
`@embed` names; `fields` must hold exactly that property:

```json
{ "dimension": 1536, "types": { "Chunk": { "target": "embedding", "fields": ["text"] } } }
```

The source value is embedded exactly as stored, with no type or field-name
template, which is also how a text `nearest($c.embedding, $q)` embeds `$q`; a
chunk whose text equals the query lies at distance zero under a
role-independent model. A record with an absent, null or blank source gets no
vector. Vectors from older `omnigraph embed` builds embedded a
`type: <T>\n<field>: <value>` template; regenerate them with `--reembed-all`.

By default it fills missing vectors. Load the output explicitly afterward.

Use the same file/spec form with `--reembed-all` to replace selected vectors,
or `--clean` to remove them. `--type` and `--select` narrow the records.
For `--seed`, put the input path in `sources.raw_seed` and the spec in
`embeddings` in a YAML manifest. Set `artifacts.embedded_seed` for the output
or omit `artifacts` to use `./build/seed.embedded.jsonl`. Paths are relative
to the manifest.

```bash
omnigraph embed --seed embed-config.yaml --reembed-all
omnigraph embed --seed embed-config.yaml --clean
omnigraph embed --seed embed-config.yaml --select "Chunk:chunk_index=42"
```

Changing source text, source-property metadata, or model requires generating
replacement vectors. An `upsert` keeps an omitted vector even when you change the text. No load generates vectors.

## Search Functions in Queries

Ranking functions lead the `order` clause. `nearest` and `rrf` require `limit N`;
BM25 alone does not, though a limit keeps output bounded. `nearest` sorts by
ascending distance and `bm25` by descending relevance; secondary keys follow
the score, then entity IDs break ties. This order also holds through traversals.
A `bm25` ordering reads every text match before the final sort, so equal-score
rows at a `limit` cutoff are chosen by the secondary keys and then entity ID,
not by scan order. Entities tied at the last `nearest` distance are chosen the
same way; a `nearest` window inside `rrf` or under an aggregate keeps the
smaller IDs.

Omit a direction on a search key: a relevance ranking orders most relevant
first, so `asc` on a `bm25(...)` or `rrf(...)` key is refused at type checking
(`T54`; a redundant `desc` is accepted), and any direction after
`nearest(...)` is a parse error. Only one search function may lead `order`; one in a later position is
refused at type checking (`T42`), so `lint` reports it.

### Vector similarity

```gq
query nearest_chunks($q: Vector(1536)) {
    match { $c: Chunk }
    return { $c.text }
    order { nearest($c.embedding, $q) }
    limit 10
}
```

The query value may also be a `String` (`$q: String`): the configured embedding
provider embeds it at query time. When `@embed(..., model=...)` records a
model, the resolved provider model must match it exactly.

### BM25 text ranking

Each live text on the ranked property that yields at least one term affects
the corpus, even when it does not match. A write can change other scores.
Rebuilding or optimizing an index leaves them unchanged.

```gq
query top_titles($q: String) {
    match { $d: Doc }
    return { $d.slug, $d.title }
    order { bm25($d.title, $q) }
    limit 10
}
```

### Hybrid (Reciprocal Rank Fusion)

```gq
query hybrid($vq: Vector(1536), $tq: String) {
    match { $d: Doc }
    return { $d.slug, $d.title }
    order { rrf(nearest($d.embedding, $vq), bm25($d.title, $tq)) }
    limit 10
}
```

Both `rrf()` arms must rank the same variable (`$d` above) but can use
different properties. Ranking two variables raises `T59` if a traversal
connects them and `T21` otherwise. Other variables can still appear in
traversals and cross products. Run separate queries for independent rankings.

For a preview, request the largest result set you need once and show its
first rows. Changing `limit` can change the winner because each `nearest`
arm contributes up to that many candidates while `bm25` ranks every match.
The optional `rrf` argument `k` controls scoring.

### Projecting scores

Repeat the leading order expression to return its score:

```gq
query scored_titles($q: String) {
    match { $d: Doc }
    return { $d.slug, bm25($d.title, $q) as score }
    order { bm25($d.title, $q) }
    limit 10
}
```

`nearest(...) as distance` works the same way and returns squared L2
distance, and `rrf(...) as score` returns the fused score as `F64`. Without an
alias, the result column is `d._score`, `d._distance`, or `d._rrf` (named after
the ranked binding). A different expression, or one without the matching
leading order key, is refused (`T33`), including a `nearest`/`bm25` that
appears only as an `rrf` arm. Ranks under aggregates (`T32`) and full-text
predicates (`T35`) cannot be projected.

A search ordering may accompany aggregates, but it only selects the rows that
are aggregated: the top-`limit` window under `nearest`, every text match under
`bm25`. Groups are not score-ranked: keys written after the search function
order the groups (or `return distinct` rows), then every group key ascending;
with none, output is unordered. Projecting a score beside an aggregate is
refused (`T9`).

### What a ranked read reports

A read ordered by `nearest`, `bm25` or `rrf` carries a `ranking` object in its
JSON envelope (`query --json`, `--format toon`, the `--format jsonl` metadata
line, `POST /query`, stored-query calls):

```json
"ranking": { "by": "rrf", "order": "descending", "exhaustive": true, "score_columns": ["score"] }
```

`order` is `ascending` for a `nearest` distance and `descending` for a `bm25`
or fused score. `exhaustive: false` means the `ann_nprobes` cap left
partitions unsearched, so a nearer row may exist (raise `ann_nprobes`, or set
it to `0` to search every partition); `bm25`
is always exhaustive, and `rrf` is when every `nearest` arm is. `score_columns`
lists the returned columns that hold the ranking's own score. A read whose
order is no search has no `ranking`.

### Text filter (not ranking — no `limit` required)

```gq
match {
    $d: Doc
    search($d.title, $q)          // full-text filter
    fuzzy($d.title, $q, 2)        // fuzzy filter, max 2 edits
    match_text($d.body, $q)       // regular full-text filter (not phrase search)
}
```

A full-text call (`search`, `fuzzy`, `match_text`, `bm25`) needs a full-text
index on its property: a one-column `@index` or `@key` on a free-text String
node property. A call on any other property, an enum included, is refused at
type checking (`T27`); compare enums with `=`. The analyzer folds case and
stems, so `"deep"` matches `"Deep Learning"`. `search`, `fuzzy` and
`match_text` must stand alone or be compared `= true`, joined only by `and`;
`= false`, `not search(...)` and `or` are refused (`T38`). Negate with a
block: `not { search($d.title, $q) }`.

`fuzzy` keeps a row when one term of its text is within `max_edits` (default 2)
of one query term, so `"pubic"` finds `"public"`. Both sides go through the
index's analyzer: case costs no edit, and edits are counted on the stem
(`"Introduction"` is stored as `introduct`). Two swapped letters are two edits.
Use 1 or 2. A count near a term's length matches almost anything. `fuzzy` reads
the text of every row the other filters keep instead of searching the index, so
scope it on a large type. It works on either end of a traversal and keeps the
same rows whichever end is read first. Each `fuzzy` call takes at most 256
distinct query terms, and more are refused even when no row reaches the call.

## The Key Pattern: Scope First, Rank Second

Filter with graph traversal before invoking vector or text ranking. Constrain the ranked binding with a traversal or filter so the ranking answers within that scope: `limit 10` then means the top ten that satisfy the pattern.

```gq
query related_chunks($artifact_slug: String, $q: Vector(1536)) {
    match {
        $c: Chunk                                 // the ranked binding
        $c partOfArtifact $a                      // scope: only this artifact's chunks
        $a.slug = $artifact_slug
    }
    return { $c.text }
    order { nearest($c.embedding, $q) }           // rank: vector similarity within scope
    limit 10
}
```

Scoping fixes the answer, not always the cost: a `nearest` or `rrf` scan
prefilters to the traversal's eligible entities only when they are few:
within `OMNIGRAPH_RRF_GATE_RATIO` of the ranked type (default 10%) and at most
`OMNIGRAPH_RRF_GATE_MAX_IDS` (default 100000). Otherwise, and
always for a standalone `bm25`, the ranked type is scanned and the traversal
keeps the rows it reaches.

The ranked binding starts the traversal whichever binding `match` declares
first, and whether or not it is declared: with `$a: InformationArtifact { … }`
first, then `$c partOfArtifact $a`, ranked on `$c`, the query ranks `Chunk`
and keeps the chunks the traversal reaches.

A standalone `nearest` ordering widens an underfilled candidate set, finally
using an exact scan if needed to fill the limit with available survivors.
An `rrf` vector arm retains a top-k window: an entity outside that window has
no vector contribution, so filtering through a traversal can shorten or change
the fused answer. Full-text arms in `rrf` remain unbounded over their eligible
matches.

A `nearest` scan uses only the IVF_FLAT, L2 vector index Omnigraph builds; an
index written another way (another metric, quantized vectors, HNSW) is
skipped and every row is ranked flat.

An indexed `nearest` scan reads a bounded number of partitions per index delta
(`OMNIGRAPH_ANN_NPROBES`, default 20) and widens only to fill the limit, so a
filled limit does not make the ANN ranking exact. `0` searches every partition,
which does. A scoped
`nearest` whose survivors are always fewer than `limit` pays an exact
whole-type pass on every execution. `OMNIGRAPH_RRF_GATE_RATIO` and
`OMNIGRAPH_RRF_GATE_MAX_IDS` tune the prefilter that a selective traversal
pushes into a `nearest` or `rrf` scan; leave them unset in normal operation.

`OMNIGRAPH_ANN_NPROBES` and `OMNIGRAPH_RRF_PLAN` are not free tunables. Each is
the process default of a session setting (`ann_nprobes`, `request` scope;
`rrf_plan`, `process` scope): the server reads it once at startup and the CLI once per run, a
value outside the setting's row refuses that start instead of running a
default, and `show all;` reports the setting with its value and source. An
ad-hoc query may set `ann_nprobes` for itself (`set ann_nprobes = 40;` before
the declaration, `--set ann_nprobes=40`, or the `settings` field of
`POST /query`); `rrf_plan` is refused in a served request.

## Model / Config

The offline command and a served graph have separate configuration surfaces,
but must resolve to the same provider/model space. Stored and query vectors
must match the schema's `Vector(N)` dimension; recording `model=` on `@embed`
makes that contract explicit.

| Provider | Default model | Credential |
|---|---|---|
| `openai-compatible` (default, OpenRouter endpoint) | `openai/text-embedding-3-large` | `OPENROUTER_API_KEY` |
| `openai` | `text-embedding-3-large` | `OPENAI_API_KEY` |
| `gemini` | `gemini-embedding-2` | `GEMINI_API_KEY` |
| `mock` | deterministic test vectors | none |

Configure direct/offline use with `OMNIGRAPH_EMBED_PROVIDER`,
`OMNIGRAPH_EMBED_BASE_URL`, and `OMNIGRAPH_EMBED_MODEL`. Deadline/retry controls
are `OMNIGRAPH_EMBED_DEADLINE_MS`, `OMNIGRAPH_EMBED_TIMEOUT_MS`,
`OMNIGRAPH_EMBED_RETRY_ATTEMPTS`, and `OMNIGRAPH_EMBED_RETRY_BACKOFF_MS`;
`OMNIGRAPH_EMBEDDINGS_MOCK` forces the mock provider.

For a served graph, set `providers.embedding.<name>.kind` in `cluster.yaml`
and bind the profile with `graphs.<id>.embedding_provider`. API keys must
be `${ENV_VAR}` references and are resolved by the server at startup. Generated
vectors are finite, nonzero, and L2-normalized.

A full-text call can fail with HTTP `409` before any scan.
`full_text_index_required` (a table version holds rows but no part of the
index) clears with
`omnigraph index build --target <target> --branch <branch>`.
`full_text_index_rebuild_required` (an index without a certified analyzer,
such as one built before Lance 11) clears with `index rebuild --kind full-text`
on each live branch that needs search; see
[`commands.md`](commands.md#index-rebuild--explicit-analyzer-upgrade). Retrying
clears neither, and historical snapshots of the old version stay refused.
Ordinary reads and vector search depend on neither.
