# Common Gotchas

These are the traps most likely to bite. Scan this table before debugging any parse or runtime error.

| Trap | Symptom | Fix |
|------|---------|-----|
| `#` comments in `.pg` | `parse error: expected schema_file` | Use `//` |
| Standalone `enum Foo { ... }` block | `parse error: expected EOI or schema_decl` | Inline: `kind: enum(a, b)` |
| `[Category]` (list of enum) | compile error | Use `[String]`; lists must contain scalars |
| Assuming `@embed` must quote its source | unnecessary schema churn | `@embed(text)` and `@embed("text")` are both valid; quoted form is canonical |
| Bare `src`/`dst` in an edge constraint | offline `lint` passes; `init`/`schema plan` fail `unknown property reference 'Knows.src'; the system field is '@src'` | Put `@unique(@src)` inside the edge body; `src` means a declared user property |
| `_`-prefixed property | `property name '_x' is reserved for system columns (names starting with '_')` | Rename it; `from`/`to` are also reserved on edges (`is reserved on edge types`) |
| Expecting `@embed` to populate vectors during load | missing/stale vectors | `@embed` is metadata; run the offline `omnigraph embed ... --reembed-all` file pipeline, then load its output |
| `schema apply` with feature branches open | `schema apply requires a graph with only main` | Delete them (`merge --delete-branch` or `branch delete`); a merge alone leaves the branch live |
| `nearest(...)` / `rrf(...)` without `limit` | compile error | Add `limit N`; a BM25-only query may omit it, though bounded output is recommended |
| Adding non-nullable property without backfill | unsupported migration | Add it optional → backfill → promote `T?` → `T`; the promotion is refused, changing nothing, while a stored row holds a null (OG-MF-104) |
| `load csv "file://…"` with the file inside the graph's directory or, for a cluster graph, anywhere in the cluster's storage root | `external Blob base '…' overlaps an Omnigraph storage root`, code `bad_request`, `effects: none`, exit 1; nothing was written | Move the source outside the cluster's storage root (a standalone graph: outside its own root) |
| `omnigraph init --json` | `unexpected argument '--json' found` | `init` doesn't support `--json`; drop the flag |
| `omnigraph init` on an already-initialized URI | `graph already initialized or initialization metadata exists at '<uri>'` | Never overwrite it. `--force` only replaces orphan schema artifacts after proving there is no graph manifest |
| `--target` names a path with no graph (a typo, or before `init`) | `no graph at '<root>': it holds no __manifest`, code `not_found`, `effects: none`, exit 1; nothing was written. Under `--base` with a new clone root, `effects: unknown` and exit 2: the root keeps its `__clone/created` marker | Fix the path, or run `omnigraph init` first |
| `schema apply` dropping a property/type | nothing is reclaimed at apply; older commits still read the dropped data, and a dropped property's values stay in the current data files | a type: `cleanup` with a retention that excludes the pre-drop commits. A property: `optimize` first, delete branches and tags from before it, then that `cleanup`; the data is then unrecoverable |
| Committing `.env.omni` | credential leak | Add `.env*` to `.gitignore` |
| Non-parameterized query values | typecheck surprise, injection risk | Declare `$param: Type` and pass via `--params` |
| Missing required field in `insert` | ``T12: insert for `X` must provide non-nullable property `Y` `` | Accept the param in the mutation signature |
| A `@param_node` / `@row_node` binding refused | `T63: @row_node("t.title", "Task"): column `t.title` is `$t.title`, not the key `Task.slug`` | Bind a `String` parameter, or the key column (alias allowed) of a variable of that node type; the type needs one `String` `@key`; a mutation binds parameters only |
| A mutation on a name both a node type and an edge type declare | ``T62: type `Link` is both a node type and an edge type; write `node:Link` or `edge:Link` `` | Write `node:Link` or `edge:Link` in `insert`, `upsert`, `replace`, `update` and `delete`; other type names need no prefix |
| Mixing `delete` with another kind of write in one query | lint passes; `mutate` fails "mixes deletes with inserts, upserts, replacements or updates" | Split into two mutations (D₂ rule) |
| `$p.id`, `{ id: $v }`, `where id =` for identity | ``T6``/``T2``/``T11``: ``type `Person` has no property `id`; the system identity is `$p.@id` `` (a failing stored-query registry quarantines its graph) | Use `$p.@id`, `$e.@src`/`@dst`, `where @id =`; `id` means a declared user property |
| Long-lived feature branches | merge conflicts, schema apply blocked | Merge promptly; delete when done |
| Merging a branch whose delta since the merge base holds over 32 MiB of keys (ids, `@key`/`@unique` values, checked edge endpoints) | `resource limit exceeded for branch-merge retained validation key bytes`; nothing published | No setting raises it, and other property values do not count. Merge in stages: `omnigraph branch create <stage> --from-commit <id>` partway along the source, merge `<stage>`, then the source |
| `mutation { ... }` wrapper in `.gq` | `parse error: expected query_file` at line 1 | Use `query <name>(...) { insert T { ... } }`; there is no top-level `mutation` keyword |
| `--config` on a data/schema command | `unexpected argument '--config' found` | Use it only for source-taking cluster commands; select destinations with `--target` |
| `--as` names another actor than the served write's token | `actor_mismatch` (exit 4) | Use the token of that actor, or drop `--as`; the bearer token selects the actor |
| Reading a large schema via stdout-capped tool | Truncated, garbled, or duplicated output | `omnigraph schema show --target <name> --graph <id> > /tmp/schema.pg`, then read the file in chunks |
| `omnigraph load` without `--mode` | `the following required arguments were not provided: --mode <MODE>` | Pass `--mode upsert\|replace\|append\|overwrite` — there is no default (overwrite is destructive, so it is never implicit). Address direct storage or a served graph |
| Blind retry after 504 | duplicate unkeyed nodes/edges or a repeated effect | compare the intended branch/entity state first; retry only after proving the attempt did not land |
| Review branch left after a timed-out `load --from` | uncertain load result | Inspect its content and history; matching `main`'s head alone is not proof of abandonment or authorization to delete it |
| `omnigraph schema apply` / `init` on a cluster-managed graph | refused — bypasses the cluster ledger | Evolve cluster graphs via `omnigraph cluster apply --target ROOT --config .`; `schema apply`/`init` are for a non-cluster store |
| Assuming Blob-bearing data cannot compact | unnecessary skipped maintenance | Lance 15 Blob compaction is supported; `optimize` preserves null/empty/non-empty values |
| `@unique`/`@index` on a Blob column, `@unique` on a list or vector | schema parse/validation rejection | Blob properties cannot be keys, unique, or indexed; list and vector properties cannot be keys or unique |
| Full-text search refused with `FullTextIndexRebuildRequired` | the index has no certified analyzer | Run `index rebuild --kind full-text --branch <b>` on every live branch that needs text search |
| Incompatible graph or cluster records | This build requires storage v20, schema IR v5 and ledger v5 | Preserve the root and [rebuild](migrations.md#storage-formats-this-binary-serves) from the original build's export |
| Using `data.id` for identity | `unknown input field 'id': move data.id to the top-level 'id' field` | Put identity in top-level JSONL `id`; `data` contains user properties |
| Re-running a `--mode replace` load with unkeyed edges | duplicate edges | Supply stable top-level edge `id`s, or declare `@key(@src, @dst)` when creating the edge type |
| Assuming every JSON result cell has a key | absent keys for null values | Query/export JSON omits null cells; change images retain explicit nulls |
| `defaults.output: arrow` | configuration refusal | Use `table`, `json`, `jsonl`, `csv`, `kv`, or `toon`; pass `query --format arrow` per invocation on a direct target |
| `..` or a symlink in a `cluster.yaml` relative path | `config_path_escape` / `config_path_symlink` | Keep referenced files inside the config directory with plain relative paths |
| A 0.13 operator file | configuration refusal | Rewrite it as `version: 1` (see [migrations](migrations.md#operator-configuration-rewrite)); keep the old operator home until unresolved work is reconciled |
