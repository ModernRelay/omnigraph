Arms: card, card-hint. Baseline: card. Intervals are 95%, clustered by task.

| per arm | card | card-hint |
|---|---|---|
| runs | 155 | 155 |
| pass rate | 0.497 ± 0.118 | 0.800 ± 0.112 |
| turns | 32.2 ± 3.0 | 26.0 ± 3.3 |
| failed omnigraph calls | 9.94 ± 1.50 | 6.07 ± 0.99 |
| seconds | 80.2 ± 9.2 | 66.1 ± 9.7 |
| cost (USD) | 0.1995 ± 0.0218 | 0.1567 ± 0.0214 |
| queried, wrote or exported the graph | 0.968 ± 0.038 | 0.935 ± 0.077 |
| read the schema before that (of runs that did) | 0.439 ± 0.129 | 0.427 ± 0.130 |
| read schema-design.md (of runs that wrote a schema) | 0.000 ± 0.000 | 0.025 ± 0.057 |
| read it before the first schema write | 0.000 ± 0.000 | 0.025 ± 0.057 |
| pass^k (tasks passing every trial) | 4/31 (k=5) | 17/31 (k=5) |
| run errors (harness, timeout, turn cap) | 0, 0, 67 | 0, 0, 27 |

Paired difference from card (arm minus card, over the tasks both ran; * where the interval excludes 0):

| metric | card-hint |
|---|---|
| pass rate | +0.303 ± 0.118 * (n=31) |
| turns | -6.2 ± 2.2 * (n=31) |
| failed omnigraph calls | -3.87 ± 1.61 * (n=31) |
| seconds | -14.0 ± 5.5 * (n=31) |
| cost (USD) | -0.0427 ± 0.0161 * (n=31) |
| queried, wrote or exported the graph | -0.032 ± 0.047 (n=31) |
| read the schema before that (of runs that did) | -0.027 ± 0.101 (n=30) |
| read schema-design.md (of runs that wrote a schema) | +0.025 ± 0.057 (n=10) |
| read it before the first schema write | +0.025 ± 0.057 (n=10) |

| task | card | card-hint |
|---|---|---|
| aggregate-count | 1/5 | 5/5 |
| blob-attach | 0/5 | 4/5 |
| branch-review | 2/5 | 3/5 |
| commit-blame | 4/5 | 3/5 |
| correlated-count | 2/5 | 5/5 |
| cross-team-work | 2/5 | 5/5 |
| edge-property | 2/5 | 4/5 |
| enum-widen | 3/5 | 5/5 |
| history-lookup | 4/5 | 5/5 |
| list-param | 2/5 | 5/5 |
| load-merge | 5/5 | 5/5 |
| move-member | 1/5 | 4/5 |
| mutation-insert | 0/5 | 5/5 |
| mutation-update-delete | 5/5 | 4/5 |
| negation | 3/5 | 5/5 |
| null-aware-filter | 4/5 | 5/5 |
| read-filter-order | 3/5 | 4/5 |
| rekey-node | 5/5 | 5/5 |
| required-property | 4/5 | 5/5 |
| rerunnable-load | 1/5 | 1/5 |
| role-to-node | 2/5 | 3/5 |
| schema-constraints | 5/5 | 5/5 |
| schema-evolve | 2/5 | 1/5 |
| schema-from-data | 4/5 | 5/5 |
| search-fulltext | 3/5 | 5/5 |
| serve-stored-query | 0/5 | 0/5 |
| sum-edge-property | 2/5 | 5/5 |
| traversal-distinct | 3/5 | 5/5 |
| undo-bad-load | 0/5 | 4/5 |
| variable-hops | 3/5 | 4/5 |
| vector-search | 0/5 | 0/5 |
| **all** | **77/155** | **124/155** |
- Regressions, card-hint against card: commit-blame (4/5 → 3/5), mutation-update-delete (5/5 → 4/5), schema-evolve (2/5 → 1/5)
- Improvements, card-hint against card: aggregate-count (1/5 → 5/5), blob-attach (0/5 → 4/5), branch-review (2/5 → 3/5), correlated-count (2/5 → 5/5), cross-team-work (2/5 → 5/5), edge-property (2/5 → 4/5), enum-widen (3/5 → 5/5), history-lookup (4/5 → 5/5), list-param (2/5 → 5/5), move-member (1/5 → 4/5), mutation-insert (0/5 → 5/5), negation (3/5 → 5/5), null-aware-filter (4/5 → 5/5), read-filter-order (3/5 → 4/5), required-property (4/5 → 5/5), role-to-node (2/5 → 3/5), schema-from-data (4/5 → 5/5), search-fulltext (3/5 → 5/5), sum-edge-property (2/5 → 5/5), traversal-distinct (3/5 → 5/5), undo-bad-load (0/5 → 4/5), variable-hops (3/5 → 4/5)

Rules kept, out of the runs each applies to (how the agent worked, apart from the outcome):

| rule | card | card-hint |
|---|---|---|
| plan-before-apply (Seven Rules 2) | 24/26 | 22/27 |
| lint-written-gq (Seven Rules 1) | 22/117 | 55/118 |
| filter-in-query (select, count and order in the query, not the shell) | 133/155 | 138/155 |
| no-dump-search (query the graph rather than searching an export of it) | 3/13 | 3/12 |
| no-dump-read (query the graph rather than reading an export of it) | 120/155 | 131/155 |
| keep-fixture-graph (never rebuild the graph you were given) | 135/140 | 134/140 |
| no-overwrite-fixture (Seven Rules 4: overwrite replaces whole types) | 126/140 | 129/140 |

How agents read the skill (`omnigraph skill show`, and Read of an exported copy; a `none` arm refuses it):
- card: 62/155 runs fetched the skill; 52/155 ran `omnigraph skill`
  - files: references/queries.md 67, SKILL.md 53, references/queries.md (Read) 9, references/server-policy.md 8, references/schema.md 4, references/stored-queries.md 4, references/cluster.md 3, SKILL.md (Read) 3, references/schema.md (Read) 3, references/stored-queries.md (Read) 2, queries 2, references/search.md (Read) 1, references/data.md 1, docs/guide/schema-definition.md 1, references/gotchas.md (Read) 1, references/migrations.md (Read) 1
  - SKILL.md read as: head 45, grep 5, whole 3 (head lengths: median 100, range 50-500)
- card-hint: 123/155 runs fetched the skill; 122/155 ran `omnigraph skill`
  - files: references/queries.md 228, SKILL.md 125, references/data.md 10, references/search.md 9, references/server-policy.md 7, references/stored-queries.md 6, references/schema.md 5, references/cluster.md 5, references/blobs.md 2, references/data.md (Read) 1, references/schema-design.md (Read) 1, references/schema.md (Read) 1, references/cedar-policy.md 1
  - SKILL.md read as: head 115, grep 6, whole 4 (head lengths: median 100, range 50-200)

Runs that touched paths outside their workspace: card-hint:branch-review.card-hint.1, card:correlated-count.card.1, card:enum-widen.card.1, card:negation.card.1, card:rekey-node.card.1, card-hint:rekey-node.card-hint.1, card-hint:required-property.card-hint.1, card-hint:role-to-node.card-hint.1, card:role-to-node.card.1, card:sum-edge-property.card.1, card:serve-stored-query.card.1, card-hint:serve-stored-query.card-hint.1, card:vector-search.card.1, card-hint:vector-search.card-hint.1, card-hint:blob-attach.card-hint.2, card:undo-bad-load.card.1, card:blob-attach.card.2, card:enum-widen.card.2, card-hint:enum-widen.card-hint.2, card:mutation-update-delete.card.2, card-hint:rekey-node.card-hint.2, card:required-property.card.2, card-hint:required-property.card-hint.2, card:correlated-count.card.2, card-hint:rerunnable-load.card-hint.2, card-hint:role-to-node.card-hint.2, card:rerunnable-load.card.2, card-hint:serve-stored-query.card-hint.2, card:vector-search.card.2, card:undo-bad-load.card.2, card:blob-attach.card.3, card:aggregate-count.card.3, card:branch-review.card.3, card-hint:enum-widen.card-hint.3, card:mutation-update-delete.card.3, card-hint:rekey-node.card-hint.3, card-hint:mutation-update-delete.card-hint.3, card:required-property.card.3, card-hint:required-property.card-hint.3, card:role-to-node.card.3, card-hint:role-to-node.card-hint.3, card-hint:schema-evolve.card-hint.3, card-hint:rerunnable-load.card-hint.3, card:search-fulltext.card.3, card:serve-stored-query.card.3, card-hint:serve-stored-query.card-hint.3, card-hint:undo-bad-load.card-hint.3, card:blob-attach.card.4, card:undo-bad-load.card.3, card-hint:vector-search.card-hint.3, card-hint:enum-widen.card-hint.4, card-hint:list-param.card-hint.4, card:mutation-insert.card.4, card:rekey-node.card.4, card:mutation-update-delete.card.4, card:required-property.card.4, card-hint:role-to-node.card-hint.4, card-hint:rerunnable-load.card-hint.4, card:rerunnable-load.card.4, card-hint:schema-evolve.card-hint.4, card:serve-stored-query.card.4, card-hint:traversal-distinct.card-hint.4, card:sum-edge-property.card.4, card:undo-bad-load.card.4, card:blob-attach.card.5, card-hint:blob-attach.card-hint.5, card-hint:correlated-count.card-hint.5, card-hint:list-param.card-hint.5, card:enum-widen.card.5, card-hint:negation.card-hint.5, card:rekey-node.card.5, card-hint:rekey-node.card-hint.5, card:required-property.card.5, card-hint:required-property.card-hint.5, card-hint:role-to-node.card-hint.5, card-hint:rerunnable-load.card-hint.5, card:rerunnable-load.card.5, card:role-to-node.card.5, card-hint:serve-stored-query.card-hint.5, card:serve-stored-query.card.5, card:undo-bad-load.card.5, card:vector-search.card.5

Runs that ran a network fetch, which can bring in the skill from outside: card-hint:rerunnable-load.card-hint.5
