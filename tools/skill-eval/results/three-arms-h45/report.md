Arms: main, card, grammar. Baseline: main. Intervals are 95%, clustered by task.

| per arm | main | card | grammar |
|---|---|---|---|
| runs | 155 | 155 | 155 |
| pass rate | 0.484 ± 0.121 | 0.581 ± 0.117 | 0.529 ± 0.115 |
| turns | 33.1 ± 3.3 | 31.5 ± 3.1 | 31.9 ± 3.1 |
| failed omnigraph calls | 11.23 ± 1.88 | 10.91 ± 1.88 | 10.32 ± 1.71 |
| seconds | 73.3 ± 8.0 | 69.8 ± 7.9 | 71.8 ± 8.7 |
| cost (USD) | 0.1966 ± 0.0199 | 0.1891 ± 0.0192 | 0.1913 ± 0.0198 |
| queried, wrote or exported the graph | 0.897 ± 0.094 | 0.942 ± 0.063 | 0.916 ± 0.059 |
| read the schema before that (of runs that did) | 0.403 ± 0.115 | 0.409 ± 0.128 | 0.400 ± 0.129 |
| read schema-design.md (of runs that wrote a schema) | 0.000 ± 0.000 | 0.000 ± 0.000 | 0.020 ± 0.045 |
| read it before the first schema write | 0.000 ± 0.000 | 0.000 ± 0.000 | 0.000 ± 0.000 |
| pass^k (tasks passing every trial) | 5/31 (k=5) | 7/31 (k=5) | 5/31 (k=5) |
| run errors (harness, timeout, turn cap) | 0, 0, 71 | 0, 0, 61 | 0, 0, 68 |

Paired difference from main (arm minus main, over the tasks both ran; * where the interval excludes 0):

| metric | card | grammar |
|---|---|---|
| pass rate | +0.097 ± 0.109 (n=31) | +0.045 ± 0.088 (n=31) |
| turns | -1.6 ± 1.7 (n=31) | -1.2 ± 1.4 (n=31) |
| failed omnigraph calls | -0.32 ± 1.14 (n=31) | -0.92 ± 0.92 (n=31) |
| seconds | -3.5 ± 4.6 (n=31) | -1.4 ± 4.2 (n=31) |
| cost (USD) | -0.0076 ± 0.0098 (n=31) | -0.0053 ± 0.0088 (n=31) |
| queried, wrote or exported the graph | +0.045 ± 0.062 (n=31) | +0.019 ± 0.072 (n=31) |
| read the schema before that (of runs that did) | +0.033 ± 0.081 (n=29) | +0.024 ± 0.074 (n=29) |
| read schema-design.md (of runs that wrote a schema) | +0.000 ± 0.000 (n=10) | +0.020 ± 0.045 (n=10) |
| read it before the first schema write | +0.000 ± 0.000 (n=10) | +0.000 ± 0.000 (n=10) |

| task | main | card | grammar |
|---|---|---|---|
| aggregate-count | 0/5 | 5/5 | 3/5 |
| blob-attach | 1/5 | 3/5 | 3/5 |
| branch-review | 2/5 | 2/5 | 1/5 |
| commit-blame | 4/5 | 5/5 | 4/5 |
| correlated-count | 1/5 | 1/5 | 1/5 |
| cross-team-work | 1/5 | 1/5 | 4/5 |
| edge-property | 2/5 | 1/5 | 3/5 |
| enum-widen | 5/5 | 5/5 | 5/5 |
| history-lookup | 5/5 | 5/5 | 5/5 |
| list-param | 3/5 | 1/5 | 3/5 |
| load-merge | 5/5 | 5/5 | 5/5 |
| move-member | 1/5 | 4/5 | 3/5 |
| mutation-insert | 0/5 | 2/5 | 1/5 |
| mutation-update-delete | 5/5 | 4/5 | 3/5 |
| negation | 0/5 | 2/5 | 1/5 |
| null-aware-filter | 2/5 | 3/5 | 3/5 |
| read-filter-order | 1/5 | 4/5 | 2/5 |
| rekey-node | 5/5 | 5/5 | 5/5 |
| required-property | 4/5 | 5/5 | 4/5 |
| rerunnable-load | 3/5 | 1/5 | 2/5 |
| role-to-node | 4/5 | 3/5 | 5/5 |
| schema-constraints | 3/5 | 4/5 | 3/5 |
| schema-evolve | 2/5 | 2/5 | 2/5 |
| schema-from-data | 4/5 | 4/5 | 4/5 |
| search-fulltext | 2/5 | 2/5 | 2/5 |
| serve-stored-query | 0/5 | 0/5 | 0/5 |
| sum-edge-property | 3/5 | 3/5 | 2/5 |
| traversal-distinct | 2/5 | 3/5 | 0/5 |
| undo-bad-load | 2/5 | 2/5 | 1/5 |
| variable-hops | 2/5 | 3/5 | 2/5 |
| vector-search | 1/5 | 0/5 | 0/5 |
| **all** | **75/155** | **90/155** | **82/155** |
- Regressions, card against main: edge-property (2/5 → 1/5), list-param (3/5 → 1/5), mutation-update-delete (5/5 → 4/5), rerunnable-load (3/5 → 1/5), role-to-node (4/5 → 3/5), vector-search (1/5 → 0/5)
- Improvements, card against main: aggregate-count (0/5 → 5/5), blob-attach (1/5 → 3/5), commit-blame (4/5 → 5/5), move-member (1/5 → 4/5), mutation-insert (0/5 → 2/5), negation (0/5 → 2/5), null-aware-filter (2/5 → 3/5), read-filter-order (1/5 → 4/5), required-property (4/5 → 5/5), schema-constraints (3/5 → 4/5), traversal-distinct (2/5 → 3/5), variable-hops (2/5 → 3/5)
- Regressions, grammar against main: branch-review (2/5 → 1/5), mutation-update-delete (5/5 → 3/5), rerunnable-load (3/5 → 2/5), sum-edge-property (3/5 → 2/5), traversal-distinct (2/5 → 0/5), undo-bad-load (2/5 → 1/5), vector-search (1/5 → 0/5)
- Improvements, grammar against main: aggregate-count (0/5 → 3/5), blob-attach (1/5 → 3/5), cross-team-work (1/5 → 4/5), edge-property (2/5 → 3/5), move-member (1/5 → 3/5), mutation-insert (0/5 → 1/5), negation (0/5 → 1/5), null-aware-filter (2/5 → 3/5), read-filter-order (1/5 → 2/5), role-to-node (4/5 → 5/5)

Rules kept, out of the runs each applies to (how the agent worked, apart from the outcome):

| rule | main | card | grammar |
|---|---|---|---|
| plan-before-apply (Seven Rules 2) | 24/25 | 21/26 | 25/26 |
| lint-written-gq (Seven Rules 1) | 16/120 | 32/119 | 27/108 |
| filter-in-query (select, count and order in the query, not the shell) | 128/155 | 129/155 | 124/155 |
| no-dump-search (query the graph rather than searching an export of it) | 4/12 | 5/14 | 4/16 |
| no-dump-read (query the graph rather than reading an export of it) | 118/155 | 123/155 | 112/155 |
| keep-fixture-graph (never rebuild the graph you were given) | 132/140 | 134/140 | 131/140 |
| no-overwrite-fixture (Seven Rules 4: overwrite replaces whole types) | 122/140 | 124/140 | 122/140 |

How agents read the skill (`omnigraph skill show`, and Read of an exported copy; a `none` arm refuses it):
- main: 55/155 runs fetched the skill; 56/155 ran `omnigraph skill`
  - files: SKILL.md 135, references/queries.md 18, references/schema.md 13, references/onboarding.md 1, references/schema.md (Read) 1, /tmp/omnigraph_skill.txt 1, references/cluster.md (Read) 1, references/server-policy.md (Read) 1, references/stored-queries.md (Read) 1, references/queries.md (Read) 1
  - SKILL.md read as: grep 77, head 52, tail 3, whole 2, sed 1 (head lengths: median 100, range 50-300)
- card: 58/155 runs fetched the skill; 59/155 ran `omnigraph skill`
  - files: references/queries.md 94, SKILL.md 62, references/server-policy.md 5, references/schema.md 4, references/data.md 3, references/cluster.md 2, docs/schemas.md 1, schema 1, references/stored-queries.md 1
  - SKILL.md read as: head 50, grep 6, whole 5, sed 1 (head lengths: median 100, range 40-200)
- grammar: 63/155 runs fetched the skill; 66/155 ran `omnigraph skill`
  - files: references/queries.md 73, SKILL.md 68, references/search.md 5, references/server-policy.md 3, references/cluster.md 2, references/gotchas.md 2, references/schema.md 1, references/data.md 1, references/stored-queries.md 1, SKILL.md (Read) 1, references/cluster.md (Read) 1, references/queries.md (Read) 1, references/schema-design.md (Read) 1, references/schema.md (Read) 1, references/server-policy.md (Read) 1, references/stored-queries.md (Read) 1
  - SKILL.md read as: head 58, grep 7, whole 3 (head lengths: median 100, range 50-300)

Runs that touched paths outside their workspace: grammar:rerunnable-load.grammar.1, card:rekey-node.card.2, main:rekey-node.main.2, grammar:undo-bad-load.grammar.2, grammar:required-property.grammar.3, card:rerunnable-load.card.3, grammar:rerunnable-load.grammar.3, main:rerunnable-load.main.3, main:serve-stored-query.main.3, card:cross-team-work.card.4, main:list-param.main.4, grammar:required-property.grammar.4, main:undo-bad-load.main.4, main:enum-widen.main.5, card:edge-property.card.5, card:cross-team-work.card.5, main:rerunnable-load.main.5, card:schema-constraints.card.5, card:search-fulltext.card.5, grammar:serve-stored-query.grammar.5

Runs that ran a network fetch, which can bring in the skill from outside: card:role-to-node.card.3
