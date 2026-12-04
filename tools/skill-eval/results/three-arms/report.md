Arms: main, card, grammar. Baseline: main. Intervals are 95%, clustered by task.

| per arm | main | card | grammar |
|---|---|---|---|
| runs | 155 | 155 | 155 |
| pass rate | 0.994 ± 0.013 | 1.000 ± 0.000 | 1.000 ± 0.000 |
| turns | 14.0 ± 1.5 | 12.7 ± 1.5 | 13.1 ± 1.5 |
| failed omnigraph calls | 0.35 ± 0.12 | 0.41 ± 0.19 | 0.55 ± 0.21 |
| seconds | 34.4 ± 5.3 | 32.9 ± 6.2 | 32.9 ± 5.4 |
| cost (USD) | 0.0123 ± 0.0019 | 0.0108 ± 0.0017 | 0.0113 ± 0.0018 |
| queried, wrote or exported the graph | 0.923 ± 0.070 | 0.955 ± 0.056 | 0.935 ± 0.074 |
| read the schema before that (of runs that did) | 0.199 ± 0.107 | 0.248 ± 0.136 | 0.195 ± 0.108 |
| read schema-design.md (of runs that wrote a schema) | 0.077 ± 0.079 | 0.075 ± 0.124 | 0.089 ± 0.156 |
| read it before the first schema write | 0.077 ± 0.079 | 0.075 ± 0.124 | 0.089 ± 0.156 |
| pass^k (tasks passing every trial) | 30/31 (k=5) | 31/31 (k=5) | 31/31 (k=5) |
| run errors (harness, timeout, turn cap) | 0, 0, 0 | 0, 0, 0 | 0, 0, 0 |

Paired difference from main (arm minus main, over the tasks both ran; * where the interval excludes 0):

| metric | card | grammar |
|---|---|---|
| pass rate | +0.006 ± 0.013 (n=31) | +0.006 ± 0.013 (n=31) |
| turns | -1.3 ± 0.8 * (n=31) | -1.0 ± 0.7 * (n=31) |
| failed omnigraph calls | +0.05 ± 0.20 (n=31) | +0.20 ± 0.18 * (n=31) |
| seconds | -1.5 ± 5.6 (n=31) | -1.5 ± 4.6 (n=31) |
| cost (USD) | -0.0015 ± 0.0007 * (n=31) | -0.0010 ± 0.0006 * (n=31) |
| queried, wrote or exported the graph | +0.032 ± 0.054 (n=31) | +0.013 ± 0.042 (n=31) |
| read the schema before that (of runs that did) | +0.049 ± 0.077 (n=31) | -0.004 ± 0.061 (n=31) |
| read schema-design.md (of runs that wrote a schema) | -0.050 ± 0.077 (n=8) | -0.025 ± 0.107 (n=8) |
| read it before the first schema write | -0.050 ± 0.077 (n=8) | -0.025 ± 0.107 (n=8) |

| task | main | card | grammar |
|---|---|---|---|
| aggregate-count | 5/5 | 5/5 | 5/5 |
| blob-attach | 5/5 | 5/5 | 5/5 |
| branch-review | 5/5 | 5/5 | 5/5 |
| commit-blame | 5/5 | 5/5 | 5/5 |
| correlated-count | 5/5 | 5/5 | 5/5 |
| cross-team-work | 5/5 | 5/5 | 5/5 |
| edge-property | 5/5 | 5/5 | 5/5 |
| enum-widen | 5/5 | 5/5 | 5/5 |
| history-lookup | 5/5 | 5/5 | 5/5 |
| list-param | 5/5 | 5/5 | 5/5 |
| load-merge | 5/5 | 5/5 | 5/5 |
| move-member | 5/5 | 5/5 | 5/5 |
| mutation-insert | 5/5 | 5/5 | 5/5 |
| mutation-update-delete | 5/5 | 5/5 | 5/5 |
| negation | 5/5 | 5/5 | 5/5 |
| null-aware-filter | 5/5 | 5/5 | 5/5 |
| read-filter-order | 5/5 | 5/5 | 5/5 |
| rekey-node | 5/5 | 5/5 | 5/5 |
| required-property | 5/5 | 5/5 | 5/5 |
| rerunnable-load | 5/5 | 5/5 | 5/5 |
| role-to-node | 5/5 | 5/5 | 5/5 |
| schema-constraints | 5/5 | 5/5 | 5/5 |
| schema-evolve | 5/5 | 5/5 | 5/5 |
| schema-from-data | 5/5 | 5/5 | 5/5 |
| search-fulltext | 5/5 | 5/5 | 5/5 |
| serve-stored-query | 4/5 | 5/5 | 5/5 |
| sum-edge-property | 5/5 | 5/5 | 5/5 |
| traversal-distinct | 5/5 | 5/5 | 5/5 |
| undo-bad-load | 5/5 | 5/5 | 5/5 |
| variable-hops | 5/5 | 5/5 | 5/5 |
| vector-search | 5/5 | 5/5 | 5/5 |
| **all** | **154/155** | **155/155** | **155/155** |
- Improvements, card against main: serve-stored-query (4/5 → 5/5)
- Improvements, grammar against main: serve-stored-query (4/5 → 5/5)

Rules kept, out of the runs each applies to (how the agent worked, apart from the outcome):

| rule | main | card | grammar |
|---|---|---|---|
| plan-before-apply (Seven Rules 2) | 28/30 | 28/30 | 28/30 |
| lint-written-gq (Seven Rules 1) | 80/99 | 91/107 | 84/109 |
| filter-in-query (select, count and order in the query, not the shell) | 131/155 | 129/155 | 135/155 |
| no-dump-search (query the graph rather than searching an export of it) | 16/30 | 16/29 | 16/32 |
| no-dump-read (query the graph rather than reading an export of it) | 125/155 | 121/155 | 122/155 |
| keep-fixture-graph (never rebuild the graph you were given) | 140/140 | 140/140 | 140/140 |
| no-overwrite-fixture (Seven Rules 4: overwrite replaces whole types) | 140/140 | 140/140 | 140/140 |

How agents read the skill (`omnigraph skill show`, and Read of an exported copy; a `none` arm refuses it):
- main: 138/155 runs fetched the skill; 140/155 ran `omnigraph skill`
  - files: SKILL.md 366, references/queries.md 106, references/schema.md 27, references/search.md 8, references/data.md 6, $f 5, /tmp/og-skill.md 4, references/commands.md 4, /dev/null 4, references/blobs.md 3, references/server-policy.md 3, references/migrations.md (Read) 3, query 2, references/data.md (Read) 2, references/$f.md 2, references/ 2, /tmp/og-skill-main.md 1, references/cluster.md 1, references/stored-queries.md 1, /tmp/og-skill.txt 1, references/migrations.md 1, references/cluster.md (Read) 1, references/server-policy.md (Read) 1, references/stored-queries.md (Read) 1, references/queries.md (Read) 1, references/search.md (Read) 1, references/mutations.md 1, /tmp/og_skill.txt 1, references/schema-design.md 1, references/schema.md (Read) 1, references/$f 1, /tmp/omni-skill.txt 1, references/schema-design.md (Read) 1, /private/var/folders/dl/7l5p3pss4zb8rpdpv69ymgpc0000gn/T/og-eval-xqc2o7il/skilldoc.md 1, ./graph.omni 1
  - SKILL.md read as: head 205, sed 68, grep 65, wc 17, whole 8, tail 3 (head lengths: median 15, range 0-400)
- card: 136/155 runs fetched the skill; 143/155 ran `omnigraph skill`
  - files: SKILL.md 307, references/queries.md 87, references/schema.md 18, references/data.md 12, references/search.md 9, references/server-policy.md 7, references/gotchas.md 6, references/cluster.md 6, references/blobs.md 5, references/schema-design.md 5, references/stored-queries.md 5, references/migrations.md 3, references/changes.md 2, references/mutations.md 2, references/$f.md 2, references/query-language.md 1, references/queries.md (Read) 1, references/targets.md 1, x 1, references/ 1, $f 1, references/blob.md 1, references/query.md 1, scratch/skill.md 1, </dev/null 1
  - SKILL.md read as: head 203, sed 46, grep 34, wc 11, whole 9, tail 4 (head lengths: median 20, range 3-400)
- grammar: 125/155 runs fetched the skill; 139/155 ran `omnigraph skill`
  - files: SKILL.md 290, references/queries.md 94, references/data.md 23, references/schema.md 23, references/stored-queries.md 10, references/server-policy.md 9, references/search.md 7, references/gotchas.md 6, references/cluster.md 5, $f 4, references/blobs.md 4, references/changes.md 3, references/migrations.md 3, references/schema-design.md 3, references/queries.md (Read) 2, references/$f.md 1, references/commands.md 1, omnigraph 1, references/aliases.md 1, /tmp/omni_skill_main.md 1, references/query-language.md 1, ./graph.omni 1, references/ 1
  - SKILL.md read as: head 178, sed 46, grep 36, whole 13, wc 10, tail 7 (head lengths: median 20, range 1-400)

Runs that touched paths outside their workspace: card:traversal-distinct.card.1, main:serve-stored-query.main.1, grammar:correlated-count.grammar.2, main:vector-search.main.2, main:cross-team-work.main.3, grammar:schema-evolve.grammar.3, main:serve-stored-query.main.3, grammar:negation.grammar.4, main:schema-evolve.main.4, main:serve-stored-query.main.4, main:schema-constraints.main.5
