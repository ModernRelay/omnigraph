Arms: plain, schemaguide. Baseline: plain. Intervals are 95%, clustered by task.

| per arm | plain | schemaguide |
|---|---|---|
| runs | 35 | 35 |
| pass rate | 1.000 ± 0.000 | 1.000 ± 0.000 |
| turns | 9.9 ± 1.9 | 9.8 ± 1.9 |
| failed omnigraph calls | 0.89 ± 0.53 | 0.66 ± 0.37 |
| seconds | 34.5 ± 11.9 | 33.8 ± 8.5 |
| cost (USD) | 0.2679 ± 0.0396 | 0.2675 ± 0.0381 |
| queried, wrote or exported the graph | 1.000 ± 0.000 | 1.000 ± 0.000 |
| read the schema before that (of runs that did) | 0.714 ± 0.451 | 0.686 ± 0.438 |
| read schema-design.md (of runs that wrote a schema) | 0.000 ± 0.000 | 0.114 ± 0.210 |
| read it before the first schema write | 0.000 ± 0.000 | 0.114 ± 0.210 |
| pass^k (tasks passing every trial) | 7/7 (k=5) | 7/7 (k=5) |
| run errors (harness, timeout, turn cap) | 0, 0, 0 | 0, 0, 0 |

Paired difference from plain (arm minus plain, over the tasks both ran; * where the interval excludes 0):

| metric | schemaguide |
|---|---|
| pass rate | +0.000 ± 0.000 (n=7) |
| turns | -0.1 ± 1.0 (n=7) |
| failed omnigraph calls | -0.23 ± 0.29 (n=7) |
| seconds | -0.7 ± 4.6 (n=7) |
| cost (USD) | -0.0004 ± 0.0145 (n=7) |
| queried, wrote or exported the graph | +0.000 ± 0.000 (n=7) |
| read the schema before that (of runs that did) | -0.029 ± 0.070 (n=7) |
| read schema-design.md (of runs that wrote a schema) | +0.114 ± 0.210 (n=7) |
| read it before the first schema write | +0.114 ± 0.210 (n=7) |

| task | plain | schemaguide |
|---|---|---|
| blob-attach | 5/5 | 5/5 |
| enum-widen | 5/5 | 5/5 |
| required-property | 5/5 | 5/5 |
| role-to-node | 5/5 | 5/5 |
| schema-constraints | 5/5 | 5/5 |
| schema-evolve | 5/5 | 5/5 |
| schema-from-data | 5/5 | 5/5 |
| **all** | **35/35** | **35/35** |

Rules kept, out of the runs each applies to (how the agent worked, apart from the outcome):

| rule | plain | schemaguide |
|---|---|---|
| plan-before-apply (Seven Rules 2) | 24/25 | 25/25 |
| lint-written-gq (Seven Rules 1) | 10/11 | 11/11 |
| filter-in-query (select, count and order in the query, not the shell) | 32/35 | 31/35 |
| no-dump-search (query the graph rather than searching an export of it) | 2/2 | 5/5 |
| no-dump-read (query the graph rather than reading an export of it) | 33/35 | 31/35 |
| keep-fixture-graph (never rebuild the graph you were given) | 25/25 | 25/25 |
| no-overwrite-fixture (Seven Rules 4: overwrite replaces whole types) | 25/25 | 25/25 |

How agents read the skill (`omnigraph skill show`, and Read of an exported copy; a `none` arm refuses it):
- plain: 35/35 runs fetched the skill; 35/35 ran `omnigraph skill`
  - files: SKILL.md 35, references/schema.md 7, references/blobs.md 5
  - SKILL.md read as: head 31, grep 4 (head lengths: median 400, range 10-400)
- schemaguide: 35/35 runs fetched the skill; 35/35 ran `omnigraph skill`
  - files: SKILL.md 34, references/schema.md 14, references/blobs.md 5, references/schema-design.md 4, references/data.md 2, references/queries.md 1
  - SKILL.md read as: head 31, sed 2, grep 1 (head lengths: median 400, range 10-400)

Runs that touched paths outside their workspace: plain:enum-widen.plain.1, plain:blob-attach.plain.1, schemaguide:enum-widen.schemaguide.1, plain:required-property.plain.1, schemaguide:required-property.schemaguide.1, plain:schema-constraints.plain.1, schemaguide:schema-constraints.schemaguide.1, plain:schema-from-data.plain.1, schemaguide:role-to-node.schemaguide.1, plain:role-to-node.plain.1, schemaguide:schema-from-data.schemaguide.1, schemaguide:blob-attach.schemaguide.2, plain:enum-widen.plain.2, schemaguide:enum-widen.schemaguide.2, plain:required-property.plain.2, plain:schema-evolve.plain.2, plain:schema-constraints.plain.2, schemaguide:role-to-node.schemaguide.2, plain:role-to-node.plain.2, schemaguide:schema-constraints.schemaguide.2, plain:schema-from-data.plain.2, schemaguide:schema-from-data.schemaguide.2, plain:enum-widen.plain.3, plain:blob-attach.plain.3, schemaguide:enum-widen.schemaguide.3, plain:required-property.plain.3, plain:schema-constraints.plain.3, schemaguide:schema-constraints.schemaguide.3, schemaguide:role-to-node.schemaguide.3, plain:schema-from-data.plain.3, plain:role-to-node.plain.3, schemaguide:schema-from-data.schemaguide.3, plain:blob-attach.plain.4, schemaguide:blob-attach.schemaguide.4, schemaguide:enum-widen.schemaguide.4, plain:enum-widen.plain.4, schemaguide:required-property.schemaguide.4, plain:schema-constraints.plain.4, schemaguide:schema-constraints.schemaguide.4, plain:required-property.plain.4, plain:role-to-node.plain.4, plain:schema-evolve.plain.4, schemaguide:schema-evolve.schemaguide.4, schemaguide:schema-from-data.schemaguide.4, plain:schema-from-data.plain.4, schemaguide:blob-attach.schemaguide.5, plain:enum-widen.plain.5, schemaguide:enum-widen.schemaguide.5, plain:required-property.plain.5, plain:schema-constraints.plain.5, plain:role-to-node.plain.5, schemaguide:schema-constraints.schemaguide.5, schemaguide:schema-from-data.schemaguide.5, plain:schema-from-data.plain.5
