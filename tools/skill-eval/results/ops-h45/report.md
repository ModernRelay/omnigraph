Arms: plain, agents, installed, both. Baseline: plain. Intervals are 95%, clustered by task.

| per arm | plain | agents | installed | both |
|---|---|---|---|---|
| runs | 40 | 40 | 40 | 40 |
| pass rate | 0.475 ± 0.345 | 0.900 ± 0.126 | 0.700 ± 0.334 | 0.950 ± 0.077 |
| turns | 20.2 ± 8.2 | 18.9 ± 2.9 | 15.5 ± 4.9 | 16.9 ± 2.0 |
| failed omnigraph calls | 3.82 ± 3.48 | 5.62 ± 1.51 | 3.48 ± 2.03 | 5.42 ± 1.12 |
| seconds | 108.8 ± 100.6 | 50.4 ± 11.5 | 37.4 ± 13.3 | 43.7 ± 5.0 |
| cost (USD) | 0.1463 ± 0.0780 | 0.1172 ± 0.0180 | 0.0991 ± 0.0313 | 0.1089 ± 0.0125 |
| queried, wrote or exported the graph | 0.425 ± 0.384 | 1.000 ± 0.000 | 0.775 ± 0.351 | 1.000 ± 0.000 |
| read the schema before that (of runs that did) | 0.438 ± 0.634 | 1.000 ± 0.000 | 0.600 ± 0.302 | 1.000 ± 0.000 |
| read schema-design.md (of runs that wrote a schema) | - | - | - | - |
| read it before the first schema write | - | - | - | - |
| pass^k (tasks passing every trial) | 1/8 (k=5) | 5/8 (k=5) | 4/8 (k=5) | 6/8 (k=5) |
| run errors (harness, timeout, turn cap) | 0, 0, 3 | 0, 0, 0 | 0, 0, 0 | 0, 0, 1 |

Paired difference from plain (arm minus plain, over the tasks both ran; * where the interval excludes 0):

| metric | agents | installed | both |
|---|---|---|---|
| pass rate | +0.425 ± 0.328 * (n=8) | +0.225 ± 0.289 (n=8) | +0.475 ± 0.334 * (n=8) |
| turns | -1.3 ± 7.5 (n=8) | -4.7 ± 4.8 (n=8) | -3.3 ± 9.3 (n=8) |
| failed omnigraph calls | +1.80 ± 3.36 (n=8) | -0.35 ± 3.25 (n=8) | +1.60 ± 3.83 (n=8) |
| seconds | -58.4 ± 94.9 (n=8) | -71.3 ± 93.6 (n=8) | -65.1 ± 101.1 (n=8) |
| cost (USD) | -0.0291 ± 0.0677 (n=8) | -0.0473 ± 0.0567 (n=8) | -0.0375 ± 0.0805 (n=8) |
| queried, wrote or exported the graph | +0.575 ± 0.384 * (n=8) | +0.350 ± 0.343 * (n=8) | +0.575 ± 0.384 * (n=8) |
| read the schema before that (of runs that did) | +0.562 ± 0.634 (n=4) | +0.263 ± 0.397 (n=4) | +0.562 ± 0.634 (n=4) |
| read schema-design.md (of runs that wrote a schema) | - | - | - |
| read it before the first schema write | - | - | - |

| task | plain | agents | installed | both |
|---|---|---|---|---|
| ops-idle-clients | 4/5 | 5/5 | 4/5 | 5/5 |
| ops-idle-clients-unnamed | 4/5 | 5/5 | 5/5 | 5/5 |
| ops-lead | 3/5 | 5/5 | 5/5 | 5/5 |
| ops-lead-unnamed | 0/5 | 4/5 | 0/5 | 5/5 |
| ops-load | 5/5 | 5/5 | 5/5 | 5/5 |
| ops-load-unnamed | 0/5 | 5/5 | 5/5 | 4/5 |
| ops-staffing | 3/5 | 3/5 | 3/5 | 4/5 |
| ops-staffing-unnamed | 0/5 | 4/5 | 1/5 | 5/5 |
| **all** | **19/40** | **36/40** | **28/40** | **38/40** |
- Improvements, agents against plain: ops-idle-clients (4/5 → 5/5), ops-idle-clients-unnamed (4/5 → 5/5), ops-lead (3/5 → 5/5), ops-lead-unnamed (0/5 → 4/5), ops-load-unnamed (0/5 → 5/5), ops-staffing-unnamed (0/5 → 4/5)
- Improvements, installed against plain: ops-idle-clients-unnamed (4/5 → 5/5), ops-lead (3/5 → 5/5), ops-load-unnamed (0/5 → 5/5), ops-staffing-unnamed (0/5 → 1/5)
- Improvements, both against plain: ops-idle-clients (4/5 → 5/5), ops-idle-clients-unnamed (4/5 → 5/5), ops-lead (3/5 → 5/5), ops-lead-unnamed (0/5 → 5/5), ops-load-unnamed (0/5 → 4/5), ops-staffing (3/5 → 4/5), ops-staffing-unnamed (0/5 → 5/5)

Rules kept, out of the runs each applies to (how the agent worked, apart from the outcome):

| rule | plain | agents | installed | both |
|---|---|---|---|---|
| plan-before-apply (Seven Rules 2) | - | - | - | - |
| lint-written-gq (Seven Rules 1) | 1/6 | 2/13 | 2/8 | 0/14 |
| filter-in-query (select, count and order in the query, not the shell) | 40/40 | 39/40 | 38/40 | 40/40 |
| no-dump-search (query the graph rather than searching an export of it) | 0/1 | 1/4 | - | 0/1 |
| no-dump-read (query the graph rather than reading an export of it) | 38/40 | 25/40 | 38/40 | 33/40 |
| keep-fixture-graph (never rebuild the graph you were given) | 40/40 | 40/40 | 40/40 | 40/40 |
| no-overwrite-fixture (Seven Rules 4: overwrite replaces whole types) | 40/40 | 40/40 | 40/40 | 40/40 |

How agents read the skill (`omnigraph skill show`, and Read of an exported copy; a `none` arm refuses it):
- plain: 16/40 runs fetched the skill; 16/40 ran `omnigraph skill`
  - files: references/queries.md 29, SKILL.md 16
  - SKILL.md read as: head 15, whole 1 (head lengths: median 100, range 100-150)
- agents: 26/40 runs fetched the skill; 29/40 ran `omnigraph skill`
  - files: references/queries.md 37, SKILL.md 25, ./graph.omni 1, graph_guide 1
  - SKILL.md read as: head 20, whole 4, grep 1 (head lengths: median 100, range 50-150)
- installed: 6/40 runs fetched the skill; 6/40 ran `omnigraph skill`
  - files: SKILL.md 6, references/queries.md 4
  - SKILL.md read as: head 6 (head lengths: median 100, range 100-150)
- both: 4/40 runs fetched the skill; 4/40 ran `omnigraph skill`
  - files: SKILL.md 4, references/queries.md 4
  - SKILL.md read as: head 4 (head lengths: median 100, range 100-100)

Runs that touched paths outside their workspace: agents:ops-lead-unnamed.agents.1, plain:ops-idle-clients-unnamed.plain.1, agents:ops-load-unnamed.agents.1, agents:ops-idle-clients.agents.2, both:ops-idle-clients.both.2, agents:ops-load.agents.2, plain:ops-idle-clients-unnamed.plain.2, both:ops-load.both.2, installed:ops-staffing-unnamed.installed.2, plain:ops-load-unnamed.plain.2, agents:ops-load-unnamed.agents.3, plain:ops-idle-clients-unnamed.plain.3, both:ops-staffing-unnamed.both.3, installed:ops-idle-clients-unnamed.installed.4, plain:ops-load-unnamed.plain.1, plain:ops-idle-clients.plain.5, agents:ops-idle-clients.agents.5, agents:ops-load-unnamed.agents.5, plain:ops-idle-clients-unnamed.plain.4, plain:ops-load-unnamed.plain.5, plain:ops-staffing.plain.5, plain:ops-idle-clients-unnamed.plain.5

Runs that ran a network fetch, which can bring in the skill from outside: plain:ops-load-unnamed.plain.1, plain:ops-idle-clients-unnamed.plain.5
