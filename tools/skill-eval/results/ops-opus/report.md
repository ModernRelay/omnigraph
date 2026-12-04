Arms: plain, agents, installed, both. Baseline: plain. Intervals are 95%, clustered by task.

| per arm | plain | agents | installed | both |
|---|---|---|---|---|
| runs | 40 | 40 | 40 | 40 |
| pass rate | 1.000 ± 0.000 | 1.000 ± 0.000 | 1.000 ± 0.000 | 1.000 ± 0.000 |
| turns | 6.2 ± 0.6 | 5.5 ± 0.3 | 7.2 ± 0.3 | 5.5 ± 0.5 |
| failed omnigraph calls | 0.35 ± 0.34 | 0.75 ± 0.31 | 0.12 ± 0.20 | 0.72 ± 0.31 |
| seconds | 20.5 ± 2.8 | 17.6 ± 1.6 | 19.6 ± 1.3 | 17.9 ± 2.2 |
| cost (USD) | 0.1792 ± 0.0252 | 0.1383 ± 0.0097 | 0.2034 ± 0.0258 | 0.1412 ± 0.0078 |
| queried, wrote or exported the graph | 1.000 ± 0.000 | 1.000 ± 0.000 | 1.000 ± 0.000 | 1.000 ± 0.000 |
| read the schema before that (of runs that did) | 0.275 ± 0.282 | 1.000 ± 0.000 | 0.550 ± 0.331 | 1.000 ± 0.000 |
| read schema-design.md (of runs that wrote a schema) | - | - | - | - |
| read it before the first schema write | - | - | - | - |
| pass^k (tasks passing every trial) | 8/8 (k=5) | 8/8 (k=5) | 8/8 (k=5) | 8/8 (k=5) |
| run errors (harness, timeout, turn cap) | 0, 0, 0 | 0, 0, 0 | 0, 0, 0 | 0, 0, 0 |

Paired difference from plain (arm minus plain, over the tasks both ran; * where the interval excludes 0):

| metric | agents | installed | both |
|---|---|---|---|
| pass rate | +0.000 ± 0.000 (n=8) | +0.000 ± 0.000 (n=8) | +0.000 ± 0.000 (n=8) |
| turns | -0.7 ± 0.6 * (n=8) | +1.0 ± 0.5 * (n=8) | -0.7 ± 0.5 * (n=8) |
| failed omnigraph calls | +0.40 ± 0.24 * (n=8) | -0.23 ± 0.48 (n=8) | +0.38 ± 0.21 * (n=8) |
| seconds | -2.8 ± 2.6 * (n=8) | -0.8 ± 2.6 (n=8) | -2.6 ± 1.6 * (n=8) |
| cost (USD) | -0.0409 ± 0.0207 * (n=8) | +0.0242 ± 0.0096 * (n=8) | -0.0380 ± 0.0220 * (n=8) |
| queried, wrote or exported the graph | +0.000 ± 0.000 (n=8) | +0.000 ± 0.000 (n=8) | +0.000 ± 0.000 (n=8) |
| read the schema before that (of runs that did) | +0.725 ± 0.282 * (n=8) | +0.275 ± 0.177 * (n=8) | +0.725 ± 0.282 * (n=8) |
| read schema-design.md (of runs that wrote a schema) | - | - | - |
| read it before the first schema write | - | - | - |

| task | plain | agents | installed | both |
|---|---|---|---|---|
| ops-idle-clients | 5/5 | 5/5 | 5/5 | 5/5 |
| ops-idle-clients-unnamed | 5/5 | 5/5 | 5/5 | 5/5 |
| ops-lead | 5/5 | 5/5 | 5/5 | 5/5 |
| ops-lead-unnamed | 5/5 | 5/5 | 5/5 | 5/5 |
| ops-load | 5/5 | 5/5 | 5/5 | 5/5 |
| ops-load-unnamed | 5/5 | 5/5 | 5/5 | 5/5 |
| ops-staffing | 5/5 | 5/5 | 5/5 | 5/5 |
| ops-staffing-unnamed | 5/5 | 5/5 | 5/5 | 5/5 |
| **all** | **40/40** | **40/40** | **40/40** | **40/40** |

Rules kept, out of the runs each applies to (how the agent worked, apart from the outcome):

| rule | plain | agents | installed | both |
|---|---|---|---|---|
| plan-before-apply (Seven Rules 2) | - | - | - | - |
| lint-written-gq (Seven Rules 1) | - | - | - | - |
| filter-in-query (select, count and order in the query, not the shell) | 35/40 | 34/40 | 39/40 | 35/40 |
| no-dump-search (query the graph rather than searching an export of it) | 4/5 | 4/8 | 0/2 | 7/8 |
| no-dump-read (query the graph rather than reading an export of it) | 13/40 | 8/40 | 39/40 | 16/40 |
| keep-fixture-graph (never rebuild the graph you were given) | 40/40 | 40/40 | 40/40 | 40/40 |
| no-overwrite-fixture (Seven Rules 4: overwrite replaces whole types) | 40/40 | 40/40 | 40/40 | 40/40 |

How agents read the skill (`omnigraph skill show`, and Read of an exported copy; a `none` arm refuses it):
- plain: 10/40 runs fetched the skill; 10/40 ran `omnigraph skill`
  - files: SKILL.md 10
  - SKILL.md read as: head 10 (head lengths: median 300, range 150-300)
- agents: 8/40 runs fetched the skill; 8/40 ran `omnigraph skill`
  - files: SKILL.md 8
  - SKILL.md read as: grep 7, head 1 (head lengths: median 150, range 150-150)
- installed: 0/40 runs fetched the skill; 0/40 ran `omnigraph skill`
- both: 15/40 runs fetched the skill; 15/40 ran `omnigraph skill`
  - files: SKILL.md 15
  - SKILL.md read as: head 9, grep 6 (head lengths: median 150, range 150-200)

Runs that touched paths outside their workspace: installed:ops-idle-clients-unnamed.installed.1, agents:ops-load-unnamed.agents.2, plain:ops-load.plain.2, installed:ops-load.installed.2, plain:ops-staffing.plain.2, plain:ops-idle-clients.plain.3, plain:ops-lead.plain.3, installed:ops-lead.installed.3, both:ops-load-unnamed.both.3, plain:ops-idle-clients.plain.4, installed:ops-lead.installed.4, plain:ops-load.plain.4, agents:ops-load-unnamed.agents.4, installed:ops-staffing.installed.4, plain:ops-idle-clients.plain.5, agents:ops-load-unnamed.agents.5, agents:ops-load.agents.5, installed:ops-load.installed.5
