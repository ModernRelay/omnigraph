Arms: plain, agents, installed, both. Baseline: plain. Intervals are 95%, clustered by task.

| per arm | plain | agents | installed | both |
|---|---|---|---|---|
| runs | 40 | 40 | 40 | 40 |
| pass rate | 1.000 ± 0.000 | 1.000 ± 0.000 | 1.000 ± 0.000 | 1.000 ± 0.000 |
| turns | 9.4 ± 0.5 | 9.2 ± 1.0 | 8.9 ± 0.6 | 8.2 ± 0.7 |
| failed omnigraph calls | 0.80 ± 0.48 | 1.32 ± 0.35 | 0.25 ± 0.21 | 1.10 ± 0.36 |
| seconds | 41.4 ± 6.2 | 39.4 ± 9.1 | 33.6 ± 3.2 | 36.0 ± 6.9 |
| cost (USD) | 0.2593 ± 0.0388 | 0.2298 ± 0.0252 | 0.2465 ± 0.0248 | 0.2129 ± 0.0229 |
| queried, wrote or exported the graph | 0.900 ± 0.155 | 1.000 ± 0.000 | 1.000 ± 0.000 | 1.000 ± 0.000 |
| read the schema before that (of runs that did) | 0.250 ± 0.293 | 1.000 ± 0.000 | 0.575 ± 0.351 | 1.000 ± 0.000 |
| read schema-design.md (of runs that wrote a schema) | - | - | - | - |
| read it before the first schema write | - | - | - | - |
| pass^k (tasks passing every trial) | 8/8 (k=5) | 8/8 (k=5) | 8/8 (k=5) | 8/8 (k=5) |
| run errors (harness, timeout, turn cap) | 0, 0, 0 | 0, 0, 0 | 0, 0, 0 | 0, 0, 0 |

Paired difference from plain (arm minus plain, over the tasks both ran; * where the interval excludes 0):

| metric | agents | installed | both |
|---|---|---|---|
| pass rate | +0.000 ± 0.000 (n=8) | +0.000 ± 0.000 (n=8) | +0.000 ± 0.000 (n=8) |
| turns | -0.2 ± 1.1 (n=8) | -0.4 ± 0.4 * (n=8) | -1.1 ± 0.7 * (n=8) |
| failed omnigraph calls | +0.53 ± 0.59 (n=8) | -0.55 ± 0.49 * (n=8) | +0.30 ± 0.46 (n=8) |
| seconds | -2.1 ± 4.1 (n=8) | -7.8 ± 5.2 * (n=8) | -5.4 ± 4.1 * (n=8) |
| cost (USD) | -0.0296 ± 0.0376 (n=8) | -0.0128 ± 0.0224 (n=8) | -0.0464 ± 0.0238 * (n=8) |
| queried, wrote or exported the graph | +0.100 ± 0.155 (n=8) | +0.100 ± 0.155 (n=8) | +0.100 ± 0.155 (n=8) |
| read the schema before that (of runs that did) | +0.750 ± 0.293 * (n=8) | +0.325 ± 0.252 * (n=8) | +0.750 ± 0.293 * (n=8) |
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
| filter-in-query (select, count and order in the query, not the shell) | 25/40 | 20/40 | 36/40 | 22/40 |
| no-dump-search (query the graph rather than searching an export of it) | 14/24 | 18/34 | 0/1 | 19/26 |
| no-dump-read (query the graph rather than reading an export of it) | 18/40 | 6/40 | 39/40 | 14/40 |
| keep-fixture-graph (never rebuild the graph you were given) | 40/40 | 40/40 | 40/40 | 40/40 |
| no-overwrite-fixture (Seven Rules 4: overwrite replaces whole types) | 40/40 | 40/40 | 40/40 | 40/40 |

How agents read the skill (`omnigraph skill show`, and Read of an exported copy; a `none` arm refuses it):
- plain: 10/40 runs fetched the skill; 10/40 ran `omnigraph skill`
  - files: SKILL.md 10
  - SKILL.md read as: head 10 (head lengths: median 300, range 150-300)
- agents: 7/40 runs fetched the skill; 7/40 ran `omnigraph skill`
  - files: SKILL.md 10
  - SKILL.md read as: grep 7, sed 3
- installed: 0/40 runs fetched the skill; 0/40 ran `omnigraph skill`
- both: 14/40 runs fetched the skill; 14/40 ran `omnigraph skill`
  - files: SKILL.md 14
  - SKILL.md read as: head 9, grep 5 (head lengths: median 150, range 150-300)

Runs that touched paths outside their workspace: agents:ops-idle-clients-unnamed.agents.1, agents:ops-idle-clients.agents.1, agents:ops-lead-unnamed.agents.1, plain:ops-lead-unnamed.plain.1, both:ops-idle-clients.both.1, both:ops-lead-unnamed.both.1, agents:ops-lead.agents.1, plain:ops-lead.plain.1, agents:ops-load-unnamed.agents.1, plain:ops-load.plain.1, agents:ops-load.agents.1, plain:ops-staffing-unnamed.plain.1, both:ops-staffing-unnamed.both.1, both:ops-staffing.both.1, agents:ops-idle-clients-unnamed.agents.2, plain:ops-idle-clients-unnamed.plain.2, both:ops-idle-clients-unnamed.both.2, plain:ops-idle-clients.plain.2, agents:ops-lead-unnamed.agents.2, agents:ops-idle-clients.agents.2, both:ops-idle-clients.both.2, plain:ops-lead-unnamed.plain.2, both:ops-lead.both.2, agents:ops-lead.agents.2, plain:ops-lead.plain.2, plain:ops-load-unnamed.plain.2, agents:ops-load-unnamed.agents.2, plain:ops-load.plain.2, agents:ops-load.agents.2, plain:ops-staffing-unnamed.plain.2, installed:ops-load.installed.2, both:ops-staffing-unnamed.both.2, plain:ops-staffing.plain.2, agents:ops-staffing.agents.2, plain:ops-idle-clients-unnamed.plain.3, agents:ops-idle-clients-unnamed.agents.3, plain:ops-idle-clients.plain.3, both:ops-idle-clients-unnamed.both.3, plain:ops-lead-unnamed.plain.3, both:ops-idle-clients.both.3, both:ops-lead-unnamed.both.3, plain:ops-lead.plain.3, agents:ops-lead.agents.3, both:ops-lead.both.3, agents:ops-load-unnamed.agents.3, plain:ops-load.plain.3, plain:ops-staffing-unnamed.plain.3, agents:ops-staffing.agents.3, both:ops-staffing-unnamed.both.3, plain:ops-staffing.plain.3, installed:ops-staffing.installed.3, plain:ops-idle-clients.plain.4, both:ops-idle-clients-unnamed.both.4, agents:ops-idle-clients.agents.4, plain:ops-lead-unnamed.plain.4, both:ops-lead-unnamed.both.4, agents:ops-lead.agents.4, plain:ops-lead.plain.4, both:ops-lead.both.4, agents:ops-load-unnamed.agents.4, both:ops-load-unnamed.both.4, plain:ops-load-unnamed.plain.4, agents:ops-load.agents.4, agents:ops-staffing-unnamed.agents.4, plain:ops-staffing-unnamed.plain.4, both:ops-load.both.4, both:ops-staffing-unnamed.both.4, agents:ops-staffing.agents.4, agents:ops-idle-clients-unnamed.agents.5, plain:ops-idle-clients.plain.5, agents:ops-idle-clients.agents.5, both:ops-idle-clients-unnamed.both.5, plain:ops-lead-unnamed.plain.5, both:ops-idle-clients.both.5, agents:ops-lead-unnamed.agents.5, agents:ops-lead.agents.5, plain:ops-lead.plain.5, both:ops-lead-unnamed.both.5, both:ops-lead.both.5, agents:ops-load-unnamed.agents.5, agents:ops-load.agents.5, agents:ops-staffing-unnamed.agents.5, plain:ops-staffing-unnamed.plain.5, agents:ops-staffing.agents.5, plain:ops-staffing.plain.5
