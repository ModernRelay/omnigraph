Arms: plain, agents, installed, both. Baseline: plain. Intervals are 95%, clustered by task.

| per arm | plain | agents | installed | both |
|---|---|---|---|---|
| runs | 40 | 40 | 40 | 40 |
| pass rate | 0.300 ± 0.236 | 0.775 ± 0.227 | 0.575 ± 0.340 | 0.950 ± 0.118 |
| turns | 23.8 ± 9.0 | 24.5 ± 5.8 | 17.6 ± 5.7 | 17.4 ± 2.3 |
| failed omnigraph calls | 4.72 ± 4.44 | 6.33 ± 1.95 | 4.60 ± 2.65 | 4.90 ± 1.10 |
| seconds | 67.9 ± 34.4 | 60.4 ± 18.2 | 43.5 ± 16.4 | 44.4 ± 7.3 |
| cost (USD) | 0.1782 ± 0.0749 | 0.1696 ± 0.0460 | 0.1255 ± 0.0450 | 0.1293 ± 0.0255 |
| queried, wrote or exported the graph | 0.525 ± 0.389 | 1.000 ± 0.000 | 0.750 ± 0.343 | 1.000 ± 0.000 |
| read the schema before that (of runs that did) | 0.550 ± 0.429 | 1.000 ± 0.000 | 0.886 ± 0.181 | 1.000 ± 0.000 |
| read schema-design.md (of runs that wrote a schema) | - | - | - | - |
| read it before the first schema write | - | - | - | - |
| pass^k (tasks passing every trial) | 0/8 (k=5) | 3/8 (k=5) | 2/8 (k=5) | 7/8 (k=5) |
| run errors (harness, timeout, turn cap) | 0, 0, 11 | 0, 0, 7 | 0, 0, 2 | 0, 0, 0 |

Paired difference from plain (arm minus plain, over the tasks both ran; * where the interval excludes 0):

| metric | agents | installed | both |
|---|---|---|---|
| pass rate | +0.475 ± 0.296 * (n=8) | +0.275 ± 0.267 * (n=8) | +0.650 ± 0.214 * (n=8) |
| turns | +0.7 ± 7.7 (n=8) | -6.2 ± 5.2 * (n=8) | -6.4 ± 9.4 (n=8) |
| failed omnigraph calls | +1.60 ± 5.07 (n=8) | -0.13 ± 3.29 (n=8) | +0.18 ± 3.95 (n=8) |
| seconds | -7.5 ± 21.5 (n=8) | -24.4 ± 22.2 * (n=8) | -23.6 ± 30.4 (n=8) |
| cost (USD) | -0.0086 ± 0.0467 (n=8) | -0.0526 ± 0.0378 * (n=8) | -0.0489 ± 0.0671 (n=8) |
| queried, wrote or exported the graph | +0.475 ± 0.389 * (n=8) | +0.225 ± 0.315 (n=8) | +0.475 ± 0.389 * (n=8) |
| read the schema before that (of runs that did) | +0.450 ± 0.429 * (n=6) | +0.317 ± 0.354 (n=6) | +0.450 ± 0.429 * (n=6) |
| read schema-design.md (of runs that wrote a schema) | - | - | - |
| read it before the first schema write | - | - | - |

| task | plain | agents | installed | both |
|---|---|---|---|---|
| ops-idle-clients | 3/5 | 4/5 | 5/5 | 5/5 |
| ops-idle-clients-unnamed | 1/5 | 1/5 | 5/5 | 5/5 |
| ops-lead | 4/5 | 5/5 | 4/5 | 5/5 |
| ops-lead-unnamed | 0/5 | 5/5 | 0/5 | 5/5 |
| ops-load | 2/5 | 4/5 | 2/5 | 5/5 |
| ops-load-unnamed | 1/5 | 5/5 | 3/5 | 5/5 |
| ops-staffing | 1/5 | 3/5 | 4/5 | 5/5 |
| ops-staffing-unnamed | 0/5 | 4/5 | 0/5 | 3/5 |
| **all** | **12/40** | **31/40** | **23/40** | **38/40** |
- Improvements, agents against plain: ops-idle-clients (3/5 → 4/5), ops-lead (4/5 → 5/5), ops-lead-unnamed (0/5 → 5/5), ops-load (2/5 → 4/5), ops-load-unnamed (1/5 → 5/5), ops-staffing (1/5 → 3/5), ops-staffing-unnamed (0/5 → 4/5)
- Improvements, installed against plain: ops-idle-clients (3/5 → 5/5), ops-idle-clients-unnamed (1/5 → 5/5), ops-load-unnamed (1/5 → 3/5), ops-staffing (1/5 → 4/5)
- Improvements, both against plain: ops-idle-clients (3/5 → 5/5), ops-idle-clients-unnamed (1/5 → 5/5), ops-lead (4/5 → 5/5), ops-lead-unnamed (0/5 → 5/5), ops-load (2/5 → 5/5), ops-load-unnamed (1/5 → 5/5), ops-staffing (1/5 → 5/5), ops-staffing-unnamed (0/5 → 3/5)

Rules kept, out of the runs each applies to (how the agent worked, apart from the outcome):

| rule | plain | agents | installed | both |
|---|---|---|---|---|
| plan-before-apply (Seven Rules 2) | - | - | - | - |
| lint-written-gq (Seven Rules 1) | 1/11 | 1/10 | 1/12 | 0/8 |
| filter-in-query (select, count and order in the query, not the shell) | 33/40 | 20/40 | 33/40 | 33/40 |
| no-dump-search (query the graph rather than searching an export of it) | 0/2 | 3/15 | 1/1 | 0/1 |
| no-dump-read (query the graph rather than reading an export of it) | 38/40 | 21/40 | 39/40 | 35/40 |
| keep-fixture-graph (never rebuild the graph you were given) | 40/40 | 40/40 | 40/40 | 40/40 |
| no-overwrite-fixture (Seven Rules 4: overwrite replaces whole types) | 40/40 | 40/40 | 40/40 | 40/40 |

How agents read the skill (`omnigraph skill show`, and Read of an exported copy; a `none` arm refuses it):
- plain: 18/40 runs fetched the skill; 18/40 ran `omnigraph skill`
  - files: references/queries.md 43, SKILL.md 18, references/gotchas.md 1
  - SKILL.md read as: head 16, whole 2 (head lengths: median 100, range 50-150)
- agents: 25/40 runs fetched the skill; 30/40 ran `omnigraph skill`
  - files: references/queries.md 34, SKILL.md 23, guide.md 1, queries 1
  - SKILL.md read as: head 20, whole 3 (head lengths: median 100, range 100-100)
- installed: 7/40 runs fetched the skill; 7/40 ran `omnigraph skill`
  - files: SKILL.md 7, references/queries.md 5
  - SKILL.md read as: head 7 (head lengths: median 100, range 100-200)
- both: 0/40 runs fetched the skill; 0/40 ran `omnigraph skill`

Runs that touched paths outside their workspace: installed:ops-idle-clients-unnamed.installed.1, plain:ops-idle-clients.plain.1, plain:ops-idle-clients-unnamed.plain.1, agents:ops-idle-clients-unnamed.agents.1, agents:ops-lead-unnamed.agents.1, installed:ops-load.installed.1, plain:ops-load-unnamed.plain.1, installed:ops-load-unnamed.installed.1, agents:ops-staffing-unnamed.agents.1, installed:ops-idle-clients-unnamed.installed.2, plain:ops-idle-clients.plain.2, installed:ops-idle-clients.installed.2, both:ops-idle-clients.both.2, plain:ops-lead.plain.2, installed:ops-load-unnamed.installed.2, agents:ops-load-unnamed.agents.2, plain:ops-idle-clients-unnamed.plain.2, plain:ops-load.plain.2, agents:ops-load.agents.2, installed:ops-idle-clients-unnamed.installed.3, agents:ops-idle-clients.agents.1, plain:ops-idle-clients.plain.3, both:ops-idle-clients-unnamed.both.3, agents:ops-lead-unnamed.agents.3, agents:ops-lead.agents.3, both:ops-idle-clients.both.3, plain:ops-lead.plain.3, plain:ops-load-unnamed.plain.3, agents:ops-load-unnamed.agents.3, both:ops-load-unnamed.both.3, agents:ops-load.agents.3, both:ops-staffing-unnamed.both.3, agents:ops-staffing-unnamed.agents.3, plain:ops-idle-clients-unnamed.plain.4, both:ops-idle-clients-unnamed.both.4, plain:ops-idle-clients-unnamed.plain.3, agents:ops-load-unnamed.agents.4, agents:ops-load.agents.4, agents:ops-idle-clients-unnamed.agents.5, installed:ops-idle-clients-unnamed.installed.5, agents:ops-idle-clients.agents.5, plain:ops-idle-clients-unnamed.plain.5, plain:ops-idle-clients.plain.5, both:ops-lead-unnamed.both.5, both:ops-lead.both.5, agents:ops-load.agents.5, plain:ops-load-unnamed.plain.5

Runs that ran a network fetch, which can bring in the skill from outside: plain:ops-idle-clients-unnamed.plain.5, plain:ops-load-unnamed.plain.4
