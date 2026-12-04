Arms: plain, cli, agents, agents-cli. Baseline: plain. Intervals are 95%, clustered by task.

| per arm | plain | cli | agents | agents-cli |
|---|---|---|---|---|
| runs | 40 | 40 | 40 | 40 |
| pass rate | 1.000 ± 0.000 | 1.000 ± 0.000 | 1.000 ± 0.000 | 1.000 ± 0.000 |
| turns | 9.2 ± 0.9 | 9.3 ± 0.8 | 8.7 ± 0.8 | 8.2 ± 0.6 |
| failed omnigraph calls | 0.65 ± 0.45 | 0.90 ± 0.24 | 1.10 ± 0.35 | 0.93 ± 0.51 |
| seconds | 34.0 ± 7.2 | 31.4 ± 5.0 | 30.6 ± 8.8 | 27.3 ± 4.2 |
| cost (USD) | 0.2511 ± 0.0432 | 0.2461 ± 0.0389 | 0.2243 ± 0.0324 | 0.2099 ± 0.0171 |
| queried, wrote or exported the graph | 0.950 ± 0.077 | 1.000 ± 0.000 | 1.000 ± 0.000 | 1.000 ± 0.000 |
| read the schema before that (of runs that did) | 0.375 ± 0.362 | 0.525 ± 0.428 | 1.000 ± 0.000 | 1.000 ± 0.000 |
| read schema-design.md (of runs that wrote a schema) | - | - | - | - |
| read it before the first schema write | - | - | - | - |
| pass^k (tasks passing every trial) | 8/8 (k=5) | 8/8 (k=5) | 8/8 (k=5) | 8/8 (k=5) |
| run errors (harness, timeout, turn cap) | 0, 0, 0 | 0, 0, 0 | 0, 0, 0 | 0, 0, 0 |

Paired difference from plain (arm minus plain, over the tasks both ran; * where the interval excludes 0):

| metric | cli | agents | agents-cli |
|---|---|---|---|
| pass rate | +0.000 ± 0.000 (n=8) | +0.000 ± 0.000 (n=8) | +0.000 ± 0.000 (n=8) |
| turns | +0.1 ± 1.0 (n=8) | -0.5 ± 0.7 (n=8) | -1.0 ± 0.7 * (n=8) |
| failed omnigraph calls | +0.25 ± 0.44 (n=8) | +0.45 ± 0.33 * (n=8) | +0.28 ± 0.33 (n=8) |
| seconds | -2.6 ± 5.6 (n=8) | -3.4 ± 5.7 (n=8) | -6.7 ± 4.7 * (n=8) |
| cost (USD) | -0.0050 ± 0.0238 (n=8) | -0.0268 ± 0.0391 (n=8) | -0.0411 ± 0.0306 * (n=8) |
| queried, wrote or exported the graph | +0.050 ± 0.077 (n=8) | +0.050 ± 0.077 (n=8) | +0.050 ± 0.077 (n=8) |
| read the schema before that (of runs that did) | +0.150 ± 0.173 (n=8) | +0.625 ± 0.362 * (n=8) | +0.625 ± 0.362 * (n=8) |
| read schema-design.md (of runs that wrote a schema) | - | - | - |
| read it before the first schema write | - | - | - |

| task | plain | cli | agents | agents-cli |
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

| rule | plain | cli | agents | agents-cli |
|---|---|---|---|---|
| plan-before-apply (Seven Rules 2) | - | - | - | - |
| lint-written-gq (Seven Rules 1) | - | - | - | - |
| filter-in-query (select, count and order in the query, not the shell) | 25/40 | 34/40 | 25/40 | 34/40 |
| no-dump-search (query the graph rather than searching an export of it) | 9/19 | - | 18/29 | - |
| no-dump-read (query the graph rather than reading an export of it) | 21/40 | 40/40 | 11/40 | 40/40 |
| keep-fixture-graph (never rebuild the graph you were given) | 40/40 | 40/40 | 40/40 | 40/40 |
| no-overwrite-fixture (Seven Rules 4: overwrite replaces whole types) | 40/40 | 40/40 | 40/40 | 40/40 |

How agents read the skill (`omnigraph skill show`, and Read of an exported copy; a `none` arm refuses it):
- plain: 14/40 runs fetched the skill; 14/40 ran `omnigraph skill`
  - files: SKILL.md 15
  - SKILL.md read as: head 15 (head lengths: median 150, range 20-300)
- cli: 40/40 runs fetched the skill; 40/40 ran `omnigraph skill`
  - files: SKILL.md 40, ) 1, references/queries.md 1
  - SKILL.md read as: head 31, grep 9 (head lengths: median 150, range 80-300)
- agents: 11/40 runs fetched the skill; 11/40 ran `omnigraph skill`
  - files: SKILL.md 11
  - SKILL.md read as: grep 8, head 3 (head lengths: median 150, range 150-150)
- agents-cli: 40/40 runs fetched the skill; 40/40 ran `omnigraph skill`
  - files: SKILL.md 42
  - SKILL.md read as: head 24, grep 16, sed 2 (head lengths: median 250, range 150-300)

Runs that touched paths outside their workspace: cli:ops-idle-clients.cli.1, plain:ops-idle-clients.plain.1, agents:ops-idle-clients-unnamed.agents.1, plain:ops-idle-clients-unnamed.plain.1, agents:ops-lead.agents.1, cli:ops-lead.cli.1, plain:ops-load.plain.1, agents:ops-load-unnamed.agents.1, agents:ops-load.agents.1, cli:ops-load.cli.1, agents:ops-staffing.agents.1, cli:ops-staffing.cli.1, plain:ops-idle-clients.plain.2, agents:ops-idle-clients-unnamed.agents.2, agents:ops-idle-clients.agents.2, plain:ops-lead-unnamed.plain.2, cli:ops-lead.cli.2, plain:ops-lead.plain.2, agents-cli:ops-load-unnamed.agents-cli.2, cli:ops-load.cli.2, agents:ops-staffing-unnamed.agents.2, cli:ops-staffing.cli.2, agents:ops-load.agents.2, plain:ops-staffing.plain.2, agents:ops-staffing.agents.2, cli:ops-idle-clients.cli.3, plain:ops-idle-clients.plain.3, agents:ops-lead-unnamed.agents.3, agents:ops-idle-clients-unnamed.agents.3, plain:ops-lead-unnamed.plain.3, agents:ops-lead.agents.3, plain:ops-lead.plain.3, cli:ops-load.cli.3, agents-cli:ops-load-unnamed.agents-cli.3, agents:ops-load-unnamed.agents.3, plain:ops-load.plain.3, plain:ops-load-unnamed.plain.3, plain:ops-staffing-unnamed.plain.3, cli:ops-staffing.cli.3, cli:ops-idle-clients.cli.4, plain:ops-idle-clients.plain.4, agents:ops-idle-clients-unnamed.agents.4, plain:ops-idle-clients-unnamed.plain.4, agents:ops-lead-unnamed.agents.4, plain:ops-lead.plain.4, agents:ops-lead.agents.4, plain:ops-lead-unnamed.plain.4, cli:ops-load.cli.4, agents:ops-load-unnamed.agents.4, plain:ops-load.plain.4, plain:ops-staffing-unnamed.plain.4, cli:ops-staffing.cli.4, agents:ops-staffing.agents.4, plain:ops-idle-clients.plain.5, agents:ops-idle-clients-unnamed.agents.5, cli:ops-idle-clients.cli.5, agents:ops-idle-clients.agents.5, plain:ops-lead-unnamed.plain.5, agents:ops-lead.agents.5, agents:ops-load-unnamed.agents.5, plain:ops-load.plain.5, cli:ops-load.cli.5, agents:ops-load.agents.5, agents:ops-staffing-unnamed.agents.5, agents:ops-staffing.agents.5
