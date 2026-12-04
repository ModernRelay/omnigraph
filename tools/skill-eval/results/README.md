# Kept runs

The runs the skill and CLI changes cite, kept with `python3 run.py keep`. Each
folder holds the run's `meta.json` (CLI, Claude Code and model versions, arms,
tasks), `results.jsonl` (one record per agent run) and `report.md`. The
transcripts are not kept. Every run here was re-scored with the rules and
measures in `run.py` at the time it was kept.

| run | model | what it compares |
|---|---|---|
| `three-arms` | Haiku 5.5 | main's `SKILL.md`, the card, and the card with a grammar section, on the 31 tasks |
| `three-arms-h45` | Haiku 4.5 | the same three versions |
| `hint-h45` | Haiku 4.5 | the card with and without the error hint (`,hint`) |
| `ops-h45` | Haiku 4.5 | graph use: nothing set up, `AGENTS.md`, installed skill, both, on the 8 `ops-*` tasks |
| `ops-opus` | Opus 5.5 | the same arms |
| `opsbig-h45` | Haiku 4.5 | the same arms on the 9,000-record `fixture-ops` |
| `opsbig-opus` | Opus 5.5 | the same arms on the 9,000-record `fixture-ops` |
| `cli-opus` | Opus 5.5 | the simulated start-here help and export note (`,help,exportnote`), with and without `AGENTS.md` |
| `schema-opus` | Opus 5.5 | the simulated schema-guide pointers (`,schemaguide`) on the 7 schema tasks |

`ops-h45` and `ops-opus` ran on the first `fixture-ops`, whose 35 records were
the whole graph; `seed.py` has since added the filler, so their tasks now start
from the larger graph.
