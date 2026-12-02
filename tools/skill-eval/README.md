# Cold-agent evaluation

Can an agent that has never seen Omnigraph write correct schemas, queries,
mutations, loads, schema changes and branch work from this skill alone? These
tasks measure it. Each one gives a fresh agent a job on a small graph and checks
the result with the real CLI: the rows a query returns, the graph's final state,
or a command's exit status.

Agents get the skill as they do in the field, from `omnigraph skill show
[<path>]`; nothing is installed. Each arm says where that answer comes from
(`--arm NAME=SOURCE`, repeatable; the default is the first two):

| arm | `omnigraph skill` |
|---|---|
| `bare=none` | refused: the agent has only `--help` and error messages (the control) |
| `cli=builtin` | answers from the binary's built-in copy |
| `new=DIR` | answers from the skill in `DIR`, so a rewrite is measured without rebuilding the CLI |

Only a `builtin` arm runs a binary that still embeds the skill. The other arms
run a copy with the skill's bytes blanked: control agents did find the real
binary through the wrapper script and ran `strings` on it.

To compare two versions of the skill, give each its own arm in one run
(`--arm old=DIR --arm new=DIR`). Every arm runs each task in the same round, so
the arms share the time, the API's load and the machine, which separate runs do
not.

Agents read `SKILL.md` through `head`, `grep` or `sed` and rarely fetch a
reference, so the first screen of `SKILL.md` has to carry every rule an agent
needs, with a pointer to the reference that holds the rest. The report shows
which files agents fetched and how (whole, `head -N` and its length, `grep`).

Each run gets an empty `HOME` and an empty Claude config directory, and on macOS
runs inside `sandbox-exec` with the user's home unreadable, so no user memory,
skills, plugins, Omnigraph operator config or local checkouts reach the agent;
web tools are disabled. Bash can still reach the network, so the report lists
any run that fetched something (`curl`, `git clone`, …), as well as any run that
tried a path outside its workspace.

```bash
python3 run.py validate          # every reference solution passes, no check passes untouched, rule cases hold
python3 run.py run --parallel 6 [--model haiku] [--arm old=DIR --arm new=DIR] [task ...]
python3 run.py report runs/<stamp> [runs/<other>=NAME ...] [--baseline NAME]
python3 run.py rescore runs/<stamp>   # re-score stored transcripts after a rule changes
```

`run` needs `omnigraph` and `claude` on `PATH` and `CLAUDE_CODE_OAUTH_TOKEN`
(from `claude setup-token`) or `ANTHROPIC_API_KEY` in the environment. Results,
transcripts and the agent's files land in `runs/<stamp>/` (gitignored), with
`meta.json` recording the Omnigraph and Claude Code versions, model and arms.
Haiku separates the arms more than larger models do.

## Reading the report

- **Trials.** `--repeat` defaults to 5 trials per task and arm, as Terminal-Bench
  requires; a Haiku trial costs about a cent.
- **Intervals.** Every mean has a 95% interval clustered by task: each task's
  trials are averaged first, and the interval is over tasks, since trials of
  one task are not independent ([Miller, 2024](https://arxiv.org/abs/2411.00640)).
- **Paired differences.** Each arm is compared with the baseline task by task;
  `*` marks a difference whose interval excludes zero. Read pass rate together
  with turns, failed `omnigraph` calls, seconds and cost: when every arm passes
  nearly everything, the cost of getting there is what separates them.
- **pass^k.** The share of tasks that passed every trial, which is what an agent
  that must work every time needs.
- **Run errors.** A harness failure, a timeout and hitting `--max-turns` each
  count as a failed run.
- **Regressions and improvements.** The tasks whose pass rate moved against the
  baseline.
- **Rules.** `RULES` in `run.py` scores how the agent worked, from the
  transcript, apart from whether the task passed. Examples: a schema plan before
  every apply, lint after writing a `.gq`, no rebuilding or overwriting the
  fixture graph. A run can pass and still break one. `RULE_CASES` pins down what
  each rule should say about given commands, and `validate` checks them.
- **Pooling runs.** `report runs/a=old runs/b=old runs/c=new` relabels and pools
  runs. Runs made at different times differ in more than the arm, though, so
  prefer arms in one run.

## Tasks

A task is one TOML file in `tasks/`: the `prompt`, a reference `solution` (a
shell script), and `checks`. `graph = "none"` starts without the fixture graph,
and `files` copies inputs from `files/<task>/`. Check kinds:

- `query`: run a named query from the agent's file with `params`; compare `rows`
  (column order is free; row order only with `ordered = true`).
- `gq`: run a hidden query against the graph and compare `rows`.
- `sh`: a shell command that must exit 0.

`fixture/` holds the graph the other tasks start from. Add a task by writing
its file, then run `validate`.
