# Cold-agent evaluation

Can an agent that has never seen Omnigraph write correct schemas, queries,
mutations, loads, schema changes and branch work from this skill alone? These
tasks measure it. Each one gives a fresh agent a job on a small graph and checks
the result with the real CLI: the rows a query returns, the graph's final state,
or a command's exit status.

Agents get the skill as they do in the field, from `omnigraph skill show
[<path>]`; nothing is installed. The same tasks run under two setups:

| arm | `omnigraph skill` |
|---|---|
| `bare` | refused: the agent has only `--help` and error messages (the control) |
| `cli` | answers, from the binary's built-in copy or from `--skill-dir` |

Agents read `SKILL.md` through `head`, `grep` or `sed` and rarely fetch a
reference, so the first screen of `SKILL.md` has to carry every rule an agent
needs, with a pointer to the reference that holds the rest. The report shows
which files agents fetched and how (whole, `head -N` and its length, `grep`).
`--skill-dir` serves a rewritten skill through `omnigraph skill`, so a change to
it is measured without rebuilding the CLI.

Each run gets an empty `HOME` and an empty Claude config directory, and on macOS
runs inside `sandbox-exec` with the user's home unreadable, so no user memory,
skills, plugins, Omnigraph operator config or local checkouts reach the agent;
web tools are disabled. The report lists any run that tried a path outside its
workspace.

```bash
python3 run.py validate          # every reference solution passes, and no check passes untouched
python3 run.py run --repeat 2 --parallel 6 [--model haiku] [--skill-dir ../../skills/omnigraph] [task ...]
python3 run.py report runs/<stamp>
```

`run` needs `omnigraph` and `claude` on `PATH` and `CLAUDE_CODE_OAUTH_TOKEN`
(from `claude setup-token`) or `ANTHROPIC_API_KEY` in the environment. Pass
`--skill-dir ../../skills/omnigraph` to test this checkout's skill rather than the installed
binary's. Results, transcripts and the agent's files land in `runs/<stamp>/`
(gitignored); `report.md` there has the pass table, mean turns and time, failed
`omnigraph` calls, and how agents read the skill. Haiku separates the setups
more than larger models do.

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
