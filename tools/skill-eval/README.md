# Cold-agent evaluation

Can an agent that has never seen Omnigraph write correct schemas, queries,
mutations, loads, schema changes, branch and history work, and a served
deployment from this skill alone? These tasks measure it. Each one gives a fresh agent a job on a small graph and checks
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

Adding `,hint` to a `builtin` or `DIR` arm (`--arm new-hint=DIR,hint`) makes
every failed `omnigraph` call, other than `omnigraph skill`, end with a line on
stderr naming `omnigraph skill show`. It measures whether an error message that
points at the skill gets agents to read it. Two more options measure what a
setup leaves behind, and combine with `,hint` and each other:

- `,agents` puts the fixture's `AGENTS.md`, with a `CLAUDE.md` that imports it,
  in the project, as onboarding writes them.
- `,installed` installs the arm's skill where Claude Code loads skills, so the
  agent sees its description from the first turn.

Three more simulate CLI changes before they are written, as `,hint` does:

- `,help`: top-level help opens with how to answer a question from a graph
  (`schema show`, `query`, `skill show`, and to query rather than export), and
  `export` describes itself as a copy for backup.
- `,exportnote`: `export` says on stderr that it writes the whole graph.
- `,schemaguide`: `schema` and `init` help, `schema plan`, `init` and a failed
  schema command name `references/schema-design.md`.

Only a `builtin` arm runs binaries that still embed the skill. The other arms
run copies of `omnigraph` and `omnigraph-server` with the skill's bytes blanked:
control agents did find the real binary through the wrapper script and ran
`strings` on it.

To compare two versions of the skill, give each its own arm in one run
(`--arm old=DIR --arm new=DIR`). Every arm runs each task in the same round, so
the arms share the time, the API's load and the machine, which separate runs do
not.

Agents read `SKILL.md` through `head`, `grep` or `sed` and rarely fetch a
reference, so the first screen of `SKILL.md` has to carry every rule an agent
needs, with a pointer to the reference that holds the rest. The report shows
which files agents fetched and how (whole, `head -N` and its length, `grep`).

One rule isolates every run: **an agent can read and write its run directory,
and read the system, and nothing else.** The system is `/usr` (not
`/usr/local`), `/bin`, `/sbin`, `/lib*`, `/etc`, `/dev` and `/proc`. The run
directory holds the workspace, an empty `HOME` and Claude config directory, a
`tmp/`, and the arm's own `bin/`, `lib/` and `skill/`. The unblanked binaries and
every other arm's skill are staged outside it, and the user's home, the
temporary directory's other entries, `/opt`, `/usr/local` and the user's own
installed `omnigraph` and `omnigraph-server` are hidden. `PATH` is the arm's `bin/`, a link to `node`
and the system directories. So no user memory, skills, plugins, Omnigraph
operator config, local checkouts, other run or other arm reaches the agent. Web
tools are disabled; Bash can still reach the network, so the report lists any
run that fetched something (a URL off this machine, `git clone`, a package
install).

On Linux `bwrap` enforces the rule as an allow-list: it mounts only the paths
of `SYSTEM_READ` (the tuple the report's path check also reads), `/dev`,
`/proc`, the directories `claude` and `node` run from, and the run directory.
Nothing else exists in the jail, so a checkout or a build directory is not
there to read. On macOS `sandbox-exec` starts from "allow everything" and
denies the user's home, `/Users`, `/Volumes`, this checkout, the temporary
directory's other entries and the user's installed Omnigraph binaries, so
another path outside those stays readable there. Neither tool unshares the
network: an agent can reach another run's server on `127.0.0.1`, and Bash can
fetch from the network.

`run` refuses to start on a host with neither tool, or where the tool cannot
start an agent (`bwrap` without permission to create a namespace; it adds
`--unshare-user` where that helps), unless you pass `--no-sandbox`. It records
the tool in `meta.json`. The report lists every run that named an absolute path
outside its run directory, or a `..` that leaves it, in any tool input: the
words of a Bash command and the `file_path`, `path` and `pattern` of Read,
Write, Edit, Grep and Glob. A run without isolation is still listed; it is not
prevented. `validate` checks the layout of each arm's run directory and the
escape cases the report must list, and where the host has a sandbox tool it
starts an agent in the jail and runs escapes (the staging directory, the home,
a shared `/tmp` file, the installed binaries, a task file and the skill in this
checkout) that must fail. It ran under `bwrap` on Linux; the `sandbox-exec`
path has not been run.

```bash
python3 run.py validate          # every reference solution passes, no check passes untouched, rule cases and isolation hold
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
- **Graph use.** The share of runs that queried, wrote or exported the graph,
  and of those, the share that printed the schema (`omnigraph schema show`)
  before their first such command.
- **Schema guide.** Of the runs that wrote a schema (a `.pg`, `init --schema`,
  `schema plan` or `apply`), the share that read `references/schema-design.md`,
  and the share that read it before that first write.
- **Rules.** `RULES` in `run.py` scores how the agent worked, from the
  transcript, apart from whether the task passed. Examples: a schema plan before
  every apply, lint after writing a `.gq`, no rebuilding or overwriting the
  fixture graph, and doing the selecting, counting and ordering in the query
  rather than piping results into `grep`, `sort`, `wc` or `jq select`, or
  exporting the graph and searching the file, or reading an export printed to
  the screen or a pipe (`no-dump-read`). A run can pass and still break
  one. A script written with the Write tool and then run is not read, so a
  filter inside one goes unseen. `RULE_CASES` pins down what
  each rule should say about given commands, and `validate` checks them.
- **Keeping results.** `runs/` is gitignored. `python3 run.py keep runs/<run>`
  copies a run's summaries (`meta.json`, `results.jsonl` and its report, not the
  transcripts) into `results/<run>/`, which is tracked, with each arm's skill
  named relative to the repository. Keep every run a PR or decision cites, so
  its numbers can be checked and re-cut.
- **Pooling runs.** `report runs/a=old runs/b=old runs/c=new` relabels and pools
  runs. Runs made at different times differ in more than the arm, though, so
  prefer arms in one run.

## Tasks

A task is one TOML file in `tasks/`: the `prompt`, a reference `solution` (a
shell script), and `checks`. `graph` names the fixture directory the task
starts from (default `fixture`), or is `none`. `preamble` is what the prompt
says first: `graph` (the default with a graph) introduces `./graph.omni`, `cli`
(the default without one) only the CLI, and `none` nothing, as a user asking a
plain question would. `files` copies inputs from `files/<task>/`. Check kinds:

- `query`: run a named query from the agent's file with `params`; compare `rows`
  (column order is free; row order only with `ordered = true`).
- `gq`: run a hidden query against the graph and compare `rows`.
- `sh`: a shell command that must exit 0.

`setup` runs a shell script in the workspace before the agent starts (with
`$FIXTURE` naming the task's fixture directory, or `fixture/` for a task without
a graph), for history or files the agent must find.

A fixture directory holds `schema.pg` and `seed.jsonl` (or a `seed.py` that
prints it, for a graph too large to keep as a file), and optionally
`project/`, copied into the workspace, and the `AGENTS.md` an `,agents` arm
adds. `fixture/` is a small company whose names match everyday words.
`fixture-ops/` is a consultancy whose questions use everyday words that name
none of its types, properties or edges ("who is on the billing migration" is
`Actor`, `Staffed` and `Engagement`), with notes in `project/` that are out of
date, so an agent that answers from them fails. The records the questions are
about sit among about 9,000 filler records, so printing the whole graph
(`omnigraph export`) cannot show the answer; `no-dump-read` flags a run that
tries. Its eight `ops-*` tasks ask
four questions twice: naming the graph, and as a user would, without naming
Omnigraph (`-unnamed`, `preamble = "none"`). Add a task by writing its file,
then run `validate`.

The first 24 tasks were written alongside the `SKILL.md` rewrite. The seven
added after it (`blob-attach`, `commit-blame`, `cross-team-work`,
`role-to-node`, `serve-stored-query`, `undo-bad-load`, `vector-search`) were
not used to tune any version, and need a reference to finish: a Blob, a scoped
vector search, a schema refactor that moves data, a correlated negation,
undoing one commit, finding who made a change, and a cluster served with a
stored query and a policy. Keep tasks held out like this when changing the
skill, or the suite measures what it was tuned on.
