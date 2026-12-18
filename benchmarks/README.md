# Benchmark catalog

Start with a named scenario or your own YAML:

```bash
omnigraph-bench list scenarios
omnigraph-bench show tiny-read
omnigraph-bench run tiny-read
omnigraph-bench run --config benchmarks/custom.example.yaml
```

The [shared config](benchmarks.yaml) defines all scenarios and suites. GQT files
hold the data, operations and expected results:

```text
benchmarks/
  fixtures/            # starting states; registered references/preparation together
  workloads/           # operations and verification
  deferred/            # inactive sources awaiting language/executor support
  benchmarks.yaml      # scenario names, suites and run settings
  custom.example.yaml  # optional example to copy
  README.md
```

Use `omnigraph-bench --help`, `help config` or `help cache` for the complete
workflow. `help --json` describes this binary's commands for agents. Discovery
works with a debug build; measurements require the qualified release build
[described below](#run-locally). A second catalog with the same layout, kept
elsewhere, joins this one on the command line: `--catalog benchmarks --catalog
/path/to/other`, repeatable on `run`, `report`, `show` and `list`; a name
resolves in the first catalog that declares it. A catalog suite is a named
list of scenario IDs. Use `suite run FILE` for a standalone suite YAML file.

## End-to-end workloads

All active benchmarks are fixture/workload GQT pairs in the shared catalog.
The `end-to-end`, `query-shapes` and `traversal` suites contain bounded graph
operation representatives. Run `omnigraph-bench list scenarios` for the exact
inventory. The default remains `local-fast`.

The representatives have independent expected rows and new experiment identities.
Their fixture sizes, cache preparation and repetition boundaries differ from
the historical Rust instruments; their timing series must not be combined.

Unsupported workloads are preserved temporarily in [deferred/](deferred/README.md).
Cleanup and optimization require GQ support. The HTTP concurrency and streaming
instruments require an executor that preserves their transport; embedded
concurrency is a [measured block](#measured-concurrent-blocks). The preserved sources are outside Cargo discovery
and are not active scenarios. Read-only HTTP acquisition runs the same
scenarios against a server, below.
Raw Lance and Rust collection comparisons are retired from the benchmark suite.

### The same scenario against a server

A scenario names what is measured; `run … --server=<url>` names where. The 13
read-only query scenarios of `query-shapes` and the three hop traversals of
`traversal` run against a provisioned `omnigraph-server`: their workloads hold
a warm-up read, the measured read, a `--- restart` and a verification read, and
on the server the restart is the long-running lifecycle's no-op (a step
receipt with no door opened). Six of the suite's scenarios have no served door:
`e2e-query-destination-search`, `e2e-nearest-prefilter`,
`e2e-nearest-nprobes-one` and `e2e-rrf-traversal` need indexes (search,
nearest and RRF), and `e2e-traversal-selective-csr` and
`e2e-traversal-selective-indexed` pin a traversal path; a served run of those
is refused by name before any request. The served point of a scenario is
distinct from its embedded point: the target, the receipt's backend and the
`--network-position` level (`same-host` unless given) enter `point_id`.

A served run requires an externally provisioned graph and a typed deployment
receipt. One invocation binds one graph and dataset recipe, so run different
fixture recipes separately. Server build and dataset facts remain declared,
server counters remain absent, and these records are claim-ineligible. See the
[served acquisition guide](../crates/omnigraph-bench/README.md#served-read-only-acquisition)
for the command, receipt fields, cache semantics and evidence boundaries.

## Configuration

One [version-2 YAML file](benchmarks.yaml) defines named scenarios. A scenario
pairs a fixture with a workload and selects one measured operation. Suites
select scenario IDs without duplicating their definitions. With no name,
`run` uses the catalog's `run` list. The repository selects only `local-fast`.
Large histories and registered FinBench require explicit selection.

`omnigraph-bench run NAME` always looks up a scenario or suite in the catalog,
even when the working directory contains a file named `NAME`. To replace
`run CASE.yaml` or its `--dataset` and `--queries` overrides, put the fixture
and workload paths in a config and use `run --config FILE`. For a one-off
[explicit pair](#run-locally), use `suite run` with both paths and a measured step.

- `fixtures/*.gqt` contains schema, seed and preparation/history steps. A
  recipe ending in `--- optimize` is the optimized state of the store the
  recipe before it loads (`tiny_graph_optimized.gqt` beside `tiny_graph.gqt`),
  so one workload measures both and a report holds them side by side; the
  step is part of the recipe's identity, and `check` runs it on the empty
  graph like every other step.
- `fixtures/finbench/` keeps a registered graph's logical reference and GQT
  preparation together. The invocation supplies its physical source bundle.
- `workloads/*.gqt` omits schema/seed and contains optional preparation reads,
  the selected operation, then explicit verification. A workload whose
  selected operation is a `--- concurrent measured` block carries its run in a
  `--- bench` section, and its scenario names no `measured_step`
  ([measured blocks](#measured-concurrent-blocks)).
- `defaults` supplies repetitions and the embedded protocol settings; a
  scenario may override them. The budget is not a catalog setting: it is the
  workload's `timeout_ms`, one number per benchmark ([the budget](#the-budget)). A served run derives `reset: none` and
  `attribution: off`, which only the scenario's own `protocol` block overrides.
  `--repetitions` changes only sample quantity. No scenario and no default
  names an environment: the run does.

Use the complete [custom example](custom.example.yaml), or generate a config
from the parser's exact selected operation:

```bash
omnigraph-bench show --workload benchmarks/workloads/tiny_read.gqt
omnigraph-bench init --fixture benchmarks/fixtures/tiny_graph.gqt \
  --workload benchmarks/workloads/tiny_read.gqt --step 1 --output custom.yaml
omnigraph-bench show custom --config custom.yaml
omnigraph-bench run --config custom.yaml
```

`init` refuses existing files. Put the output YAML in a directory containing
both sources. YAML paths resolve relative to its directory and stay within it;
absolute paths, parent traversal and symlink escapes are refused. CLI file
arguments are relative to the working directory. An explicit `--config` never
falls back to another config. With no `--config`, the CLI searches the working
directory and its ancestors for `benchmarks.yaml` or `benchmarks/benchmarks.yaml`.

A minimal config inherits five repetitions, per-phase attribution, manual
scheduling and a monotonic timer; its budget is each workload's `timeout_ms`. The environment is the
run's: `--server` names a server, `--store` a fixture store (a directory or an
`s3://` prefix, the latter with `--backend`) at the `clone` reset level, whose
completed records the store keeps and `report` reads back as a series,
`--bases` beside it names where its bases are looked up when that is not the
store, and
`--at <ref>` beside it measures a commit's `omnigraph` from the store's
`builds/`, and `--server` naming no URL beside a store of either kind starts
the build's `omnigraph-server` for every repetition over a frozen cluster
root, at the `clone` reset level too
([below](#the-same-block-against-the-builds-server)); and
without either the host's local default applies (APFS/clonefile on macOS,
qualified XFS/plain-copy elsewhere), so the one file runs on a macOS
workstation and on a qualified Linux XFS volume alike; the reset level follows
the environment unless `protocol.reset` overrides it. `show` reports the resolved value for the host and the record
carries the run's. The resolved backend is part of a scenario's point identity,
so APFS and XFS runs of one id are distinct points; `branch-merge-d50-process-cold`
and `branch-merge-d50-history64` (suites `aws-xfs-process-cold` and
`aws-xfs-history64`) are the lab's XFS points by where the lab runs them.
`show` reports all effective settings before a run, the budget among them as
`protocol.deadline_seconds`, read off the workload. Protocol fields a catalog
sets are `attribution`, `schedule`, `reset` and `timer`.

### The budget

A benchmark's budget is one number, in its workload: the `timeout_ms` of the
`--- runner` section, the same field a GQT case declares for the corpus
runner (at most 600000, ten minutes). The harness reads it into the plan's
`protocol.deadline_seconds` (whole seconds, rounded up) and holds the measured
step to it, from Begin to Settled, counted past a measured block's declared
warmup and duration. The phases around the step are not charged to it: the
fresh process's store open and the setup steps before Begin, and the
verification reads after Settled, run under the harness's own ceiling, the
budget past the block's run or 300 seconds, whichever is larger
(`worker_prepare_timeout` and its siblings are defects, never not-finished
rows). The worker's own whole-file timer is the three ceilings in a row, built
from the same whole seconds, so it never fires before the supervisor's. On the
served and process routes the GQT client's per-request timeout is that ceiling
too, never the budget, so a request past the budget ends on the supervisor's
deadline and not on the client. Every workload declares `timeout_ms` (the
parser requires it). A catalog names no deadline; one that carries
`deadline_seconds` is refused as an unknown field.

The budget is not a pass or fail line. A scenario whose measured step runs
past it (`operation_deadline_exceeded` from the supervisor; `gqt_budget_exceeded`
is the worker's own stop landing in the step, a backstop) is not finished; a
setup step is not held to it, and a verification step past the harness's
ceiling after the step settled stays a verification failure. A scenario past
its budget is recorded as not finished: the `--json` summary
carries it under `not_finished` with the budget it ran past, the repetitions
it completed before with their settled times, and the runner's message, the
human summary prints `<id> not finished within <N> s (...)` after the runs,
and the run goes on to the next scenario. The run exits 0 when every other
scenario finished; a wrong row count, a crashed worker or any other defect
still ends the run nonzero, with the not-finished rows gathered so far in its
failure document. A not-finished scenario with no completed repetition
publishes no record; one with a verified prefix publishes it as a `censored`
record in archive mode, as a failure would.

The echo includes the complete operation header and body, including branch
selection. It excludes expectations and separate parameter sections; the full
queries SHA-256 binds those too. Moving a step or changing its text without
updating the selector is refused. The selected step cannot occur in a loop.
A generated load is selectable only when its recipe makes exactly one loader
call; generation happens before its engine timer. Multi-call loads remain
valid dataset construction steps.

For embedded execution, cache treatment is derived, never authored as a label.
No prefix reads means
process-cold. Prefix reads on the same handle mean warmed-by-program. Prefix
reads followed by one restart mean reopened-after-program. A read after that
restart is refused. Settings and show steps are neutral; prefix writes belong
in the dataset and are refused. Only reads that actually reach an engine
operation prove the preparation. A prefix expected parameter error that never
calls the engine cannot establish a warm treatment. Every repetition is a
fresh process; the OS page cache remains uncontrolled or conditioned by the
named GQT read program. No page-cache-cold or storage-cold claim is implied.
[Served acquisition](#served-query-and-traversal-variants) uses a long-running
server with uncontrolled OS page-cache state.

### Preparing additional write history

History is ordinary generated loads or GQ mutations in the dataset. The
retired `fixture.preparation` Rust recipe is retained only for historical
archive validation and parity tests. The checked-in D50 dataset reproduces
its base load/divergence recipe, while the core parity tests cover reversible
aging. Current-content and normalized lineage witnesses distinguish different
histories without hashing random commit IDs or physical Lance versions.

The D50 warm prefix is 24 authored aggregate queries. This is the new
`gqt-read-set-v1` program, distinct from the retired Rust `warm_read_set`
scans. Fixture parity does not make their wall-clock values or point IDs
interchangeable.

## Bounded scenario pairs

The `local-regression` suite selects the following sequential cases, each with
one measured engine operation. Dataset assertions check the prepared state;
query suffixes check exact resulting rows and repeat those checks after restart.
These inputs establish correctness conditions, not performance results.

| Scenario | Cases and treatment | Verification and scope |
| --- | --- | --- |
| Very long history | `very-long-history-32-{read,write,reopen}` | One fixed live row, 32 real updates alternating 1/0, then a selected read, next write, or reopen. The build witness checks 34 reachable commits including genesis and seed. |
| Hot table with idle registrations | `hot-table-idle-{base,tables-4,branches-4,branches-4-aged}` | Separate controls add four idle tables or four live branches. The aged branch case adds eight updates only on an idle branch. Every sentinel and unchanged branch is checked. |
| Parallel tables | `parallel-tables-{1,2,4}` | One mutation touches one, two, or four of the same four populated tables. All touched and untouched rows are checked. This tests fan-out shape; it makes no actor-overlap or internal parallel-span claim. |
| Identity lifecycle | `identity-lifecycle` | Delete and recreate a branch name, then measure its first write. Exact current views prove that the recreated branch inherits main while an old child retains its original parent view. Table-schema lifecycle and held snapshots are outside this subset. |
| Repeated deletion/recreation | `repeated-deletion-recreation-{rows,branches}` | Four bounded cycles followed by the next insertion or branch creation. Every cycle verifies exact rows; the final branch inventory and reopened views are checked. Row churn and branch churn are separate treatments. |
| Threshold crossings | `threshold-crossings-{before,at,after,production-control}` | A configured history-release boundary: two, three, or four updates at `history_release_bytes = 2048`, plus a three-update control at the production budget 262144, followed by an insert. Exact main/child contents are checked. |
| Equal current state, different history | `equal-current-{narrow-one-batch,wide-one-batch,wide-four-batches}` | Four identical final rows after eight past/restore cycles. Prior payload width varies from 8 to 4096 bytes; a separate treatment publishes each load in four batches. Build witnesses check equal current contents and 18/18/66 reachable commits. |
| Unattached branch root write (suite `unattached-writes`, with `tiny-mutate-unattached`) | `very-long-history-32-write-unattached`, `unattached-chain-32-write` | The history checkpoint's next update written `as unattached branch` instead of on `main`: the row is checked at the snapshot before and after a restart, `main` keeps the fixture's value, and the snapshot is dropped. The chain case keeps the same 32 updates as one retained unattached chain (a root and 31 children) with `main` at the seed. Each twin pairs with the ordinary write on the same fixture (`very-long-history-32-write`, `tiny-mutate`). |

An unattached record costs the root write only. A child `on` an earlier
snapshot cannot be the selected step: its base id is bound by a write earlier
in the same program, and writes before the selected step are refused. The
engine's per-phase attribution covers `branch merge` only, so these mutation
records carry elapsed time and logical store calls, not a publication or
history-settlement phase split. Neither path's number stands in for a chained
stream or for end-to-end published-write latency.

The threshold fixtures preserve the configured shapes from the engine's
history-release correctness cases. Their row assertions do not prove that a
release counter fired, and they do not model an optimize, index-build, or
cache-capacity threshold. There is no maintenance or cleanup step in these
pairs. Concurrent interleavings, held-snapshot lifetimes, and historical row
images need their own observations; these sequential cases do not establish
those properties, and a [measured block](#measured-concurrent-blocks) names
no interleaving either.

Dataset and query basenames use the same scenario names with underscores.
The history operations share `workloads/very_long_history_{read,write,reopen}.gqt`
across depths, and equal-current cases share
`workloads/equal_current_different_history.gqt`. The owning benchmark catalog
test executes all 20 bounded pairs, plus the two unattached twins, through dataset construction and the
measured adapter, including their explicit restart verification. Parsing and
suite admission also cover the larger recipes without executing them.

### Opt-in history scale

The `history-1000`, `history-10000` and `history-100000` suites select read,
next-write and reopen operations over fixed live contents with the named
number of real updates. Their recipes live in `fixtures/`; nightly names its
21 ordinary recipes explicitly and does not select these larger inputs.

Each fixture retains one `HistoryRow` at `key = "hot"`, `value = 0`,
`payload = "fixed"`. Updates alternate value 1 and 0, producing 1,002, 10,002
or 100,002 reachable commits including genesis and seed publication. The
100,000-update recipe uses five loops of 10,000 iterations, with two updates
per iteration. Every workload verifies rows and repeats verification after
restart. Their 600,000 ms whole-file budget may expire on a slow host.

```bash
target/debug/omnigraph-gqt benchmarks/fixtures/very_long_history_1000.gqt
omnigraph-bench run history-1000 --dataset-cache /qualified/cache --json
```

These inputs have not been run as a scale campaign. Their authored scale is
not a timing claim; no one-million-update recipe is included. The suites use
one repetition by default. Cache construction and verification remain outside
the selected operation timer.

## Measured concurrent blocks

The `concurrency` suite holds scenarios whose measured step is the workload's
`--- concurrent measured` block; the
[GQT runner README](../crates/omnigraph-gqt/README.md#measured-block) owns the
block and its `--- bench` section. The entry names no `measured_step`: the
block is the measured step, and the section gives its warmup, its duration,
optionally its repetitions, and one swept name.

| Scenario | Fixture and block | Sweep and run |
| --- | --- | --- |
| `concurrent-writes` | 4096 keyed `Chunk` rows on `main`. `W` writers each append one dealt row per statement beside four readers that look one seeded row up by key. | `W` in 1, 2, 4, 8, 16; 5 seconds of warmup and 30 measured, one repetition per value. |

```bash
omnigraph-bench show concurrent-writes
target/release/omnigraph-bench run concurrent-writes --dataset-cache /qualified/cache --json
target/release/omnigraph-bench run concurrent-writes --warmup-seconds 2 --duration-seconds 10   --dataset-cache /qualified/cache --json
```

A swept scenario plans one point per value, so one `run` of this scenario is
five runs with five point ids; `show` lists them under `points` and the
block's run under `block`. `--warmup-seconds` and `--duration-seconds`
replace the section's two values for one run. They are outside the point's
identity, and every sample and record states the values used. A selection
that holds a scenario without a measured block refuses both flags before
anything runs.

Every repetition restores the fixture, starts every worker on a task of its
own over one engine handle, and loops each worker's statement through the
warmup and then the duration. A statement counts in the measured window when
it started inside it. One failed statement stops every worker and fails the
repetition. After the workers stop, a fresh handle reads every acknowledged
dealt key in one scan of its table and compares up to eight rows of each
writer column by column; then the workload's verification steps run.

A sample carries one row per label: the acknowledged statements and their
rate, the fewest and the most statements one worker was acknowledged for,
service time p50, p99 and max, the authority conflicts, and the
acknowledgements of each measured second. Its `elapsed_us` is the whole
block, warmup and drain included, and its store calls are the measured
window's and the drain's.

The driver is closed-loop: a worker issues its next statement when the last
one is acknowledged, so a slow statement delays the ones behind it and a
service time is less than what an arriving caller would have waited
(coordinated omission). Every sample and record therefore states `driver:
closed-loop` and `claim_grade: false`, and no number of a measured block is
a throughput or latency claim.

The workload's `timeout_ms` counts past the block's warmup and duration: it
bounds the block's drain and the rest of the file, whatever run the command
line gave it. A measured block runs embedded
on a restored store, or against a server the run starts (next section). A
provisioned server (`--server=<url>`) and an embedded `--store` run at the
`clone` reset level refuse it, and no driver issues statements at a set rate.

### The same block against the build's server

`run <scenario> --store <directory | s3://bucket/prefix> --server[=<path>]`
plans the scenario as a server point at the reset level `clone`: the fixture
is loaded once into a frozen cluster root, and every repetition gets an
`omnigraph-server` of its own on an empty clone root over it, started by the
bench and stopped when the repetition ends. The workload lists
`omnigraph-server` among its environments; `concurrent-writes` does.

```bash
target/release/omnigraph-bench run concurrent-writes --store /qualified/store   --product /build/omnigraph --server=/build/omnigraph-server   --dataset-cache /qualified/cache --json
target/release/omnigraph-bench run concurrent-writes --store /qualified/store   --at main=/builds/main/omnigraph --at topic=/builds/topic/omnigraph --server   --dataset-cache /qualified/cache --json
target/release/omnigraph-bench run concurrent-writes --store s3://bucket/prefix --backend backend.json   --product /build/omnigraph --server   --dataset-cache /qualified/cache --json
```

`--server=<path>` names the server binary. Without a value it is
`omnigraph-server` in the directory of the product binary; with an `http://`
or `https://` URL it is a provisioned server (above), which takes no store.
The value follows an equals sign in every spelling, since the bare flag is a
spelling of its own and a space would make the scenario's name its value.
Under `--at` only the bare form is accepted and every `--at` names its
`omnigraph` as `<ref>=<path>`, so each commit runs beside the server of its
own build. The store is a local directory or an `s3://` prefix, the latter
with `--backend` as at the embedded `clone` level; the route runs on Unix,
and a block holds at most 64 sessions.

Once per frozen cluster root, where the scenario's frozen base lies (the
store's `bases/`, or the `--bases` location that holds it):

1. The product's `omnigraph cluster apply` writes a cluster with the
   fixture's schema into an empty root. Its policy names one actor for the
   workload's own steps and one per session of the block.
2. The bench starts `omnigraph-server` over that root, runs the fixture file
   through it (the schema is held against the graph's, the seed goes through
   `POST /load`, the file's branches and steps run, and every node and edge
   table is counted against the fixture's frozen base), and stops it.
3. The root's listing goes into a manifest beside it with the base it was
   loaded from, the digest of the cluster's declaration, and the commit and
   binaries that built it. The root is keyed by the base and the declaration,
   never by the commit, so every commit that writes the storage format reads
   the same bytes; a later run finds it by its manifest and checks the
   listing, before its first repetition and after its last.

One repetition, in order:

1. The bench takes an empty root under the store's `servers/`, a directory or
   a prefix of the bucket, and starts `omnigraph-server` on it with the
   frozen cluster root as its `--base`, on a loopback port the system picks,
   with a token made for the repetition per actor, and waits until `/readyz`
   reports no graph loading. A server that names another commit than the
   `omnigraph` beside it is refused. Nothing is applied or loaded: the
   server reads the cluster and its graph through the base and writes into
   the empty root alone.
2. The block runs with one HTTP client per session, each under its own
   actor's token. A statement's service time is from the request sent to the
   answer decoded.
3. A client no worker held reads the acknowledged dealt rows back through
   `POST /query`, and the workload's verification steps run.
4. The bench stops the server with SIGTERM, reads its peak resident set, and
   deletes the root.

The embedded point and the server point of one scenario are two points with
two ids. The record names both binaries and the frozen cluster root; each
sample's `peak_rss_bytes` is the server's over its whole life in the
repetition, with no fixture load in it, and `client_peak_rss_bytes` is the
worker's. A server exposes no store-call counters, so a sample carries none.
Records of the `rebuild` level, under which the fixture was loaded through
the server every repetition, keep their meaning; no run plans that level.

Three numbers read differently from the embedded ones. A 409 that names a
read-set conflict and applied nothing is run again and counted in
`authority_conflicts`; the server's own retries behind an acknowledged write
are not on the wire, so the count is the reruns alone. A request the server refuses at a workload limit
(HTTP 429) fails the repetition, because waiting it out would put the wait
inside a service time. And the operating system's page cache is as the
fixture load left it, a condition the route does not control.

A server that exits before it is ready, does not leave on SIGTERM inside 40
seconds, or leaves with a failure fails the repetition. The error of a failed
repetition carries the last output of the server's stdout and stderr, and
unless the failure is one the bench knows left nothing behind, its clone
root and scratch directory are kept and named. A frozen cluster root whose
build failed stays under its lease, named in the error, until the entry is
deleted explicitly.

## Validate and inspect

From the repository root, use these read-only commands:

```bash
omnigraph-bench list fixtures --json
omnigraph-bench list workloads --json
omnigraph-bench list scenarios --json
omnigraph-bench show tiny-read --json
omnigraph-bench cache status tiny-read --dataset-cache /qualified/cache --json
omnigraph-bench cache status tiny-read --dataset-cache /qualified/cache --verify --json
omnigraph-bench cache list --dataset-cache /qualified/cache --limit 100 --json
```

Listings include unselected local inputs and keep missing or invalid references
visible with diagnostics. They scan only config-relative content folders and
references, never the workstation. `show --workload FILE` lists parser ordinals
and exact operation text; `init` validates whether the selected operation is measurable.

Cache status reports source availability separately from the matching cache
variant. Source states are `available`, `missing`, `invalid`, `unbound`;
cache states are `missing`, `present`, `cached`, `busy`, `invalid`,
`incomplete`, `unknown`. Status inspects the host's local environment; a served
run reads a provisioned graph and uses no dataset cache.
`present` validates the published evidence; `--verify` also audits metadata and
physical bytes before reporting `cached`. A busy entry returns immediately.
Inspection never builds, creates directories/locks, restores, cleans or quarantines.
A missing/unbound source gives an unknown current key, not a cache miss. A known
miss is a successful observation; invalid or unreadable evidence exits nonzero.

The default cache path is `target/gqt-datasets` relative to cwd. Use the same
`--dataset-cache` for inspection and execution. Keys bind recipe, engine/builder,
backend/reset, cache location, index needs and registered source identity. An
older variant in `cache list` may coexist with a current miss. Listing is paged
at 1..100 entries; continue with `--after` and the returned `next_cursor`.
Inspection is a snapshot, not a reservation for execution.

Discovery success/error JSON carries `cli_output_version: 1`, `ok`, `value`
(on success or status inspection), and `diagnostics`. Diagnostics have severity,
code, path and message. JSON goes to stdout; progress goes to stderr. Execution
retains `runner_output_version: 2` and its complete archive/failure evidence.
`help --json` includes command syntax, defaults, effects and examples without
reading any catalog or cache. Legacy `dataset validate` acquires a lease and
stages worker files; it is not a read-only inspection command.

An operator-quiesced external snapshot tree uses a location-free two-entry
bundle:

```text
BUNDLE/
  fixture-source.json
  root/
```

Create the physical copy-source descriptor from a quiescent local copy, then
verify any later copy:

```bash
target/release/omnigraph-bench fixture fingerprint \
  --id monarch-main-20260829 --root /mnt/nvme/fixtures/monarch/root \
  > /path/to/fixture-source.json
target/release/omnigraph-bench fixture verify /path/to/fixture-source.json \
  --root /mnt/nvme/fixtures/monarch/root --json
```

The harness can also resolve `ID=BUNDLE`, copy the source into private
disposable scratch, verify the copy, and clean it in the same invocation:

```bash
target/release/omnigraph-bench fixture preflight-copy \
  --fixture monarch-main-20260829=/mnt/nvme/fixtures/monarch \
  --scratch-root /mnt/nvme/omnigraph-bench-scratch --json
```

These commands prove only physical byte identity and copy preflight. Physical
identity is audit/reset evidence, not `point_id` input. A registered `gqt-v1` case separately binds the logical reference and its
preparation GQT. No copied tree remains after preflight success.

### Observe and validate a registered graph

`fixture observe-graph` copies and byte-verifies the bundle into disposable
scratch, opens only that copy read-only, and computes the implemented logical
witnesses:

```bash
target/release/omnigraph-bench fixture observe-graph \
  --fixture finbench-2026-08-21-sf10-v1=/path/to/finbench-2026-08-21-sf10-v1 \
  --scratch-root /path/to/existing-apfs-scratch --json
```

The observation includes accepted schema shape, complete per-type node and
edge counts, a canonical logical-content digest, logical payload bytes,
engine-managed index observations, main history depth, branch inventory, and a
relocation-self-contained witness. The command rechecks the copied physical
tree after observation and removes it. It never opens the registered source as
an OmniGraph database and does not mutate that source.

The declarative expectations for the frozen FinGraph fixture live in
`benchmarks/fixtures/finbench/finbench-2026-08-21-sf10-v1.fixture-reference-v1.yaml`.
Validate the YAML structure first, then recompute its implemented witnesses
against the registered bytes:

```bash
target/release/omnigraph-bench fixture reference validate \
  benchmarks/fixtures/finbench/finbench-2026-08-21-sf10-v1.fixture-reference-v1.yaml \
  --json

target/release/omnigraph-bench fixture validate-graph \
  benchmarks/fixtures/finbench/finbench-2026-08-21-sf10-v1.fixture-reference-v1.yaml \
  --fixture finbench-2026-08-21-sf10-v1=/path/to/finbench-2026-08-21-sf10-v1 \
  --scratch-root /path/to/existing-apfs-scratch --json
```

`fixture reference validate` parses and normalizes the strict document only;
it does not inspect a graph or prove a supplied digest. `fixture
validate-graph` binds that declaration to one byte-verified disposable copy and
fails when an implemented witness differs. Aging, deletion-history,
compaction-recency, unknown raw Lance indexes, and per-index FTS/ANN freshness
still lack exact substrate-owned witnesses and remain explicit in
`unverified_state_fields`. Accordingly, graph inspection and validation always
report `claim_eligible: false`.

The logical reference and run file deliberately contain no local path, S3 URI,
account, or credentials. The `ID=BUNDLE` argument is invocation-local transport
configuration; replacing both bundle entries changes the observed physical
receipt and the logical validation must still pass.

Validation loads every referenced case and checks cross-field rules, including
checked scale budgets, table bounds, cache-condition declarations, and
reset/backend compatibility. Planning expands the suite into ordered run
entries; it does not execute a benchmark.

The checked-in smoke point declares no volume and takes the host default, APFS
on a macOS workstation or XFS on a qualified Linux volume. The AWS point
declares XFS on EC2 instance-store NVMe and a fresh process with an uncontrolled
page cache. Validation is host-independent; runner-v1 probes the actual scratch
volume and refuses a resolved or declared backend that does not match. S3-compatible cases carry region, storage class,
implementation/version, bucket-versioning state, and a digest pin for MinIO or
RustFS images in their point identity, but they are not executable by this
runner slice.

## Run locally

Wall-clock execution requires a flag-free release-profile binary. The
workspace development configuration injects `--cfg tokio_unstable`; the
existing documented release build uses `RUSTFLAGS= cargo build --release
--locked -p omnigraph-bench`. The guard refuses builds that retain encoded
Rust flags, debug assertions, unsupported engine features, or unmodeled
runtime overrides. Durable publication additionally requires a clean,
committed source tree matching that executable's provenance.

Start with the small correctness-oriented catalog:

```bash
target/release/omnigraph-bench dataset build   benchmarks/fixtures/tiny_graph.gqt --dataset-cache /qualified/cache
target/release/omnigraph-bench run local-fast   --dataset-cache /qualified/cache --json
```

`dataset build <case.yaml>` prepares the exact cache entry needed by that
case. `dataset build <dataset.gqt> --queries <queries.gqt>` includes the
queries' index requirements without selecting or measuring an operation.
Without `--queries`, only dataset index needs apply. The union of dataset and
query requirements is part of the cache key, and indexes are built with the
seed **before** authored updates/deletes. This preserves stale-index and
fallback scenarios. Building an unindexed raw dataset cannot satisfy a later
indexed case's `--no-build` request.

`dataset validate` takes the same inputs and verifies a published matching
entry without building. `suite run --no-build` refuses a miss. `--filesystem
apfs|xfs` applies to raw dataset and explicit-pair commands; case/suite files
supply their own backend or inherit the host default. APFS requires forced clonefile, and qualified Linux
XFS uses verified plain copies. The host probe must establish the declared
backend. Clonefile has no byte-copy fallback; copies condition the OS page
cache outside measurement.

An explicit pair uses the same resolver, cache, worker, and archive pipeline:

```bash
target/release/omnigraph-bench suite run   --dataset benchmarks/fixtures/tiny_graph.gqt   --queries benchmarks/workloads/tiny_restart.gqt   --measured-step 1 --measured-text '--- restart'   --repetitions 5 --dataset-cache /qualified/cache
```

The full D50 suites are `local-smoke` (warm), `aws-xfs-process-cold` (cold,
run by the lab on qualified XFS) and `aws-xfs-history64` (cold, fixture aged
by 64 reversible single-row update commits before the branches exist, the
lab's as well); each takes the host's environment. They build 800,000 base rows. The small `local-fast` suite is a separate
smoke test, not proof of full-scale performance or correctness.

Every build runs in a contained child, at its cache entry's final stable
`active` path. The engine closes before freezing the never-opened `root/`
template. Publication writes `fixture-source.json` and then
`dataset-build.json` last. The parent accepts the handoff only after child
reap, process-group exit, and clean bounded output capture. The exclusive
cache lock remains held through every repetition's verification and cleanup.
All entries restore at their original absolute path, including relocatable
ones; this conservative policy keeps Lance branch base paths valid.

A cache key includes recipe contents, production engine/builder digest,
backend/reset, index requirements, canonical cache location, and registered
physical source identity when applicable. `GQT_ENGINE_DIGEST` excludes authored
case/data files, which have their own content digests. A hit verifies the
registered descriptor, logical receipt, and full template bytes once. Each
repetition uses metadata and forced-clone/copy witnesses without rereading
all APFS template bytes before its timer. Changed published evidence is
`dataset_cache_corrupt`, never an implicit rebuild. Unknown unpublished state
or uncertain process containment is preserved/quarantined for explicit
inspection; do not remove it while a child could still be alive.

The selected engine operation alone owns its monotonic interval and logical
store-call deltas. Query results are materialized before the interval closes.
Parsing, generated-row preparation, cache work, assertions, verification,
recording, and cleanup are outside it. Selected restart measures the fresh
engine open, using fresh adapter counters; it does not include preparation
checks. Optional merge-phase probes are installed only for a selected merge
with per-phase attribution. Logical calls do not measure retries, pagination,
multipart fan-out, physical network attempts, or cloud cost.

A successful record requires the selected expectation and explicit following
verification expectations. Restart alone is not verification. Any failure
rejects the repetition. After `Settled`, a later assertion/protocol/exit
failure may retain closed timing as diagnostic evidence, never as a passing
sample. The budget bounds the measured step from Begin, held by the parent;
the worker's whole-file timer is the harness's ceiling ([The budget](#the-budget)). Process containment is required before any
active tree or scratch directory can be removed.

### Registered FinBench merge

The old `fixture run-graph` command and `.run-v1.yaml` format are retired.
The ordinary case and suite now select a registered reference plus
[`fixtures/finbench/finbench_disjoint.gqt`](fixtures/finbench/finbench_disjoint.gqt) and
[`workloads/finbench_disjoint_merge.gqt`](workloads/finbench_disjoint_merge.gqt):

```bash
target/release/omnigraph-bench run finbench   --fixture finbench-2026-08-21-sf10-v1=/path/to/bundle   --dataset-cache /qualified/cache --json
```

This shipped case declares no volume: it runs on APFS on a macOS workstation
and on XFS on a qualified Linux volume, and the two are distinct points. The
source bundle remains quiescent and is
never opened as an engine store; a byte-verified disposable copy is validated
against its logical reference before preparation. Registered imports currently
require a main-only, relocation-self-contained source and deterministic node
`@key` columns. Unsupported unkeyed node identity or named source branches is
refused explicitly.

Preparation publishes two accounts and one transfer atomically on each side.
Post-merge GQT asserts exact reserved account/transfer properties, endpoints,
and table counts on target, source, and main. Transfer IDs are engine-generated
and can differ from the retired Rust recipe. The prepared graph uses logical
equivalence, while an additional identity-aware export digest binds the fixed
registered source's original IDs. The source reference and preparation text
also enter recipe identity. This is a documented equivalence migration, not
an assertion that the old physical bytes or experiment point IDs survive.

## Telemetry and delivery boundary

The archive stores canonical run-record-v1 JSON by content digest and publishes
it through one immutable pointer per invocation. Check it independently with:

```bash
target/release/omnigraph-bench archive verify .bench/archive
```

The JSON archive is authority. Its team-facing OmniGraph database is a
disposable, inventory-verified projection:

```bash
target/release/omnigraph-bench projection rebuild \
  --archive .bench/archive --root .bench/projection
target/release/omnigraph-bench projection list-points \
  --root .bench/projection --limit 100
```

The same schema fills a graph of your own: `projection schema` prints it,
`projection export --store <store> --catalog <dir>` emits the store's records
and the catalogs' declarations as graph JSONL for `omnigraph load --mode replace`,
and the stored queries under `crates/omnigraph-bench/projection/queries/`
read it (the harness README, §The results graph).

Projection responses are bounded pages. When `next_cursor` is present, pass
that JSON value to the next command with `--cursor`; the cursor remains pinned
to the immutable generation from which the first page was read. The archive
verifier likewise captures one publication-coherent invocation inventory,
durability-closes every visible record through the captured archive-root
directory chain, streams the immutable records, and emits only a count plus an
inventory digest. A reader refuses an inventory whose durability proof still
fails; the publisher must still use candidate-specific `archive reconcile`
before retrying an invocation reported as `possibly_published`.

Without `--archive`, runner-v1 retains its versioned diagnostic output with
`durable_record: false`; copying that output into the archive is invalid. With
`--archive`, the CLI publishes and releases each complete raw run in turn; its
bounded summary contains the completed count and immutable record receipts,
not a duplicate raw `runs` array. If a later repetition fails, one or more
already verified repetitions publish as a permanently claim-ineligible
`censored` record and the command still fails, unless the repetition ran past
the scenario's budget (see the deadline paragraph above: the scenario is
recorded as not finished and the run goes on); rep-zero failures publish
nothing, and `Settled` evidence is never promoted to a sample. A failed
publication retains only its current complete execution or censored verified
prefix as state-neutral `unpublished_run` recovery evidence. Resolve any `possibly_published`
identity with `archive reconcile` before minting a replacement invocation. A
later controlled-cloud adapter binds declared S3 facts, applies budget and lifecycle
controls, executes the same typed plans, and uploads the same record format.
S3 reset, served writes that advance a head, comparison/noise-floor reports, and proved operating-system page-cache eviction remain outside this
slice. A served write is admitted only as an unpublished commit (`as commit`),
verified at its snapshot and dropped; `branch-merge-d50-as-commit` and
`tiny-mutate-as-commit` run against a server as every scenario does, with
`--server`.

## Add a scenario

1. Add a fixture GQT and schema-less workload GQT with explicit expectations.
2. Use `show --workload FILE` and `init` to generate the exact measured selector;
   on a `--- concurrent measured` block `init` writes a scenario without one.
3. Add the scenario to `benchmarks.yaml`, or keep the custom config separately.
4. Inspect it with `show NAME --config FILE`; optionally add its ID to a suite.
5. Run the explicit selection on a qualified release host.

The final point ID binds a dataset logical witness, verified by embedded
acquisition or declared in the served deployment receipt, plus recipe/query
contents, the selected operation, cache treatment, target, network position,
backend and protocol.
Planning can report only a pre-build experiment digest until the dataset is
bound. Paths, case display IDs, repetitions, cache-hit status, and physical
tree bytes do not enter the point ID. Historic `branch-merge-v1` records retain
their exact canonical encoding and remain queryable beside GQT records, but
old authored execution is refused.

Catalog parsing and GQT result assertions are correctness gates. Benchmark
wall-clock and unpinned measured counters remain report-only. The slow nightly
GQT route explicitly selects 21 ordinary recipes from `benchmarks/fixtures`, including full-size D50 and its
64-commit history variant; reduced parity
tests independently check the generator against the retained legacy test oracle.
