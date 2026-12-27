# OmniGraph benchmark harness

`omnigraph-bench run tiny-read` runs a named GQT benchmark in a supervised
release worker. One [`benchmarks.yaml`](../../benchmarks/benchmarks.yaml)
selects fixtures, workloads and run settings. `run --config FILE` accepts the
same format for custom experiments; [custom.example.yaml](../../benchmarks/custom.example.yaml)
is a complete starting point. The measured operation is selected by ordinal
plus exact header/body echo, or is the workload's one
[measured block](#measured-blocks). GQT remains the language for data,
operations, and expectations; it has no cache labels, and its one timing
section, `--- bench`, gives a measured block its run.
The production parser/executor comes from `omnigraph-gqt-core`, which has no
build script or normal `test-util` requirement. The GQT binary separately owns
correctness/DST execution and never supplies these wall-clock measurements.

The [catalog guide](../../benchmarks/README.md) contains complete examples. The
[`local-regression` suite](../../benchmarks/benchmarks.yaml)
contains bounded history, idle-registration, multi-table, branch-identity,
churn, configured history-release, and equal-current/different-history pairs.
The larger [history recipes](../../benchmarks/README.md#opt-in-history-scale) are opt-in.
For a qualified flag-free release build, the existing build command is
`RUSTFLAGS= cargo build --release --locked -p omnigraph-bench`; this clears the
workspace's development `--cfg tokio_unstable`. Neither that flag nor debug
assertions may remain in a measured worker. Then run a small suite:

```bash
target/release/omnigraph-bench run local-fast \
  --dataset-cache /qualified/cache --json
```

Use `list fixtures`, `list workloads` and `list scenarios` to discover inputs;
`show NAME` reports effective settings and `show --workload FILE` lists operation
ordinals. `check NAME` runs every step of a suite's or a scenario's workload on
a graph built from its fixture without its seed rows and loads (the schema, the
declared branches with their recipes, the fixture's own steps minus every `load
csv`), the data expectations of both relaxed (rows, counts, outcomes, plans and
shapes ignored, `error:` expects kept): the proof that an entry parses, compiles,
plans and executes, in seconds and before any fixture is built; exit 1 names
each scenario that did not. The workload's own loads run. A step whose success
needs the seed (an edge between seeded nodes, an `error:` the data causes, a
`bind` on a write that matches nothing) fails under `check` and is the run's to
prove. `check NAME --sources` probes every `load csv` source of the selected
scenarios instead of running them: the engine authorizes each URI under the
policy its load runs under (a fixture's URI under the fixture's source policy
exactly as the fixture build installs it, so a URI spelled through a symlink of
its directory is outside the base here as it is there; a workload's URI as the
run's product binary authorizes a `load csv` of its own, a `file://` source under
its own directory and any other scheme refused), sends the `HEAD` every external
read starts from, then one `GET` of the first byte pinned to the version the
`HEAD` saw, with the process's own credentials, so an object store authorizes the
exact requests a fixture build sends; no row is loaded. One row per distinct URI
(`ok` with the object's size and whether a version id was seen, `denied`,
`missing` or `error` with the engine's text) names the scenarios that load it;
exit 0 when every source is `ok`, 1 otherwise, 2 on a selection that names
nothing. A `--- csv` section is staged by the runner and is no source. A fixture
source whose directory does not exist fails the scenario's source policy, as it
fails the fixture build. `init --help` explains config generation. All support
JSON output.
`cache status NAME` and paginated `cache list` are read-only: `present` validates
published evidence, while `--verify` audits bytes before reporting `cached`.
Missing sources and absent cache entries remain distinct. See `help config`,
`help cache`, or the versioned `help --json` schema. Inspection/help do not need
a release build or a dataset cache.

## Logical graph fingerprints

The [fingerprint instrument](examples/fingerprints.rs) compares two independently
loaded local roots through the embedded SDK. GQT cannot hold both roots or
invoke this read. Run the small correctness check first. The full matrix
can write tens of GiB under the system temporary directory. Set `TMPDIR`
to select a filesystem with enough free space.

```bash
cargo run --locked -p omnigraph-bench --example fingerprints -- --smoke
RUSTFLAGS= cargo run --release --locked -p omnigraph-bench --example fingerprints
```

Use `--case five`, `one`, `fifty`, `changed-blobs` or `unrelated` to select
one workload. Each root holds one million nodes and one million edges with
1 KiB of text each, plus 50 managed Blobs of 12 MiB. Node and edge IDs are
deterministic 36-byte UUIDs on both roots. The main branch has five forks.
Seed 1709 scatters the changed rows across files. Nodes are
paired with reciprocal edges. Half the changes replace pairs and their
edges under fresh IDs, and the other half update values. Each fork changes
5%, 1% or 50% of each type. The changed-Blob case changes 5% including all
Blobs. Unrelated branches fork before any data is loaded and have disjoint
IDs. Smoke runs use 400 rows per type and two 12 KiB Blobs.

Each workload emits one JSON line. The fixture writers capture the six
commit IDs on each root once, following the [fixed-view read contract](../../docs/dev/contract.md)
(`read:2`, `read:3`, `read:6`). Five repetitions rotate the order of four modes.
Every sample opens both fixtures in a fresh process. The clock covers
resolution of each pinned commit, change discovery, reads, hashing and
comparison. Fixture generation, branch inventory capture and opening the
two handles are outside the timed interval.

The full mode scans each commit independently. The flat mode uses an
ordered walk and a sequential digest. Cold reuse builds the base on each
side inside the measurement. Warm reuse primes only the two bases before
measuring all pinned commits again. The instrument reports priming
separately. It checks commit IDs, row counts and paired digests on every
run and checks both reuse modes against the full tree on each commit.
At 1% and 5% churn the smoke run also requires incremental reads for both
types on all five forks of both roots.

Medians include wall time in microseconds, logical store read calls (get,
head, list and control reads), decoded Arrow and managed Blob bytes,
process peak RSS including priming, bytes spilled by ordered scans and
counts of reused types, incremental reads and scan fallbacks. Cold and warm
speedups divide the faster full-scan median by the respective median.
Only the 5% workload evaluates the 10× goal that
[ADR: Logical graph fingerprints](../../docs/adr/2026-12-15-logical-graph-fingerprints.md)
records.
Smoke runs omit speedups. Timing never determines success.

## Architecture

The harness is this crate and its binary. It contains a host, and the host
contains a driver.

| Part | Role | Code |
|---|---|---|
| Harness | Everything around a measurement. It plans the points, prepares and resets the fixture, runs each repetition in a fresh process, verifies, and writes the record. | this crate |
| Host | Runs one frozen GQT program inside the repetition's process. It takes the timings and the store-call counts, and tells the supervisor when the measured interval opens and closes. | `BenchHost` in `src/gqt_runner.rs`, an `ExecutionHost` (the store and the measured block) and an `Observer` (the clock and the records) |
| Driver | Issues the statements of a measured block, again and again, and times each one. | `drive` and `work` in `src/driver.rs` |

One repetition crosses one process boundary, and a second one when the run
starts a server:

```text
omnigraph-bench run                          parent process
  plan          catalog.rs, gqt_case.rs        one point per scenario and swept value
  run loop      gqt_runner.rs                  resets, then one worker per repetition
                gqt_owned_server.rs            the same around a server it starts
  supervisor    gqt_supervisor.rs              starts the worker, holds its deadline, reaps it
      |
      |  gqt_protocol.rs: the request, Ready, Settled, the sample
      v
  worker        gqt_worker.rs                child process, fresh per repetition
    host        BenchHost                      runs the program, times the selected step
      driver    driver.rs                      only when the selected step is a measured block
          |
          |  HTTP, under --server naming no URL only
          v
  server        gqt_server_process.rs        omnigraph-server, a child of the parent,
                                             started and stopped around the worker
```

The selected step decides whether a driver runs.

- **One operation.** The GQT executor issues it once. The host times it
  between `operation_started` and `operation_finished`. No driver runs.
- **A measured block.** The host calls `drive` between the same two
  callbacks. The driver spawns one task per worker, and each task loops its
  statement through a `SessionRunner`, embedded or over HTTP, for the warmup
  and the duration.

The driver is closed-loop: a worker issues its next statement when the last
one is acknowledged. `Driver` records that on every observation and record
as `driver: closed-loop`, and [Measured blocks](#measured-blocks) says what
follows from it. No driver issues statements at a set rate.

Expectations and verification run after the measured interval closes. The
supervisor and the run loop then validate the sample, and the harness builds
the record.

## Execution and identity boundaries

A scenario is one selected operation on a fixture. `run NAME` resolves a
scenario or suite in the catalog, even if a local file has the same name.
With no name, the config's `run` list supplies the selection. Use
[`run --config FILE`](../../benchmarks/README.md#configuration) for custom sources.
The `case` and `suite` subcommands accept standalone GQT files in version 1
of the case and suite formats. See [upgrading benchmark archives](#upgrading-benchmark-archives)
for changes to JSON output.
The runner resolves paths and freezes source text before workers start.
Workers receive bounded immutable text and never reread authored files.
Selected ordinals must have matching exact echoes and cannot occur in loops.
Generated selected loads must make one loader call. Prefix writes are refused,
an `--- optimize` among them (the optimized store is a fixture of its own, a
recipe ending in the step, never a workload's prefix), and at least one
following step must carry an explicit verification expectation. A restart or
an optimize alone does not meet that requirement.

For embedded execution, the prefix derives process-cold, warmed-by-program,
or reopened-after-program treatment. Settings/show are neutral. Warming requires observed engine-read
callbacks, not merely a syntactic query whose parameters fail before execution.
Every repetition uses a fresh process. OS page-cache state is uncontrolled or
conditioned by the named `gqt-read-set-v1` program, unless the run asks for
`--page-cache-cold`: then the fixture's files are flushed and advised out of
the kernel's page cache before each repetition's process starts, the sample
witnesses that no byte of them stayed resident (`mincore`), and the point is
`page-cache-cold`, a treatment of its own beside `process-cold` (Linux, a
local store, a process-cold scenario; §Local routes and the page cache).
Storage-cold is not representable.

For embedded execution, the engine operation timer and logical counters close
before expectations and verification. Reads materialize results within the interval. A selected
restart installs fresh counting storage before timing, measures the engine
open, and validates its preparation gate after the interval. A selected
optimize is measured like a mutation, the run's elapsed time and the logical
calls it made, and its report (the commit published, each table's outcome,
the artifact's refresh) is the step's `optimize` evidence; served it is
refused, since it republishes the graph every repetition shares. Generated load
rows are prepared outside a single-call measurement. Optional merge probes
exist only for selected merges with per-phase attribution. The result carries
operation-kind/ordinal/occurrence receipts, selected elapsed time, verification
facts, and optional applicable merge evidence. Physical retries, pagination,
multipart fan-out, cloud costs, calibration, and concurrency witnesses remain
absent unless the record explicitly says otherwise.

A later assertion, timeout, protocol, or process-exit failure rejects the
repetition. Accepted Settled timing can survive as diagnostic evidence without
becoming a valid sample. The parent enforces a separate measured-operation
watchdog (the workload's `timeout_ms`) and preparation/verification bounds
(that budget or 300 seconds, whichever is larger); the worker's whole-file
timer is the three in a row. The operation alone owns the benchmark clock. Parsing,
building, restore, warm-up, assertions, archival work, and cleanup are excluded.

Embedded dataset construction runs in a bounded child process. The cache builds at its
final `<key>/active` path, closes every engine handle, freezes a never-opened
`root/` template, retires active, and publishes `fixture-source.json` followed
by `dataset-build.json`. The parent accepts only after reap, process-group
exit, and clean bounded output capture. The exclusive cache lease remains
held through all repetitions and final cleanup. APFS requires forced clonefile;
qualified XFS uses verified plain copies. Both restore the exact original
active path so Lance shallow-branch references remain valid. Relocatable
entries also use this conservative stable-path policy.

A fixture's own `load csv` steps read under a policy the build installs from the
fixture: every `--- csv` section is written beside the build and read through one
`file://` base, and every source spelled as a URI (`file://`, `s3://`) is
allowed through an embedded-only base over its directory, one per directory, a
base inside another dropped; a `--- restart` inside the fixture reopens with the
same policy. An `s3://` source is read with the credentials the build's child
process can see, the machine's instance role, since that process's environment
carries no `AWS_*` variable. The build trusts the fixture's sources the way it trusts its
schema, and a source's bytes are not part of the recipe's identity: a changed
file under the same URI is the catalog author's to version (the lab keeps each
dataset version under its own prefix with its digest). A graph the engine
serves keeps its own policy, and the GQT runner installs only the `--- csv`
base, so a corpus case still pins what a graph without a policy refuses.

`dataset build <dataset.gqt>` builds without a measured workload. Optional
`--queries <queries.gqt>` contributes index requirements; `dataset build
<case.yaml>` uses that case's exact union. Indexes are prepared with the seed
before authored updates/deletes. Dataset-only and query-required index variants
use different cache keys. `dataset validate` and `run --no-build` require
a published hit. A hit validates descriptor, logical receipt, and template
bytes once; APFS repetition preflight uses metadata/clone witnesses rather
than rehashing the whole template. Plain-copy reset necessarily reads bytes
outside timing.

Cache keys bind recipe, engine/builder source digest, backend/reset, index
needs, canonical cache location, and registered physical source identity where
applicable. `GQT_ENGINE_DIGEST` covers production engine/core dependencies and
benchmark build/observer/reset code, plus manifests, lockfile, toolchain and
configuration. Authored inputs use separate text digests. Cache hit status and
physical tree digest are durable audit facts outside point identity. Missing
or changed published evidence is corruption, never a silent rebuild. Unknown
unpublished state and uncertain process containment are preserved/quarantined;
operator inspection must establish quiescence before removing such state.

Final `point_id` binds a dataset logical witness, verified by embedded acquisition
or declared in the served deployment receipt, plus recipe/query contents,
the selected ordinal/echo, cache treatment, target, network position, backend
and protocol. It is
unavailable during syntax-only planning; `planned_sha256` detects duplicate
content experiments before build. Paths, human case IDs, repetitions, physical
tree bytes, and cache hits do not change the point. For embedded acquisition,
dataset identity is computed from all live branches' keyed-node properties,
edge endpoints/properties and
multiplicity, schema/index inventory, and normalized two-parent commit DAGs.
Generated unkeyed edge IDs, commit ULIDs/timestamps, and physical manifest
versions are excluded. Explicit IDs authored in a recipe remain bound by its
text digest. Historical row images are not attested. Both parent links must
resolve within bounded traversal, and parent generations must be smaller.

Children use a cleared environment, fixed locale, and protocol-owned scratch
siblings for `TMPDIR`; measured workers also use that scratch for
`OMNIGRAPH_MERGE_STAGING_DIR`. Only modeled canonical `LANCE_MEM_POOL_SIZE`
values are inherited. Unknown engine/Lance settings and Tokio/Rayon thread
count overrides are refused. Each child attests executable digest, source,
release/compiler facts, engine features, and machine identity. Effective
LTO/codegen/strip options remain unproved without a controlled build receipt.
Cleanup requires direct-child reap, process-group exit, and clean stdio;
uncertain containment cannot release a cache entry for safe reuse.

## Served read-only acquisition

A scenario runs against a server when the run says so; the served point is its
own identity (the target, the receipt's backend and the network position enter
`point_id`). Select one scenario against an already provisioned graph:

```bash
target/release/omnigraph-bench run e2e-query-count \
  --server=http://127.0.0.1:8080 --graph bench \
  --server-receipt /path/to/deployment.json \
  --server-token-env BENCH_SERVER_TOKEN \
  --network-position same-host \
  --dataset-cache /path/to/client-scratch --repetitions 5 --json
```

The token option names an existing environment variable; it never takes the
credential itself on the command line. Choose a separate name outside the
`LANCE_` and `OMNIGRAPH_` runtime namespaces. The endpoint must use HTTP(S), with no
URL credentials, query or fragment, and name the server base rather than a
`/graphs/...` path. Credentials travel to each client worker
only in its bounded private stdin frame. Durable evidence stores the SHA-256
of the normalized endpoint, not its raw URL. URL normalization canonicalizes
the host and default port, then trailing slashes are removed; for example,
`http://LOCALHOST:80/` becomes `http://localhost`.

Provision and validate the graph once outside acquisition. Supply a JSON
receipt declaring the deployed server and that graph's dataset. The receipt
file is at most 8 KiB, and the receipt together with the observed client build
and machine identity must fit 8 KiB:

```json
{
  "format_version": 1,
  "endpoint_sha256": "<SHA-256 of normalized endpoint>",
  "graph": "bench",
  "server": {
    "package_version": "<deployed version>",
    "source_commit": "<full lowercase commit hash>",
    "source_tree_dirty": false,
    "profile": "release",
    "cargo_opt_level": "2",
    "debug_assertions": false,
    "artifact": {"kind": "executable", "sha256": "<executable SHA-256>"},
    "target_triple": null,
    "rustc_version": null,
    "engine": null
  },
  "backend": {"kind": "local-fs", "filesystem": "apfs", "storage_class": "nvme-ssd"},
  "dataset": {
    "recipe_sha256": "<selected dataset recipe SHA-256>",
    "logical_content_sha256": "<validated deployment dataset SHA-256>",
    "algorithm": "omnigraph-gqt-branches-lineage-equivalence-v1"
  },
  "machine": null
}
```

Replace every placeholder with deployment evidence. An image digest may use
`artifact.kind: image` instead. The optional machine, engine, target and
compiler fields remain absent when unproved; supplied values use the same
strict types as embedded records. The receipt binds declared facts, not remote
attestation: the public version API cannot prove the server's source, profile,
artifact or dataset content. GQT row expectations check the workload results,
but do not independently verify the declaration. Every served record therefore
has `claim_eligible: false` and `sut.kind: declared-deployment`.

One invocation accepts one receipt, endpoint and graph. All selected scenarios
must use that receipt's dataset recipe and backend; incompatible suites fail
before archive creation or network activity. The suites are discovery sets:
run their different fixture recipes in separate invocations against matching
provisioned graphs. The served environment is the run's: the receipt's backend
and `--network-position` (`same-host` unless given; `same-region` or `remote`
for another deployment). These declarations enter point identity and are never
inferred from the client. Explicit pairs with `suite run --dataset … --queries …`
are embedded only and refuse `--server`.

The entire schema-less query program must be read-only, including loop bodies
and verification suffixes, or write only unpublished commits: a mutation
declared `as commit` or a `branch merge … as commit`, bound with `--- bind
commit $name`, verified by reads at `snapshot: $name`, and released by `commit
drop "${name}"`. Such a write advances no head, so the provisioned graph is the
same for every repetition without a reset; its receipt records
`published: false`, and a record whose write receipt lacks that flag is
refused. Published writes, `commit publish`, drops of a commit the workload did
not bind, loads, branch creates and deletes, index requirements and
registered-fixture recipes are refused, as is a restart before the measured
step; a restart after it is the long-running lifecycle's no-op and gets a step
receipt with no door opened. Settings prefixes on read steps are
refused for served acquisition. Acquisition does not seed, restore,
restart or clean up the server. It creates a fresh client worker per repetition
and sends only the admitted GQT steps; a dropped commit leaves its detached
`__manifest` version and table staging to the server's collector. Timing uses the shared BenchHost boundary
and includes the selected request and result materialization; warm-up and
assertions stay outside. The server lifecycle is `long-running-server`, with
`reset: none` and `attribution: off`. Zero warm-up means uncontrolled server
preparation; an executed read prefix proves only warmed-by-program. Server OS
page-cache state always remains uncontrolled. With zero warm-up reads the
measured request also carries the client's connection setup (TCP, and TLS over
HTTPS).

The served interval includes request serialization on the client, the server's
response encoding and the row decoding on the client; the embedded interval
ends at the engine's Arrow batches, before any JSON rendering. Served and
embedded points are never pooled, and their timings are not comparable beyond
that difference.

Client executable and machine evidence are distinct from the declared server
SUT. Samples report `client_peak_rss_bytes`; server RSS, logical storage calls,
physical attempts, per-storage-request timing and concurrency witnesses are absent. The
projection preserves those absences as nulls and marks the SUT evidence
`declared-deployment`. Killing or reaping a timed-out client proves only client
containment, not server-side cancellation. Existing clean-client release and
archive publication guards still apply.

A run can start the server itself instead. `--store` with `--server` naming
no URL plans the same scenarios at the `clone` reset level: the harness loads
the fixture once into a frozen cluster root beside the bases, starts the
build's `omnigraph-server` for every repetition on an empty clone root over
it, and a workload may publish writes and run a measured block, since every
write lands in the repetition's own root. No receipt, endpoint or token is
given; see [A server per repetition](#a-server-per-repetition).

## Logical references for real graphs

An externally built graph first needs a strict logical declaration. A
`fixture-reference-v1.yaml` records only rebuild-stable identity:

- the imported-graph builder version, digest-pinned recipe and inputs, and
  typed parameters;
- Data as canonical schema shape, non-empty node and edge inventories with
  exact row counts, payload/column shape, provenance, and topology skew;
- State as aging, structured index inventory, deletion history, compaction
  recency, and history depth; and
- the full logical-content digest that `fixture validate-graph` recomputes
  against a byte-verified disposable copy.

The checked-in FinGraph declaration is
`benchmarks/fixtures/finbench/finbench-2026-08-21-sf10-v1.fixture-reference-v1.yaml`.
Its implemented algorithms are `omnigraph-schema-shape-v1`,
`omnigraph-logical-properties-v1`, and
`omnigraph-logical-graph-multiset-v1`. The document remains deliberately
location-free and scalar.

Builder parameters are limited to `null`, booleans, and unsigned integers;
arbitrary strings cannot store literal paths, URIs, or credentials. Parameter
names and numeric meanings are still trusted builder-contract input that a
builder contract must define. Input roles are path-free semantic labels and
each input's content is pinned by SHA-256. The current validator verifies the
resulting graph facts; it does not replay the import recipe or resolve its
inputs.

Validate the declaration with:

```bash
target/release/omnigraph-bench fixture reference validate \
  benchmarks/fixtures/finbench/finbench-2026-08-21-sf10-v1.fixture-reference-v1.yaml \
  --json
```

The result reports `reference_sha256`, an audit hash of the complete normalized,
versioned declaration. It is not a point id. This command validates and
normalizes the document only; it does not open a store or prove a supplied
digest. `fixture observe-graph` derives the implemented witnesses, and `fixture
validate-graph` compares all of them with the declaration while also requiring
a relocation-self-contained graph. Aging, deletion history, compaction
recency, unknown raw Lance index metadata, and per-index FTS/ANN freshness
remain explicitly unverified, so the result is claim-ineligible. See the
[benchmark catalog](../../benchmarks/README.md#observe-and-validate-a-registered-graph)
for the exact observation and validation commands.

## Registered fixture byte verification

Large graph snapshots can be registered without putting a machine path, S3
URI, account, or credentials into their identity. A strict
`fixture-source.json` describes only a format version, a path-free id, and the
physical tree identity:

```json
{
  "format_version": 1,
  "fixture_id": "monarch-main-20260829",
  "physical": {
    "digest_algorithm": "omnigraph-bench-physical-tree-v1",
    "tree_sha256": "<64 lowercase hex characters>",
    "files": 16279,
    "bytes": 3893489669
  }
}
```

Keep the descriptor beside, not inside, the graph root. The local bundle
convention is deliberately small:

```text
BUNDLE/
  fixture-source.json
  root/
```

After an operator has quiesced a local snapshot tree, fingerprint its complete
bytes into the small descriptor:

```bash
target/release/omnigraph-bench fixture fingerprint \
  --id monarch-main-20260829 \
  --root /mnt/nvme/fixtures/monarch/root \
  > /mnt/nvme/fixtures/monarch/fixture-source.json
```

The command only prints JSON; it does not modify the tree or write a registry.
Bind any later local copy to that descriptor and re-read its complete bytes with:

```bash
target/release/omnigraph-bench fixture verify fixture-source.json \
  --root /mnt/nvme/fixtures/monarch/root --json
```

Success returns the canonical typed `source_descriptor_sha256`, the canonical
local path, and the observed physical identity. The local path and descriptor
digest are transport/audit evidence, not the harness's stamped logical fixture
manifest and, per ADR 0039, must not become `point_id` input.

Exercise the same-invocation binding and copy seam with a repeatable
`ID=BUNDLE` mapping:

```bash
target/release/omnigraph-bench fixture preflight-copy \
  --fixture monarch-main-20260829=/mnt/nvme/fixtures/monarch \
  --scratch-root /mnt/nvme/omnigraph-bench-scratch \
  --json
```

The command resolves the two required direct bundle entries, checks that the
binding id matches the typed source descriptor, verifies the source while
copying it into a private disposable workspace, re-digests the copy, and
explicitly removes the workspace. Duplicate/malformed mappings, symlinked required
entries, source drift, copy failure or drift, and cleanup failure all fail
closed. Paths are invocation-only and do not appear in the success result.
Unrelated bundle siblings are ignored. Bindings are copied and removed one at
a time, so peak scratch usage is bounded by the largest fixture rather than
their sum. Because this is a copy preflight, no staged tree remains after
success.

`fixture preflight-copy` remains physical-only: it has no independent logical
expectation, so replacing both `fixture-source.json` and `root/` under the same
id produces a different successful physical receipt. `fixture observe-graph`
and `fixture validate-graph` build on this seam. They retain the verified
disposable copy, open only that copy read-only, compute the canonical schema,
payload, and full node/edge content witnesses, check table/index/history
observations and relocation safety, recheck its physical bytes, and then clean
it up. They neither download from S3 nor open or mutate the registered source
as an OmniGraph database.

Registered datasets use the same `gqt-v1` case/suite/cache/archive path. A
logical reference and schema-less GQT preparation are part of the recipe;
`--fixture ID=BUNDLE` supplies only the current source location. The source is
never opened directly as a database. Current imports require a main-only,
relocation-self-contained graph with deterministic node `@key` columns;
unkeyed nodes and named source branches are explicit scope refusals. An
identity-aware export digest binds the fixed source's original IDs before
preparation. Prepared generated edge IDs use the documented logical-equivalence
domain. See the [registered FinBench recipe](../../benchmarks/README.md#registered-finbench-merge).

The local source namespace is a trusted-input boundary: the operator must keep
it quiescent for the command. Digest/copy verification detects ordinary drift
and prevents a mismatching copy from succeeding, but this path traversal is
not a sandbox for an adversary racing file types or path entries.

## Durable records and archive

Passing `--archive <DIR>` changes successful `suite run` finalization from a
diagnostic-only run into durable telemetry publication. The harness mints one
session ULID for the command and one invocation ULID per suite entry. Each
record contains the complete typed run spec, exact point identity, raw repetition
rows, dispersion, and explicit evidence-presence facts. Embedded records also
contain clean source and release-build evidence, an executable digest,
process-effective machine and backend evidence, a stamped fixture manifest,
and logical calls. [Served records](#served-read-only-acquisition) keep the
declared deployment receipt and observed client evidence separate; unavailable
server measurements remain absent. A run whose measured step is a
[measured block](#measured-blocks) publishes a `ConcurrentRunRecordV1` around
the same record.

A dirty or unproved source tree cannot publish a record because the source
commit would not honestly describe its provenance. The local CLI rechecks that
its build checkout still names that exact commit and has neither tracked nor
untracked changes before archive preflight and again at every publication
boundary. That proof uses a pinned system Git, binds the exact git directory
and worktree, disables replacement objects and hostile stat-cache settings,
compares tracked source as raw bytes without clean filters, and refuses
assume-unchanged or skip-worktree entries. Ignored files in workspace
source/config roots are still source and therefore make the build dirty. The
measured worker must independently attest the same clean commit.
The exact executable is identified by its digest and normalized
compiler/build/engine facts. Build after committing the intended source, then
verify the resulting archive:

```bash
target/release/omnigraph-bench run local-smoke \
  --archive .bench/archive

target/release/omnigraph-bench archive verify .bench/archive
```

If publication reports `possibly_published`, reconcile that exact candidate
before minting a replacement invocation:

```bash
target/release/omnigraph-bench archive reconcile .bench/archive \
  --invocation-id <INVOCATION_ULID> \
  --record-sha256 <RECORD_SHA256> --json
```

Reconciliation holds the publication lock, validates the exact immutable
pointer and canonical record, and retries the required file/directory syncs.
It returns `durable`, `absent`, or `conflict`; only `durable` exits successfully.

Canonical compact JSON objects live below `objects/sha256/`. Publication makes
the object durable first, then atomically installs an immutable invocation
pointer below `invocations/`. Only reachable, fully validated pointers are
records; a crash can leave an unreferenced content object but cannot expose a
partial record. Reusing an invocation for unequal bytes fails closed, and
publishing identical bytes is idempotent. The JSON archive is the only result
authority. `archive verify` streams a fixed invocation inventory and returns a
compact count and inventory digest; it does not retain or print the complete
record set.

A run that verifies every requested repetition publishes a `complete` record.
If a later repetition fails after at least one earlier repetition was fully
measured and verified, archive mode publishes exactly that verified prefix as
a `censored` record, persists the failed repetition index plus a closed stable
stage and canonical error-code token,
and still exits nonzero, unless the failure is the scenario's budget. A
repetition that ran past the scenario's budget, the workload's `timeout_ms`
(`operation_deadline_exceeded` from the supervisor, `gqt_budget_exceeded` from
the worker's own stop), is not a defect:
the censored prefix is published the same way, the scenario is recorded under
`not_finished` in the summary with the budget it ran past and the repetitions
it completed, and the run goes on to the next scenario and exits 0 unless a
scenario failed for another reason. A repetition that merely reached `Settled`
is never included. A failure before the first verified sample publishes no
record, and a budget stop before it leaves only the `not_finished` row.
Censored records are permanently ineligible for performance claims. A complete
acquisition is necessary but not sufficient: `claim_eligible` also requires
every record-level proof gate, including effective-codegen proof. The current
local publisher deliberately lacks that proof, so its complete records remain
useful evidence with `claim_eligible: false`. The projection exposes the
status, eligibility, and nullable terminal fields.
Every durable embedded raw sample includes supervisor-observed peak RSS; served
samples label that measurement as client peak RSS.

The current archive durability contract is local Unix filesystem durability.
The content object and immutable pointer are synced through descriptor-rooted
directory chains from their containing shards back through the captured
archive root, with path/inode revalidation after each directory fsync. Only
`EINTR` is retried, on the same already-open descriptor. Inventory readers fix
the pointer inventory under the shared publication lock, then durability-close
each visible immutable record exactly once before yielding it; they reject the
stream if that proof still fails. Any publication failure after pointer visibility is reported as
`possibly_published` and the publisher must reconcile that exact identity
before retrying; an orphaned content object is not inventory.

Machine evidence records OS/kernel/CPU/memory facts, the worker-inherited nice
level and scheduler policy/priority, and a versioned digest of a fixed common
set of soft/hard process resource limits. The hostname-derived label omits the
raw hostname but is only a non-secret, non-stable correlation hint: it is not
anonymization, a privacy boundary, or proof of machine identity. On Linux the
record also includes process CPU affinity and the effective cgroup-v2
CPU/memory limits plus a bounded fingerprint of every stable controller
setting across the inherited hierarchy; cgroup-v1, hybrid control, and
scheduler policies whose canonical parameters are not fully represented are
refused rather than published with incomplete identity.
Every repetition worker captures this identity immediately before `Ready`;
the parent refuses a run if any repetition differs, and record finalization
uses that worker-attested identity rather than a long-lived CLI snapshot.

## Upgrading benchmark archives

The harness accepts GQT operations and concurrent blocks. Supported
records keep their encoding and point IDs. The harness rejects Rust
`branch-merge-v1` cases, suites and records, and server cases and records
with `reset: rebuild`. For a server started per repetition, use
`reset: clone` with a frozen cluster root. Keep the timing series separate.

- Keep older archives intact and use the harness that wrote them for
  verification and queries. If an archive contains a retired record,
  `archive verify` and `projection rebuild` fail on the unsupported record.
  A failed rebuild leaves `CURRENT` unchanged. Start new runs with a fresh
  `--archive` directory.
- For an archive of supported records, [rebuild the projection](#rebuildable-query-projection)
  in a new root. Transform 6 rejects older generations. Restart
  pagination from the first page.
- Replace old case definitions with `gqt-v1` fixture and workload pairs.
  See the [catalog guide](../../benchmarks/README.md#configuration).
  For `case list`, read `planned_sha256` in place of the empty `point_id`.
  A final point ID requires a bound dataset. In `suite plan` JSON,
  `plan_version` is 2. Planned cases in validation and plan output no
  longer include the `state` tag.
- For store exports, count unsupported records in
  `unparsed_records_skipped`. The separate `legacy_records_skipped`
  field is gone. A store report rejects unsupported or invalid records
  even when the file hash matches.

## Rebuildable query projection

The team-facing query database is an Omnigraph read model generated from the
complete archive. It is never written in a measured window and has no
incremental mutation API:

```bash
target/release/omnigraph-bench projection rebuild \
  --archive .bench/archive \
  --root .bench/projection

target/release/omnigraph-bench projection list-points \
  --root .bench/projection --limit 100

target/release/omnigraph-bench projection list-runs \
  --root .bench/projection \
  --point-id <FULL_SHA256_POINT_ID> --limit 100
```

Rebuild validates every archive record, collision-checks point and invocation
identity, loads a fresh bounded generation through the public engine surface,
verifies its complete inventory and a canonical digest over every projected
point and run field. Only then does it atomically replace `CURRENT`. Public and
internal queries are bounded and use exclusive cursors pinned to one immutable
generation. Pass the JSON `next_cursor` from one page back through `--cursor`
to continue. A generation id is derived from the projection schema,
source-to-row transform contract, sorted archive inventory, and complete
projected-row digest, so neither stale formulas nor bad field mappings can be
reused silently. Rebuilds serialize across processes with a bounded lock wait,
clean abandoned staging directories, and retain at most eight published
generations; reaching that ceiling requires deleting the disposable projection
root and rebuilding it.
Query callers choose fixed, parameterized names; arbitrary GQ text is not
accepted. The projection may be deleted at any time and rebuilt without losing
evidence.

### The results graph

The same schema serves a graph of your own, wherever `omnigraph` can address
one. `projection/schema.pg` is the file; `projection/queries/*.gq` are the
stored queries beside it (`series_for_scenario`, `suite_series`,
`runs_for_commit`, `scenarios_in_suite`, and without parameters `all_series`,
`suite_members`, `scenario_facts`, `run_hosts`, the four a rendered page reads,
and for a point's spec `point_levels` and `points_at`; `projection queries`
prints them as one GQ file), and the harness emits rows for them from a
store's records and the catalogs that declared them:

```bash
target/release/omnigraph-bench projection schema > schema.pg
omnigraph init s3://bucket/bench/main/graph --schema schema.pg
target/release/omnigraph-bench projection export \
  --store s3://bucket/bench/main \
  --catalog benchmarks --catalog catalogs/private \
  | omnigraph load --target s3://bucket/bench/main/graph --mode replace --data /dev/stdin
omnigraph query --target s3://bucket/bench/main/graph \
  --query projection/queries/series_for_scenario.gq series_for_scenario \
  --params '{"scenario": "branch-merge-d50-process-cold"}'
```

`--out <file>` takes the rows in place of stdout and is written whole, once,
when the export succeeds; an export that stops leaves the file as it was. A run
row's `archive_object` and `archive_pointer` both name the store's record,
`records/<sha256>.json`: the store writes no pointer objects, so a record is its
own pointer.

The rows are graph JSONL in the loader's envelope, every node first and every
edge after, and the schema's keys say what each row is: a `Scenario` and a
`Suite` are their names, a `Workload` is its bytes, a `Fixture` its file or
declaration, a `Revision` a commit, a `Machine` its fingerprint, a
`BenchmarkRun` its invocation, and a `BenchmarkPoint` the digest of its run's
spec. A scenario edited in the catalog stays one node carrying the new
declaration, and what was measured stays apart on the points: a change to the
spec (the queries, the measured step, the dataset, the protocol) is a new
point under the same name, and a change to the repetitions alone is the same
point, each run with its own count. A point's spec is also written as `Level`
rows, one per field (`protocol.reset` is `clone`), so a query holds any of
them fixed: `points_at` answers a scenario's points at one level, and
`point_levels` one point's spec, which tells two points apart. A case name the
records hold and no catalog declares is still a `Scenario`, with no
declaration, so its runs stay in the series. Each run `ran` the scenario its
record names, so two case names that measure one point keep their own runs.
A second export of the same store under `--mode replace` changes nothing. A
`replace` load replaces a row and deletes none: a scenario taken out of a suite
stays in it, and a scenario the last export did not declare keeps the
workload and fixture of its last declaration. Its facts are empty when the
records still hold its name, since the export writes that name's row with no
declaration; with no record under its name the export writes no row for it,
and its whole last declaration stays. A fresh
export loaded into a new graph holds neither; `--mode overwrite` replaces
only the types its rows carry. One scenario name declared differently by two
of the catalogs stops the export. The catalog's structure is the graph's:
`Catalog` declares `Scenario`, `Suite` groups it, it `uses` a `Fixture` and
`executes` a `Workload` and `defines` the `BenchmarkPoint` the runs measure;
a run `ran` its `Scenario`, is `built` from a `Revision`, `measuredBy` the
harness's, and a `Machine` `hosted` it. `Campaign` and `Produced` are a lab's to load
beside these rows; the harness emits none. A scenario's `repetitions` are the
ones the harness runs when the command line names none: the entry's, else its
workload's `--- bench` section's, else the catalog's default. The export
skips and counts records it cannot parse or validate.
A record whose bytes do not hash to its name stops the export, as do two
records of one invocation
(`export_invocation_conflict`, which names both objects, since the graph
keys a run by its invocation); an export that stops writes no row. A run whose record names no product commit (a product
binary that states none, measured without `--at`) has no `Built` edge, so
`series_for_scenario`, `suite_series`, `runs_for_commit` and `all_series` do
not return it; the summary counts those runs. The summary line names every
count. With no `--out` the rows are on stdout, so the summary and a failure's
report go to stderr, under `--json` too; with `--out` both are on stdout.
For `declared-deployment` rows (`sut_evidence` and `backend_evidence`), the
build, machine and backend columns hold the receipt's declared values, and the
observed client is in `client_build_json` and `client_machine_json`.

## Local support envelope

The adapter accepts direct-engine, local-filesystem GQT environments without
DST seams or scripted concurrent blocks. The admitted tuples are APFS with
local-clonefile or qualified XFS with plain-copy, on the declared NVMe SSD
backend. The platform probe remains authoritative. Cloud stores and unproved embedded
backend declarations are refused; an OS page-cache eviction is admitted only
as `--page-cache-cold` on Linux, with its witness on every sample; the served
path uses the explicit deployment declarations described above; unsupported
diagnostic sources are retained under `benchmarks/deferred/`.

A frozen source is bounded at 512 KiB, the combined plan at 256 KiB, the bound
request reservation at 512 KiB, and the actual framed request at 1 MiB. The
selected echo is at most 16 KiB and must fit the projection's serialized row
budget. Query programs are limited to 4096 expanded steps. Before acquiring or
building a dataset, the runner bounds all repetitions' canonical receipts plus
2 MiB reserved for the record envelope against the 64 MiB archive limit. Reduce
repetitions when this bound is exceeded; the final record size is also checked.
Dataset manifests are bounded at 1 MiB. Dataset history
observation is bounded at 1024 live branches and one million reachable commits
per branch; both parent links must be available. Generator-specific bounds
remain in the core GQT grammar. These limits are explicit refusals, not silent
truncation or fallback execution.

Without `--archive`, `suite run --json` still emits a versioned diagnostic
execution projection whose runs have `durable_record: false`; it must not be
copied into the archive. With `--archive`, each complete run is canonically
encoded, published, and then dropped from CLI memory. A failed run may publish
one censored verified prefix under the rules above, while the command remains a
failure; a run stopped by its budget publishes the same prefix and the command
goes on. The success output omits
the raw `runs` array and carries only `completed_run_count`, the `not_finished`
rows when any scenario ran past its budget (case id, the budget and its kind,
the requested and completed repetitions, the settled time of each completed
repetition, the runner's code and message), plus
authoritative content addresses and invocation pointers; the human summary
prints one line per not-finished scenario after the runs. Archive-mode failures likewise
report the completed count and known receipts without duplicating previously
published raw samples. A complete execution or censored verified prefix whose
record could not be published is retained once as state-neutral
`unpublished_run` recovery evidence, because an indeterminate pointer sync may
already be authoritative. That sync also carries
`possibly_published` for candidate-specific reconciliation. Human-mode failures
print the same complete recovery JSON envelope, not only a timing summary. If
acquisition fails and publishing its censored prefix also fails, that envelope
retains the recording error and the complete structured acquisition error as
separate fields.
Controlled cloud orchestration remains a later, separately reviewed slice.

`run --local-route direct|object-store|read-through` selects how an
engine-target repetition reaches its fixture. `direct`, the default, is today's
repetition: a restored working copy opened on Lance's direct local file path.
`object-store` opens the same restored copy with every read and write through
the object store, as a handle opened with an I/O scope does. `read-through`
opens an empty clone root over the frozen fixture through read-through storage
([Graph shallow clone](../../docs/adr/2026-11-10-graph-shallow-clone.md))
under the same I/O scope. Nothing is restored.
The frozen fixture's metadata is checked before every repetition, as on every
route, and after the last repetition of a successful run every byte of it is
read again: a change caught before a repetition fails as `template metadata
changed`, one the byte read finds fails the run as `template bytes changed`.
The option takes no base: the base is the cache entry's frozen `template`
directory and the clone root is its `active` sibling. A route other than
`direct` is a comparison: the argument parser refuses `--archive` beside the
option, a served scenario refuses the route, the `--json` output of a completed
run carries `local_route` with the route's name (a refused or failed run's does
not), and its runs have `durable_record: false`.
`scripts/compare-local-routes.py` runs the three routes in alternating order
over several passes into a fresh output directory and prints the per-route
p50, the ratios, the storage calls of the measured step and the verdict on the
read-through threshold; with `--store` and `--product` it runs the clone route
beside them.

### Local routes and the page cache

A fresh process per repetition kills every in-process cache; the kernel's page
cache belongs to the machine and survives it. On a local store the fixture's
pages are warm when a repetition starts: the plain-copy restore of the
`direct` and `object-store` routes read and wrote the whole tree, and on the
`--store` clone route the previous repetition read the base. A process-cold
point on an NVMe store therefore reads memory, and a change that helps disk
reads is invisible there; on an S3 store nothing of the fixture is in the
page cache, so a fresh process is already its cold state.

`run --page-cache-cold` asks for the `page-cache-cold` treatment: before each
repetition's process starts, after the restore or the clone, every regular
file under the tree the repetition reads (the restored copy; the frozen
template on `read-through`; the base root and the clone root on the clone
route) is flushed and advised out of the page cache with `fsync` and
`posix_fadvise(POSIX_FADV_DONTNEED)`. That evicts exactly what the repetition
reads, needs no privilege, and leaves the binaries and libraries cached as a
real server has them; `/proc/sys/vm/drop_caches` would need root and evict
those too. The witness is the fixture's own residency, not the machine's: each
file is mapped and `mincore` counts the bytes of it the kernel holds, before
the flush and after the advice, and the sums are written on the sample as
`page_cache` (`resident_before_bytes`, `resident_after_bytes`, `files`,
`bytes`). A repetition with a byte left resident, or with no regular file
under its tree, is rejected with `page_cache_not_evicted` before its worker
starts, as a failed assertion rejects one after, since its sample would have
read memory under a cold label. A tree on tmpfs keeps its pages, and so does a
page another process holds mapped; both are that refusal. So is a file the
bench's user neither owns nor can write: `mincore` reports every page of it
resident to such a caller, whatever the kernel holds, so the fixture's files
belong to the user that runs the bench. A refused repetition removes what it
created, the restored copy or the clone root, before the run stops. A fixture
already out of the page cache reads zero before and after and is cold.

The treatment enters the point identity through the derived cache condition
(`page_cache: evicted`), so a `page-cache-cold` point never pools with a
`process-cold` one, and its name reads `gqt-page-cache-cold-<id>`. It applies
to a process-cold scenario alone: a preparation read conditions the page cache
again, so a warm scenario refuses it, and so does a scenario that measures a
`--- concurrent measured` block, whose warmup and own iterations read the
fixture back. The record's `layer_presence` carries `page_cache_eviction`:
`observed` on such a point and otherwise the unwritten default, `absent` for
`page-cache-eviction-not-requested`, so every earlier record reads and
re-serializes unchanged; an S3 store and a server point refuse the flag and
so never ask. Linux alone: macOS offers no unprivileged
eviction of a file's pages, and the run is refused there before anything
runs. The crate's own proof of the eviction runs on Linux and skips by name on
a temporary directory that is on tmpfs.

`run --store <directory | s3://bucket/prefix>` runs an engine-target scenario
at the `clone` reset level over a fixture store: the scenario's frozen base is
acquired from the store (built there by this harness when absent, under a
lease; the key names the recipe and the storage format, never the commit; its
listing is checked against the manifest before and after every scenario, and
its content re-read and digested once per run, at the first check that meets
that manifest, the one after the scenario that built it included), and
every repetition hands a worker an empty clone root under `clones/` that the
product's `omnigraph` opens with `--target <clone> --base <base>`. Every step
of the program is its own `omnigraph` process (`query`, `mutate`, `load`, a
control statement through `mutate -e`, a read statement through `query -e`),
judged from its `--json` document; the measured step's child is timed from
spawn to exit, its `--stats` document gives the sample's Lance call counts
and `peak_rss_bytes`, and the supervising runner lists the clone when the
worker declares itself ready, before the measured step begins, to witness that
the preparation wrote nothing there (the worker holds no store credentials;
the product's children receive the run's `AWS_*` variables). The clone is deleted
after a verified repetition and kept for inspection after a failed one. A
deletion removes the current objects and a listing witnesses it; on a
versioned bucket the noncurrent versions stay until the bucket's lifecycle
rule expires them, and the same holds for a server's cluster root. The
sample of a repetition whose clone was deleted carries `repetition_phases`,
where the repetition's time went: microseconds from its start to the clone
root witnessed, the worker spawned, its `Ready`, the `Begin`, the `Settled`,
its completion, its exit and the clone deleted, so a run says what it spent
outside the measured step; a failed repetition's sample, and a server-target
run's, carry none. A
`--- restart` is never the measured step on this route and is a no-op
elsewhere in the program; `--- schema` and seeds, `--- csv` sections, seams,
pins, settings and concurrent steps have no command-line form and are refused
at admission. The derived cache condition names the lifecycle `fresh-per-step`:
preparation reads give `post-reopen`, never `warm`. `--product <path>` names
the binary (`omnigraph` beside the bench executable when unset); its `version
--json` is read once, a binary whose `internal_schema.writes` differs from the
format this harness builds bases in is refused, and the record's system under
test is `product-binary`: that document, the binary's sha256 and the harness
worker build beside it, never claim-eligible. An `s3://` store needs
`--backend <json or file>`, the declared S3 backend (`implementation`,
`implementation_version`, `region`, `storage_class`, `versioning`,
`image_digest`) the record carries with `probe: "declared"`; a local store's
backend is probed as on every local run. The children run with a cleared
environment plus the `AWS_*` client variables, `LANCE_MEM_POOL_SIZE`, the
locale, `PATH`, `HOME` and a `TMPDIR` under the worker's scratch.

A store keeps its bases under `bases/format-<n>/<key>/`, `<n>` the internal
schema version a base is written in, so a listing and a lifecycle rule tell
formats apart; a base built under the earlier `bases/<key>/` is not found and
is built once more. `--bases <directory | s3://bucket/prefix>`, repeatable,
names where the base is looked up instead, in the order given: a location that
holds bases alone, `format-<n>/<key>/` straight under its root. A base that is
in none of them is built in the last one named, under that location's own key
(the key names the place a base lies in), so a run that may not write a shared
location names it first and a location of its own last. The clone roots, the
records and the binaries stay in the store either way. The store and the bases
locations are all local paths or all `s3://` prefixes, under the one declared
backend; under the `clone` reset on local paths the store and the base's
location are each checked against the declared filesystem. A run that starts
its server (`--server` naming no URL) takes `--bases` for its base and for
the frozen cluster root loaded from it, under the same one-kind rule.

The S3 client of this harness and of the measured `omnigraph` is object_store's,
reading its credential from that crate's own chain, not the AWS SDK's: a
credential from the instance metadata service, from a container-credentials
endpoint (`AWS_CONTAINER_CREDENTIALS_FULL_URI` or `_RELATIVE_URI` with
`AWS_CONTAINER_AUTHORIZATION_TOKEN`) or from a web-identity token file
(`AWS_WEB_IDENTITY_TOKEN_FILE` with `AWS_ROLE_ARN`) is renewed by the client
before it expires; static keys in `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`
and `AWS_SESSION_TOKEN` are never renewed, so a run longer than such a
session's lifetime fails at its first store call after the expiry. A run meant
to outlive one session gives the measured process one of the renewing sources;
`CHILD_ENVIRONMENT` passes every one of these names through, and a test pins
the list.

A `--store` run without `--archive` puts every completed run's record into the
store under `records/<sha256>.json`, put-if-absent, under one session id; the
`--json` output names them in `store_records`. Nothing censored is put. The
record names its base by the manifest's identity fields, object count and
bytes, and the manifest's sha256 (the digest every sample carries), never by
the object listing, which stays in the store's `base-manifest.json`.
`run <scenario|suite> --store <uri> --at <ref> [--at <ref>]...` measures
commits: every ref is resolved with `git rev-parse` in the working directory,
its `omnigraph` taken from the store's `builds/<sha>/<triple>/omnigraph` or,
on a miss, built from `git archive <sha>` in a scratch directory under the
dataset cache with `cargo build --release --locked -p omnigraph-cli --bin
omnigraph` and put there (a clean tree by construction); `<ref>=<path>` names
the binary instead and puts nothing, and a full lowercase 40-character commit
sha in that form is the commit as written, so it needs neither `git` nor a
repository. Every ref is resolved, then every ref's
binary is inspected, before any run: a product writing another storage format
refuses the whole command as `not_comparable`, and a binary whose `version
--json` names another commit than its ref is refused as
`product_commit_mismatch` (a development build names no commit and is admitted
under any ref), and every scenario's run options are checked for every ref, so
a selection with one point that resets another way is refused whole and
nothing is measured; then every scenario of the selection, a swept one with
every point it plans, runs once per ref, in
`--at` order, before the next scenario (the first ref is the baseline a later
one is read against, and the refs' runs of one scenario are neighbours in time,
so a drifting machine or store moves both alike), the records of one ref
sharing one session id, each record carrying `requested_commit` beside the
binary's own `source_commit`, and the table prints one row per ref and
scenario (commit, version, repetitions, min, p50, max, the measured step's
Lance calls at p50, records put). When a run fails, the failure document
carries the failing ref's completed runs, and the records put before it are
printed first, per ref (the table, or one line per ref under `--json`), since
they are already in the store. `--at` conflicts with `--archive` and `--product`.

`--catalog <dir | file>`, repeatable on `run`, `report`, `show`, `check`, `list`
and `cache status`, reads several catalogs in one call (a directory means its
`benchmarks.yaml`): a name resolves in the first catalog that declares it as a
suite or a scenario, `run` and `report` use that catalog, `show` names it as
`config`, and `list` prints every catalog (`--json`: `{"catalogs": [...]}`, one
inventory each). `--config` keeps its one-catalog meaning and the two conflict.
A name declared in none of two or more catalogs fails naming every catalog
read; under one catalog it fails as under `--config`. A catalog missing or
invalid anywhere in the list fails the command, named by its path.

`report <scenario|suite> --store <uri>` reads the store's `records/` and
prints the selection's series: one row per record (invocation time, commit,
harness commit, system under test, version, observed and requested
repetitions, min, p50, max, status), grouped by scenario, `point_id` and
machine label; a group is one machine's rows and the report never forms a
factor across groups. The harness commit is the build that drove and timed
the row, apart from the commit it measured; a group names the distinct
harness commits of its rows (`harness_commits`, `harness=mixed(n)` in the
text form), so a series measured by two instruments reads as two. A record
whose bytes do not hash to its name, or that is not run-record JSON, fails
the report.

Machine-readable diagnostic-mode failures keep the suite/case/point identity
and all completed runs or repetitions. A worker killed at its hard deadline
contributes structured process-containment evidence, but never a partial
sample.

## Measured blocks

A scenario whose workload holds a `--- concurrent measured` block measures
that block; the [catalog guide](../../benchmarks/README.md#measured-concurrent-blocks)
has the scenarios and the run flags. The block is the selected step. A
workload whose measured block is another step than the selected one is
refused, and so is the block against a provisioned server or at the `clone`
reset level. A label of the block declares up to 256 workers; any other
free-running block of the program keeps the bound of 8 and runs its sessions
once, in declaration order.

Planning reads the workload once per value of the section's sweep. The swept
binding is frozen with the source and enters `GqtPointIdentityV1.sweep` and
the planned hash, so every value is a point of its own. A workload that
sweeps nothing serializes and hashes as it did, so no existing point id
moved. The block's warmup and duration are `PlannedGqt.block`, a run setting
outside both hashes. Repetitions come from `--repetitions`, else the entry,
else the section, else the defaults. A standalone case file or explicit
pair plans one point. A workload that sweeps more than one value requires a
catalog scenario.

The worker runs the block between the two protocol signals: `Ready` before
the warmup's first statement and `Settled` once the last worker returned its
statement in flight, so `elapsed_us` is warmup, window and drain.
`driver::drive` spawns one task per worker, each over a `SessionRunner` of
its own (embedded, a clone of the case session) and under the caller's query
I/O probes. A phase flag moves from
warmup to measured to stop. A statement is counted in the phase it started
in, and its acknowledgement lands in the second of the window it arrived in,
or in `acked_in_drain` at or past the declared duration. At the flip the host
discards what its store-call counters saw of the warmup. The two counts
split a statement at the flip differently: one in flight across it is a
warmup acknowledgement, the store calls it issues after the flip are the
window's, and a call in progress at that instant lands on either side. A
run with no warmup has no such statement: its window opens, and the
counters start, before the first worker does. A label counts the service
time of every window statement in buckets: a time under 256 µs has a bucket
of its own, and above that a bucket is narrower than 1/128 of its times.
The nearest-rank p50 and p99 are the top of the bucket their statement is
counted in, so each is less than 1/128 over that statement's own time and
never over `max`, which is exact. A failed statement stops every worker and
fails the repetition with no `Settled`. The readback after `Settled` opens a
fresh handle on the same root.

`GqtRepObservation.concurrent` is the observation: `driver`, `claim_grade`,
`warmup_seconds`, `measured_seconds`, `sweep`, `window_us`, `drain_us`,
`tokio_unstable`, `readback` (`rows` found by key, `compared` in full) and
one row per label (`label`, `kind`, `workers`, `acked`, `warmup_acked`,
`acked_in_drain`, `acked_per_second_millis`, `per_worker` min and max,
`service_time_us` p50, p99 and max, `authority_conflicts`,
`acked_by_second`). The durable record of such a run is
`ConcurrentRunRecordV1`, the third `AnyRunRecordV1` variant: the run's
`driver`, `claim_grade`, `warmup_seconds`, `measured_seconds`, `sweep` and
`tokio_unstable` over an unchanged `GqtRunRecordV1` in `record`. Validation
parses the echoed block at the record's swept value and refuses a sample
whose labels, kinds, worker counts, per-second series or rates disagree with
it, a `claim_grade` of true, a warmup or duration outside the section's
bounds, and a plain GQT record whose samples carry a block. The projection
reads the inner record and takes `claim_eligible` from the wrapper, so a
closed-loop run is never claim-eligible.

`run --archive` publishes the record. An embedded `--store` run at the
`clone` reset level runs no measured block; one with `--server` naming no URL
runs it against a server (next section) and puts its record into the store. `report`, which
reads a store, prints a concurrent record it finds there with its run and,
per label, every repetition's rate, p50, p99 and conflicts in repetition
order. It summarizes nothing across repetitions, and its `*_us` columns time
whole blocks. The supervisor's deadline is the workload's `timeout_ms` counted
past the block's declared warmup and duration; the worker's whole-file timeout
is the harness's ceiling around it (`benchmarks/README.md`, The budget).

### A server per repetition

`run --store <directory | s3://bucket/prefix> --server[=<path>]` plans every
selected scenario in the served environment of the store's backend, the
host's probed local one or the one `--backend` declares for an `s3://` store,
at `ResetMode::Clone`, spelled `clone`: the level an embedded `--store` run
has, here over a frozen cluster root. A server point at that level is
`ProcessLifecycle::FreshPerRepetition`, admits a workload step that loads or
moves a head (the graph is the repetition's own), and admits the measured
block with at most `SERVED_BLOCK_SESSIONS` (64) sessions. `--server=<url>`
keeps `reset: none` and its refusals; the one flag takes its value after an
equals sign, since the bare form is a spelling of its own. `validate_run_options` requires a store
of the declared backend's kind (an `s3://` store declares an S3 backend, a
local store a local one), `--bases` locations of that kind and the direct
route, and refuses the flag on an engine point.

`ProductBinary.server` is the server binary's canonical path and file digest:
the path the flag gives, or `omnigraph-server` beside the product. The record
names the build through the product's `version --json`, so a started server
is held to it: once it is ready the owner reads the commit it names at
`GET /healthz`, and a server that names another commit than the product fails
the start with `server_commit_mismatch`. A build that names no commit is
admitted, as the product's is. Under `--at` the flag takes no path and a ref
without one is refused, since the store's `builds/` holds no server binary.

The owner loop (`execute_owned_server` in `src/gqt_owned_server.rs`, Unix)
acquires the point's base from the store for the logical digest the point
binds and the row count of every node and edge table, writes a cluster source
beside the run's scratch (the fixture's schema, and a policy that lets
`act-bench-steps` and one `act-bench-s<n>` per block session read, write,
and create, delete, merge, publish and drop on any branch), and acquires the
frozen cluster root of that base under that declaration
(`RunStores::acquire_cluster`): an entry of a base's shape,
`format-<n>/<key>/root` with `cluster-manifest.json` beside it, looked up in
the run's locations in the order a base is and built in the last one named
when none publishes it. Its key names the base's key and the digest of the
declaration (the policy names the workload's actors), never the commit that
built it, so every commit that writes the storage format reads the same
bytes. The build, once, under the entry's lease:

1. runs the product's `omnigraph cluster apply` onto the empty root, under
   the run's child environment plus an `OMNIGRAPH_HOME` created empty, and
   refuses a receipt that is not complete and converged;
2. starts the server with `--cluster file://<root> --bind 127.0.0.1:0` (a
   root under a bucket as its `s3://` URI) with the steps' token, calls
   `omnigraph_gqt_core::provision_served`, which executes the dataset file
   against the server, counts each node table through `POST /query` and reads
   each edge table's rows from `GET /snapshot` of its branch (the count the
   branch's manifest publishes), and stops the server (SIGTERM, 40 seconds,
   then a kill);
3. refuses an admission lock left behind: the lock file under a local root,
   and under a bucket, where a release keeps the lock's key, a `lock_id` in
   the product's `cluster status --json`;
4. lists the root and publishes the manifest: the listing, the base's key
   and manifest digest, the declaration's digest, the storage format, and the
   commit, product digest and server digest of the build that loaded it.

A published root's listing is checked against its manifest at every later
acquisition and after a scenario's last repetition, as a base's is; a
difference is corruption, never a rebuild. The manifest also names the base's
manifest digest and the declaration's, so a base rebuilt in place (a new
manifest under the old key) turns every frozen cluster root loaded from it
into corruption until those entries are deleted with it. Per repetition the loop:

1. takes `<store>/servers/<run>-<repetition>` from the store, a directory or
   a prefix of the bucket that a listing shows empty
   (`FixtureStore::empty_server_root`): the repetition's clone root;
2. starts the server with `--cluster file://<clone root> --base
   file://<frozen root> --bind 127.0.0.1:0` (roots under a bucket as their
   `s3://` URIs) under the same environment, a `TMPDIR` of its own under the
   run's scratch and the token map, reads the bound address from its stdout,
   polls `/readyz` and reads the commit the server names at `/healthz`
   (`gqt_server_process`); the server reads the cluster and its graph through
   the frozen root and writes into the clone root alone;
3. supervises a worker with `RepetitionInputV2::OwnedServer`: the server's
   URL, the steps' token, one token per session and the server digest. Tokens
   are two ULIDs each, made per repetition, sent on the private stdin frame,
   and redacted from every error;
4. stops the server (SIGTERM, 40 seconds, then a kill), takes its peak
   resident set from the reaped process as the sample's `peak_rss_bytes`,
   and deletes the clone root through the store, which lists it empty
   afterwards (`FixtureStore::delete_server_root`).

The worker (`execute_owned_server_rep_signaled`) loads and counts nothing,
since the graph is the frozen cluster root's, and runs the workload with
`execute_measured_served`. The host's `served_block` opens one
`ServedSession` per session of the block and hands them to `driver::drive`
as its `SessionRunner`s, where the embedded block hands it clones of the case
session, so the phases, the window and the buckets are one implementation.
The readback asks
through the `ReadDoor` trait, which a `Session` answers in process and a
`ServedSession` over HTTP. Over HTTP the readback's scan of a table's keys
is one `POST /query` answer, and the client reads no answer past 64 MiB: a
fixture whose keys outgrow one answer ends a correct run with an "over the
response bound" error.

`ServedSession::run` applies the embedded rule to what the wire shows: an
HTTP 409 whose body carries `read_set_conflict` is run again up to the
host's retry bound, each rerun counted, and the session's expect holds
against the final answer. A conflict whose `disposition` says an earlier
publication of the same request applied (`effects: partial`) is not run
again, since the rerun would apply that publication twice; a body without a
disposition is read as `effects: none`. The server's own reprepares do not
reach the client, so `authority_conflicts` is lower here than embedded for
the same work. HTTP 429 fails the run.

Evidence. The proof is `PreparationProofV2::OwnedServer { server_sha256 }`. A
sample carries `server_executable_sha256` and no receipt, base digest,
physical digest, store calls or merge evidence; the worker leaves
`peak_rss_bytes` absent and the owner sets it. The record's SUT is the
product identity with `server_executable_sha256`, beside the machine, the
backend (probed for a local store, the run's declaration with
`probe: "declared"` for a bucket) and the base, whose `cluster` names the
frozen cluster root: its key, the declaration's digest, the commit and the
two digests of the build that loaded it, the listing's size and the
manifest's digest. A product record names a server binary exactly when its
target is the server. Validation requires the frozen cluster root and the
server's peak on every sample. The projection leaves the logical-call
columns absent. `report` names such a row `product-server`.

A worker error gets the stop's error and the last 4 KiB of each of the
server's two logs appended: stdout, where the server logs, and stderr. A
failed start or stop carries the same two tails. A worker failure the cache
layer classes as contained removes the clone root. Any other worker failure,
and every failed start, stop or sample validation, leaves the clone root and
the scratch directory, marked quarantined, and names both. A failed build of
the frozen cluster root leaves its entry under the lease, named, until it is
deleted explicitly, as an interrupted base build does. A stop that fails
after a good sample fails the repetition. Every error of a repetition names
it. Error codes of the parent's side: `server_cluster_apply_failed`,
`server_start_failed`, `server_commit_mismatch`, `server_stop_failed`,
`fixture_build_failed`.

Not covered: the page cache is uncontrolled (`--page-cache-cold` refuses a
server point, since the server reads the graph, not the bench's process); a
bench killed in the middle of a repetition leaves its server running; and no
test of this crate starts the server on a clone root over a bucket, so the
route over an `s3://` store rests on the local tests and the server's own.

## End-to-end query and traversal workloads

The shared [catalog](../../benchmarks/benchmarks.yaml) owns the `end-to-end`,
`query-shapes` and `traversal` suites. They execute complete public graph
operations with expected rows authored in GQT. Each case identifies its own
fixture size and cache treatment; bounded replacements have new experiment
identities and do not preserve the historical Rust timing series.

The [deferred inventory](../../benchmarks/deferred/README.md) preserves unsupported
maintenance, concurrency, transport and scale experiments outside Cargo target
discovery. GQ must expose maintenance operations before those scenarios return;
GQT adds no separate cleanup or optimization command.
