# TLA+ models of the control protocols

**Audience:** anyone who changes a protocol a model describes, or adds a model
**Authority:** the rules every model follows and how to run them; what each
protocol promises is in [the contract](../../docs/dev/contract.md)

A model here is evidence that a protocol keeps a contract statement under
every interleaving its bounds allow. A pass covers the model at its bounds,
not the code; [trace validation](#trace-validation) asks whether the code
does what the model allows. The models are checked with
[everystate](https://github.com/mattzcarey/everystate) (a TLC-compatible
checker written in Rust) and use only standard TLA+, so TLC reads them too.
Proofs about decision functions are in [`verification/lean`](../lean/), not
here.

| Model | Promise | Describes |
|---|---|---|
| [`RecordGate`](RecordGate/RecordGate.tla) | A cancel answered 202 is on the operation's terminal record (`E4`, #1554) | The recorded-operation gate ([`MIRRORS`](RecordGate/MIRRORS)) |
| [`WriterFence`](WriterFence/WriterFence.tla) | Never two writers publishing to one graph root; a stale writer's publish is rejected (Boundary, Processes; `G2`; #1589, #1590, #1597, #1600) | Lease takeover, the admission stamp and the writer epoch ([`MIRRORS`](WriterFence/MIRRORS)) |

The header comment of each module lists what it abstracts and what it leaves
out.

## Rules

1. **One fault model.** [`ObjectStore.tla`](ObjectStore.tla) states the store
   and the failures of the contract's
   [Boundary](../../docs/dev/contract.md#boundary) once: a create has one
   winner, a read sees every completed write, and a request may fail, land
   late or answer unclearly, also after its sender stopped. A model of a
   protocol on object storage sends its writes through it. A model directory
   holds a link named `ObjectStore.tla` to the one copy, because the checker
   reads a module from the directory of the model.
2. **Every pass has a planted failure.** A configuration states what it
   expects. A failing one names the property that fails. Every property a
   passing configuration checks must be the named failure of another
   configuration of the same model, or be listed `unplanted` with a reason.
   `check.sh` refuses a model that breaks this, a model with no
   configuration, a run in which no passing configuration of a model ran,
   and a pass whose result it cannot read. A pass that cannot fail proves
   nothing. The reverse is checked too: a property that a failing
   configuration names must pass in some configuration, or be listed
   `only-fails` with a reason, so the one positive check of a property cannot
   be dropped unseen.
3. **A property names its promise.** The comment above each invariant or
   temporal property a configuration checks gives the contract statement it
   holds: `\* contract: E4, write:3 (G2).` and then the prose, or
   `\* contract: none.` and why (a type invariant, a property planted to
   fail). The list holds contract addresses and nothing else. `check.sh`
   refuses a property without one, a list with anything else in it, and an
   address the contract does not define: a statement that was removed, or a
   gap that was closed, sends the reader back to the model. A model earns a
   statement no `✓`; that mark comes from a test
   ([Citing](../../docs/dev/contract.md#citing)). `check.sh --coverage`
   prints the statements the models cite, with the properties that cite each
   and the configurations that plant their failure. It is derived from the
   models, so no document keeps a copy.
4. **A model names the code it describes.** `MIRRORS` lists the source files,
   one path per line. Each is a `paths:` entry of both triggers of
   [`tla.yml`](../../.github/workflows/tla.yml), so a change to that code
   runs the models. `check.sh` refuses a path that is missing there, is
   commented out there, or no longer exists. It reads those lists strictly:
   every entry is written `- "path"`, and a `!` exclusion, a `paths-ignore`
   or an entry written another way is refused. A red run after such a change means the model and the code
   must be compared again; change the model in the same pull request when
   the protocol changes.
5. **Two tiers, sized to the runner.** A pull request runs every
   configuration except those marked `ci: skip` or `ci: manual`. The nightly
   run of `tla.yml` adds the `ci: skip` ones (`check.sh --full`). A planted
   failure that a tier leaves out does not count there: a property it alone
   plants is refused. `check.sh` prints each run's peak memory: a CI runner
   has 16 GB, so a configuration that needs more with everystate is marked
   `ci: manual`, states its measured size, and runs only with
   `check.sh --manual`. In CI only TLC checks it, so `ci: manual` together
   with `tlc: skip` is refused.

6. **Two checkers.** A pass from one checker is only as good as that
   checker. The nightly run has two steps. `check.sh --full --checker both`
   runs every configuration but the manual ones with everystate and with
   TLC, the reference checker, and fails on any difference ([Two
   checkers](#two-checkers)). `check.sh --full --manual --checker tlc` then
   runs them with TLC alone, which adds the manual ones. TLC leaves out a
   configuration marked `tlc: skip`; one is, and its row below says why.

## Trace validation

Trace validation checks the code against the model. The code runs under
test and records its steps, and the checker decides whether the model allows
that run. A recording the model does not allow is a mismatch: either the
code does something the model forbids, or the model forbids something the
code needs. Either way the two have to be compared again.

| | |
|---|---|
| Source of runs | [`writer_fence_trace.rs`](../../crates/omnigraph-dst/tests/integration/writer_fence_trace.rs) in `omnigraph-dst`: seeded universes and a few directed ones that drive the real cluster lease, ledger stamp and writer epoch over one simulated bucket. A universe starts processes that take over a dead owner's lease, claim `main`, publish, send a publish and stop waiting for it, lose their lease and go on, and crash. The directed universes also hold a claim's create back while another owner publishes, and lose a claim's answer |
| Recording | [`SimulatedBucket`'s `WriteLog`](../../crates/omnigraph-storage/src/simulated_bucket.rs): every way the bucket's objects changed, in order (a put of each mode, a completed multipart upload, a copy, a delete), each request the bucket refused, with how it was conditioned (a put: create, replace or blind; a copy: over what is there, or to an absent key) and whether it applied, and the bytes each write of `lock.json` and the ledger carried (a copy carries none: they are its source's). The order is the order of effect because one thread drives a universe; two threads writing one key could log in the other order. The universe adds a note for each step of a process, and afterwards reads the writer row of every `__manifest` version that landed: its epoch, its admission and the native ref it was written on. A row on another ref than main's gives main epoch 0 and no admission, as the code reads it, so a row that keeps its numbers and loses its authority is seen as a lowered epoch. No production code is involved |
| Mapping | `<Model>/trace/map.py`: one function from a recording to observations of the model's trace spec, and the one place that says what an event of the code is in the model |
| Trace spec | `<Model>/trace/<Model>Trace.tla` extends the model and adds seven ghost variables: what a reader of the store sees (the lock, the ledger, the head of `__manifest`), how the last request that took effect was conditioned, how many took effect, how many publishes of each process landed, and how many requests of each process are sent and not landed. It adds no step and no constraint |
| Checker | `everystate conform` (the same checker, so any model that has the two files above is validated by the same driver, [`trace.py`](trace.py)). Observations name the values of some variables after a step; the checker searches for the unrecorded steps between them (`-hidden`) |

```sh
verification/tla/trace.sh check WriterFence                 # record 16 seeds and the directed universes, validate each
verification/tla/trace.sh check WriterFence --seeds 200 --first-seed 1000
verification/tla/trace.sh check WriterFence --raw DIR       # validate recordings already made (OMNIGRAPH_TRACE_DIR)
verification/tla/trace.sh check WriterFence --keep DIR      # record into DIR and keep it; DIR is new or empty, never emptied
verification/tla/trace.sh selftest WriterFence              # hand-mutated recordings must be rejected
verification/tla/trace.sh mutants WriterFence               # a changed code must be rejected (needs a clean tree and a rebuild)
verification/tla/trace.sh lint WriterFence                  # the recording's source files are triggers of tla.yml
```

A seed that fails replays with `OMNIGRAPH_DST_SEEDS=<seed>`, as every DST
fleet does: `cd crates/omnigraph-dst && OMNIGRAPH_DST_SEEDS=7 OMNIGRAPH_TRACE_DIR=/tmp/t cargo test --test integration writer_fence_trace`.
A seed fixes the random draws: which process is chosen at each step. It
does not fix every byte (lock ids, timestamps and root names differ between
two runs of one seed) and it does not fix every outcome. The lease runs on
real time between calls, so a handle opened with its admission's storage
scope, whose lease was dropped, is refused by storage once its 20 s deadline
passes. On a host that pauses that long, a claim is refused where it would
succeed, and that process's next step is another claim, not a publish. What
is checked is the recording, not the seed.

A run must write exactly the recordings `trace/SOURCE` names (`recording:`):
one for each seed and one for each directed universe. A run that writes none
(a test filter that matches nothing, a build without `--cfg tokio_unstable`,
which an empty `RUSTFLAGS` causes) or leaves one out fails, and so does a
check of an empty directory. `--raw DIR --seeds N` requires exactly that
fleet in `DIR` (`--seeds 0`: the directed recordings and no other; without
`--raw`, `--seeds 0` is refused); `--raw DIR` alone requires the directed recordings and checks
whatever seeds are there. A directory name is taken literally (`run[1]` is
not a pattern). The recorder writes every recording before it judges any, and
a directed move whose process is not up is refused and skipped, so the
universe still ends and is recorded. When the recorder fails after writing
(a directed universe left its course, a writer row decreased), `check` still
validates the recordings and then fails.

Measured with a warm build on a dev box, on the default 16 seeds and 8
directed universes: recording takes about 10 s and validating takes 2 s. Each
observation names the whole store and the requests in flight, so the checker
keeps few states between two of them; before that the same fleet took 53 s.

`selftest` takes about 2 minutes and each
mutant about 2 minutes (a rebuild of the catalog crate and the crates above
it, 40 s, then the recording and its validation). The cold build of the `dst`
test graph is the cost that matters in CI (`dst.yml` measures about 30 minutes
uncached); the workflow caches it.

Why `trace.py` is beside `check.py`: a configuration of `check.py` is one
checker run with a fixed expectation. A trace run needs a build of the code,
a recording per seed and a mapping, and its expectations are about the code
(a recording of the code that the model rejects is a mismatch to settle, in
the model or the code, never a planted failure). The two share the model and
its `MIRRORS`. Every recording of unmodelled code must conform, and an event
the model has no step for (`Unmodelled` in `map.py`) fails the run.

What the validation of `WriterFence` observes, and what it does not:

| Observed | How |
|---|---|
| Every write of `lock.json` that applied: who holds it, and its version | the bucket's log; the holder is the process that was starting when the lock id first appeared, and the lock id and generation that process then reports must be the ones the bucket holds |
| How each of those writes was conditioned: created if absent, replaced if unchanged, or written blind | the bucket's log; `main` has no blind write, so one is rejected |
| That nothing else was written: every observation names the whole store and the number of requests that took effect | a call that reports success without its write, and a write that takes effect twice, are rejected. An applied write of a `__manifest` version that exists (the head serving began from included) and a ledger write that keeps the generation and changes the stamp's lock id are effects the model has no step for, and are rejected |
| That a publish call landed what it says: one publish when it reports success, none when it reports a failure | the count of landed publishes of its process when the call ends. The typed completion evidence of the error is not recorded: any error of a call that was not held counts as "nothing published" |
| Whose request is in flight: the process that stopped waiting has one, every other process has none | the count of requests of each process sent and not landed, in every observation. A fenced process that is said to have sent one is rejected |
| The request a sender stopped waiting for: its key is the version after the head, and the request that arrives later is that one: the bucket logged a create on that key, once, applied or refused as the note says, and a refusal is the bucket's `AlreadyExists` on that key | notes of the universe against the bucket's log |
| The create of a claim that the store holds back: its key is the version after the head the claim read, and the create that reaches the bucket after the resume is that one | notes of the universe against the bucket's log. A claim paused on any other version is rejected, whatever becomes of the create |
| Every change of the ledger's admission stamp: generation and lock id, from the stamp serving begins with | the bucket's log |
| Every `__manifest` version of `main` that landed: its number, its writer epoch row, its admission row, its writer | the log gives the version and order; the rows are read from each version afterwards as the catalog reads them (the row's `object_id` is `writer_epoch` and its payload has no unknown field; the recorder follows the catalog's private type by hand), and a version whose row the catalog would refuse gets no row and is rejected; the writer is the call running, or the held request that arrives |
| Process steps: a lease held, the graph bound, a claim answered with its epoch, a sender that stopped waiting, a crash. A process that begins a call is alive. A recording in which no process holds the lease is rejected | notes of the universe |
| Which refusal a claim or a publish got, by the error's type and the numbers it carries, never its text | `WriterAdmissionSuperseded`: the head records a later admission than the caller's, or the recording is rejected. A publish's `WriterFenced`: it does not, and the caller does not hold the head's epoch. A claim's `WriterFenced` with the epoch read: the bucket refused a create of that claim, the epoch read is the one at the head when the claim began, and the head is at another; the observation names the epoch the model's claim first read, so a process that only lost the lease does not explain it. A superseded claim that sent nothing has read nothing |
| Every name in a `_versions` directory of the catalog | a write under a name that is no version of `main` as the mapping reads one (Lance's first naming scheme, such as `1.manifest`; a native ref's) fails the recording, in the recorder and in the mapping: Lance reads it, so the head the model has would not be the head a reader finds |
| A deposed owner that still holds its old epoch | each owner opens the cluster under its own name for the one bucket. The engine keys the epochs a process holds and the queue its writes wait in by the root's identity, which names the bucket, so each owner has its own of both, as a process of its own has. Storage keys do not carry the bucket name |
| A claim that loses its version and loads again (`claim-retries`, `claim-retry-refused`) | a fault holds the claim's `__manifest` create back while the claim waits, and another owner's publication takes the version. When that publication carries the epoch the claim first read, the claim's second attempt succeeds. When it is another claim, the second load reads another epoch, the code refuses (`WriterFenced` with the epoch read) and the model's `ClaimRead` stops the process |
| A claim whose answer is lost (`claim-in-doubt`) | a fault answers the claim's create, and each time the engine issues it again, with an error that says nothing, and keeps the first request in flight. The test fails when an issue differs from the first in its key or its bytes. The code returns the in-doubt error; the model's `GiveUp` stops the process with its request in flight. The request lands later and the successor claims above it |
| That a claim or a publish call has not read the head when it begins | a note at the start of the call |

| Not observed | Why |
|---|---|
| Requests sent and not yet landed, except the three a fault holds | the bucket answers a request when it receives it, so a send and its landing are one log entry and the validator finds the send. The exceptions are observed in flight, each as its sender's one request: a publish whose sender stopped waiting, a claim's create the store holds back while the claim waits, and a claim's create whose answer is lost |
| Writes the store answered and did not apply, except a held or paused create | they change no state; they are among the unrecorded steps. The refusal of a held request and of a paused create is read from the bucket's log: the create on that key, once, not applied. The paused one is an observation (the request is no longer in flight) |
| Beats, `superseded.json`, clean release, `force_unlock`, other ledger writes, other branches, table data | the model leaves them out (the header of `WriterFence.tla`). A ledger write that keeps the stamp (generation and lock id) is not an observation |
| That a start's lost create of `lock.json` was sent | every start first tries to create the lock, which exists, loses, and takes it over; the model has the same steps (a lost create leaves the process idle, and it may take over). The lost create is in the bucket's log and the mapping marks where it fits, but no observed variable differs between a lost create and none, so the checker may explain the start without it |
| A stamp that loses the ledger | the model stops such a process; no universe has a fault on the ledger |
| A lock write whose answer is lost, a stamp read back | no universe has a fault on the lock or the ledger yet: the bucket delivers every request of `lock.json` and the ledger to its sender |
| What a process does after a claim that is refused on a retry, or that ends in doubt | the model stops the process (`alive` false), as a serving process ends its startup when its claim of `main` fails (`claim_serving_main` propagates the error). The recorder drives `Session::claim_branch_writer`, which would take a new claim in the same process: a new claim reads for itself, and the in-doubt error says a new claim settles the one in doubt. The recorder stops driving the process there, so the recordings check the serving path. A process that claims again after either refusal is a behaviour of that API which the model does not have |
| A publish by a process that never claimed | the model has no such step. The code allows it on a branch no one claimed; a serving process always claims first, and so does every universe here |
| The lease keeper, the process's own fence timer and the storage fence of a scoped handle | the model's `Fenced` is optional. A handle opened with its admission's storage scope stops at its first write when the lease is lost, so only an unscoped handle reaches the manifest's checks, as the model's `leaseOnly` world assumes. Universes open both |

Numbers are relative to the recording's start, because the model starts at
its own Init: a ledger generation `g` is `g - G0` and a `__manifest` version
`v` is `v - V0 + 1`. The lock record in place when serving begins (the
operator's, released) is the model's process `p0`, which holds the lock at
version 1 and has crashed.

### Proof that it can fail

`trace.py selftest` changes a recording of the code by hand and requires
`main` to reject it: a deposed owner's publish lands after its successor's
claim (also accepted under the model's `noEpoch` variant), a claim lands with
the epoch of the one before, a claim lands with a lower admission, a claim
or a publish reports success without its `__manifest` write, a version is
written blind instead of created, a version takes effect twice, a process
reports another lock id than it wrote, a sender stops waiting for a request
on another version, a held request is answered as refused with no bucket
entry or for another reason than the version existing, a fenced process is
said to have a request in flight, a publish lands and its call reports a
failure, the starting `__manifest` version is written again, the ledger
stamp changes its lock id at one generation, a serving interval holds
nothing, a writer row is written on another native ref, a claim that lost
its version and read another epoch claims above it (the recording is cut
there, so only the first-read rule can reject it), a process whose claim
ended in doubt begins another call, a paused claim is aimed at the head it
read, a superseded claim is reported as a refused retry and the reverse, a
version is written under a first-scheme name (`unmodelled`), a landed version
has no readable writer row, a process starts and nothing else is recorded.
`trace.py mutants` applies a change to the code, records, and requires `main`
to reject at least one recording and the model's variant that describes the
change (`noEpoch`, `noStamp`) to accept at least one of the rejected ones.
The recorder's own assertions may refuse a mutant as well (the admission
mutant lowers a row, which the test checks field by field); the recordings
are written first, and the verdict asked for is the model's:

| Mutant | Change | Model variant |
|---|---|---|
| [`skip-epoch-assertion`](WriterFence/trace/mutants/skip-epoch-assertion.patch) | `assert_writer_epoch` returns at once for a publish | `noEpoch` |
| [`ignore-admission`](WriterFence/trace/mutants/ignore-admission.patch) | a claim ignores the admission the manifest records | `noStamp` |

A mutant is a test-only patch applied to a clean tree and taken out again,
never merged.

### Adding a model

Give the model `<Model>/trace/` with `SOURCE`, `map.py` and the trace spec
(see the head of [`trace.py`](trace.py)), and a source of runs that writes
one JSON-lines recording per run into `$OMNIGRAPH_TRACE_DIR`. A recording is
model-independent: store writes and process notes. The mapping and the trace
spec are the model's own.

## Run

```sh
npm install -g everystate@0.4.6
verification/tla/check.sh                # the pull-request tier
verification/tla/check.sh --full         # adds the nightly configurations
verification/tla/check.sh --full --manual   # every configuration
verification/tla/check.sh --checker both    # each result checked again with TLC (needs java)
verification/tla/check.sh WriterFence    # one model
verification/tla/check.sh --list         # the rules that need no checker, and what would run
verification/tla/check.sh --coverage     # contract statement -> properties -> planted failures
cd verification/tla/WriterFence && everystate -workers auto -config WriterFence_main.cfg WriterFence.tla
```

A configuration is `<Model>/<Model>_<name>.cfg`. Its comment lines:

| Line | Meaning |
|---|---|
| `\* expect: 0` | Every property holds |
| `\* expect: 12 Name` | The invariant `Name` fails |
| `\* expect: 13 Name` | The action or temporal property `Name` fails |
| `\* run: simulate num=N seed=S depth=D` | Random simulation with that seed, not enumeration |
| `\* ci: skip <why>` | Left out of the pull-request tier |
| `\* ci: manual <why>` | Left out of both everystate tiers: it needs more memory than a CI runner has. `check.sh --manual` runs it, and the nightly job does so with TLC |
| `\* unplanted: Name <why>` | `Name` needs no failing configuration, for the stated reason |
| `\* only-fails: Name <why>` | `Name` is planted to fail and passes in no configuration, for the stated reason |
| `\* tlc: skip <why>` | TLC does not check it, for the stated reason |

## Two checkers

`check.sh --checker everystate` (the default) runs everystate only.
`--checker tlc` runs TLC only, with the same expectations. `--checker both`
runs each configuration with both and compares. TLC is the pinned
`tla2tools.jar` of TLA+ tools 1.7.4: `check.py` holds the URL and the SHA256,
downloads it to `~/.cache/omnigraph-tla` (or uses the file in `$TLC_JAR`) and
refuses a jar with another SHA256. TLC needs `java` (the nightly job installs
Temurin 21). `$TLC_JAVA_OPTS` replaces its JVM options (`-XX:+UseParallelGC
-Xmx10g`).

What `both` compares:

| Run | Compared | Not compared |
|---|---|---|
| Passes, enumerates every state | Both pass. The number of distinct states and the number of generated states are equal | Depth, time, memory |
| Fails an invariant, an action property or a temporal property | Both fail, and name the same property. TLC does not name a violated temporal property, so `check.py` runs TLC again once for each `PROPERTY` alone and compares the set of those that fail | The counts and the trace: a run stops at its first violation, and which state that is depends on the order of the search |
| Random simulation | Both pass, or both name the same invariant or action property | Everything else: the two checkers share no random generator, so they walk different behaviours, and a simulation has no state count. A pass only says that neither found a violation in its walks |

A configuration marked `\* tlc: skip <why>` is not run with TLC, and `check.py`
prints it. A difference is a finding: it is a bug in a checker, in a model
that the checkers read differently, or in the comparison. It fails the run, and
the cause is stated here, never hidden by loosening the comparison.

Measured on the models of this directory, with the nightly job's four cores
(`taskset -c 0-3`), TLA+ tools 1.7.4, everystate 0.4.6:

- Every configuration that both checkers enumerate and that passes has the same
  number of distinct states and of generated states: `RecordGate_post` and
  `RecordGate_post_live` (303), `WriterFence_live` (372,752),
  `WriterFence_live_late` (866,672) and `WriterFence_main` (1,803,794).
  Every failing configuration that TLC runs (all but one) fails in both
  checkers with the same property, the two `unfair` ones included.
  `WriterFence_sim` passes in both.
  `WriterFence_sim_noClaim` fails `NoInterleave` with everystate; TLC's
  20,000 walks with the same seed do not reach the failure, so it is marked
  `tlc: skip`, and `noClaim` plants the same failure by enumeration in both. The counts of a
  failing run differ, as stated above. **No difference between the checkers
  was found in the 19 of 20 configurations that both run.**
- The whole `check.sh --full --checker both` takes about 7 minutes on four
  cores. TLC takes up to 4.1 GB (`WriterFence_live_late`, 85 s); everystate up
  to 4.9 GB (`WriterFence_live_late`, 47 s).
- No configuration is marked `ci: manual` now. The nightly job still runs
  `--full --manual --checker tlc`, which a later model's manual configuration
  needs.

## Configurations

`RecordGate`: two cancel callers, one successor process.

| Configuration | Expect | What it shows |
|---|---|---|
| `post` / `post_live` | pass | main: `CancelKept`, the cancel is on the record before the 202 (`AnsweredIsRecorded`), and under fairness the record does not stay held by a run: it ends or is left unresolved (`RunEnds`) |
| `pre_nocrash` | `CancelKept` fails | the behaviour before #1605, with no restart: the #1554 interleaving in four steps (a run with nothing to publish decides `succeeded`, a cancel is answered 202, the run writes its record) |
| `pre` | `CancelKept` fails | the same variant with a restart: a 202 answered, then lost to `interrupted` |
| `pre_answered` | `AnsweredIsRecorded` fails | before #1605 the route answered without writing the record |
| `postNoCopy` | `CancelKept` fails | mutation: the terminal write keeps the run's own copy of the record, not the stored `cancellation_request` (`OperationRecord::finish`) |
| `unfair` | `RunEnds` fails | with no fairness nothing is promised to happen; shows the checker reports the property |

`WriterFence`: each configuration's `CONSTANTS` line is the authority for
its bounds. Most have two processes, one crash, one restart and one sender
that stops waiting; `live`, `live_late`, `unfair`, the two `leaseOnly` ones
and the two `sim` ones differ, as their rows say.

| Configuration | Expect | What it shows |
|---|---|---|
| `main` | pass | safety with every write landing at any later time |
| `live` | pass | three processes, four restarts, no sender that stops waiting: some process is the epoch holder again, unless every process has stopped and no restart is left (`Progress`). Not a contract promise, and it does not show that a publish ends |
| `live_late` | pass | two processes, four restarts and one sender that stops waiting: `Progress` again |
| `sim` | pass | three processes, two restarts, 20,000 random behaviours. Three processes with a sender that stops waiting are not enumerated, for safety or for `Progress`: the safety run passed 45 GB and was stopped, and the `Progress` run did not fit in 64 GB (both measured before a lost lock create stopped ending the startup, and not measured again). Before the refusals of a retried claim and of a lost stamp were modelled, the `Progress` run had 3,242,297 states and passed |
| `noClaim` | `NoInterleave` fails | the world before #1528: no epoch claim, so a deposed writer keeps publishing (A, B, A) |
| `sim_noClaim` | `NoInterleave` fails | the same variant at the bounds of `sim` (three processes, two restarts), found by random walks. everystate only: TLC's walks do not reach it |
| `noEpoch` | `StalePublishRefused` fails | publish without `assert_writer_epoch`: a deposed writer's publish lands after its successor's claim, before the successor has published |
| `noEpoch_monotone` | `EpochMonotone` fails | the same variant, seen in the history alone: it needs the successor to publish first, so its trace is longer |
| `noStamp` | `RowsMonotone` fails | a claim that ignores the admission the manifest records lets a deposed owner lower the row's admission |
| `leaseOnly` | `UniqueVersions` fails | fencing by the lease alone (blind puts): heartbeat is not a fence. No sender stops waiting here, so the two publishes on one version come from two processes |
| `leaseOnly_holder` | `SingleEpochHolder` fails | the same variant and bounds (no sender stops waiting): two processes claim one epoch |
| `unheard` | `NothingLandsUnheard` fails | not a promise: shows the model reaches a write that takes effect after its sender crashed or stopped waiting |
| `unfair` | `Progress` fails | the bounds of `live` with no fairness: nothing is promised to happen |

## What the models leave out

`WriterFence` leaves out: beats and `superseded.json` (they only move the
time of a takeover; the model lets a takeover happen at any time), clean
release, branches other than `main`, table-data writes, and every delete:
`cleanup` and branch-tombstone deletes are documented unfenced windows. It
gives a store error no step of its own: a refused or failed request is one
that never lands and whose sender stops waiting or stops
([`ObjectStore.tla`](ObjectStore.tla)), so the code's path for a definite
error is covered only as far as it does no more than its in-doubt path. A
read that fails is covered only by a crash: under fairness the read-back of
a stamp in doubt succeeds, so the code's `cluster_stamp_outcome_unknown`
ending after a failed read is not in the `Progress` runs. With
no delete, a `__manifest` version name is never free again, which is why a
late create cannot land there. A model that adds `cleanup` of `__manifest`
versions must check that again. It also leaves out two things the code
allows and the trace validation has to avoid: a claim by a process that
already claimed (every claim is a takeover; here a process claims once, from
`bound`, and a fenced process cannot claim again) and a publish by a process
that never claimed (allowed on a branch no one claimed; a serving process
claims first). A mutant whose effect needs either is therefore rejected by
every variant, and `trace.py mutants` asks only that the variant allow one of
the rejected recordings.

A claim is checked against the row's admission alone: nothing in the claim
reads the cluster ledger. Trace validation found that the first version of
`ClaimRead` also required the ledger stamp to be the claimer's, which the code
never checks (`guard_stamp` is the storage-format stamp of `__manifest`). The
model was stricter than the code; the conjunct is gone, every property still
holds, and a deposed owner whose successor has stamped and not yet claimed can
claim, as it can in the code.

`RecordGate` does not use `ObjectStore.tla`. Every step of it is one hold of
the in-process gate that reads the record and writes it by compare-and-swap,
and the model treats that write as one step. That is an abstraction, not a
fact about the store: a record write whose answer is unclear can land after
the gate is released, and the model does not show what happens then. It
leaves out: the actor string and its bound, eviction of old terminal
records, shutdown and deployment cancels (reason only, no request), the
settlement-branch walk, the `unsettled` ending a deleted graph gives an
unresolved record, a terminal write the store refuses and the pending ending
saved for it. A hook write the store refuses is modelled: the run ends
silently and leaves the record `running` with no run. `RunEnds` assumes the
terminal write is not refused and that something reads the record after a
run that was displaced or ended silently; the code interrupts such a record
on the next access, not by itself. It promises no settlement: an unresolved publication
may stay in doubt, so `RunEnds` stops at `unresolved`.

`WriterFence` was last compared with the code at `c77b3876`. `RecordGate`
was last compared at `c77b3876` and, for the `pre` gate, at `cd0eef46`, the
parent of #1605.
