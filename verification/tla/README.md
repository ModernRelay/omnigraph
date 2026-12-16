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
   `check.sh` refuses a model that breaks this. A pass that cannot fail proves
   nothing.
3. **A property names its promise.** The comment above each invariant or
   temporal property gives the contract statement it holds, as
   `\* contract: E4`.
4. **A model names the code it describes.** `MIRRORS` lists the source files,
   one path per line. Each is a `paths:` entry of
   [`tla.yml`](../../.github/workflows/tla.yml), so a change to that code
   runs the models. `check.sh` refuses a path that is missing there or no
   longer exists. A red run after such a change means the model and the code
   must be compared again; change the model in the same pull request when
   the protocol changes.
5. **Two tiers, sized to the runner.** A pull request runs every
   configuration except those marked `ci: skip`. The nightly run of `tla.yml`
   adds those (`check.sh --full`). Every planted failure is in the first
   tier. `check.sh` prints each run's peak memory: a CI runner has 16 GB, so
   a configuration that needs more is marked `ci: manual`, states its
   measured size, and runs only with `check.sh --manual`.

6. **Two checkers.** A pass from one checker is only as good as that
   checker. The nightly run checks every configuration a second time with
   TLC, the reference checker, and fails on any difference ([Two
   checkers](#two-checkers)).

## Trace validation

Trace validation checks the code against the model. The code runs under
test and records its steps, and the checker decides whether the model allows
that run. A recording the model does not allow is a mismatch: either the
code does something the model forbids, or the model forbids something the
code needs. Either way the two have to be compared again.

| | |
|---|---|
| Source of runs | [`writer_fence_trace.rs`](../../crates/omnigraph-dst/tests/integration/writer_fence_trace.rs) in `omnigraph-dst`: seeded universes and a few directed ones that drive the real cluster lease, ledger stamp and writer epoch over one simulated bucket. A universe starts processes that take over a dead owner's lease, claim `main`, publish, send a publish and stop waiting for it, lose their lease and go on, and crash |
| Recording | [`SimulatedBucket`'s `WriteLog`](../../crates/omnigraph-storage/src/simulated_bucket.rs): every write the bucket answered, in order, with whether it applied, and the bytes of `lock.json` and the ledger. The universe adds a note for each step of a process, and afterwards reads the writer epoch and admission rows of every `__manifest` version that landed. No production code is involved |
| Mapping | `<Model>/trace/map.py`: one function from a recording to observations of the model's trace spec, and the one place that says what an event of the code is in the model |
| Trace spec | `<Model>/trace/<Model>Trace.tla` extends the model and adds three ghost variables (what a reader of the store sees). It adds no step and no constraint |
| Checker | `everystate conform` (the same checker, so any model that has the two files above is validated by the same driver, [`trace.py`](trace.py)). Observations name the values of some variables after a step; the checker searches for the unrecorded steps between them (`-hidden`) |

```sh
verification/tla/trace.sh check WriterFence                 # record 16 seeds and the directed universes, validate each
verification/tla/trace.sh check WriterFence --seeds 200 --first-seed 1000
verification/tla/trace.sh check WriterFence --raw DIR       # validate recordings already made (OMNIGRAPH_TRACE_DIR)
verification/tla/trace.sh selftest WriterFence              # hand-mutated recordings must be rejected
verification/tla/trace.sh mutants WriterFence               # a changed code must be rejected (needs a clean tree and a rebuild)
verification/tla/trace.sh lint WriterFence                  # the recording's source files are triggers of tla.yml
```

A seed that fails replays with `OMNIGRAPH_DST_SEEDS=<seed>`, as every DST
fleet does: `cd crates/omnigraph-dst && OMNIGRAPH_DST_SEEDS=7 OMNIGRAPH_TRACE_DIR=/tmp/t cargo test --test integration writer_fence_trace`.

Measured with a warm build, pinned to 4 cores (`taskset -c 0-3`), on the
default 16 seeds and 5 directed universes: recording takes 7 s and validating
takes 53 s (a recording is 0.1 to 10 s, the slowest, seed 7, 53 s and 299 MB:
the checker keeps every state the unrecorded steps could have reached, and a
zombie owner that goes on makes many). The 200 seeds from 1000 take 1,176
CPU-seconds, about 5 minutes on 4 cores, and 202 of their 205 recordings
conform (the other three are `F1`). `selftest` takes about 2 minutes and each
mutant about 2 minutes (a rebuild of the catalog crate and the crates above
it, 40 s, then the recording and its validation). The cold build of the `dst`
test graph is the cost that matters in CI (`dst.yml` measures about 30 minutes
uncached); the workflow caches it.

Why `trace.py` is beside `check.py`: a configuration of `check.py` is one
checker run with a fixed expectation. A trace run needs a build of the code,
a recording per seed and a mapping, and its expectations are about the code
(a recording that fails today is a [finding](#findings), not a planted
failure). The two share the model and its `MIRRORS`.

What the validation of `WriterFence` observes, and what it does not:

| Observed | How |
|---|---|
| Every write of `lock.json` that applied: who holds it, and its version | the bucket's log; the holder is the lock id a process reports |
| Every change of the ledger's admission stamp: generation and lock id | the bucket's log |
| Every `__manifest` version of `main` that landed: its number, its writer epoch row, its admission row, its writer | the log gives the version and order; the rows are read from each version afterwards; the writer is the call running, or the held request that arrives |
| Process steps: a lease held, the graph bound, a claim answered with its epoch, a sender that stopped waiting, a crash, a publish refused by the fence | notes of the universe |
| That a claim or a publish call has not read the head when it begins | a note at the start of the call |

| Not observed | Why |
|---|---|
| Requests sent and not yet landed | the bucket answers a request when it receives it; only a held publish is sent earlier than it lands, and the validator finds the send |
| Writes the store answered and did not apply | they change no state; they are among the unrecorded steps |
| Beats, `superseded.json`, clean release, `force_unlock`, other ledger writes, other branches, table data | the model leaves them out (the header of `WriterFence.tla`). A ledger write that keeps the stamp is checked to keep it |
| A lock write whose answer is lost, a stamp read back, a claim in doubt | no universe has a fault on the lock or the ledger yet: the bucket delivers every request of `lock.json` and the ledger to its sender |
| A publish by a process that never claimed | the model has no such step. The code allows it on a branch no one claimed; a serving process always claims first, and so does every universe here |
| The lease keeper, the process's own fence timer and the storage fence of a scoped handle | the model's `Fenced` is optional. A handle opened with its admission's storage scope stops at its first write when the lease is lost, so only an unscoped handle reaches the manifest's checks, as the model's `leaseOnly` world assumes. Universes open both |

Numbers are relative to the recording's start, because the model starts at
its own Init: a ledger generation `g` is `g - G0` and a `__manifest` version
`v` is `v - V0 + 1`. The lock record in place when serving begins (the
operator's, released) is the model's process `p0`, which holds the lock at
version 1 and has crashed.

### Findings

Every mismatch that validation finds is a line of `FINDINGS` in
[`WriterFence/trace/map.py`](WriterFence/trace/map.py) until the model or the
code changes. A finding is a shape of recording (a predicate over its notes):
`trace.py check` expects a recording of that shape to be rejected, and fails
when one conforms (the finding is gone: delete the line) and when a recording
of no known shape is rejected (a new mismatch). A recording of a known shape
is not checked for a second mismatch, because the checker reports the first.

| Finding | Shape | Which side differs |
|---|---|---|
| `F1` | an owner that never claimed claims `main` after a later owner took the lease and stamped the ledger, and before that owner claims (directed universe `late-claim`; 3 of 205 recordings of the 200-seed fleet) | The code lets the claim land: `assert_writer_epoch` compares the manifest's admission row with the claimer's, and nothing in `claim_writer_epoch` reads the cluster ledger (`guard_stamp` in `prepare_claim` checks the storage-format stamp of `__manifest`, not the ledger's). The model's `ClaimRead` requires `ledgerGen = adm[p]`, with the comment "guard_stamp (the stamp is still mine)", so it forbids the claim: the model is stricter than the code, and its comment names the wrong check. With that conjunct removed, `WriterFence_main.cfg` still passes (1,831,472 states, every property), so the code's behaviour is safe at the model's bounds: the later owner's claim fences the deposed one. The model's `noStamp` variant drops both conjuncts, so it also drops the admission comparison the code has. The change that closes it is the model's: drop the conjunct (and re-plant `noStamp` on the admission comparison alone), or add the ledger read to the claim if the stricter rule is wanted |

### Proof that it can fail

`trace.py selftest` changes a recording of the code by hand and requires
`main` to reject it: a deposed owner's publish lands after its successor's
claim (also accepted under the model's `noEpoch` variant), a claim lands with
the epoch of the one before, a claim lands with a lower admission.
`trace.py mutants` applies a change to the code, records, and requires `main`
to reject at least one recording and the model's variant that describes the
change (`noEpoch`, `noStamp`) to accept at least one of the rejected ones:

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
verification/tla/check.sh --full --manual   # every configuration (needs up to 21 GB)
verification/tla/check.sh --checker both    # each result checked again with TLC (needs java)
verification/tla/check.sh WriterFence    # one model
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
| `\* ci: manual <why>` | Left out of both tiers: it needs more memory than a CI runner has. `check.sh --manual` runs it |
| `\* unplanted: Name <why>` | `Name` needs no failing configuration |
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
| Random simulation | Both pass, or both name the same invariant or action property | Everything else: the two checkers share no random generator, so they walk different behaviours, and a simulation has no state count. A pass only says that neither found a violation in its walks. TLC checks no temporal property in simulation |

A configuration marked `\* tlc: skip <why>` is not run with TLC, and `check.py`
prints it. A difference is a finding: it is a bug in a checker, in a model
that the checkers read differently, or in the comparison. It fails the run, and
the cause is stated here, never hidden by loosening the comparison.

Measured on the models of this directory, with the nightly job's four cores
(`taskset -c 0-3`), TLA+ tools 1.7.4, everystate 0.4.6:

- Every configuration that both checkers enumerate and that passes has the same
  number of distinct states and of generated states: `RecordGate_post`,
  `RecordGate_post_live`, `RecordGate_unfair` (221), `WriterFence_live`
  (52,094), `WriterFence_unfair` (52,094) and `WriterFence_main` (1,781,062).
  Every failing configuration fails in both checkers with the same property.
  `WriterFence_sim` passes and `WriterFence_sim_noClaim` fails
  `NoInterleave` in both. The counts of a failing run differ, as stated above;
  on `unheard`, `noClaim`, `noEpoch` and `leaseOnly` TLC with one worker prints a
  counterexample of the same length as everystate (4, 24, 26 and 18 states),
  so both find a shortest one. **No difference between the checkers was found.**
- `WriterFence_live_late` (`ci: manual`) needs 21 GB with everystate. TLC checks it
  in 6.1 GB and 408 s on four cores, with 3,242,297 distinct states and
  9,849,016 generated: the number of distinct states everystate reports. So the
  nightly job runs it with `--manual --checker tlc`.
- The whole `check.sh --full --checker both` takes 3 minutes on four cores.
  TLC takes up to 3.9 GB (`WriterFence_main`, 36 s).


## Configurations

`RecordGate`: two cancel callers, one successor process.

| Configuration | Expect | What it shows |
|---|---|---|
| `post` / `post_live` | pass | main: `CancelKept`, the cancel is on the record before the 202 (`AnsweredIsRecorded`), and the operation ends under fairness (`EventuallyEnds`) |
| `pre_nocrash` | `CancelKept` fails | the behaviour before #1605: the #1554 interleaving, in six steps |
| `pre` | `CancelKept` fails | the same variant with a restart: a 202 answered, then lost to `interrupted` |
| `pre_answered` | `AnsweredIsRecorded` fails | before #1605 the route answered without writing the record |
| `postNoCopy` | `CancelKept` fails | mutation: the terminal write keeps the run's own copy of the record, not the stored `cancellation_request` (`OperationRecord::finish`) |
| `unfair` | `EventuallyEnds` fails | with no fairness nothing is promised to happen; shows the checker reports the property |

`WriterFence`: two processes, one crash, one restart, and one sender that
stops waiting, unless stated.

| Configuration | Expect | What it shows |
|---|---|---|
| `main` | pass | safety with every write landing at any later time |
| `live` | pass | three processes, four restarts: some process serves again (`Progress`) |
| `live_late` | pass, manual | `live` with one sender that stops waiting: 3,242,297 states and 21 GB with everystate, more than a CI runner holds. The nightly job checks it with TLC (6.1 GB) |
| `sim` | pass | three processes, 20,000 random behaviours. Three processes with a late sender were not enumerated: the run passed 45 GB and was stopped |
| `noClaim` / `sim_noClaim` | `NoInterleave` fails | the world before #1528: no epoch claim, so a deposed writer keeps publishing (A, B, A) |
| `noEpoch` | `EpochMonotone` fails | publish without `assert_writer_epoch` |
| `noStamp` | `RowsMonotone` fails | a claim that ignores the admission stamp lets a deposed owner lower the row's admission |
| `leaseOnly` | `UniqueVersions` fails | fencing by the lease alone (blind puts): heartbeat is not a fence |
| `leaseOnly_holder` | `SingleEpochHolder` fails | the same variant: two processes claim one epoch |
| `unheard` | `NothingLandsUnheard` fails | not a promise: shows the model reaches a write that takes effect after its sender crashed or stopped waiting |
| `unfair` | `Progress` fails | with no fairness nothing is promised to happen |

## What the models leave out

`WriterFence` leaves out: beats and `superseded.json` (they only move the
time of a takeover; the model lets a takeover happen at any time), clean
release, branches other than `main`, table-data writes, and every delete:
`cleanup` and branch-tombstone deletes are documented unfenced windows. With
no delete, a `__manifest` version name is never free again, which is why a
late create cannot land there. A model that adds `cleanup` of `__manifest`
versions must check that again.

`RecordGate` does not use `ObjectStore.tla`. Every step of it is one hold of
the in-process gate that reads the record and writes it by compare-and-swap,
so the model has no write that is sent in one step and lands in another. It
leaves out: the actor string and its bound, eviction of old terminal
records, shutdown and deployment cancels (reason only, no request), the
settlement-branch walk.

`WriterFence` was last compared with the code at `c77b3876`. `RecordGate`
was last compared at `288c52e0` (#1605) and its parent `cd0eef46`.
