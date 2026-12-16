# TLA+ models of the control protocols

**Audience:** anyone who changes a protocol a model describes, or adds a model
**Authority:** the rules every model follows and how to run them; what each
protocol promises is in [the contract](../../docs/dev/contract.md)

A model here is evidence that a protocol keeps a contract statement under
every interleaving its bounds allow. A pass covers the model at its bounds,
not the code. The models are checked with
[everystate](https://github.com/mattzcarey/everystate) (a TLC-compatible
checker written in Rust) and use only standard TLA+, so TLC reads them too.
Proofs about decision functions are in [`verification/lean`](../lean/), not
here.

| Model | Promise | Describes |
|---|---|---|
| [`RecordGate`](RecordGate/RecordGate.tla) | A cancel answered 202 is on the operation's terminal record (`E4`, #1554) | The recorded-operation gate ([`MIRRORS`](RecordGate/MIRRORS)) |
| [`WriterFence`](WriterFence/WriterFence.tla) | Never two writers publishing to one graph root; a stale writer's publish is rejected (Boundary, Processes; `G2`; #1589, #1590, #1597, #1600) | Lease takeover, the admission stamp and the writer epoch ([`MIRRORS`](WriterFence/MIRRORS)) |
| [`RfcLog`](RfcLog/RfcLog.tla) | An acknowledged commit is never lost, a read is a prefix of the landed history, a fenced writer is not acknowledged, and a request is applied once (`E1`, `E2`, `E4`, `read:2`; `G2`, `G7`) | A design, not code: the RFC "Graph writes through one log" (draft, [#1714](https://github.com/ModernRelay/omnigraph/pull/1714)) |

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

TLC 1.7.4 does not read the `ALIAS` line of a configuration (RfcLog's compact
trace view), so `check.py` gives TLC a copy without it. That changes how a
counterexample prints, not what is checked.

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

`RfcLog`: three writers (two in the lost-reply configurations), one
collector and one branch. The names
say which protocol runs: `drafted` is the RFC as first drafted (the collector
deletes entries below a watermark), `floor` adds a floor record in the log,
`names` puts the writer's epoch in the entry name, and `tomb` replaces a
collected entry with a tombstone at the same name.

| Configuration | Expect | What it shows |
|---|---|---|
| `drafted_lostAck` | `NoLostAck` fails | a late create lands in a collected position and is acknowledged; no reader finds it |
| `drafted_cold` | `ColdFoldExact` fails | a cold reader that walks back while the collector deletes returns a history that never existed |
| `drafted_refresh` / `drafted_regress` | `RefreshPrefix` / `RefreshNoRegress` fail | a refreshing reader applies a late entry out of order |
| `drafted_epoch` / `drafted_fenced` | `UniqueEpochOwner` / `FencedNoAck` fail | a late claim lands in a collected position: two writers hold one epoch, and a fenced writer is acknowledged |
| `floor_noClaimCheck` | `UniqueEpochOwner` fails | with the floor check on commits only, a late claim still gives two holders of one epoch |
| `names` | `NoLostAck` fails | epoch in the name alone does not close the lost acknowledgement |
| `tomb` | pass | never-vacated positions: the three writer properties hold (`NoLostAck`, `FencedNoAck`, `UniqueEpochOwner`), with replies never lost |
| `tomb_stale` | pass, nightly | `tomb` with a collector that acts on a bound it read earlier |
| `tomb_lossy_conflict` | `NoFalseConflict` fails | replies may be lost. A writer sends its create again, the first one lands, and "already present" is read as another writer's win |
| `tomb_lossy_twice` | `AppliedOnce` fails | the same variant one step later: the writer prepares the request again and it lands twice |
| `tomb_lossy_digest` | pass | the tombstone keeps a digest of the entry it replaced, and a writer compares what is at its position with what it put: every property holds with lost replies, crashes and a collector, with no takeover |
| `tomb_lossy_digest_takeover` | pass, nightly | `tomb_lossy_digest` with one writer takeover |

## What the models leave out

`WriterFence` leaves out: beats and `superseded.json` (they only move the
time of a takeover; the model lets a takeover happen at any time), clean
release, branches other than `main`, table-data writes, and every delete:
`cleanup` and branch-tombstone deletes are documented unfenced windows. With
no delete, a `__manifest` version name is never free again, which is why a
late create cannot land there. A model that adds `cleanup` of `__manifest`
versions must check that again.

`RfcLog` describes a design, so it has no `MIRRORS` path and no code to
compare with. It sends every create and every conditional write of a writer as
an `ObjectStore.tla` request, and keeps two stores (`log`, the entries by key,
and `ctl`, the one object of the compare-and-swap fix) and one set of
requests in flight. The collector's delete, or its overwrite by a tombstone, is
a request too (`DeleteReq`, added to `ObjectStore.tla` for it: a delete lands
like any request and frees the name), but it lands in the step the collector
sends it. A delete that lands late is not modelled: a collector that acts on a
bound it read earlier (`tomb_stale`) is the nearest case. The digest of an entry is modelled as its request identity, so
the model assumes two different entries never share a digest. No passing configuration checks the four reader
properties (`ColdFoldExact`, `RefreshPrefix`, `RefreshNoRegress`, and
`ColdMonotone`, which no configuration here checks): they are shown failing
only. The model takes about 9 KB of memory a state, so two failing runs of
the lab (`ColdMonotone` as drafted, `RefreshPrefix` with the floor record;
2.9 and 1.9 million states, 22 and 18 GB) are left out: no runner here holds
them. It leaves out:
the tables and the flush to them (a checkpoint only moves a bound), the
request window and request base, the carried limit, more than one branch,
forks, and the name-probe search (a reader lists names). Its bounds are small:
at most three commits, five positions and one takeover, and the lost-reply
configurations at most two commits and four positions (three with a takeover).

`RecordGate` does not use `ObjectStore.tla`. Every step of it is one hold of
the in-process gate that reads the record and writes it by compare-and-swap,
so the model has no write that is sent in one step and lands in another. It
leaves out: the actor string and its bound, eviction of old terminal
records, shutdown and deployment cancels (reason only, no request), the
settlement-branch walk.

`WriterFence` was last compared with the code at `c77b3876`. `RecordGate`
was last compared at `288c52e0` (#1605) and its parent `cd0eef46`.
