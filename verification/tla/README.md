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

Measured before the handoff experiment, with the nightly job's four cores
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
that stops waiting. The four handoff configurations below allow no restart.
They measure ordinary publications after a successful lock replacement and
before the next replacement. They leave claims and lease acquisition outside
that bound. See the [graph log proposal](../../docs/rfcs/2026-11-26-graph-writes-through-one-log.md#the-claim-the-fence-and-retention).

| Configuration | Expect | What it shows |
|---|---|---|
| `main` | pass | safety with every write landing at any later time |
| `checkLock` | pass | proposed check after reading the predecessor. At most one displaced publication can land. Both checkers visited 70,658 distinct states |
| `checkLock_zero` | `NoDisplacedPublish` fails | even with the check a publish can land after the lock changes |
| `observeLock` | `AtMostOneDisplacedPublish` fails | observing the lock at publication without checking ownership lets the old epoch holder publish repeatedly before its successor claims |
| `preflight` | `AtMostOneDisplacedPublish` fails | checking before the read lets a late first publish become the predecessor of a second publish by the displaced holder |
| `live` | pass | three processes, four restarts, no sender that stops waiting: some process is the epoch holder again, unless every process has stopped and no restart is left (`Progress`). Not a contract promise, and it does not show that a publish ends |
| `live_late` | pass | two processes, four restarts and one sender that stops waiting: `Progress` again |
| `sim` | pass | three processes, two restarts, 20,000 random behaviours. Three processes with a sender that stops waiting are not enumerated, for safety or for `Progress`: the safety run passed 45 GB and was stopped, and the `Progress` run did not fit in 64 GB (both measured before a lost lock create stopped ending the startup, and not measured again). Before the refusals of a retried claim and of a lost stamp were modelled, the `Progress` run had 3,242,297 states and passed |
| `noClaim` | `NoInterleave` fails | the world before #1528: no epoch claim, so a deposed writer keeps publishing (A, B, A) |
| `sim_noClaim` | `NoInterleave` fails | the same variant at the bounds of `sim` (three processes, two restarts), found by random walks. everystate only: TLC's walks do not reach it |
| `noEpoch` | `StalePublishRefused` fails | publish without `assert_writer_epoch`: a deposed writer's publish lands after its successor's claim, before the successor has published |
| `noEpoch_monotone` | `EpochMonotone` fails | the same variant, seen in the history alone: it needs the successor to publish first, so its trace is longer |
| `noStamp` | `RowsMonotone` fails | a claim that ignores the admission stamp lets a deposed owner lower the row's admission |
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
versions must check that again.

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
