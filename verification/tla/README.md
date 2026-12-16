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

## Run

```sh
npm install -g everystate@0.4.6
verification/tla/check.sh                # the pull-request tier
verification/tla/check.sh --full         # adds the nightly configurations
verification/tla/check.sh --full --manual   # every configuration (needs up to 21 GB)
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
| `live_late` | pass, manual | `live` with one sender that stops waiting: 3,242,297 states and 21 GB, more than a CI runner holds |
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
