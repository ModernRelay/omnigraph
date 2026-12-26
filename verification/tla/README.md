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
| [`GraphLog`](GraphLog/GraphLog.tla) | An acknowledged commit is never lost; a read is a prefix of the landed history and holds every commit acknowledged before it began; a fenced writer is not acknowledged and an acknowledged claim is one that took effect when it landed; a writer's own retries land a request at most once (`E1`, `E2`, `E4`, `read:2`; `G2`). For a client that sends a request again, at most once only if every writer can find the request among those applied, which the RFC does not yet establish (`G7`, not shown) | A design, not code: the draft RFC [Graph writes through one log](../../docs/rfcs/2026-11-26-graph-writes-through-one-log.md) as [#1714](https://github.com/ModernRelay/omnigraph/pull/1714) revises it ([`MIRRORS`](GraphLog/MIRRORS)) |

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
   fail). The list holds contract addresses and nothing else. One comment
   may stand above a run of one-line definitions. `check.sh`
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
   has 16 GB for everything, so a configuration that needs more than 12 GB with
   everystate, or whose two runs would take the nightly job past its limit, is
   marked `ci: manual`, states its measured size, and runs only with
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
| `\* ci: manual <why>` | Left out of both everystate tiers: it needs more than 12 GB of a CI runner's 16 GB, or is too slow to run twice a night. `check.sh --manual` runs it, and the nightly job does so with TLC |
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
| Passes, enumerates every state | Both pass. The number of distinct states is equal, and so is the number of generated states unless the configuration has a `VIEW` (below) | Depth, time, memory |
| Fails an invariant, an action property or a temporal property | Both fail, and name the same property. TLC does not name a violated temporal property, so `check.py` runs TLC again once for each `PROPERTY` alone and compares the set of those that fail | The counts and the trace: a run stops at its first violation, and which state that is depends on the order of the search |
| Random simulation | Both pass, or both name the same invariant or action property | Everything else: the two checkers share no random generator, so they walk different behaviours, and a simulation has no state count. A pass only says that neither found a violation in its walks |

TLC 1.7.4 does not read the `ALIAS` line of a configuration (GraphLog's compact
trace view), so `check.py` gives TLC a copy without it. That changes how a
counterexample prints, not what is checked.

A configuration has a `VIEW` or a `SYMMETRY`, not both, and `check.py` refuses
a configuration that has both. This is a difference between the checkers, found
on `GraphLog_tomb_lossy_digest` at its former bounds (two writers, four
positions, two commits, two operations each, no takeover). The table is a
one-off measurement: no configuration here reproduces it, because `check.py`
refuses the pair:

| Reduction | everystate, distinct states | TLC, distinct states |
|---|---|---|
| none | 653,209 | 653,209 |
| `SYMMETRY` | 326,608 | 326,608 |
| `VIEW` | 19,457 | 19,457 |
| `SYMMETRY` and `VIEW` | 10,224 | 10,226 |

The cause is not found. The smaller count could mean that everystate merges two
states that are not equivalent, so neither number is trusted and a
configuration uses one reduction. With a `VIEW` the number of generated states
differs too (99,313 and 103,723 on the same configuration): the state that
stands for a class of equal views is the first one reached, and the members of
a class have different successors. So with a `VIEW` only the number of distinct
states is compared. `GraphLog.tla` defines the one `VIEW` of this directory
(`View`) and says why it is sound.

A configuration marked `\* tlc: skip <why>` is not run with TLC, and `check.py`
prints it. A difference is a finding: it is a bug in a checker, in a model
that the checkers read differently, or in the comparison. It fails the run, and
the cause is stated here, never hidden by loosening the comparison.

Measured on the models of this directory, with the nightly job's four cores
(`taskset -c 0-3`), TLA+ tools 1.7.4, everystate 0.4.6:

- `RecordGate` and `WriterFence`: every configuration that both checkers
  enumerate and that passes has the same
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
  was found in the 19 of 20 configurations of these two models that both run.**
- On these two models `check.sh --full --checker both` takes about 7 minutes
  on four cores. TLC takes up to 4.1 GB (`WriterFence_live_late`, 85 s);
  everystate up to 4.9 GB (`WriterFence_live_late`, 47 s).
- Two configurations are marked `ci: manual`,
  `GraphLog_tomb_lossy_digest_3commits` and `GraphLog_tomb_4writers`: the
  nightly job checks them with TLC (`--full --manual --checker tlc`).
- Every `GraphLog` configuration (41) gives the same result in both checkers, and
  each of the ten that pass and enumerate has the same number of distinct
  states: `tomb` 782,070, `tomb_stale` 3,707,574, `tomb_epoch2` 1,937,884,
  `tomb_cold` 2,307,226, `tomb_refresh` 7,651,342, `tomb_4writers`
  16,967,202, and the four that have a `VIEW`, so that their generated counts
  differ, as above: `tomb_resend` 4,135,481, `tomb_lossy_digest` 4,463,809,
  `tomb_lossy_digest_takeover` 6,977,073 and `tomb_lossy_digest_3commits`
  24,142,823. Every failing configuration fails
  the same property in both. **The one difference between the checkers found
  is `SYMMETRY` with a `VIEW`.**
- On `GraphLog`, `check.sh --full --checker both` takes 49 minutes on four
  cores (everystate 19 minutes, TLC 30), and the nightly job's second step,
  `--full --manual --checker tlc`, takes 79 more (TLC again, 24 minutes for
  `GraphLog_tomb_lossy_digest_3commits` and 25 for `GraphLog_tomb_4writers`).
  With the other two models the nightly job takes about 140 minutes; it stops
  at 180. TLC takes up to 10.6 GB and 1,518 s (`tomb_4writers`, manual; the
  other manual configuration takes 7.1 GB and 1,427 s; both as first measured,
  and a second run gave the same states), and its slowest run of
  the full tier is `tomb_lossy_digest_takeover` (380 s, 4.6 GB).


## What a run costs

The experiments this section reports (worker counts, the size of a state, the
effect of the probes and of the `VIEW`) are one-off measurements on earlier
versions of the model; no configuration here reproduces them. The sizes in the
[Configurations](#configurations) tables are of the checked-in configurations.

The sizes in this file are for everystate with four workers on four cores
(`taskset -c 0-3`), the size of a CI runner. The `GraphLog` configurations of
the pull-request tier take 508 s together and peak at 9.6 GB
(`floor_refresh`, a run that stops at its first violation with a wide level in
memory). Four things decide them.

1. **The number of workers.** everystate searches level by level and holds the
   new states of a level until it has merged them, so peak memory follows the
   widest level and the number of workers, not the number of states. A run
   that stops at its first violation stops with a wide level in memory. The same
   run, `GraphLog_reuse_cold` at its former bounds (750,555 states): 483 MB with
   one worker (43 s) and 5,949 MB with four (20 s). `reuse_epoch` (52,034
   states) takes 533 MB with four workers and 1,114 MB with 32. So "memory per
   state" has no meaning across worker counts: the 9 KB a state of a failing
   run seemed to need was this effect, and a machine with more cores needs more
   memory.
2. **The size of one state.** The text of a `GraphLog` state in a `tomb` run
   (45,972 states at small bounds, with `Probes = FALSE`) averages 3.3 KB. The
   writers' requests are 28% of it, the log 27%, the last reply kept for each
   name 9%, the writers' replies 7%, the requests in flight 6%, the writers'
   operations 5% and the acknowledged commits 4%. The branch map copied into
   each entry is 9% of the text, the history sequences 3%, the counters 3% and
   the variables of the fix flags that are off (`closeAt`, `landTick`, `ctl`,
   `clk`) 2%. No part is large enough to give a large saving. Two cuts that the
   model could make saved 3% (the record of the last reply of each name) and
   6% (a short value for the request, operation and reply of an idle writer) of
   the peak of `reuse_cold`, and 9% together (5,949 to 5,427 MB, measured on
   copies). Neither is worth a harder model. Splitting the rejected variants
   (`FixNamespace`, which `names` shows failing, and `FixCas` and `FixAge`,
   which no configuration here turns on) out of the module would save under
   2% and put two copies of one protocol in the tree, so the model keeps them.
3. **The probes.** `Probes = FALSE` keeps the variables that only a `Sanity`
   invariant reads (a collector that deleted, a create below the newest entry,
   a create that landed out of order, a refused acknowledgement, and where an
   acknowledged commit landed) at their first value. It removes 14% of the
   states of `tomb_lossy_digest` at its former bounds. A `probe_*`
   configuration expects its `Sanity` invariant to fail, which shows that the
   state it guards is reachable; the ones that read those variables set
   `Probes = TRUE`, and the reader probes need none of them.
4. **Requests that can no longer land.** When a reply is lost, a writer sends
   its create again, and every copy stays in flight until it lands. In a
   configuration with `FixTombstone` no name is ever free again, so a copy at a
   name that exists, or a replacement of `ctl` that expects a value `ctl` has
   left, only leaves the set when it lands: it changes nothing else. Two states
   that differ only in such requests have the same futures, but each
   combination was a state of its own. `View` in `GraphLog.tla` leaves them out,
   and the lost-reply configurations name it with `VIEW View`. Checked: with and
   without the `VIEW`, on two writers, one commit, one operation each, one
   takeover and three positions, the states projected on every variable except
   `net` are the same set (1,789 states each).

Same bounds, before and after, for two lost-reply passes at earlier bounds
(two writers, two commits, two operations each; everystate, four workers).
These are one-off measurements of the model before its last changes; no
configuration here reproduces them:

| Configuration and bounds | Reduction | Distinct states | Peak |
|---|---|---|---|
| `tomb_lossy_digest`, four positions, no takeover | none | 653,209 | |
| | `SYMMETRY` (before) | 377,893 | 0.3 GB |
| | `SYMMETRY`, `Probes = FALSE` | 326,608 | 0.3 GB |
| | `VIEW`, `Probes = FALSE` (after) | 19,457 | 0.1 GB |
| `tomb_lossy_digest_takeover`, three positions, one takeover | `SYMMETRY` (before) | 8,725,900 | 3.9 GB |
| | `SYMMETRY`, `Probes = FALSE` | 8,151,565 | 5.1 GB |
| | `VIEW`, `Probes = FALSE` (after) | 116,717 | 0.2 GB |

The `VIEW` replaces the `SYMMETRY` of those configurations because the two do
not combine ([Two checkers](#two-checkers)). The configurations without lost
replies keep their `SYMMETRY` and have no `VIEW`: no writer there stops waiting
for a request, so no request is ever inert and the `VIEW` removes no state of
`tomb` (the same count with and without it when measured), while the symmetry of three writers
removes up to five sixths.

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
| `noStamp` | `RowsMonotone` fails | a claim that ignores the admission stamp lets a deposed owner lower the row's admission |
| `leaseOnly` | `UniqueVersions` fails | fencing by the lease alone (blind puts): heartbeat is not a fence. No sender stops waiting here, so the two publishes on one version come from two processes |
| `leaseOnly_holder` | `SingleEpochHolder` fails | the same variant and bounds (no sender stops waiting): two processes claim one epoch |
| `unheard` | `NothingLandsUnheard` fails | not a promise: shows the model reaches a write that takes effect after its sender crashed or stopped waiting |
| `unfair` | `Progress` fails | the bounds of `live` with no fairness: nothing is promised to happen |

`GraphLog`: one collector and one branch. Three writers, except in the lost-reply
configurations, the reader configurations and the probes `holeAfterGc` and
`ackAfterGc`, which have two, and in `tomb_4writers`, which has four. The names say
which protocol runs: in `reuse` the collector deletes entries below a
watermark, so a collected position can be written again (this is the RFC as
first drafted), `floor` adds a floor record in the log,
`names` puts the writer's epoch in the entry name, and `tomb` replaces a
collected entry with a tombstone at the same name.

The reader configurations (`reuse_cold`, `reuse_coldMonotone`,
`reuse_refresh`, `reuse_regress`, `reuse_refreshFresh`, `floor_refresh`,
`tomb_cold`, `tomb_refresh`) share their bounds: two writers, five positions,
one takeover, three commits, four operations for each writer, one reader that
reads or refreshes twice, and a collector that may also act on a bound it read
earlier (`GcStaleOn`). Each `reuse` configuration differs from the `tomb` one
that checks the same property in one constant, `FixTombstone`, so a pass under
tombstones comes with the failure it removes. Sizes are distinct states, time
and peak memory of one everystate run on four cores (a failing run stops at
its first violation).

| Configuration | Expect | What it shows | Size |
|---|---|---|---|
| `reuse_lostAck` | `NoLostAck` fails | a late create lands in a collected position and is acknowledged; the fold of the store does not hold it | 11,161, under 1 s, 0.2 GB |
| `reuse_cold` | `ColdFoldExact` fails | a cold reader that walks back while the collector deletes returns a history that never existed. The reader never gets the newest entry twice, so the failure is a race on an older entry | 678,575, 15 s, 2.8 GB |
| `reuse_coldMonotone` | `ColdMonotone` fails | a later cold fold does not extend an earlier one | 1,161,084, 27 s, 3.3 GB |
| `reuse_refresh` / `reuse_regress` | `RefreshPrefix` / `RefreshNoRegress` fail | a refreshing reader applies a late entry out of order | 89,841, 1 s, 0.7 GB; 158,011, 2 s, 1.1 GB |
| `reuse_refreshFresh` | `RefreshFresh` fails | a refresh completes without a commit that was acknowledged before it began (`read:2`): the commit landed late in a collected position, or the reader applied a late entry in its place | 158,363, 2 s, 1.1 GB |
| `floor_refresh` | `RefreshPrefix` fails | the floor record does not save the refreshing reader: the late create still lands, and the reader lists it | 1,630,042, 39 s, 9.6 GB |
| `reuse_epoch` | `UniqueEpochOwner` fails | a late claim lands in a collected position and is acknowledged: two writers are told they hold one epoch | 52,062, 1 s, 0.5 GB |
| `reuse_fenced` | `FencedNoAck` fails | after a claim to a higher epoch has landed, an old writer's late commit lands in a collected position and is acknowledged | 52,979, 1 s, 0.5 GB |
| `reuse_claimNoFence` | `AckedClaimFences` fails | a late claim lands in a collected position and is acknowledged, and it fences nobody: it is not the next entry, so no writer or reader sees it | 9,881, under 1 s, 0.2 GB |
| `floor_noClaimCheck` | `UniqueEpochOwner` fails | with the floor check on commits only, a late claim still gives two holders of one epoch (six positions) | 470,344, 15 s, 3.0 GB |
| `names` | `NoLostAck` fails | epoch in the name alone does not close the lost acknowledgement | 11,161, under 1 s, 0.2 GB |
| `tomb` | pass | never-vacated positions: the writer properties hold (`NoLostAck`, `FencedNoAck`, `UniqueEpochOwner`, `AckedClaimFences`, `ClaimFromFirstRead`), with replies never lost | 782,070, 41 s, 0.8 GB |
| `tomb_stale` | pass, nightly | `tomb` with a collector that acts on a bound it read earlier | 3,707,574, 183 s, 2.1 GB |
| `tomb_4writers` | pass, manual | `tomb` with four writers and three operations for each instead of four: the writer properties hold with a collector and one takeover. Four writers because a published bug in another log on object storage appeared only at four; no property failed here. The nightly job checks it with TLC (10.6 GB, 1,518 s) | 16,967,202, 1,644 s, 8.4 GB |
| `tomb_epoch2` | pass, nightly | `tomb` with two takeovers: a writer displaces a writer that holds an epoch | 1,937,884, 101 s, 2.0 GB |
| `tomb_epoch2_reread` | `ClaimFromFirstRead` fails | a claim that lost its race reads the epoch again on its retry and takes the winner's place. The writer-epoch-fence RFC refuses that retry; the code keeps the epoch its first attempt read | 1,260, under 1 s, 0.1 GB |
| `tomb_cold` | pass | the cold reader under tombstones: `ColdFoldExact` and `ColdMonotone` hold over the whole space of the reader bounds. A reader that meets a tombstone gives that attempt up; no configuration checks that a later attempt succeeds | 2,307,226, 62 s, 1.1 GB |
| `tomb_refresh` | pass | the refreshing reader under tombstones: `RefreshPrefix`, `RefreshNoRegress` and `RefreshFresh` hold over the whole space of the reader bounds. `RefreshFresh` compares identities: a completed refresh holds each commit acknowledged before it began | 7,651,342, 184 s, 3.9 GB |
| `tomb_lossy_digest` | pass, nightly | replies may be lost, a writer may crash, and the store may answer a second put "already present" before the first is visible. The tombstone keeps a digest of the entry it replaced, and a writer compares what is at its position with what it put: the five writer properties of `tomb`, `AppliedOnce` and `NoFalseConflict` hold. Two writers, two commits, three operations each, four positions: room for a collection or a takeover, not both | 4,463,809, 162 s, 3.6 GB |
| `tomb_lossy_digest_takeover` | pass, nightly | `tomb_lossy_digest` at five positions: a takeover, a collection and lost replies in one run (`probe_lossyTombAfterTakeover`). A sixth position adds no state at these bounds | 6,977,073, 276 s, 5.1 GB |
| `tomb_lossy_digest_3commits` | pass, manual | `tomb_lossy_digest` with three commits and six positions, so a takeover and a collection fit beside them. Its everystate run is above the 12 GB limit of rule 5, so the nightly job checks it with TLC (7.1 GB, 1,427 s) | 24,142,823, 971 s, 17.8 GB |
| `tomb_lossy_noReadBack` | `NoFalseConflict` fails | one rule off (`SecondPutReadsBack`): a writer sends its create again, the first one lands, and "already present" is read as another writer's win. No collector is needed | 1,545, under 1 s, 0.1 GB |
| `tomb_lossy_noReadBack_twice` | `AppliedOnce` fails | the same variant two steps later: the writer prepares the request again and it lands twice | 11,533, under 1 s, 0.2 GB |
| `tomb_lossy_noDigest` | `NoFalseConflict` fails | the other rule off (`TombDigest`): the writer's commit lands and is collected before the writer reads its position back, and a tombstone with no digest is read as another writer's win | 131,901, 2 s, 0.9 GB |
| `tomb_lossy_noDigest_twice` | `AppliedOnce` fails | the same variant at five positions: the request is prepared again after the collection and lands twice | 468,788, 8 s, 2.8 GB |
| `tomb_resend` | pass | a client whose writer crashed or gave up without an answer sends the same request again, once, to either writer, as a request of its own (a request its writer refused is answered and is not sent again). A writer first looks for the identity among every commit of the branch (`RequestWindow = "history"`), also when it is fenced. `AppliedOnce`, `NoLostAck` and the claim properties hold with lost replies and a collector, at five positions, so a request can be sent again after a collection (two operations for each writer). This is conditional: it assumes a writer can find every applied request, and the receipt is not compared with the first answer | 4,135,481, 140 s, 3.0 GB |
| `tomb_resend_noWindow` | `AppliedOnce` fails | the same without the lookup (`"none"`): the request sent again lands a second time | 743, under 1 s, 0.1 GB |
| `tomb_resend_uncovered` | `AppliedOnce` fails | the same with the lookup the RFC's cold read supports (`"uncovered"`: the newest snapshot, which carries the identities of every commit up to it, and the commits above the covered position). A checkpoint covers the first commit before a second commit makes a snapshot: the commit is then in neither, the writer does not find it, and the request sent again lands a second time. This is the open question the RFC lists for the request window, and nothing else: an identity the snapshot carries is found | 6,757, under 1 s, 0.1 GB |
| `probe_*` (twelve) | a `Sanity` invariant fails | not promises: each shows that a state the model guards is reachable. Seven set `Probes = TRUE`. Under `reuse` (`delete`, `holeAttempt`, `zombie`): a collector deleted; a create arrived below the newest entry; a create landed where it is not the next entry. Under the floor variant with the claim check off, at six positions (`refusedAck`): an acknowledgement was refused. Under tombstones, with two writers and six positions (`holeAfterGc`, `ackAfterGc`): a create arrived below the newest entry after a takeover and a collection; a commit landed as the next entry after a takeover and a collection and was acknowledged. `lossyTombAfterTakeover`: with lost replies, after a takeover, a writer that got no answer for a commit is about to read its position back, and the tombstone of that commit is there. It shows that the state is reached, not that the read-back then runs or succeeds. `secondEpoch`: the claim of a second epoch lands while a writer holds the first, so it displaces a holder. Four are the reader paths a pass under tombstones relies on (`coldReturn`, `coldAtTomb`, `refreshApplied`, `refreshAtTomb`): a cold reader returned two folds, the later one longer, or is about to read a tombstone; a refreshing reader holds two commits after a refresh that completed with acknowledged commits to hold, or is about to apply a tombstone | under 1 s each and 0.4 GB at most, except `lossyTombAfterTakeover` (259,197, 4 s, 1.7 GB) |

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

`GraphLog` describes a design, so its `MIRRORS` lists the RFC and no code. It
sends every create and every conditional write of a writer as an
`ObjectStore.tla` request, and keeps two stores (`log`, the entries by key,
and `ctl`, the one object of the compare-and-swap variant) and one set of
requests in flight. The collector's delete, or its overwrite by a tombstone, is
a request too (`DeleteReq`, added to `ObjectStore.tla` for it: a delete lands
like any request and frees the name), but it lands in the step the collector
sends it. A delete that lands late is not modelled: a collector that acts on a
bound it read earlier (`GcStaleOn`) is the nearest case. The digest of an
entry is modelled as its request identity, so the model assumes two different
entries never share a digest. One store answer is added in the lost-reply
configurations (`EarlyExists`): a second put answered "already present" while
the first is still in flight and the name reads absent.

What each property does not show:

- `AppliedOnce` with a client that sends again (`tomb_resend`) is conditional
  on the lookup. It holds when a writer can find a request among every commit
  of the branch, and it fails when the writer knows what the RFC's cold read
  fetches, the newest snapshot and the commits above the covered position
  (`tomb_resend_uncovered`): a commit newer than the snapshot and already
  covered is in neither. So the model does not show the at-most-once half of
  `G7`: it shows what the lookup must cover, and the RFC does not yet say how
  a writer that opens the branch learns those identities. A client sends a
  request again only after its writer crashed or gave up without an answer;
  a request that was refused is not sent again. Also not
  modelled: the bound of the window, the request base, the refusal of an
  expired request, two sendings of one request in flight at once from the
  client's side beyond `MaxResends = 1`, and whether the receipt returned is
  the first answer (the receipt is a bare acknowledgement). In the other
  configurations the only repeat is a writer preparing its own operation
  again.
- The floor variant refuses an acknowledgement by position alone, so it also
  refuses a commit that landed in order below a floor published later
  (`probe_refusedAck` can be that case). It is a rejected variant; whether its
  refusal is sound is not examined.
- `RefreshFresh` and the cold reader's `ColdFoldExact` are about a read that
  completes. A refresh that finds nothing newer completes too, and is checked. A refreshing reader that meets a tombstone does not start again
  as a cold reader, which is what the RFC says: the model resets it, and the
  next listing starts at the same position, so it never passes the tombstone.
  A cold reader that meets one gives the attempt up, and its attempts are
  bounded. That a reader gets an answer in the end is progress, which no
  configuration checks. The reader at a tombstone is reachable
  (`probe_coldAtTomb`, `probe_refreshAtTomb`).
- `ClaimFromFirstRead` and `AckedClaimFences` are about the epoch in the
  branch map. `AckedClaimFences` says the claim took effect when it landed,
  not that it is still the newest. `ClaimFromFirstRead` can fail only where a
  second epoch can be claimed: in every configuration with one takeover
  (`tomb`, `tomb_stale`, `tomb_4writers`, the lost-reply and resend passes) it
  holds trivially, and `tomb_epoch2` is its one check. With lost replies both
  are checked at one takeover only. The admission generation of a managed cluster, the holder's
  incarnation and a claim by the current holder are not modelled.
- The reader properties are checked passing under tombstones with two writers,
  not three: a refreshing reader with three writers, three operations each,
  passed 10.9 GB without finishing and was stopped after 667 s (a one-off run,
  no configuration here), and a cold reader with three writers was not tried.

It leaves out: the tables and the flush to them (a checkpoint only moves a
bound), group commit (one record for each entry), the carried limit, more than
one branch, forks, schema changes, and the name-probe search (a reader lists
names). Its bounds are small. Four writers are checked once (`tomb_4writers`),
without lost replies and without readers: with four operations for each
writer everystate ran a 64 GB box out of memory, and four writers with lost
replies (the bounds of `tomb_lossy_digest_takeover`, two operations each)
passed 48 GB and was stopped, so neither is checked in. The other writer configurations have three writers, at
most three commits and five positions (six in `floor_noClaimCheck` and
`probe_refusedAck`), and one takeover (two in `tomb_epoch2`,
`tomb_epoch2_reread` and `probe_secondEpoch`); `probe_holeAfterGc` and
`probe_ackAfterGc` have two writers and six positions. The reader
configurations have two writers, three commits, five positions, one takeover
and four operations for each writer. The lost-reply configurations have two
writers and one takeover: two commits and three operations each at four or
five positions, and three commits at six positions in the manual
configuration. The resend configurations have two operations for each writer
and five positions.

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
