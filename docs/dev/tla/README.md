# TLA+ models of the control protocols

Two small models of protocols where a wrong interleaving breaks a promise that
tests rarely reach. They are checked with [everystate](https://github.com/mattzcarey/everystate)
(a Rust TLC-compatible checker) and use only standard TLA+, so TLC reads them
too. A pass covers the model at its bounds, not the code. The invariants name
the promise; each `.cfg` carries the expected exit status, so CI also proves
the checker still finds the bugs these models were built to find.

| Model | Promise | Mirrors |
|---|---|---|
| [`RecordGate.tla`](RecordGate.tla) | A cancel answered 202 is on the operation's terminal record ([contract](../contract.md) E4, #1554) | `crates/omnigraph-server/src/recorded_operations.rs` (`cancel_operation`, `find_authorized`, `update`, `run`, the terminal write) and `crates/omnigraph-cluster/src/operations.rs` (`request_cancellation`, `finish`, `interrupt_orphans`, `settle`) |
| [`WriterFence.tla`](WriterFence.tla) | Never two writers publishing to one graph root; a stale writer's publish is rejected (#1589, RFC #1590, #1597, #1600) | `crates/omnigraph-cluster/src/state_lock.rs`, `.../admission/stamps.rs`, `.../admission.rs` (`bind_graph`); `crates/omnigraph-catalog/src/publisher.rs` (`prepare_claim`, `put_claim`, `assert_writer_epoch`, `merge_through`) and `writer_epoch.rs` |

The header comment of each module lists its abstractions and what it leaves
out. The models cite functions, not line numbers; the commit they were last
confirmed against is below.

## Run

```sh
npm install -g everystate@0.4.6
docs/dev/tla/check.sh           # every configuration, compared with its expected exit status
docs/dev/tla/check.sh --full    # also the large ones (WriterFence_3procs: 66M states)
everystate -workers auto -config WriterFence_main.cfg WriterFence.tla   # one configuration
```

A `.cfg` starts with `\* expect: N` (0 holds, 12 an invariant fails, 13 a
temporal property fails). `\* run: simulate num=… seed=… depth=…` makes
`check.sh` simulate with that seed instead of enumerating.

## Configurations

| Configuration | Expect | What it shows |
|---|---|---|
| `RecordGate_post` / `_post_live` | pass | main: `CancelKept`, and the cancel is on the record before the 202 (`AnsweredIsRecorded`); the operation always ends under fairness |
| `RecordGate_pre_nocrash` | 12 | the behaviour before #1605: the #1554 interleaving, in six steps |
| `RecordGate_pre` | 12 | the same variant with a restart: a 202 answered, then lost to `interrupted` |
| `RecordGate_postNoCopy` | 12 | mutation: the terminal write keeps the run's own copy of the record, not the stored `cancellation_request` (`OperationRecord::finish`) |
| `WriterFence_main` / `_live` / `_sim` | pass | main: safety with 2 processes, one crash, one restart; liveness with 3; 3 processes simulated |
| `WriterFence_3procs` | pass | exhaustive with 3 processes (skipped in CI) |
| `WriterFence_noClaim` / `_sim_noClaim` | 12 | the world before #1528: no epoch claim, so a deposed writer keeps publishing (A, B, A) |
| `WriterFence_noEpoch` | 12 | publish without `assert_writer_epoch` |
| `WriterFence_noStamp` | 13 | a claim that ignores the admission stamp lets a deposed owner lower the row's admission |
| `WriterFence_leaseOnly` | 12 | fencing by the lease alone (a blind put): heartbeat is not a fence (og-control-plane I12/I16) |

## Keep the models in step with the code

When a change touches a mirrored function, rerun `check.sh`; a model that no
longer describes the code is a finding, not a formality. Change the model in
the same pull request when the protocol changes, and keep the planted failures:
a pass that has never failed proves nothing.

Last confirmed against `9742fbdb` (main after #1613). The model of the record
gate is checked against `288c52e0` (#1605) and its parent `cd0eef46`.

`WriterFence` leaves out: beats and `superseded.json` (they only move the time
of a takeover; the model lets a takeover happen at any time), clean release,
branches other than `main`, cleanup and branch-tombstone deletes (documented
unfenced windows), table-data writes. `RecordGate` leaves out: the actor string
and its bound, eviction of old terminal records, shutdown and deployment
cancels (reason only, no request), the settlement-branch walk.
