// The crate is `#![cfg(tokio_unstable)]`-gated (tokio's seeded scheduler
// RNG); without the flag the lib compiles EMPTY, so this file must vanish
// with it or the build fails on unresolved imports.
#![cfg(tokio_unstable)]

//! The trace source for `verification/tla/WriterFence`: seeded universes that
//! drive the real cluster lease, the ledger stamp and the writer epoch over
//! one simulated bucket, and record what the bucket answered.
//!
//! A universe is one cluster root and a seeded schedule of owners that start
//! (taking over a dead owner's lease), bind, claim `main`, publish, send a
//! publish that is held in flight while its sender stops waiting, crash, and
//! have a held request land later. Everything the model speaks about passes
//! through the bucket: the lock object, the ledger and each `__manifest`
//! version. The bucket's [`WriteLog`] records them in the order it answered,
//! and the universe adds a note for each step of a process (who started with
//! which lock, who crashed, who stopped waiting). After the schedule it reads
//! the writer epoch and admission rows of every `__manifest` version that
//! landed, because the version object alone does not carry them.
//!
//! The recording is model-independent: a line is a store write or a process
//! note, in order. `verification/tla/<Model>/trace/` maps it to the model's
//! observations, and `verification/tla/trace.py` checks it ("Trace validation" in
//! `verification/tla/README.md`). This test checks that the universes run,
//! that the recording is well formed, that each directed universe took the
//! course it is named for, and that no `__manifest` version lowered the writer
//! epoch or the admission; whether the model allows what the code did is the
//! validator's verdict, not this test's. It writes every recording before it
//! fails on any of them, so a recording the test refuses can still be checked.
//!
//! What one process stands for. Every owner of a universe lives in this one
//! test process, and the engine keeps two things per process and graph root:
//! the writer epochs the process holds (`WriterEpochHolders::of_process`) and
//! the queue its writes wait in (`WriteQueueManager::for_root`). Both are keyed
//! by the root's identity, which names the bucket. So the one simulated bucket
//! answers to one name for each owner, and each owner opens the cluster under
//! its own: its held epoch and its queue are its own, as they are for a
//! process of its own. A deposed owner therefore still holds its old epoch
//! when its successor claims, and one owner's claim can wait on the store
//! while another owner's publication lands. Storage keys do not carry the
//! bucket name, so every owner writes the same objects.
//!
//! What a seed fixes: the random draws, so which process is chosen at each
//! step. It does not fix every byte (lock ids, timestamps and graph root names
//! differ between two runs of one seed), and it does not fix every outcome:
//! the lease runs on real time between the calls (only a takeover's silence
//! is skipped), so a handle opened with its admission's storage scope whose
//! lease was dropped is refused by storage once its deadline (20 s) passes.
//! On a host that pauses that long, such a claim is refused where it would
//! succeed, and the next step of that process is then another claim, not a
//! publish. A replay of a seed is the same schedule only on a host that does
//! not pause that long; the recording, not the seed, is what is checked.
//!
//! Set `OMNIGRAPH_TRACE_DIR` to keep the recordings (`writer-fence-<seed>.jsonl`, and
//! `writer-fence-<name>.jsonl` for each directed universe in [`directed`]) and
//! `OMNIGRAPH_DST_SEEDS` to choose the seeds, as for every DST fleet. The file
//! names are listed in `verification/tla/WriterFence/trace/SOURCE`, which the
//! validator holds a run to.

use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::Array as _;
use futures::TryStreamExt;
use serde_json::{Value, json};
use serial_test::serial;

use omnigraph::Session;
use omnigraph::db::Omnigraph;
use omnigraph::settings::SessionSettings;
use omnigraph_cluster::{ClusterAdmission, ClusterAdmissionPurpose, acquire_cluster_admission};
use omnigraph_dst::fixtures::{MUTATION_QUERIES, dst_seeds, mixed_params, mutate_main};
use omnigraph_dst::lance_faults::{
    PausedManifestCreate, abandon_manifest_create, hold_manifest_create,
};
use omnigraph_dst::rand::SplitMix64;
use omnigraph_storage::simulated_bucket::{Logged, Provider, SimulatedBucket, WriteLog};

/// Most processes one universe starts: the model's `Procs` has one name for each.
const MAX_OWNERS: usize = 3;
/// Steps of a schedule after the setup.
const STEPS: usize = 12;

/// One process: a cluster admission and the graph handle bound to it. A process whose
/// admission was dropped (its lease stopped beating) and whose handle lives on is a deposed
/// owner that has not noticed. A handle opened without the admission's storage scope is
/// protected by the manifest's writer epoch and admission rows alone, as the model's
/// `leaseOnly` world assumes; a scoped one also stops at its first storage write.
struct Owner {
    name: String,
    admission: Option<ClusterAdmission>,
    session: Session,
    claimed: bool,
}

/// A publish whose request the bucket has not seen: its sender stopped waiting.
struct Held {
    who: String,
    key: String,
    put: futures::future::BoxFuture<'static, object_store::Result<object_store::PutResult>>,
}

/// A claim whose `__manifest` create the store holds back while the claim waits: the process
/// is out of [`Universe::owners`] until the claim ends.
struct PausedClaim {
    who: String,
    release: tokio::sync::oneshot::Sender<()>,
    task: tokio::task::JoinHandle<(Owner, omnigraph::error::Result<u64>)>,
    /// The fault, armed until the claim ends: only the first create is paused.
    _armed: PausedManifestCreate,
}

/// How a call ended: `Ok`, or the first line of its error and the refusal its type names
/// ([`refusal`]).
type Ended = Result<(), (String, &'static str)>;

/// The refusal an error is, by its type and never its text, and the numbers that type
/// carries. The kinds: `in_doubt` (the outcome could not be confirmed); `fenced_read` (a
/// claim's attempt after a lost version read another epoch than its first:
/// `WriterFenced` with the epoch read); `fenced` (`WriterFenced` with none: a publish whose
/// process does not hold the branch's epoch); `superseded` (`WriterAdmissionSuperseded`: the
/// manifest records a later admission); `other`. The two fences are different refusals of
/// the code and different steps of the model, so one never stands for the other.
fn refusal(error: omnigraph::error::OmniError) -> (&'static str, Value) {
    use omnigraph::error::{ManifestConflictDetails, OmniError};
    if error.is_manifest_publish_in_doubt() {
        return ("in_doubt", Value::Null);
    }
    match error.into_completion_evidence().0 {
        OmniError::Manifest(error) => match error.details {
            Some(ManifestConflictDetails::WriterFenced {
                held,
                read,
                current,
            }) => (
                if read.is_some() {
                    "fenced_read"
                } else {
                    "fenced"
                },
                json!({"held": held, "read": read, "current": current}),
            ),
            Some(ManifestConflictDetails::WriterAdmissionSuperseded {
                held,
                read,
                current,
                admission,
                current_admission,
            }) => (
                "superseded",
                json!({
                    "held": held, "read": read, "current": current,
                    "admission": admission, "current_admission": current_admission,
                }),
            ),
            _ => ("other", Value::Null),
        },
        _ => ("other", Value::Null),
    }
}

/// One move of a directed universe: the same calls the random schedule makes, in an order
/// the test chooses, to reach an interleaving the model's variants are about. A move names
/// the outcome its universe is about, and an outcome that differs fails the test: a directed
/// universe that did not take its course exercised nothing.
#[derive(Clone, Copy)]
enum Move {
    Start {
        scoped: bool,
    },
    /// The claim succeeds.
    Claim(&'static str),
    /// The claim is refused with this kind of refusal ([`refusal`]), exactly.
    ClaimRefused(&'static str, &'static str),
    /// The publish succeeds.
    Publish(&'static str),
    /// The publish is refused with this kind of refusal ([`refusal`]), exactly.
    PublishRefused(&'static str, &'static str),
    /// The publish's `__manifest` create is held and its sender stops waiting.
    PublishAndStopWaiting(&'static str),
    LoseLease(&'static str),
    Crash(&'static str),
    /// The held request arrives and the bucket applies it.
    Land,
    /// The held request arrives and the bucket refuses it.
    LandRefused,
    /// The claim's `__manifest` create is held back while the claim waits; the moves up to
    /// the resume run in between.
    ClaimPause(&'static str),
    /// The paused create goes through, loses its version, and the claim loads again and
    /// succeeds.
    ClaimResume,
    /// The paused create goes through, loses its version, and the claim's next load reads
    /// another epoch than its first: refused, and the process stops as a serving process
    /// does when its claim of `main` is refused.
    ClaimResumeRefused,
    /// The claim's create is answered with an error that says nothing, and the request stays
    /// in flight: the claim ends in doubt, and the process stops as a serving process does.
    ClaimInDoubt(&'static str),
}

/// The directed universes: a name and the moves. Each is one recording beside the seeded ones.
fn directed() -> Vec<(&'static str, Vec<Move>)> {
    use Move::*;
    vec![
        // A deposed owner that never claimed claims after its successor took the lease and
        // before the successor claims.
        (
            "late-claim",
            vec![
                Start { scoped: false },
                LoseLease("A"),
                Start { scoped: false },
                Claim("A"),
                Claim("B"),
                Publish("B"),
            ],
        ),
        // A deposed owner publishes after its successor's claim.
        (
            "stale-publish",
            vec![
                Start { scoped: false },
                Claim("A"),
                Publish("A"),
                LoseLease("A"),
                Start { scoped: false },
                Claim("B"),
                PublishRefused("A", "superseded"),
                Publish("B"),
            ],
        ),
        // A publish whose sender stopped waiting and whose owner died lands after the successor's
        // claim (it is refused, the successor took its version), and one that lands before it.
        (
            "late-publish-refused",
            vec![
                Start { scoped: false },
                Claim("A"),
                PublishAndStopWaiting("A"),
                Crash("A"),
                Start { scoped: false },
                Claim("B"),
                LandRefused,
                Publish("B"),
            ],
        ),
        (
            "late-publish-lands",
            vec![
                Start { scoped: false },
                Claim("A"),
                PublishAndStopWaiting("A"),
                Crash("A"),
                Start { scoped: false },
                Land,
                Claim("B"),
                Publish("B"),
            ],
        ),
        // A deposed owner that never claimed claims after its successor's claim: the manifest
        // records a newer admission than its own, and the claim is refused.
        (
            "stale-claim",
            vec![
                Start { scoped: false },
                LoseLease("A"),
                Start { scoped: false },
                Claim("B"),
                ClaimRefused("A", "superseded"),
                Publish("B"),
            ],
        ),
        // A claim loses its version to a publish that carries the epoch the claim read: it
        // loads again, reads the same epoch and succeeds. The publisher is the deposed owner,
        // still the epoch holder until the claim lands.
        (
            "claim-retries",
            vec![
                Start { scoped: false },
                Claim("A"),
                Publish("A"),
                LoseLease("A"),
                Start { scoped: false },
                ClaimPause("B"),
                Publish("A"),
                ClaimResume,
                PublishRefused("A", "superseded"),
                Publish("B"),
            ],
        ),
        // A claim loses its version to another claim: it loads again, reads another epoch
        // than its first load read, and is refused. It never claims above an epoch it did
        // not read first.
        (
            "claim-retry-refused",
            vec![
                Start { scoped: false },
                LoseLease("A"),
                Start { scoped: false },
                ClaimPause("B"),
                Claim("A"),
                ClaimResumeRefused,
                Publish("A"),
            ],
        ),
        // A claim whose answer is lost: its process stops, its request lands later, and the
        // successor claims above it.
        (
            "claim-in-doubt",
            vec![
                Start { scoped: false },
                ClaimInDoubt("A"),
                Start { scoped: false },
                Land,
                Claim("B"),
                Publish("B"),
            ],
        ),
    ]
}

struct Universe {
    script: std::collections::VecDeque<Move>,
    /// The cluster root under each owner's name for the bucket, in the order owners start.
    roots: Vec<String>,
    graph_uri: String,
    log: Arc<WriteLog>,
    rng: SplitMix64,
    owners: Vec<Owner>,
    started: usize,
    held: Option<Held>,
    published: usize,
    paused: Option<PausedClaim>,
    /// What the test refuses about this universe; judged after its recording is written.
    refused: Vec<String>,
}

impl Universe {
    fn note(&self, note: Value) {
        self.log.note(note.to_string());
    }

    /// A directed move ended otherwise than its universe is about.
    fn expect(&mut self, held: bool, what: &str, got: impl std::fmt::Debug) {
        if !held {
            self.refused.push(format!("{what}, got {got:?}"));
        }
    }

    /// The owner whose lease is held.
    fn leaseholder(&self) -> Option<usize> {
        self.owners
            .iter()
            .position(|owner| owner.admission.is_some())
    }

    /// A deposed owner whose handle lives on.
    fn deposed(&self) -> Option<usize> {
        self.owners
            .iter()
            .position(|owner| owner.admission.is_none())
    }

    /// A new process: it takes the lease (over a dead owner's, after the silence a
    /// takeover waits out, which virtual time skips), then opens and binds the graph.
    async fn start(&mut self, scoped: Option<bool>) {
        let who = ["A", "B", "C"][self.started].to_string();
        // This process's own name for the bucket: its own held epochs and write queue.
        let root = self.roots[self.started].clone();
        self.started += 1;
        self.note(json!({"event": "start", "who": who}));
        tokio::time::pause();
        let admitted = acquire_cluster_admission(&root, ClusterAdmissionPurpose::Serve).await;
        tokio::time::resume();
        let Ok(Some(admission)) = admitted else {
            self.note(json!({"event": "start_refused", "who": who}));
            return;
        };
        self.note(json!({
            "event": "lease_held", "who": who,
            "lock_id": admission.lock_id(), "generation": admission.writer_generation(),
        }));
        let scoped = scoped.unwrap_or_else(|| self.rng.below(3) != 0);
        let graph_uri = omnigraph_cluster::resolve_graph_storage_uri(&root, "test")
            .await
            .unwrap();
        let opened = if scoped {
            Omnigraph::open_with_io_scope(&graph_uri, admission.io_scope().unwrap()).await
        } else {
            Omnigraph::open(&graph_uri).await
        };
        let bound = match opened {
            Ok(db) => admission.bind_graph(db).await.ok(),
            Err(_) => None,
        };
        let Some(db) = bound else {
            self.note(json!({"event": "bind_refused", "who": who}));
            return;
        };
        self.note(json!({"event": "bound", "who": who, "scoped": scoped}));
        self.owners.push(Owner {
            name: who,
            admission: Some(admission),
            session: Session::from_defaults(Arc::new(db), SessionSettings::default()),
            claimed: false,
        });
    }

    async fn claim(&mut self, at: usize) -> Ended {
        let who = self.owners[at].name.clone();
        self.note(json!({"event": "claim_begin", "who": who}));
        let outcome = self.owners[at].session.claim_branch_writer("main").await;
        self.owners[at].claimed |= outcome.is_ok();
        self.claim_ends(&who, outcome)
    }

    fn claim_ends(&self, who: &str, outcome: omnigraph::error::Result<u64>) -> Ended {
        match outcome {
            Ok(epoch) => {
                self.note(json!({"event": "claim_end", "who": who, "ok": true, "epoch": epoch}));
                Ok(())
            }
            Err(error) => Err(self.refused_end("claim_end", who, error)),
        }
    }

    /// Record a call that ended in an error: its first line, the kind of refusal and the
    /// numbers the refusal carries.
    fn refused_end(
        &self,
        event: &str,
        who: &str,
        error: omnigraph::error::OmniError,
    ) -> (String, &'static str) {
        let text = first_line(&error.to_string());
        let (kind, detail) = refusal(error);
        self.note(json!({
            "event": event, "who": who, "ok": false, "error": text,
            "refusal": kind, "detail": detail,
        }));
        (text, kind)
    }

    /// Start a claim and hold its `__manifest` create back while it waits. `true` when the
    /// create is paused; a claim that ended without sending one is recorded as ended.
    async fn claim_pause(&mut self, at: usize) -> bool {
        let owner = self.owners.remove(at);
        let who = owner.name.clone();
        self.note(json!({"event": "claim_begin", "who": who}));
        let mut armed = PausedManifestCreate::arm();
        let mut task = tokio::task::spawn_local(async move {
            let outcome = owner.session.claim_branch_writer("main").await;
            (owner, outcome)
        });
        tokio::select! {
            (key, release) = armed.paused() => {
                self.note(json!({"event": "claim_paused", "who": who, "key": key.to_string()}));
                self.paused = Some(PausedClaim { who, release, task, _armed: armed });
                true
            }
            joined = &mut task => {
                let (mut owner, outcome) = joined.expect("the claim task ends");
                owner.claimed |= self.claim_ends(&who, outcome).is_ok();
                self.owners.push(owner);
                false
            }
        }
    }

    /// Let the paused create through and wait for the claim: how it ended, or `None` when
    /// no claim is paused. The process is back in [`Self::owners`], last.
    async fn claim_resume(&mut self) -> Option<Ended> {
        let PausedClaim {
            who,
            release,
            task,
            _armed,
        } = self.paused.take()?;
        self.note(json!({"event": "claim_resumed", "who": who}));
        let _ = release.send(());
        let (mut owner, outcome) = task.await.expect("the claim task ends");
        let ended = self.claim_ends(&who, outcome);
        owner.claimed |= ended.is_ok();
        self.owners.push(owner);
        Some(ended)
    }

    /// A claim whose `__manifest` create is answered with an error that says nothing, with
    /// the request left in flight: how the claim ended, and whether a request was left.
    async fn claim_answer_lost(&mut self, at: usize) -> (Ended, bool) {
        let who = self.owners[at].name.clone();
        self.note(json!({"event": "claim_begin", "who": who}));
        let (outcome, abandoned) =
            abandon_manifest_create(self.owners[at].session.claim_branch_writer("main")).await;
        let left = abandoned.is_some();
        if let Some((key, put)) = abandoned {
            let key = key.to_string();
            self.note(json!({"event": "sender_stopped_waiting", "who": who, "key": key}));
            self.held = Some(Held {
                who: who.clone(),
                key,
                put,
            });
        }
        let ended = self.claim_ends(&who, outcome);
        self.owners[at].claimed |= ended.is_ok();
        (ended, left)
    }

    fn publish_ends<T>(&self, who: &str, outcome: omnigraph::error::Result<T>) -> Ended {
        match outcome {
            Ok(_) => {
                self.note(json!({"event": "publish_end", "who": who, "ok": true}));
                Ok(())
            }
            Err(error) => Err(self.refused_end("publish_end", who, error)),
        }
    }

    fn insert_person(&mut self) -> omnigraph_compiler::ir::ParamMap {
        self.published += 1;
        let name = format!("P{}", self.published);
        mixed_params(&[("$name", name.as_str())], &[("$age", 1)])
    }

    async fn publish(&mut self, at: usize) -> Ended {
        let who = self.owners[at].name.clone();
        let params = self.insert_person();
        self.note(json!({"event": "publish_begin", "who": who}));
        let outcome = mutate_main(
            &self.owners[at].session,
            MUTATION_QUERIES,
            "insert_person",
            &params,
        )
        .await;
        self.publish_ends(&who, outcome)
    }

    /// Send a publish and stop waiting for it once the bucket holds its request:
    /// the request lands later, or never. `Ok` when the request is held; a publish that
    /// ended without sending one (a fenced one sends none) gives how it ended.
    async fn publish_and_stop_waiting(&mut self, at: usize) -> Result<(), Ended> {
        let who = self.owners[at].name.clone();
        let params = self.insert_person();
        self.note(json!({"event": "publish_begin", "who": who}));
        let held = hold_manifest_create(mutate_main(
            &self.owners[at].session,
            MUTATION_QUERIES,
            "insert_person",
            &params,
        ))
        .await;
        match held {
            Ok((key, put)) => {
                let key = key.to_string();
                self.note(json!({"event": "sender_stopped_waiting", "who": who, "key": key}));
                self.held = Some(Held { who, key, put });
                Ok(())
            }
            Err(result) => Err(self.publish_ends(&who, result)),
        }
    }

    /// The held request reaches the bucket: `Ok` when the bucket applied it, else how it
    /// refused (`already_exists` when the version on its key exists); `None` when no request
    /// is held.
    async fn land_held(&mut self) -> Option<Result<(), String>> {
        let Held { who, key, put } = self.held.take()?;
        self.note(json!({"event": "held_request_arrives", "who": who, "key": key}));
        let answer = match put.await {
            Ok(_) => Ok(()),
            Err(object_store::Error::AlreadyExists { path, .. }) if path == key => {
                Err("already_exists".to_string())
            }
            Err(other) => Err(first_line(&other.to_string())),
        };
        self.note(json!({
            "event": "held_request_answered", "who": who, "key": key,
            "applied": answer.is_ok(), "refusal": answer.as_ref().err(),
        }));
        Some(answer)
    }

    /// The process dies. Its lease stops beating and stays held; its requests in
    /// flight stay in flight.
    fn crash(&mut self, at: usize) {
        let owner = self.owners.remove(at);
        self.note(json!({"event": "crash", "who": owner.name}));
    }

    /// The lease stops beating and the process goes on: it has lost the lease and not noticed.
    fn lose_lease(&mut self, at: usize) {
        self.note(json!({"event": "lease_dropped", "who": self.owners[at].name}));
        self.owners[at].admission = None;
    }

    /// What a process does next: claim `main` before its first publish, as the serving
    /// process does, then publish.
    async fn act(&mut self, at: usize) {
        match (self.owners[at].claimed, self.rng.below(3)) {
            (false, _) => drop(self.claim(at).await),
            (true, 0) if self.held.is_none() => drop(self.publish_and_stop_waiting(at).await),
            (true, _) => drop(self.publish(at).await),
        }
    }

    /// The owner a directed move names. One that is not up (its start was refused) is
    /// refused here and its move skipped, so the universe still ends and is recorded.
    fn owner(&mut self, who: &str) -> Option<usize> {
        let at = self.owners.iter().position(|owner| owner.name == who);
        if at.is_none() {
            self.refused
                .push(format!("a move names {who}, which is not up"));
        }
        at
    }

    async fn directed_step(&mut self, step: Move) {
        match step {
            Move::Start { scoped } => {
                let before = self.owners.len();
                self.start(Some(scoped)).await;
                let up = self.owners.len() > before;
                self.expect(up, "a process starts and binds", up);
            }
            Move::Claim(who) => {
                let Some(at) = self.owner(who) else { return };
                let outcome = self.claim(at).await;
                self.expect(outcome.is_ok(), &format!("{who} claims"), &outcome);
            }
            Move::ClaimRefused(who, kind) => {
                let Some(at) = self.owner(who) else { return };
                let outcome = self.claim(at).await;
                self.expect(
                    matches!(&outcome, Err((_, got)) if *got == kind),
                    &format!("{who}'s claim is refused as `{kind}`"),
                    &outcome,
                );
            }
            Move::Publish(who) => {
                let Some(at) = self.owner(who) else { return };
                let outcome = self.publish(at).await;
                self.expect(outcome.is_ok(), &format!("{who} publishes"), &outcome);
            }
            Move::PublishRefused(who, kind) => {
                let Some(at) = self.owner(who) else { return };
                let outcome = self.publish(at).await;
                self.expect(
                    matches!(&outcome, Err((_, got)) if *got == kind),
                    &format!("{who}'s publish is refused as `{kind}`"),
                    &outcome,
                );
            }
            Move::PublishAndStopWaiting(who) => {
                let Some(at) = self.owner(who) else { return };
                let held = self.publish_and_stop_waiting(at).await;
                self.expect(
                    held.is_ok(),
                    &format!("{who}'s manifest create is held in flight"),
                    &held,
                );
            }
            Move::LoseLease(who) => {
                let Some(at) = self.owner(who) else { return };
                self.lose_lease(at);
            }
            Move::Crash(who) => {
                let Some(at) = self.owner(who) else { return };
                self.crash(at);
            }
            Move::Land => {
                let answer = self.land_held().await;
                self.expect(answer == Some(Ok(())), "the held request lands", &answer);
            }
            Move::ClaimPause(who) => {
                let Some(at) = self.owner(who) else { return };
                let paused = self.claim_pause(at).await;
                self.expect(paused, &format!("{who}'s claim create is paused"), paused);
            }
            Move::ClaimResume => {
                let ended = self.claim_resume().await;
                self.expect(
                    ended == Some(Ok(())),
                    "the claim loads again and succeeds",
                    &ended,
                );
            }
            Move::ClaimResumeRefused => {
                let ended = self.claim_resume().await;
                let refused = matches!(&ended, Some(Err((_, "fenced_read"))));
                self.expect(
                    refused,
                    "the claim's next load reads another epoch and is refused",
                    &ended,
                );
                if refused {
                    // A serving process ends its startup when its claim of `main` is refused.
                    // This API would take a new claim, which reads for itself.
                    self.owners.pop();
                }
            }
            Move::ClaimInDoubt(who) => {
                let Some(at) = self.owner(who) else { return };
                let (ended, left) = self.claim_answer_lost(at).await;
                let in_doubt = left && matches!(&ended, Err((_, "in_doubt")));
                self.expect(
                    in_doubt,
                    &format!("{who}'s claim ends in doubt with its request in flight"),
                    (&ended, left),
                );
                if in_doubt {
                    // A serving process ends its startup on a claim in doubt. This API would
                    // take a new claim, which settles the one in doubt.
                    self.owners.remove(at);
                }
            }
            Move::LandRefused => {
                // The bucket's own refusal of a create on a version that exists, not any error.
                let answer = self.land_held().await;
                self.expect(
                    answer == Some(Err("already_exists".to_string())),
                    "the bucket refuses the held request: its version exists",
                    &answer,
                );
            }
        }
    }

    async fn step(&mut self) {
        if let Some(step) = self.script.pop_front() {
            return self.directed_step(step).await;
        }
        let Some(at) = self.leaseholder() else {
            if let Some(zombie) = self.deposed().filter(|_| self.rng.below(2) == 0) {
                self.act(zombie).await;
            } else if self.started < MAX_OWNERS && (self.held.is_none() || self.rng.below(3) != 0) {
                self.start(None).await;
            } else {
                self.land_held().await;
            }
            return;
        };
        match self.rng.below(12) {
            0..=4 => self.act(at).await,
            5..=6 if self.held.is_some() => drop(self.land_held().await),
            7 => self.lose_lease(at),
            8..=9 => self.crash(at),
            _ => match self.deposed() {
                Some(zombie) => self.act(zombie).await,
                None => self.act(at).await,
            },
        }
    }
}

fn first_line(text: &str) -> String {
    text.lines()
        .next()
        .unwrap_or_default()
        .chars()
        .take(200)
        .collect()
}

/// Whether a key is in a `_versions` directory of the catalog: main's, or a native ref's
/// under `__manifest/tree/`. Every such key is a version of the catalog to Lance.
fn names_a_manifest_version(key: &str) -> bool {
    key.split_once("/__manifest/")
        .is_some_and(|(_, rest)| rest.starts_with("_versions/") || rest.contains("/_versions/"))
}

/// The version a `__manifest/_versions/<n>.manifest` key names: Lance numbers
/// the files downward from `u64::MAX`.
fn main_manifest_version(key: &str) -> Option<u64> {
    let (head, file) = key.rsplit_once("/_versions/")?;
    if !head.ends_with("/__manifest") {
        return None;
    }
    let number: u64 = file.strip_suffix(".manifest")?.parse().ok()?;
    (number > u64::MAX / 2).then(|| u64::MAX - number)
}

/// A writer row as stored: its epoch, its admission and the native ref it was written on.
type WriterRow = (u64, Option<u64>, Option<String>);

/// Decode a `writer_epoch` row as the catalog does (`decode_metadata_payload` into
/// `WriterEpochRow`, `crates/omnigraph-catalog/src/state.rs`): the row's `object_id` is
/// exactly `writer_epoch`, and its `metadata` is a JSON object of `epoch` and `attempt_id`,
/// optionally `admission` and `native`, and no other field. A row the catalog refuses is
/// refused here, so a recording never reports a fence a reader of the graph cannot read.
/// The catalog's type is private to its crate; this follows it by hand.
fn decode_writer_row(object_id: &str, metadata: Option<&str>) -> Result<WriterRow, String> {
    if object_id != "writer_epoch" {
        return Err(format!(
            "its object_id is '{object_id}', not 'writer_epoch'"
        ));
    }
    let metadata = metadata.ok_or("it has no metadata")?;
    let row: Value = serde_json::from_str(metadata).map_err(|error| error.to_string())?;
    let fields = row.as_object().ok_or("its metadata is no JSON object")?;
    if let Some(unknown) = fields
        .keys()
        .find(|field| !["epoch", "admission", "native", "attempt_id"].contains(&field.as_str()))
    {
        return Err(format!("its metadata has the unknown field '{unknown}'"));
    }
    let optional = |field: &str| fields.get(field).filter(|value| !value.is_null());
    let epoch = fields
        .get("epoch")
        .and_then(Value::as_u64)
        .ok_or("its `epoch` is no unsigned integer")?;
    if !fields.get("attempt_id").is_some_and(Value::is_string) {
        return Err("its `attempt_id` is no string".to_string());
    }
    let admission = optional("admission")
        .map(|value| {
            value
                .as_u64()
                .ok_or("its `admission` is no unsigned integer")
        })
        .transpose()?;
    let native = optional("native")
        .map(|value| {
            value
                .as_str()
                .map(str::to_owned)
                .ok_or("its `native` is no string")
        })
        .transpose()?;
    Ok((epoch, admission, native))
}

/// The writer row stored at one version of main's `__manifest`, read as the catalog reads
/// it ([`decode_writer_row`]). `(0, None, None)` when the version has none; an error when
/// it has a row the catalog refuses, or more than one.
async fn writer_rows_at(graph_uri: &str, version: u64) -> Result<WriterRow, String> {
    let session = Arc::new(lance::session::Session::new(
        0,
        0,
        omnigraph::dst_lance_store_registry(),
    ));
    let dataset =
        lance::dataset::builder::DatasetBuilder::from_uri(format!("{graph_uri}/__manifest"))
            .with_session(session)
            .with_version(version)
            .load()
            .await
            .expect("the version opens");
    // The control rows are in the hot fragment, the one with the highest id; the other
    // fragments hold cold registry rows of another layout.
    let hot = dataset
        .fragments()
        .iter()
        .max_by_key(|fragment| fragment.id)
        .cloned()
        .unwrap();
    let mut scan = dataset.scan();
    scan.with_fragments(vec![hot]);
    // No filter: a pushed-down filter reads the packed `record` column by take, which the
    // engine's own scan never does.
    scan.project(&["object_id", "object_type", "record"])
        .unwrap();
    let batches: Vec<_> = scan
        .try_into_stream()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let kinds =
            arrow_array::cast::as_string_array(batch.column_by_name("object_type").unwrap());
        let ids = arrow_array::cast::as_string_array(batch.column_by_name("object_id").unwrap());
        // The row's fields are the children of one packed struct column.
        let record = arrow_array::cast::as_struct_array(
            batch.column_by_name("record").expect("a record column"),
        );
        let metadata = arrow_array::cast::as_string_array(
            record.column_by_name("metadata").expect("a metadata field"),
        );
        rows.extend(
            (0..kinds.len())
                .filter(|row| kinds.value(*row) == "writer_epoch")
                .map(|row| {
                    let metadata = (!metadata.is_null(row)).then(|| metadata.value(row));
                    decode_writer_row(ids.value(row), metadata)
                }),
        );
    }
    match rows.len() {
        0 => Ok((0, None, None)),
        1 => rows.remove(0),
        more => Err(format!("it has {more} writer_epoch rows")),
    }
}

/// The bytes of the objects the model reads: the lock and the ledger.
fn keeps_body(key: &str) -> bool {
    key.ends_with("/__cluster/lock.json") || key.ends_with("/__cluster/state.json")
}

/// One universe: the recording as JSON lines, and what the test refuses about it.
async fn universe(name: &str, seed: u64, script: Vec<Move>) -> (Vec<String>, Vec<String>) {
    let log = WriteLog::new(keeps_body);
    let bucket = SimulatedBucket::with_write_log(Provider::S3, log.clone());
    // One bucket under a name for the setup and one for each owner (see the module comment).
    let bucket_name = format!("dst-writer-fence-{name}");
    let owner_names: Vec<String> = (0..MAX_OWNERS)
        .map(|owner| format!("{bucket_name}-{owner}"))
        .collect();
    let mut names = vec![bucket_name.as_str()];
    names.extend(owner_names.iter().map(String::as_str));
    let _answering = bucket.answer_to(&names).unwrap();
    let root = format!("s3://{bucket_name}/cluster");
    let roots = owner_names
        .iter()
        .map(|name| format!("s3://{name}/cluster"))
        .collect();

    // The cluster as an operator leaves it: applied, with a graph, and unlocked.
    crate::cluster_support::applied_unlocked_cluster(&root).await;
    let graph_uri = omnigraph_cluster::resolve_graph_storage_uri(&root, "test")
        .await
        .unwrap();

    let directed = !script.is_empty();
    let mut universe = Universe {
        script: script.into(),
        roots,
        graph_uri,
        log: log.clone(),
        rng: SplitMix64(seed ^ 0x5752_4954_4552),
        owners: Vec::new(),
        started: 0,
        held: None,
        published: 0,
        paused: None,
        refused: Vec::new(),
    };
    universe.note(json!({"event": "serving_begins"}));
    if directed {
        while !universe.script.is_empty() {
            universe.step().await;
        }
    } else {
        for _ in 0..STEPS {
            universe.step().await;
        }
    }
    if universe.held.is_some() && universe.rng.below(2) == 0 {
        universe.land_held().await;
    }
    universe.note(json!({"event": "serving_ends"}));

    let entries = log.entries();
    let mut lines = Vec::new();
    let mut versions = Vec::new();
    let mut early_refused = Vec::new();
    for entry in &entries {
        match entry {
            Logged::Write(write) => {
                match main_manifest_version(&write.key) {
                    Some(version) if write.applied => versions.push(version),
                    Some(_) => {}
                    // A name this recorder cannot read as a version of main's catalog (a V1
                    // name, a native ref's): Lance reads it, so the recording cannot leave
                    // it out.
                    None if names_a_manifest_version(&write.key) => early_refused.push(format!(
                        "a `{}` of {}, which names no version of main's `__manifest` this \
                         recorder reads",
                        write.method, write.key
                    )),
                    None => {}
                }
                let body = write
                    .body
                    .as_ref()
                    .map(|bytes| String::from_utf8_lossy(bytes).into_owned());
                lines.push(json!({
                    "write": {"method": write.method, "key": write.key, "applied": write.applied, "body": body},
                }));
            }
            Logged::Note(note) => {
                lines.push(json!({"note": serde_json::from_str::<Value>(note).unwrap()}));
            }
        }
    }
    let mut refused = std::mem::take(&mut universe.refused);
    refused.append(&mut early_refused);
    let (mut last_epoch, mut last_admission) = (0, 0);
    for version in versions {
        let (stored_epoch, stored_admission, native) =
            match writer_rows_at(&universe.graph_uri, version).await {
                Ok(row) => row,
                Err(why) => {
                    // No row is recorded for the version, so the validator refuses the
                    // recording as well.
                    refused.push(format!(
                        "version {version}: the catalog refuses its writer row: {why}"
                    ));
                    continue;
                }
            };
        // What main reads: a row written on another native ref gives main epoch 0 and no
        // admission (`WriterEpochRow::resolved`, `assert_writer_epoch`), so a row that kept
        // its numbers and changed its ref has dropped the fence.
        let (epoch, admission) = match native {
            None => (stored_epoch, stored_admission),
            Some(_) => (0, None),
        };
        // The promise the model's `RowsMonotone` states, read off the code's own rows: the
        // epoch never decreases and the admission never decreases, each on its own.
        if epoch < last_epoch || admission.unwrap_or(0) < last_admission {
            refused.push(format!(
                "version {version} lowered the writer epoch or the admission: \
                 ({last_epoch}, {last_admission}) -> ({epoch}, {})",
                admission.unwrap_or(0)
            ));
        }
        (last_epoch, last_admission) = (epoch, admission.unwrap_or(0));
        lines.push(json!({"rows": {
            "version": version, "epoch": stored_epoch, "admission": stored_admission, "native": native,
        }}));
    }
    (
        lines.into_iter().map(|line| line.to_string()).collect(),
        refused,
    )
}

#[test]
#[serial]
fn writer_fence_universes_record_a_well_formed_trace() {
    omnigraph_dst::lance_faults::install();
    let directory = std::env::var_os("OMNIGRAPH_TRACE_DIR").map(PathBuf::from);
    let seeded = dst_seeds(&[0, 1, 2, 3])
        .into_iter()
        .map(|seed| (seed.to_string(), seed, Vec::new()));
    let named = directed()
        .into_iter()
        .map(|(name, moves)| (name.to_string(), 0, moves));
    let mut refused = Vec::new();
    for (name, seed, moves) in seeded.chain(named) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .rng_seed(tokio::runtime::RngSeed::from_bytes(&seed.to_le_bytes()))
            .enable_all()
            .build_local(Default::default())
            .expect("seeded runtime builds");
        let (lines, universe_refused) = runtime.block_on(universe(&name, seed, moves));
        // The recording is written before it is judged: the validator checks a recording
        // this test refuses too (`trace.py mutants`).
        if let Some(directory) = &directory {
            std::fs::create_dir_all(directory).unwrap();
            let mut text = lines.join("\n");
            text.push('\n');
            std::fs::write(directory.join(format!("writer-fence-{name}.jsonl")), text).unwrap();
        }
        refused.extend(
            universe_refused
                .into_iter()
                .map(|what| format!("{name}: {what}")),
        );
        if !lines.iter().any(|line| line.contains("\"lease_held\"")) {
            refused.push(format!("{name}: no process started"));
        }
        if !lines.iter().any(|line| line.contains("\"rows\"")) {
            refused.push(format!("{name}: no `__manifest` version landed"));
        }
    }
    assert!(refused.is_empty(), "{}", refused.join("\n"));
}
