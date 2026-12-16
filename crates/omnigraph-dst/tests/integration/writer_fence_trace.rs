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
//! `verification/tla/README.md`). This test checks only that the universes
//! run and that the recording is well formed; whether the model allows what
//! the code did is the validator's verdict, not this test's.
//!
//! Set `OMNIGRAPH_TRACE_DIR` to keep the recordings (`writer-fence-<seed>.jsonl`, and
//! `writer-fence-<name>.jsonl` for each directed universe in [`directed`]) and
//! `OMNIGRAPH_DST_SEEDS` to choose the seeds, as for every DST fleet.

use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::Array as _;
use futures::TryStreamExt;
use serde_json::{Value, json};
use serial_test::serial;

use omnigraph::Session;
use omnigraph::db::Omnigraph;
use omnigraph::settings::SessionSettings;
use omnigraph_cluster::{
    ClusterAdmission, ClusterAdmissionPurpose, DeploymentCaller, DeploymentLookup,
    acquire_cluster_admission, apply_deployment, deployment_status, force_unlock_storage_root,
};
use omnigraph_dst::fixtures::{
    MUTATION_QUERIES, TEST_SCHEMA, dst_seeds, mixed_params, mutate_main,
};
use omnigraph_dst::lance_faults::{
    PublicationFault, PublicationFaultMode, PublicationTarget, set_publication_fault,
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

/// One move of a directed universe: the same calls the random schedule makes, in an order
/// the test chooses, to reach an interleaving the model's variants are about.
#[derive(Clone, Copy)]
enum Move {
    Start { scoped: bool },
    Claim(&'static str),
    Publish(&'static str),
    PublishAndStopWaiting(&'static str),
    LoseLease(&'static str),
    Crash(&'static str),
    Land,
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
                Publish("A"),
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
                Land,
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
                Claim("A"),
                Publish("B"),
            ],
        ),
    ]
}

struct Universe {
    script: std::collections::VecDeque<Move>,
    root: String,
    graph_uri: String,
    log: Arc<WriteLog>,
    rng: SplitMix64,
    owners: Vec<Owner>,
    started: usize,
    held: Option<Held>,
    published: usize,
}

impl Universe {
    fn note(&self, note: Value) {
        self.log.note(note.to_string());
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
        self.started += 1;
        self.note(json!({"event": "start", "who": who}));
        tokio::time::pause();
        let admitted = acquire_cluster_admission(&self.root, ClusterAdmissionPurpose::Serve).await;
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
        let opened = if scoped {
            Omnigraph::open_with_io_scope(&self.graph_uri, admission.io_scope().unwrap()).await
        } else {
            Omnigraph::open(&self.graph_uri).await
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

    async fn claim(&mut self, at: usize) {
        let who = self.owners[at].name.clone();
        self.note(json!({"event": "claim_begin", "who": who}));
        let outcome = self.owners[at].session.claim_branch_writer("main").await;
        self.owners[at].claimed |= outcome.is_ok();
        self.note(match outcome {
            Ok(epoch) => json!({"event": "claim_end", "who": who, "ok": true, "epoch": epoch}),
            Err(error) => json!({
                "event": "claim_end", "who": who, "ok": false, "error": first_line(&error.to_string()),
            }),
        });
    }

    fn insert_person(&mut self) -> omnigraph_compiler::ir::ParamMap {
        self.published += 1;
        let name = format!("P{}", self.published);
        mixed_params(&[("$name", name.as_str())], &[("$age", 1)])
    }

    async fn publish(&mut self, at: usize) {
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
        self.note(match outcome {
            Ok(_) => json!({"event": "publish_end", "who": who, "ok": true}),
            Err(error) => json!({
                "event": "publish_end", "who": who, "ok": false, "error": first_line(&error.to_string()),
            }),
        });
    }

    /// Send a publish and stop waiting for it once the bucket holds its request:
    /// the request lands later, or never.
    async fn publish_and_stop_waiting(&mut self, at: usize) {
        let who = self.owners[at].name.clone();
        let params = self.insert_person();
        let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
        let fault = PublicationFault::new(
            PublicationTarget::ManifestVersion,
            PublicationFaultMode::Hold(sender),
            1,
        );
        self.note(json!({"event": "publish_begin", "who": who}));
        set_publication_fault(Some(fault));
        let outcome = tokio::select! {
            result = mutate_main(&self.owners[at].session, MUTATION_QUERIES, "insert_person", &params) => Err(result),
            received = receiver.recv() => Ok(received),
        };
        set_publication_fault(None);
        match outcome {
            Ok(Some((key, put))) => {
                let key = key.to_string();
                self.note(json!({"event": "sender_stopped_waiting", "who": who, "key": key}));
                self.held = Some(Held { who, key, put });
            }
            Ok(None) => unreachable!("the fault's sender lives as long as the fault"),
            Err(result) => self.note(match result {
                Ok(_) => json!({"event": "publish_end", "who": who, "ok": true}),
                Err(error) => json!({
                    "event": "publish_end", "who": who, "ok": false, "error": first_line(&error.to_string()),
                }),
            }),
        }
    }

    /// The held request reaches the bucket.
    async fn land_held(&mut self) {
        let Some(Held { who, key, put }) = self.held.take() else {
            return;
        };
        self.note(json!({"event": "held_request_arrives", "who": who, "key": key}));
        let applied = put.await.is_ok();
        self.note(
            json!({"event": "held_request_answered", "who": who, "key": key, "applied": applied}),
        );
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
            (false, _) => self.claim(at).await,
            (true, 0) if self.held.is_none() => self.publish_and_stop_waiting(at).await,
            (true, _) => self.publish(at).await,
        }
    }

    fn owner(&self, who: &str) -> usize {
        self.owners
            .iter()
            .position(|owner| owner.name == who)
            .expect("the owner is up")
    }

    async fn directed_step(&mut self, step: Move) {
        match step {
            Move::Start { scoped } => self.start(Some(scoped)).await,
            Move::Claim(who) => self.claim(self.owner(who)).await,
            Move::Publish(who) => self.publish(self.owner(who)).await,
            Move::PublishAndStopWaiting(who) => {
                self.publish_and_stop_waiting(self.owner(who)).await
            }
            Move::LoseLease(who) => self.lose_lease(self.owner(who)),
            Move::Crash(who) => self.crash(self.owner(who)),
            Move::Land => self.land_held().await,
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
            5..=6 if self.held.is_some() => self.land_held().await,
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

/// The writer epoch and the admission of `main` at one version of its `__manifest`.
async fn writer_rows_at(graph_uri: &str, version: u64) -> (u64, Option<u64>) {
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
    scan.project(&["object_type", "record"]).unwrap();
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
                .map(|row| metadata.value(row).to_string()),
        );
    }
    match rows.as_slice() {
        [] => (0, None),
        [row] => {
            let row: Value = serde_json::from_str(row).expect("the row is JSON");
            (row["epoch"].as_u64().unwrap(), row["admission"].as_u64())
        }
        more => panic!("a version has at most one writer epoch row, found {more:?}"),
    }
}

/// The bytes of the objects the model reads: the lock and the ledger.
fn keeps_body(key: &str) -> bool {
    key.ends_with("/__cluster/lock.json") || key.ends_with("/__cluster/state.json")
}

/// One universe: the recording as JSON lines.
async fn universe(name: &str, seed: u64, script: Vec<Move>) -> Vec<String> {
    let log = WriteLog::new(keeps_body);
    let bucket = SimulatedBucket::with_write_log(Provider::S3, log.clone());
    let bucket_name = format!("dst-writer-fence-{name}");
    let _answering = bucket.answer_to(&[&bucket_name]).unwrap();
    let root = format!("s3://{bucket_name}/cluster");

    // The cluster as an operator leaves it: applied, with a graph, and unlocked.
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("test.pg"), TEST_SCHEMA).unwrap();
    std::fs::write(
        dir.path().join("cluster.yaml"),
        format!("version: 1\nstorage: {root}\ngraphs:\n  test:\n    schema: test.pg\n"),
    )
    .unwrap();
    let caller = DeploymentCaller::storage_owner(None);
    let applied = apply_deployment(dir.path(), None, &caller, |_, _, _| {})
        .await
        .unwrap();
    assert!(matches!(applied, DeploymentLookup::Complete { result } if result.converged));
    if let Some(id) = deployment_status(&root, None, &caller)
        .await
        .unwrap()
        .lock_id
    {
        force_unlock_storage_root(&root, &id).await.unwrap();
    }
    let graph_uri = omnigraph_cluster::resolve_graph_storage_uri(&root, "test")
        .await
        .unwrap();

    let directed = !script.is_empty();
    let mut universe = Universe {
        script: script.into(),
        root,
        graph_uri,
        log: log.clone(),
        rng: SplitMix64(seed ^ 0x5752_4954_4552),
        owners: Vec::new(),
        started: 0,
        held: None,
        published: 0,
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
    for entry in &entries {
        match entry {
            Logged::Write(write) => {
                if let Some(version) = main_manifest_version(&write.key).filter(|_| write.applied) {
                    versions.push(version);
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
    let mut last = (0, 0);
    for version in versions {
        let (epoch, admission) = writer_rows_at(&universe.graph_uri, version).await;
        // The same promise the model's `RowsMonotone` states, read off the code's own rows.
        assert!(
            (epoch, admission.unwrap_or(0)) >= last,
            "seed {seed}: version {version} lowered the writer epoch or admission"
        );
        last = (epoch, admission.unwrap_or(0));
        lines.push(json!({"rows": {"version": version, "epoch": epoch, "admission": admission}}));
    }
    lines.into_iter().map(|line| line.to_string()).collect()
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
    for (name, seed, moves) in seeded.chain(named) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .rng_seed(tokio::runtime::RngSeed::from_bytes(&seed.to_le_bytes()))
            .enable_all()
            .build_local(Default::default())
            .expect("seeded runtime builds");
        let lines = runtime.block_on(universe(&name, seed, moves));
        let started = lines
            .iter()
            .filter(|line| line.contains("\"lease_held\""))
            .count();
        assert!(
            started > 0,
            "{name}: a universe starts at least one process"
        );
        assert!(
            lines.iter().any(|line| line.contains("\"rows\"")),
            "{name}: at least one `__manifest` version landed"
        );
        if let Some(directory) = &directory {
            std::fs::create_dir_all(directory).unwrap();
            let mut text = lines.join("\n");
            text.push('\n');
            std::fs::write(directory.join(format!("writer-fence-{name}.jsonl")), text).unwrap();
        }
    }
}
