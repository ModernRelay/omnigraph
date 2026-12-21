//! The SDK-only comparison in the logical graph fingerprints ADR. GQT has
//! neither a fingerprint step nor a way to hold two independent roots.
use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Instant;

use clap::{Parser, ValueEnum};
use omnigraph::db::{FingerprintMode, Omnigraph, ReadTarget, SnapshotId};
use omnigraph::instrumentation::{
    CountingStorageAdapter, LogicalCallCounter, QueryIoProbes, StorageReadCounts,
    with_query_io_probes,
};
use omnigraph::loader::LoadMode;
use omnigraph::settings::SessionSettings;
use omnigraph::{EntityKind, Session};
use omnigraph_bench::machine::capture_machine_identity;
use omnigraph_bench::runner::validate_durable_recording_process;
use omnigraph_compiler::ir::ParamMap;
use omnigraph_compiler::query::value::Literal;
use serde::{Deserialize, Serialize};
use serde_json::json;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
type Digest = [u8; 32];

const ROOTS: [&str; 2] = ["source", "rebuilt"];
const HEADS: [&str; 6] = ["main", "a", "b", "c", "d", "e"];
type PinnedPair = [String; ROOTS.len()];
const TYPES: usize = 2;
const SEED: usize = 1709;
const REPETITIONS: usize = 5;
const SCHEMA: &str = "
node Item {
    cohort: I32
    payload: String
    content: Blob?
}
edge Link: Item -> Item {
    payload: String
}
";
const DELETE: &str = "
query remove($lo: I32, $hi: I32) {
    match { $item: Item, $item.cohort >= $lo, $item.cohort < $hi }
    delete $item
}
";

#[derive(Parser)]
struct Args {
    /// Check all paths on a small fixture with no speed claim.
    #[arg(long)]
    smoke: bool,
    /// Run one workload. The default runs all five.
    #[arg(long, value_enum)]
    case: Option<Case>,
    #[arg(long, hide = true, requires = "mode")]
    worker: Option<PathBuf>,
    #[arg(long, hide = true, requires = "worker", value_enum)]
    mode: Option<Mode>,
}

#[derive(Clone, Copy, PartialEq, ValueEnum, Serialize)]
#[serde(rename_all = "kebab-case")]
enum Case {
    Five,
    One,
    Fifty,
    ChangedBlobs,
    Unrelated,
}

#[derive(Clone, Copy, PartialEq, ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
enum Mode {
    Full,
    Flat,
    Cold,
    Warm,
}

#[derive(Clone, Copy, Serialize)]
struct Size {
    rows_per_type: usize,
    blobs: usize,
    blob_bytes: usize,
}

// UUIDv8 with separate fields for the entity kind, identity cohort and
// row. A value update keeps its original ID on both independently built roots.
fn entity_id(kind: EntityKind, identity: usize, row: usize) -> String {
    let namespace = match kind {
        EntityKind::Node => 0,
        EntityKind::Edge => 1,
    };
    format!("{namespace:08x}-{identity:04x}-8000-8000-{row:012x}")
}

impl Size {
    fn new(smoke: bool) -> Self {
        if smoke {
            Self {
                rows_per_type: 400,
                blobs: 2,
                blob_bytes: 12 * 1024,
            }
        } else {
            Self {
                rows_per_type: 1_000_000,
                blobs: 50,
                blob_bytes: 12 << 20,
            }
        }
    }

    // Each adjacent pair of nodes has one edge in each direction. Replacing
    // complete pairs makes the cascade remove exactly as many edges as nodes.
    // The last rows hold all the Blobs and only the changed-Blob case touches them.
    async fn build(self, dir: &Path, case: Case) -> Result<Session> {
        let db = Session::from_defaults(
            Arc::new(Omnigraph::init(dir.to_str().ok_or("non-UTF8 path")?, SCHEMA).await?),
            SessionSettings::default(),
        );
        if case == Case::Unrelated {
            // Fork the empty graph. The six populated branches have no
            // shared rows, files or non-empty common base to reuse.
            for &branch in &HEADS[1..] {
                db.branch_create(branch).await?;
            }
            for (i, branch) in HEADS.iter().enumerate() {
                self.load(&db, branch, 0..self.rows_per_type, i, i).await?;
            }
            return Ok(db);
        }
        self.load(&db, HEADS[0], 0..self.rows_per_type, 0, 0)
            .await?;
        let count = self.rows_per_type / 100
            * match case {
                Case::One => 1,
                Case::Fifty => 50,
                _ => 5,
            };
        for (fork, &branch) in HEADS.iter().enumerate().skip(1) {
            db.branch_create(branch).await?;
            let start = if case == Case::ChangedBlobs {
                self.rows_per_type - count
            } else {
                let slots = (self.rows_per_type - self.blobs - count) / 2 + 1;
                2 * ((SEED + 104_729 * fork) % slots)
            };
            let mid = start + count / 2;
            let params = ParamMap::from([
                ("lo".into(), Literal::Integer(start as i128)),
                ("hi".into(), Literal::Integer(mid as i128)),
            ]);
            let deleted = db.mutate(branch, DELETE, "remove", &params).await?;
            if (deleted.affected_nodes, deleted.affected_edges) != (count / 2, count / 2) {
                return Err(format!("unexpected {branch} delete count {deleted:?}").into());
            }
            // Replace the removed half with fresh IDs. Update the other half in place.
            self.load(&db, branch, start..mid, fork, fork).await?;
            self.load(&db, branch, mid..start + count, 0, fork).await?;
        }
        Ok(db)
    }

    async fn load(
        self,
        db: &Session,
        branch: &str,
        rows: Range<usize>,
        identity: usize,
        revision: usize,
    ) -> Result<()> {
        // Pairs keep the input under the keyed row and byte limits, even
        // for two 12 MiB managed values. A full base64 quartet decodes to
        // precisely three bytes, so no padding or external files are needed.
        let blobs_at = self.rows_per_type - self.blobs;
        let blob = (rows.end > blobs_at).then(|| {
            let symbol = char::from(b'A' + revision as u8);
            format!(
                r#","content":"base64:{}""#,
                symbol.to_string().repeat(self.blob_bytes / 3 * 4)
            )
        });
        let mut start = rows.start;
        while start < rows.end {
            let end = if start < blobs_at {
                (start + 8_000).min(blobs_at).min(rows.end)
            } else {
                start + 2
            };
            let mut batch = String::new();
            for position in start..end {
                // Scatter each seeded change cohort across the base files.
                // The multiplier is coprime with both configured pair counts.
                let row = if revision == 0 && position < blobs_at {
                    let pair =
                        (position as u64 / 2 * 104_729 + SEED as u64) % (blobs_at as u64 / 2);
                    2 * pair as usize + position % 2
                } else {
                    position
                };
                let content = if row >= blobs_at {
                    blob.as_deref().unwrap()
                } else {
                    ""
                };
                let payload = format!("{revision}-{row:0>1022}");
                let node = entity_id(EntityKind::Node, identity, row);
                let other = entity_id(EntityKind::Node, identity, row ^ 1);
                let edge = entity_id(EntityKind::Edge, identity, row);
                writeln!(
                    batch,
                    r#"{{"type":"Item","id":"{node}","data":{{"cohort":{row},"payload":"{payload}"{content}}}}}"#
                )?;
                writeln!(
                    batch,
                    r#"{{"edge":"Link","id":"{edge}","from":"{node}","to":"{other}","data":{{"payload":"{payload}"}}}}"#
                )?;
            }
            let mode = if identity == revision {
                LoadMode::Insert
            } else {
                LoadMode::Replace
            };
            let loaded = db.load(branch, &batch, mode).await?;
            if loaded.nodes_loaded["Item"] != end - start
                || loaded.edges_loaded["Link"] != end - start
            {
                return Err(format!("short load on {branch} at {start}").into());
            }
            start = end;
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Default, Serialize, Deserialize)]
struct Metrics {
    wall_us: u64,
    logical_read_calls: u64,
    payload_bytes: u64,
    peak_rss_bytes: u64,
    scratch_bytes: u64,
    reused_types: u64,
    incremental_types: u64,
    fallbacks: u64,
}

impl Metrics {
    fn finish(&mut self, start: Instant, calls: &LogicalCallCounter) -> Result<()> {
        self.wall_us = start.elapsed().as_micros().try_into()?;
        let counts = calls.take();
        if counts.has_mutations() {
            return Err("fingerprint issued a write".into());
        }
        self.logical_read_calls = counts.get + counts.head + counts.list;
        self.peak_rss_bytes = peak_rss()?;
        Ok(())
    }

    fn median(samples: &[Self]) -> Self {
        let middle = |field: fn(&Self) -> u64| {
            let mut values: Vec<_> = samples.iter().map(field).collect();
            values.sort_unstable();
            values[values.len() / 2]
        };
        Self {
            wall_us: middle(|s| s.wall_us),
            logical_read_calls: middle(|s| s.logical_read_calls),
            payload_bytes: middle(|s| s.payload_bytes),
            peak_rss_bytes: middle(|s| s.peak_rss_bytes),
            scratch_bytes: middle(|s| s.scratch_bytes),
            reused_types: middle(|s| s.reused_types),
            incremental_types: middle(|s| s.incremental_types),
            fallbacks: middle(|s| s.fallbacks),
        }
    }
}

#[cfg(unix)]
fn peak_rss() -> Result<u64> {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
    // SAFETY: getrusage writes the complete struct on success only.
    let usage = unsafe {
        if libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) != 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        usage.assume_init()
    };
    let scale = if cfg!(target_os = "macos") { 1 } else { 1024 };
    Ok(u64::try_from(usage.ru_maxrss)? * scale)
}

#[cfg(not(unix))]
fn peak_rss() -> Result<u64> {
    Err("peak RSS measurement requires Unix".into())
}

#[derive(Serialize, Deserialize)]
struct Sample {
    mode: Mode,
    measured: Metrics,
    priming: Option<Metrics>,
    digests: Vec<Digest>,
}

struct Root {
    db: Omnigraph,
    control: Arc<StorageReadCounts>,
}

impl Root {
    async fn open(path: &Path) -> Result<Self> {
        let uri = path.to_str().ok_or("non-UTF8 path")?;
        let (storage, control) =
            CountingStorageAdapter::new(omnigraph::storage::storage_for_uri(uri)?);
        Ok(Self {
            db: Omnigraph::open_with_storage(uri, storage).await?,
            control,
        })
    }

    fn reads(&self) -> u64 {
        let c = &self.control;
        c.read_text()
            + c.read_text_if_exists()
            + c.read_bytes_if_exists()
            + c.exists()
            + c.read_text_versioned()
            + c.list_dir()
    }
}

async fn measure(
    roots: &[Root; 2],
    size: Size,
    mode: Mode,
    pins: &[PinnedPair],
    calls: &LogicalCallCounter,
    probes: &QueryIoProbes,
) -> Result<(Metrics, Vec<Digest>)> {
    let scratch = || {
        probes
            .ordered_scan_spilled_bytes
            .load(std::sync::atomic::Ordering::Relaxed)
    };
    let initial_scratch = scratch();
    let mut metrics = Metrics::default();
    let mut digests = Vec::with_capacity(pins.len());
    let before = roots
        .each_ref()
        .map(|r| (r.reads(), r.control.mutation_calls()));
    calls.take();
    let start = Instant::now();
    for (branch, ids) in HEADS.into_iter().zip(pins) {
        let mut pair = Vec::with_capacity(2);
        for (Root { db, .. }, id) in roots.iter().zip(ids) {
            let path = match mode {
                Mode::Full => FingerprintMode::Full,
                Mode::Flat => FingerprintMode::Flat,
                Mode::Cold | Mode::Warm => FingerprintMode::Reuse,
            };
            let target = ReadTarget::snapshot(SnapshotId::new(id));
            let (report, stats) = db.fingerprint_for_bench(target, path).await?;
            if report.commit_id != *id || report.branch.is_some() {
                return Err(
                    format!("fingerprint did not name the pinned commit of {branch}").into(),
                );
            }
            metrics.payload_bytes += stats.payload_bytes;
            metrics.reused_types += stats.reused_types;
            metrics.incremental_types += stats.incremental_types;
            metrics.fallbacks += stats.fallbacks;
            if report.types.len() != TYPES
                || report
                    .types
                    .iter()
                    .any(|t| t.row_count != size.rows_per_type as u64)
            {
                return Err(format!("unexpected inventory at {branch}").into());
            }
            pair.push((report.algorithm, report.graph_digest));
        }
        if pair[0] != pair[1] {
            return Err(format!("independent roots disagree at {branch}").into());
        }
        digests.push(pair[0].1);
    }
    metrics.finish(start, calls)?;
    metrics.scratch_bytes = scratch() - initial_scratch;
    for (root, (reads, writes)) in roots.iter().zip(before) {
        if root.control.mutation_calls() != writes {
            return Err("fingerprint issued a control-store write".into());
        }
        metrics.logical_read_calls += root.reads() - reads;
    }
    Ok((metrics, digests))
}

async fn worker(directory: &Path, size: Size, mode: Mode) -> Result<Sample> {
    let pins: [PinnedPair; HEADS.len()] =
        serde_json::from_slice(&std::fs::read(directory.join("pins.json"))?)?;
    let calls = LogicalCallCounter::default();
    let probes = QueryIoProbes {
        manifest_wrapper: Some(calls.wrapper()),
        table_wrapper: Some(calls.wrapper()),
        ..Default::default()
    };
    with_query_io_probes(probes.clone(), async {
        let [left, right] = ROOTS.map(|name| directory.join(name));
        let roots = [Root::open(&left).await?, Root::open(&right).await?];
        let priming = if mode == Mode::Warm {
            Some(
                measure(&roots, size, mode, &pins[..1], &calls, &probes)
                    .await?
                    .0,
            )
        } else {
            None
        };
        let (measured, digests) = measure(&roots, size, mode, &pins, &calls, &probes).await?;
        if digests.iter().collect::<BTreeSet<_>>().len() != HEADS.len() {
            return Err("expected distinct contents at all six heads".into());
        }
        Ok(Sample {
            mode,
            measured,
            priming,
            digests,
        })
    })
    .await
}

async fn run(case: Case, size: Size, smoke: bool) -> Result<()> {
    let directory = tempfile::tempdir()?;
    // Capture once on the fixture writers. Every fresh worker compares the
    // same six commits on each side, with no branch lookup warming its caches.
    let mut pins = HEADS.map(|_| ROOTS.map(|_| String::new()));
    for (side, name) in ROOTS.into_iter().enumerate() {
        let db = size.build(&directory.path().join(name), case).await?;
        for (branch, ids) in HEADS.into_iter().zip(&mut pins) {
            ids[side] = db.resolve_snapshot(branch).await?.to_string();
        }
    }
    std::fs::write(
        directory.path().join("pins.json"),
        serde_json::to_vec(&pins)?,
    )?;
    let mut samples = Vec::new();
    let mut order = Mode::value_variants().to_vec();
    for _ in 0..REPETITIONS {
        for &mode in &order {
            let mut command = Command::new(std::env::current_exe()?);
            command
                .arg("--worker")
                .arg(directory.path())
                .arg("--mode")
                .arg(mode.to_possible_value().unwrap().get_name());
            if smoke {
                command.arg("--smoke");
            }
            let output = command.output()?;
            if !output.status.success() {
                return Err(String::from_utf8_lossy(&output.stderr).into_owned().into());
            }
            let sample: Sample = serde_json::from_slice(&output.stdout)?;
            if smoke
                && matches!(case, Case::One | Case::Five)
                && matches!(mode, Mode::Cold | Mode::Warm)
            {
                let expected = ((HEADS.len() - 1) * ROOTS.len() * TYPES) as u64;
                if sample.measured.incremental_types != expected {
                    return Err(format!(
                        "expected {expected} incremental fork reads, observed {}",
                        sample.measured.incremental_types
                    )
                    .into());
                }
            }
            samples.push(sample);
        }
        order.rotate_left(1);
    }
    let first = |mode| samples.iter().find(|s| s.mode == mode).unwrap();
    let reference = &first(Mode::Full).digests;
    let flat = &first(Mode::Flat).digests;
    for sample in &samples {
        let expected = if sample.mode == Mode::Flat {
            flat
        } else {
            reference
        };
        if &sample.digests != expected {
            return Err("inconsistent digests across modes or repetitions".into());
        }
    }
    let summary = |mode| {
        Metrics::median(
            &samples
                .iter()
                .filter(|s| s.mode == mode)
                .map(|s| s.measured)
                .collect::<Vec<_>>(),
        )
    };
    let full = summary(Mode::Full);
    let flat = summary(Mode::Flat);
    let cold = summary(Mode::Cold);
    let warm = summary(Mode::Warm);
    let prime = Metrics::median(&samples.iter().filter_map(|s| s.priming).collect::<Vec<_>>());
    let speedup =
        |m: Metrics| (!smoke).then(|| full.wall_us.min(flat.wall_us) as f64 / m.wall_us as f64);
    println!(
        "{}",
        json!({
            "case": case, "size": size, "smoke": smoke, "seed": SEED, "repetitions": REPETITIONS,
            "machine": capture_machine_identity()?,
            "commit": env!("OMNIGRAPH_BENCH_SOURCE_GIT_COMMIT"),
            "dirty": env!("OMNIGRAPH_BENCH_SOURCE_WORKTREE_DIRTY"),
            "median": {"full": full, "flat": flat, "cold": cold, "warm": warm, "priming": prime},
            "warm_speedup": speedup(warm), "cold_speedup": speedup(cold),
            "samples": samples.iter().map(|s| json!({"mode":s.mode,"measured":s.measured,"priming":s.priming})).collect::<Vec<_>>(),
        })
    );
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    if !args.smoke {
        validate_durable_recording_process()?;
    }
    let size = Size::new(args.smoke);
    if let (Some(directory), Some(mode)) = (args.worker, args.mode) {
        println!(
            "{}",
            serde_json::to_string(&worker(&directory, size, mode).await?)?
        );
    } else {
        for &case in Case::value_variants() {
            if args.case.is_none_or(|requested| case == requested) {
                run(case, size, args.smoke).await?;
            }
        }
    }
    Ok(())
}
