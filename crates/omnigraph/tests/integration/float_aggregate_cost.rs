//! Decision instrument for the exact float `sum` (the GQ 3 RFC, section 2):
//! wall time and the query pool's charge of a float `sum` over
//! `OMNIGRAPH_FLOAT_SUM_ROWS` rows (10,000,000 by default), ungrouped and
//! grouped into 10, 10,000 and 1,000,000 groups, and grouped into
//! 1,000,000 groups whose values (one `1e300` and nine `1e-300` each) force
//! every group's total out of its window into the long accumulator, each
//! read opening the graph cold.
//!
//! For each read it prints the median of three runs under an unbounded pool,
//! the pool's peak charge sampled every millisecond during one of them, and
//! the outcome under the default `query_memory_bytes` (150 MiB): answered,
//! answered after spilling, or refused. Run it in release:
//!
//! ```text
//! cargo test --release -p omnigraph-engine --test integration \
//!   float_aggregate_cost:: -- --ignored --nocapture
//! ```

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use omnigraph::db::{Omnigraph, ReadTarget};
use omnigraph::instrumentation::{
    QueryMemoryProbes, with_query_memory_limit, with_query_memory_probes,
};
use omnigraph::loader::{CsvLoadRequest, LoadMode};
use omnigraph::settings::{SettingId, SettingValue, Source};
use omnigraph::{ExternalBlobBase, ExternalBlobExecutionScope, ExternalBlobPolicy};
use omnigraph_compiler::ir::ParamMap;
use omnigraph_compiler::query::file::LoadTarget;

use crate::helpers::*;

const SCHEMA: &str =
    "node Row {\n    g10: I64\n    g10k: I64\n    g1m: I64\n    x: F64\n    xa: F64\n}\n";
const UNBOUNDED: u64 = 1 << 40;
const DEFAULT_POOL: u64 = 157_286_400;
const BATCH: usize = 1_000_000;

fn reads() -> Vec<(&'static str, String)> {
    let grouped = |column: &str| {
        format!("query q() {{ match {{ $r: Row }} return {{ $r.{column}, sum($r.x) as $s }} }}")
    };
    vec![
        (
            "ungrouped",
            "query q() { match { $r: Row } return { sum($r.x) as $s } }".to_string(),
        ),
        ("10 groups", grouped("g10")),
        ("10^4 groups", grouped("g10k")),
        ("10^6 groups", grouped("g1m")),
        (
            "10^6 promoted",
            "query q() { match { $r: Row } return { $r.g1m, sum($r.xa) as $s } }".to_string(),
        ),
    ]
}

/// The rows `start..end` as CSV lines: floats of every sign over thirteen
/// decades, so a sum in `F64` loses bits to its order.
fn batch(start: usize, end: usize) -> String {
    let mut out = String::with_capacity((end - start) * 48);
    let mut state = 0x9e37_79b9_7f4a_7c15_u64 ^ start as u64;
    for i in start..end {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        let mantissa = (state >> 11) as f64 / (1_u64 << 53) as f64 - 0.5;
        let x = mantissa * 10_f64.powi((state % 13) as i32 - 6);
        out.push_str(&format!(
            "{},{},{},{x:e},{}\n",
            i % 10,
            i % 10_000,
            i % 1_000_000,
            if i < 1_000_000 { "1e300" } else { "1e-300" }
        ));
    }
    out
}

/// One cold read under `limit`, with the pool's peak charge sampled while
/// it runs: its rows, or the refusal, and the time and peak.
async fn run(
    uri: &str,
    query: &str,
    limit: u64,
) -> (Result<usize, String>, Duration, usize, usize) {
    let db = session(Omnigraph::open(uri).await.unwrap());
    let probes = QueryMemoryProbes::default();
    let peak = Arc::new(AtomicUsize::new(0));
    let done = Arc::new(AtomicBool::new(false));
    let sampler = {
        let (probes, peak, done) = (probes.clone(), Arc::clone(&peak), Arc::clone(&done));
        std::thread::spawn(move || {
            while !done.load(Ordering::Relaxed) {
                peak.fetch_max(probes.reserved_bytes(), Ordering::Relaxed);
                std::thread::sleep(Duration::from_millis(1));
            }
        })
    };
    let started = Instant::now();
    let outcome = with_query_memory_probes(
        probes.clone(),
        with_query_memory_limit(
            limit,
            db.query(ReadTarget::branch("main"), query, "q", &ParamMap::new()),
        ),
    )
    .await
    .map(|result| result.num_rows())
    .map_err(|error| error.to_string());
    let elapsed = started.elapsed();
    done.store(true, Ordering::Relaxed);
    sampler.join().unwrap();
    let spills = probes
        .execution_metrics()
        .iter()
        .map(|metrics| metrics.spill_count)
        .sum();
    (outcome, elapsed, peak.load(Ordering::Relaxed), spills)
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "instrument: wall time and query-pool peak of a float sum, ungrouped and at 10, 10^4 and 10^6 groups over 10^7 rows (OMNIGRAPH_FLOAT_SUM_ROWS)"]
async fn float_sum_time_and_pool_peak() {
    let rows: usize = std::env::var("OMNIGRAPH_FLOAT_SUM_ROWS")
        .ok()
        .and_then(|rows| rows.parse().ok())
        .unwrap_or(10_000_000);
    let source = tempfile::tempdir().unwrap();
    let csv = source.path().join("rows.csv");
    {
        use std::io::Write;
        let mut file = std::io::BufWriter::new(std::fs::File::create(&csv).unwrap());
        file.write_all(b"g10,g10k,g1m,x,xa\n").unwrap();
        for start in (0..rows).step_by(BATCH) {
            file.write_all(batch(start, (start + BATCH).min(rows)).as_bytes())
                .unwrap();
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let policy = ExternalBlobPolicy::allow(vec![
        ExternalBlobBase::new(
            url::Url::from_directory_path(source.path()).unwrap(),
            ExternalBlobExecutionScope::EmbeddedOnly,
        )
        .unwrap(),
    ])
    .unwrap();
    let mut db = session(
        Omnigraph::init(&uri, SCHEMA)
            .await
            .unwrap()
            .with_external_blob_policy(policy)
            .unwrap(),
    );
    // The load reads the whole source in one statement; each read below
    // opens its own session with the default settings.
    db.set(
        SettingId::LoadSourceMaxBytes,
        &SettingValue::Integer(1 << 32),
        Source::File,
    )
    .unwrap();
    db.set(
        SettingId::QueryMemoryBytes,
        &SettingValue::Integer(1 << 34),
        Source::File,
    )
    .unwrap();
    let loading = Instant::now();
    let request = CsvLoadRequest {
        source: format!("file://{}", csv.display()),
        target: LoadTarget::Node("Row".into()),
        mode: LoadMode::Overwrite,
        delimiter: b',',
        header: true,
        columns: None,
    };
    db.load_csv_as_with_receipt("main", &request, None)
        .await
        .unwrap();
    println!("loaded {rows} rows in {:.1?}", loading.elapsed());
    for (label, query) in reads() {
        let mut times = Vec::new();
        let mut peak = 0;
        for _ in 0..3 {
            let (outcome, elapsed, sampled, _) = run(&uri, &query, UNBOUNDED).await;
            outcome.unwrap();
            times.push(elapsed);
            peak = peak.max(sampled);
        }
        times.sort();
        let (bounded, bounded_time, _, spills) = run(&uri, &query, DEFAULT_POOL).await;
        let at_default = match bounded {
            Ok(_) if spills > 0 => format!("answered after {spills} spills in {bounded_time:.2?}"),
            Ok(_) => format!("answered in {bounded_time:.2?}"),
            Err(error) => format!("refused: {error}"),
        };
        println!(
            "{label:>12}: median {:.2?} ({:.1} M rows/s), pool peak {:.1} MiB; under 150 MiB {at_default}",
            times[1],
            rows as f64 / times[1].as_secs_f64() / 1e6,
            peak as f64 / (1 << 20) as f64,
        );
    }
}
