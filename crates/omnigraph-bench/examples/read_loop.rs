//! One read repeated by `threads` concurrent readers against an existing graph,
//! printing one JSON line: allocator, peak RSS, throughput and latency
//! percentiles. It is the in-process loop behind the allocator measurements in
//! `crates/omnigraph-bench/allocator/README.md`, and links the allocator the shipped
//! binaries use (`--no-default-features` links the platform allocator).
//!
//! ```text
//! read_loop GRAPH QUERY.gq QUERY_NAME PARAMS_FILE REPS THREADS [LINGER_SECONDS]
//! ```
//!
//! `PARAMS_FILE` holds one integer per line, bound to `$p` in turn. With a
//! `LINGER_SECONDS`, the loop sleeps that long after the reads and prints a
//! second line with the resident memory then.

use std::sync::Arc;
use std::time::{Duration, Instant};

use omnigraph::Session;
use omnigraph::db::{Omnigraph, ReadTarget};
use omnigraph::settings::SessionSettings;
use omnigraph_compiler::ir::ParamMap;
use omnigraph_compiler::query::ast::Literal;

use omnigraph_allocator as _;

fn params(value: i64) -> ParamMap {
    let mut map = ParamMap::new();
    map.insert("p".to_string(), Literal::Integer(i128::from(value)));
    map
}

#[cfg(unix)]
fn peak_rss_mb() -> u64 {
    // SAFETY: `getrusage` fills a zeroed `rusage`.
    let usage = unsafe {
        let mut usage: libc::rusage = std::mem::zeroed();
        libc::getrusage(libc::RUSAGE_SELF, &mut usage);
        usage
    };
    // Linux reports kilobytes.
    usage.ru_maxrss as u64 / 1024
}

#[cfg(not(unix))]
fn peak_rss_mb() -> u64 {
    0
}

#[cfg(not(unix))]
fn resident_mb() -> Option<u64> {
    None
}

/// The resident set now, in MB: the second field of `/proc/self/statm` in pages.
#[cfg(unix)]
fn resident_mb() -> Option<u64> {
    let statm = std::fs::read_to_string("/proc/self/statm").ok()?;
    let pages: u64 = statm.split_whitespace().nth(1)?.parse().ok()?;
    // SAFETY: `sysconf` reads a constant.
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as u64;
    Some(pages * page / (1 << 20))
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    assert!(args.len() >= 7, "usage: see the file header");
    let database = Omnigraph::open(&args[1]).await.unwrap();
    let session = Arc::new(Session::from_defaults(
        Arc::new(database),
        SessionSettings::default(),
    ));
    let source = Arc::new(std::fs::read_to_string(&args[2]).unwrap());
    let name = Arc::new(args[3].clone());
    let values: Arc<Vec<i64>> = Arc::new(
        std::fs::read_to_string(&args[4])
            .unwrap()
            .lines()
            .filter(|line| !line.is_empty())
            .map(|line| line.parse().unwrap())
            .collect(),
    );
    let reps: usize = args[5].parse().unwrap();
    let threads: usize = args[6].parse().unwrap();
    let linger: Option<u64> = args.get(7).map(|seconds| seconds.parse().unwrap());
    for value in values.iter().take(50) {
        session
            .query(ReadTarget::branch("main"), &source, &name, &params(*value))
            .await
            .unwrap();
    }
    let wall = Instant::now();
    let mut readers = Vec::new();
    for thread in 0..threads {
        let (session, source, name, values) = (
            session.clone(),
            source.clone(),
            name.clone(),
            values.clone(),
        );
        readers.push(tokio::spawn(async move {
            let per_reader = reps / threads;
            let mut latencies = Vec::with_capacity(per_reader);
            for i in 0..per_reader {
                let value = values[(thread * per_reader + i) % values.len()];
                let started = Instant::now();
                session
                    .query(ReadTarget::branch("main"), &source, &name, &params(value))
                    .await
                    .unwrap();
                latencies.push(started.elapsed().as_micros() as u64);
            }
            latencies
        }));
    }
    let mut latencies = Vec::new();
    for reader in readers {
        latencies.extend(reader.await.unwrap());
    }
    let seconds = wall.elapsed().as_secs_f64();
    latencies.sort_unstable();
    let at = |q: f64| latencies[((latencies.len() as f64 * q) as usize).min(latencies.len() - 1)];
    println!(
        "{{\"allocator\":\"{}\",\"query\":\"{}\",\"threads\":{threads},\"n\":{},\"qps\":{:.0},\"p50_us\":{},\"p95_us\":{},\"p99_us\":{},\"peak_rss_mb\":{}}}",
        omnigraph_allocator::report(),
        name,
        latencies.len(),
        latencies.len() as f64 / seconds,
        at(0.5),
        at(0.95),
        at(0.99),
        peak_rss_mb()
    );
    if let Some(seconds) = linger {
        let burst = resident_mb();
        std::thread::sleep(Duration::from_secs(seconds));
        println!(
            "{{\"after_burst_resident_mb\":{},\"resident_mb_after_linger\":{},\"linger_seconds\":{seconds}}}",
            burst.unwrap_or(0),
            resident_mb().unwrap_or(0)
        );
    }
}
