//! The server sizes its pools from the `cpu_threads` process setting
//! (`omnigraph::cpu_budget`, the table the CLI uses too) and reports them.
//! Issue 1608.

use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::process::Command;

use omnigraph::cpu_budget::{Machine, Pool, resolve};
use omnigraph_api_types::CpuBudgetOutput;

const POOL_VARIABLES: [&str; 8] = [
    "OMNIGRAPH_CPU_THREADS",
    "TOKIO_WORKER_THREADS",
    "LANCE_CPU_THREADS",
    "LANCE_IO_THREADS",
    "LANCE_IO_CORE_RESERVATION",
    "RAYON_NUM_THREADS",
    "OMNIGRAPH_MAINTENANCE_CONCURRENCY",
    "OMNIGRAPH_LOAD_CONCURRENCY",
];

fn server() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_omnigraph-server"));
    for variable in POOL_VARIABLES {
        command.env_remove(variable);
    }
    command
}

// A bad value refuses startup, naming the variable, before any pool starts and
// before the cluster is read; it never panics inside Lance or Tokio.
#[test]
fn a_bad_pool_value_refuses_startup_naming_it_issue_1608() {
    for (variable, value) in [
        ("OMNIGRAPH_CPU_THREADS", "many"),
        ("LANCE_IO_THREADS", "eight"),
        ("LANCE_CPU_THREADS", "0"),
        ("TOKIO_WORKER_THREADS", "0"),
    ] {
        let output = server()
            .args(["--cluster", "/nonexistent"])
            .env(variable, value)
            .output()
            .unwrap();
        assert!(!output.status.success(), "{variable}={value}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(variable), "{variable}={value}: {stderr}");
        assert!(!stderr.contains("panicked"), "{variable}={value}: {stderr}");
    }
}

// `/readyz` carries the engine's report as `CpuBudgetOutput`: the shapes agree,
// so the conversion in the handler cannot silently drop a field.
#[test]
fn the_readiness_report_carries_the_allowance_permits_and_every_pool_issue_1608() {
    let none = |_: &str| None::<String>;
    let machine = Machine {
        available: 8,
        online: 8,
    };
    let budget = resolve(NonZeroUsize::new(4), &none, machine).unwrap();
    let output = CpuBudgetOutput::from_report(&budget).expect("the shapes agree");
    assert_eq!(output.cpu_threads, Some(4));
    assert_eq!(output.compute_permits, Some(4));
    assert_eq!(output.allowance.threads, 4);
    assert_eq!(output.allowance.source, "configured");
    let by_pool: HashMap<_, _> = output
        .pools
        .iter()
        .map(|pool| (pool.pool.as_str(), pool.threads))
        .collect();
    assert_eq!(
        by_pool["tokio_workers"],
        budget.threads(Pool::TokioWorkers).map(|n| n as u64)
    );
    assert_eq!(by_pool["lance_cpu"], Some(2));
    assert_eq!(by_pool["lance_io"], None, "the I/O width is Lance's own");
    assert_eq!(output.pools.len(), 7);

    let unbudgeted = CpuBudgetOutput::from_report(&resolve(None, &none, machine).unwrap()).unwrap();
    assert_eq!(
        (unbudgeted.cpu_threads, unbudgeted.compute_permits),
        (None, None)
    );
    assert_eq!(unbudgeted.allowance.source, "host");
}
