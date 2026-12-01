//! `cpu_budget::install` in its own process: it writes the environment the
//! pools read at first use and sizes the runtime, which no shared test process
//! may do. Issue 1608.

use std::num::NonZeroUsize;

use omnigraph::cpu_budget::{self, Machine, Pool, PoolSource};

#[test]
fn install_sizes_the_pools_lance_and_tokio_read_and_the_runtime_issue_1608() {
    let lookup = |name: &str| std::env::var(name).ok();
    let budget = cpu_budget::resolve(NonZeroUsize::new(3), &lookup, Machine::detect()).unwrap();
    let lance_cpu = budget.threads(Pool::LanceCpu).unwrap();
    // SAFETY: this process starts no thread of its own and reads no pool
    // before this call; the test harness thread is idle.
    let installed = unsafe { cpu_budget::install(budget) }.unwrap();

    // Lance read the variable at its first use, after the install.
    assert_eq!(
        lance_core::utils::tokio::get_num_compute_intensive_cpus(),
        lance_cpu
    );
    assert_eq!(
        std::env::var("LANCE_CPU_THREADS").unwrap(),
        lance_cpu.to_string()
    );
    assert_eq!(std::env::var("RAYON_NUM_THREADS").unwrap(), "3");
    assert!(
        std::env::var_os("LANCE_IO_THREADS").is_none(),
        "the I/O width is never derived from the budget"
    );

    // The installed budget is the process's, reported once and for all.
    assert!(std::ptr::eq(cpu_budget::installed().unwrap(), installed));
    assert_eq!(installed.compute_permits, Some(3));
    assert_eq!(installed.threads(Pool::TokioWorkers), Some(3));
    assert!(
        installed
            .pools
            .iter()
            .filter(|pool| pool.pool != Pool::LanceIo)
            .all(|pool| pool.source == PoolSource::Budget)
    );

    // The runtime is built from the same table.
    let runtime = cpu_budget::runtime(installed).unwrap();
    assert_eq!(runtime.metrics().num_workers(), 3);

    // A second install changes nothing and returns the first budget. A larger
    // budget resolves: the variables the first install wrote (3) are below it.
    let other = cpu_budget::resolve(NonZeroUsize::new(9), &lookup, Machine::detect()).unwrap();
    // SAFETY: as above; the second call writes nothing.
    let again = unsafe { cpu_budget::install(other) }.unwrap();
    assert!(std::ptr::eq(again, installed));
}
