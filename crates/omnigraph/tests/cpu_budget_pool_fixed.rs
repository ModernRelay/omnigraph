//! A pool that Lance fixed before the budget was installed is refused, never
//! silently left at the wrong size: the embedder case. Its own process, since
//! Lance fixes its compute pool once per process. Issue 1608.

use std::num::NonZeroUsize;

use omnigraph::cpu_budget::{self, CpuBudgetError, Machine, Pool};

#[test]
fn a_pool_fixed_before_the_install_is_refused_with_both_sizes_issue_1608() {
    // First use of Lance: the pool takes whatever the environment says now.
    let fixed = lance_core::utils::tokio::get_num_compute_intensive_cpus();
    let reserved = *lance_core::utils::tokio::IO_CORE_RESERVATION;

    // A budget that derives a different compute pool size than the fixed one.
    let n = fixed + reserved + 1;
    let lookup = |name: &str| (name == "LANCE_IO_CORE_RESERVATION").then(|| reserved.to_string());
    let machine = Machine {
        available: n,
        online: n,
    };
    let budget = cpu_budget::resolve(NonZeroUsize::new(n), &lookup, machine).unwrap();
    assert_eq!(budget.threads(Pool::LanceCpu), Some(fixed + 1));

    // SAFETY: this process starts no thread of its own.
    match unsafe { cpu_budget::install(budget) } {
        Err(CpuBudgetError::PoolFixed {
            pool,
            wanted,
            actual,
        }) => {
            assert_eq!(pool, Pool::LanceCpu);
            assert_eq!((wanted, actual), (fixed + 1, fixed));
        }
        other => panic!("expected PoolFixed, got {other:?}"),
    }
    assert!(
        cpu_budget::installed().is_none(),
        "a refused budget is not recorded"
    );
}
