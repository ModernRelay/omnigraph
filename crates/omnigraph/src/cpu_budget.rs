//! The process CPU budget: the one place every thread pool is sized.
//!
//! A process has several pools that each size themselves to the core count:
//! the Tokio runtime, Lance's compute and I/O pools, Rayon's global pool,
//! DataFusion's scan partitions and Omnigraph's own fan-out widths. The
//! `cpu_threads` process setting is the single input; [`POOLS`] is the one
//! table that says what each pool is for a given value, and [`CpuBudget`]
//! resolves, validates, installs and reports it.
//!
//! # How a size reaches a pool
//!
//! Each row of [`POOLS`] names its [`Apply`] mechanism, chosen by what the
//! pinned Lance 13.0.0 and Tokio offer:
//!
//! - [`Apply::Runtime`]: the Tokio runtime this module builds
//!   (`runtime`). Programmatic.
//! - [`Apply::Env`]: a variable the pool reads once at its first use. Lance's
//!   compute pool (`LANCE_CPU_THREADS`, a `LazyLock` in
//!   `lance-core/src/utils/tokio.rs`) has no programmatic setter, and
//!   `LANCE_IO_THREADS` (`lance-io/src/object_store.rs`, `io_parallelism`) is
//!   read on every call. Rayon's global pool and Omnigraph's own widths read
//!   theirs the same way. [`install`] is the only place that sets
//!   them, before the runtime exists, so no thread can read a half-written
//!   environment.
//! - [`Apply::Follows`]: no knob of its own. Lance's scanner sizes its
//!   DataFusion `target_partitions` from the Lance compute pool, and
//!   Omnigraph's ordered scans do the same, so the pool is the one number.
//!
//! # Validation
//!
//! Lance parses `LANCE_CPU_THREADS` with a panic, `LANCE_IO_THREADS` with
//! `unwrap`, and Tokio panics on a bad `TOKIO_WORKER_THREADS`. [`resolve`]
//! validates every such variable first and refuses with a typed
//! [`SessionSettingsError::Environment`], so a bad value never reaches a pool.
//!
//! # Overrides
//!
//! `cpu_threads` is a ceiling. A pool variable that is set may lower its pool
//! below the derived size and never raise it above: a larger value is refused
//! as ambiguous, not silently taken or silently overwritten.

use std::num::NonZeroUsize;
use std::sync::OnceLock;

use omnigraph_compiler::settings::SessionSettingsError;
use serde::Serialize;

/// Cores Lance holds back from its compute pool for I/O and control
/// (`LANCE_IO_CORE_RESERVATION`'s default in Lance 13.0.0).
pub const LANCE_RESERVED_CORES: usize = 2;
/// Lance's per-store I/O parallelism for a cloud store, the largest default.
pub const LANCE_IO_PARALLELISM_CAP: usize = 64;
/// The default width of Omnigraph's maintenance and load fan-outs.
pub const DEFAULT_FAN_OUT_WIDTH: usize = 8;

/// A pool, by what it does.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Pool {
    TokioWorkers,
    LanceCpu,
    LanceIo,
    Rayon,
    ScanPartitions,
    MaintenanceConcurrency,
    LoadConcurrency,
}

/// How a pool's size reaches it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Apply {
    /// The runtime this module builds.
    Runtime,
    /// The pool reads this variable at first use; [`install`] sets it.
    Env(&'static str),
    /// The pool takes the size of another.
    Follows(Pool),
}

/// One row of the derivation table.
#[derive(Debug)]
pub struct PoolSpec {
    pub pool: Pool,
    pub apply: Apply,
    /// A variable a user may already have set for this pool, validated and
    /// treated as a lowering override. For [`Apply::Env`] it is the variable
    /// itself; the Tokio row reads `TOKIO_WORKER_THREADS`.
    pub variable: Option<&'static str>,
    /// The smallest value the variable may hold.
    pub variable_min: usize,
    /// The pool size under a budget of `cpu_threads`.
    pub derive: fn(usize) -> usize,
}

/// The derivation table: every pool, and what `cpu_threads` makes it.
pub const POOLS: &[PoolSpec] = &[
    PoolSpec {
        pool: Pool::TokioWorkers,
        apply: Apply::Runtime,
        variable: Some("TOKIO_WORKER_THREADS"),
        variable_min: 1,
        derive: |n| n,
    },
    PoolSpec {
        pool: Pool::LanceCpu,
        apply: Apply::Env("LANCE_CPU_THREADS"),
        variable: Some("LANCE_CPU_THREADS"),
        variable_min: 1,
        // Lance's own rule, applied to the budget: hold back the cores its
        // I/O and control tasks use.
        derive: |n| n.saturating_sub(LANCE_RESERVED_CORES).max(1),
    },
    PoolSpec {
        pool: Pool::LanceIo,
        apply: Apply::Env("LANCE_IO_THREADS"),
        variable: Some("LANCE_IO_THREADS"),
        variable_min: 0,
        derive: |n| (2 * n).clamp(1, LANCE_IO_PARALLELISM_CAP),
    },
    PoolSpec {
        pool: Pool::Rayon,
        apply: Apply::Env("RAYON_NUM_THREADS"),
        variable: Some("RAYON_NUM_THREADS"),
        variable_min: 0,
        derive: |n| n,
    },
    PoolSpec {
        pool: Pool::ScanPartitions,
        apply: Apply::Follows(Pool::LanceCpu),
        variable: None,
        variable_min: 0,
        derive: |n| n.saturating_sub(LANCE_RESERVED_CORES).max(1),
    },
    PoolSpec {
        pool: Pool::MaintenanceConcurrency,
        apply: Apply::Env("OMNIGRAPH_MAINTENANCE_CONCURRENCY"),
        variable: Some("OMNIGRAPH_MAINTENANCE_CONCURRENCY"),
        variable_min: 1,
        derive: |n| n.min(DEFAULT_FAN_OUT_WIDTH),
    },
    PoolSpec {
        pool: Pool::LoadConcurrency,
        // The `stage_write_concurrency` setting's own variable, read by
        // `settings::from_env` after this module has installed the budget.
        apply: Apply::Env("OMNIGRAPH_LOAD_CONCURRENCY"),
        variable: Some("OMNIGRAPH_LOAD_CONCURRENCY"),
        variable_min: 1,
        derive: |n| n.min(DEFAULT_FAN_OUT_WIDTH),
    },
];

/// Variables a pool reads and panics on, which are not pool sizes.
const GUARDED_VARIABLES: &[(&str, usize)] = &[("LANCE_IO_CORE_RESERVATION", 0)];

/// Where a pool's effective size came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PoolSource {
    /// Derived from `cpu_threads`.
    Budget,
    /// A pool variable that lowers the derived size, or sets the pool when
    /// there is no budget.
    Environment,
    /// No budget and no variable: the library's own default.
    Default,
}

/// One pool's effective size.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct EffectivePool {
    pub pool: Pool,
    /// `None` is a size the library chooses per use (Lance's I/O width is 8
    /// for a local store and 64 for a cloud store) or that nothing reports.
    pub threads: Option<usize>,
    pub source: PoolSource,
}

/// The resolved budget: what `cpu_threads` is, every pool's effective size,
/// and the variables [`install`] sets.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CpuBudget {
    /// `None` is no budget (`cpu_threads = 0`).
    pub cpu_threads: Option<usize>,
    pub pools: Vec<EffectivePool>,
    #[serde(skip)]
    set: Vec<(&'static str, String)>,
}

fn refuse(variable: &'static str, message: String) -> SessionSettingsError {
    SessionSettingsError::Environment { variable, message }
}

fn read_variable(
    lookup: &dyn Fn(&str) -> Option<String>,
    variable: &'static str,
    min: usize,
) -> Result<Option<usize>, SessionSettingsError> {
    let Some(raw) = lookup(variable) else {
        return Ok(None);
    };
    let value: usize = raw.trim().parse().map_err(|_| {
        refuse(
            variable,
            format!("must be an integer of at least {min}, got `{raw}`"),
        )
    })?;
    if value < min {
        return Err(refuse(
            variable,
            format!("must be an integer of at least {min}, got `{raw}`"),
        ));
    }
    Ok(Some(value))
}

/// Resolve a budget from `cpu_threads` and a variable lookup, without
/// touching the process environment.
///
/// # Errors
///
/// [`SessionSettingsError::Environment`] naming the variable, for a pool
/// variable that is not an integer in range, or that raises its pool above the
/// size `cpu_threads` derives.
pub fn resolve(
    cpu_threads: Option<NonZeroUsize>,
    lookup: &dyn Fn(&str) -> Option<String>,
) -> Result<CpuBudget, SessionSettingsError> {
    for (variable, min) in GUARDED_VARIABLES {
        read_variable(lookup, variable, *min)?;
    }
    let budget = cpu_threads.map(NonZeroUsize::get);
    let mut pools = Vec::with_capacity(POOLS.len());
    let mut set = Vec::new();
    for spec in POOLS {
        let user = match spec.variable {
            Some(variable) => read_variable(lookup, variable, spec.variable_min)?,
            None => None,
        };
        let (threads, source) = match (budget, user) {
            (Some(n), Some(user)) => {
                let derived = (spec.derive)(n);
                if user > derived {
                    return Err(refuse(
                        spec.variable
                            .expect("invariant: a user value has a variable"),
                        format!(
                            "{user} exceeds {derived}, the size `cpu_threads={n}` gives this pool; \
                             unset it, lower it, or raise `cpu_threads`"
                        ),
                    ));
                }
                (Some(user), PoolSource::Environment)
            }
            (Some(n), None) => {
                let derived = (spec.derive)(n);
                if let Apply::Env(variable) = spec.apply {
                    set.push((variable, derived.to_string()));
                }
                (Some(derived), PoolSource::Budget)
            }
            (None, Some(user)) => (Some(user), PoolSource::Environment),
            (None, None) => (None, PoolSource::Default),
        };
        pools.push(EffectivePool {
            pool: spec.pool,
            threads,
            source,
        });
    }
    Ok(CpuBudget {
        cpu_threads: budget,
        pools,
        set,
    })
}

impl CpuBudget {
    /// A pool's effective size.
    pub fn threads(&self, pool: Pool) -> Option<usize> {
        self.pools
            .iter()
            .find(|entry| entry.pool == pool)
            .and_then(|entry| entry.threads)
    }

    /// Set every derived variable. The one place the process environment is
    /// written for a pool.
    ///
    /// # Safety
    ///
    /// As [`install`].
    unsafe fn install_variables(&self) {
        for (variable, value) in &self.set {
            // SAFETY: the caller guarantees no other thread exists yet.
            unsafe { std::env::set_var(variable, value) };
        }
    }
}

static INSTALLED: OnceLock<CpuBudget> = OnceLock::new();

/// The budget this process installed, or `None` before
/// `omnigraph_server::process_runtime` (an embedding host or a test).
pub fn installed() -> Option<&'static CpuBudget> {
    INSTALLED.get()
}

/// Install a resolved budget as this process's: set its derived variables,
/// complete the sizes Lance and Tokio choose themselves, and record it for
/// [`installed`]. A second call returns the first budget unchanged.
///
/// The process doors call this once, first in `main`, through
/// `omnigraph_server::process_runtime`; the engine itself reads no setting.
///
/// # Safety
///
/// Writing the environment races any thread that reads it: call this before
/// the process starts a thread or a runtime.
pub unsafe fn install(mut budget: CpuBudget) -> &'static CpuBudget {
    if INSTALLED.get().is_none() {
        // SAFETY: the caller guarantees no other thread exists yet.
        unsafe { budget.install_variables() };
        // Lance's compute pool is the truth for the pools that follow it.
        let lance_cpu = lance_core::utils::tokio::get_num_compute_intensive_cpus();
        for entry in &mut budget.pools {
            if matches!(entry.pool, Pool::LanceCpu | Pool::ScanPartitions) {
                entry.threads = Some(lance_cpu);
            }
        }
        let host = std::thread::available_parallelism().map_or(1, NonZeroUsize::get);
        if let Some(entry) = budget
            .pools
            .iter_mut()
            .find(|entry| entry.pool == Pool::TokioWorkers)
            && entry.threads.is_none()
        {
            entry.threads = Some(host);
        }
        let _ = INSTALLED.set(budget);
    }
    INSTALLED.get().expect("invariant: set above or earlier")
}

/// The Tokio runtime an installed budget sizes: the one runtime a process
/// door runs on.
///
/// # Errors
///
/// The OS could not start the runtime.
pub fn runtime(budget: &CpuBudget) -> std::io::Result<tokio::runtime::Runtime> {
    let workers = budget
        .threads(Pool::TokioWorkers)
        .expect("invariant: an installed budget resolves the runtime row");
    build_runtime(workers)
}

fn build_runtime(workers: usize) -> std::io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_all()
        .build()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn none(_: &str) -> Option<String> {
        None
    }

    fn sizes(cpu_threads: usize) -> Vec<(Pool, usize)> {
        POOLS
            .iter()
            .map(|spec| (spec.pool, (spec.derive)(cpu_threads)))
            .collect()
    }

    /// The derivation table as data: one row per budget, one column per pool,
    /// in [`POOLS`] order: tokio, lance cpu, lance io, rayon, scan partitions,
    /// maintenance width, load width.
    #[test]
    fn cpu_threads_derives_every_pool() {
        let rows: &[(usize, [usize; 7])] = &[
            (1, [1, 1, 2, 1, 1, 1, 1]),
            (2, [2, 1, 4, 2, 1, 2, 2]),
            (3, [3, 1, 6, 3, 1, 3, 3]),
            (4, [4, 2, 8, 4, 2, 4, 4]),
            (8, [8, 6, 16, 8, 6, 8, 8]),
            (32, [32, 30, 64, 32, 30, 8, 8]),
            (1024, [1024, 1022, 64, 1024, 1022, 8, 8]),
        ];
        for (n, expected) in rows {
            let got: Vec<usize> = sizes(*n).into_iter().map(|(_, size)| size).collect();
            assert_eq!(&got, expected, "cpu_threads = {n}");
        }
    }

    #[test]
    fn every_pool_has_exactly_one_row() {
        let mut seen = std::collections::HashSet::new();
        for spec in POOLS {
            assert!(seen.insert(format!("{:?}", spec.pool)), "{:?}", spec.pool);
        }
        for spec in POOLS {
            if let Apply::Follows(other) = spec.apply {
                assert!(POOLS.iter().any(|row| row.pool == other));
            }
        }
    }

    #[test]
    fn a_budget_sets_every_variable_pool_and_no_other() {
        let budget = resolve(NonZeroUsize::new(4), &none).unwrap();
        let mut set = budget.set.clone();
        set.sort();
        assert_eq!(
            set,
            vec![
                ("LANCE_CPU_THREADS", "2".to_string()),
                ("LANCE_IO_THREADS", "8".to_string()),
                ("OMNIGRAPH_LOAD_CONCURRENCY", "4".to_string()),
                ("OMNIGRAPH_MAINTENANCE_CONCURRENCY", "4".to_string()),
                ("RAYON_NUM_THREADS", "4".to_string()),
            ]
        );
        assert_eq!(budget.threads(Pool::TokioWorkers), Some(4));
        assert_eq!(budget.threads(Pool::ScanPartitions), Some(2));
    }

    #[test]
    fn no_budget_sets_nothing_and_keeps_library_defaults() {
        let budget = resolve(None, &none).unwrap();
        assert!(budget.set.is_empty());
        assert_eq!(budget.cpu_threads, None);
        assert!(
            budget
                .pools
                .iter()
                .all(|pool| pool.source == PoolSource::Default && pool.threads.is_none())
        );
    }

    #[test]
    fn an_invalid_pool_variable_is_refused_with_its_name_never_a_panic() {
        for (variable, value) in [
            ("LANCE_CPU_THREADS", "abc"),
            ("LANCE_CPU_THREADS", "0"),
            ("LANCE_IO_THREADS", "-1"),
            ("LANCE_IO_THREADS", "eight"),
            ("TOKIO_WORKER_THREADS", "0"),
            ("TOKIO_WORKER_THREADS", ""),
            ("RAYON_NUM_THREADS", "x"),
            ("OMNIGRAPH_MAINTENANCE_CONCURRENCY", "0"),
            ("LANCE_IO_CORE_RESERVATION", "two"),
        ] {
            for budget in [None, NonZeroUsize::new(4)] {
                let env: HashMap<&str, &str> = [(variable, value)].into();
                let lookup = |name: &str| env.get(name).map(|v| v.to_string());
                match resolve(budget, &lookup) {
                    Err(SessionSettingsError::Environment {
                        variable: named, ..
                    }) => {
                        assert_eq!(named, variable)
                    }
                    other => panic!("{variable}={value:?} budget {budget:?}: {other:?}"),
                }
            }
        }
    }

    #[test]
    fn the_runtime_is_built_from_the_derived_worker_count() {
        for n in [1, 3, 5] {
            let budget = resolve(NonZeroUsize::new(n), &none).unwrap();
            let workers = budget.threads(Pool::TokioWorkers).unwrap();
            let runtime = build_runtime(workers).unwrap();
            assert_eq!(runtime.metrics().num_workers(), n);
        }
    }

    #[test]
    fn a_pool_variable_may_lower_a_pool_but_never_raise_it_above_the_budget() {
        let env: HashMap<&str, &str> = [("LANCE_IO_THREADS", "3")].into();
        let lookup = |name: &str| env.get(name).map(|v| v.to_string());
        let lowered = resolve(NonZeroUsize::new(4), &lookup).unwrap();
        assert_eq!(lowered.threads(Pool::LanceIo), Some(3));
        assert!(
            lowered
                .set
                .iter()
                .all(|(name, _)| *name != "LANCE_IO_THREADS")
        );

        let env: HashMap<&str, &str> = [("LANCE_IO_THREADS", "9")].into();
        let lookup = |name: &str| env.get(name).map(|v| v.to_string());
        match resolve(NonZeroUsize::new(4), &lookup) {
            Err(SessionSettingsError::Environment { variable, message }) => {
                assert_eq!(variable, "LANCE_IO_THREADS");
                assert!(message.contains("cpu_threads=4"), "{message}");
            }
            other => panic!("{other:?}"),
        }
        // With no budget the same variable stands alone.
        assert_eq!(
            resolve(None, &lookup).unwrap().threads(Pool::LanceIo),
            Some(9)
        );
    }
}
