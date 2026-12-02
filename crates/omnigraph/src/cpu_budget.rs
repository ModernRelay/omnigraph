//! The process CPU budget: the one place every thread pool is sized.
//!
//! A process has several pools that each size themselves to the core count:
//! the Tokio runtime, Lance's compute pool, Rayon's global pool, DataFusion's
//! scan partitions and Omnigraph's own fan-out widths. The `cpu_threads`
//! process setting is the single input; [`POOLS`] is the one table that says
//! what each pool is for a given value, and [`CpuBudget`] resolves, validates,
//! installs and reports it. It sizes pools and nothing else: how many
//! operations run at once is a separate setting, `compute_inflight_max`,
//! taken by the server's `workload` controller.
//!
//! # What it reuses from Lance (13.0.0)
//!
//! - Lance's compute runtime is already a process-wide, queueing pool for
//!   decode and index work (`lance-core/src/utils/tokio.rs`, `spawn_cpu`):
//!   this module sizes it, it builds no second one.
//! - Lance has no programmatic setter for it (`LANCE_CPU_THREADS` is a
//!   `LazyLock` read once), so [`install`] sets the variable, once, before any
//!   thread exists, and then reads the pool back: a pool that was fixed earlier
//!   with another size is [`CpuBudgetError::PoolFixed`], never ignored.
//! - Lance's own reservation (`LANCE_IO_CORE_RESERVATION`, `IO_CORE_RESERVATION`)
//!   is the cores it holds back from compute; the derivation subtracts that
//!   value and holds no constant of its own.
//! - Lance's scan fan-out (`target_partitions`, `batch_readahead`) takes the
//!   compute pool's size by itself (`lance/src/dataset/scanner.rs`), so the
//!   scan-partitions row has no knob and no formula ([`Derive::Follows`]).
//! - `LANCE_IO_THREADS` is **not derived**. It is the capacity of one scan's
//!   I/O queue (`lance-io/src/scheduler.rs`), concurrency against storage with a
//!   store-aware default (8 local, 64 cloud), not a core count. It stays
//!   Lance's own knob: validated here, reported, never overwritten.
//!
//! # The allowance
//!
//! With no `cpu_threads`, the allowance is `std::thread::available_parallelism`,
//! which honours the cgroup CPU quota and the affinity mask. Std rounds a
//! fractional quota down and the `num_cpus` Lance uses rounds it up, so on a
//! fractional quota the two counts differ by one; the sizes [`install`] reports
//! are read back from Lance and are always the ones in force. [`AllowanceSource`] says whether the host, a
//! container limit or the setting chose it. Nothing is changed or refused on
//! an unconfigured host: the pools keep their own defaults, which equal the
//! derivation of that allowance.
//!
//! # Validation and overrides
//!
//! Lance parses `LANCE_CPU_THREADS` and `LANCE_IO_CORE_RESERVATION` with a
//! panic, `LANCE_IO_THREADS` with `unwrap`, and Tokio panics on a bad
//! `TOKIO_WORKER_THREADS`. [`resolve`] validates every such variable first and
//! refuses with a typed [`SessionSettingsError::Environment`]. `cpu_threads` is
//! a ceiling: a pool variable may lower its pool and never raise it above.

use std::num::NonZeroUsize;
use std::sync::OnceLock;

use omnigraph_compiler::settings::{SessionSettingsError, SettingId};
use serde::Serialize;

/// The default width of an `optimize` run's table fan-out, one source for the
/// engine and for the budget that never raises it.
pub const DEFAULT_MAINTENANCE_WIDTH: usize = 8;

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
    /// Lance's own knob: validated and reported, never set from the budget.
    Own(&'static str),
    /// Lance sizes it from another pool by itself: no knob here.
    ByLance,
}

/// What the budget makes a pool.
#[derive(Debug, Clone, Copy)]
pub enum Derive {
    /// `f(cpu_threads, reserved_cores)`, with the cores Lance holds back.
    FromBudget(fn(usize, usize) -> usize),
    /// The size of another pool, which this one takes by itself.
    Follows(Pool),
    /// Not a function of the budget.
    Own,
}

/// One row of the derivation table.
#[derive(Debug)]
pub struct PoolSpec {
    pub pool: Pool,
    pub apply: Apply,
    /// A variable a user may already have set for this pool, validated and
    /// treated as a lowering override.
    pub variable: Option<&'static str>,
    /// The smallest value the variable may hold.
    pub variable_min: usize,
    /// The size the library takes from a value of the variable on this host:
    /// what to compare with the derived size. Rayon reads `0` as every
    /// available CPU, so `0` is the host's count and not zero.
    pub meaning: fn(usize, &Machine) -> usize,
    pub derive: Derive,
}

fn as_written(value: usize, _: &Machine) -> usize {
    value
}

fn zero_is_every_cpu(value: usize, machine: &Machine) -> usize {
    if value == 0 { machine.available } else { value }
}

fn load_width_default() -> usize {
    SettingId::StageWriteConcurrency
        .spec()
        .default
        .parse()
        .expect("invariant: the stage_write_concurrency default is an integer")
}

/// The derivation table: every pool, and what `cpu_threads` makes it.
pub const POOLS: &[PoolSpec] = &[
    PoolSpec {
        pool: Pool::TokioWorkers,
        apply: Apply::Runtime,
        variable: Some("TOKIO_WORKER_THREADS"),
        variable_min: 1,
        meaning: as_written,
        derive: Derive::FromBudget(|n, _| n),
    },
    PoolSpec {
        pool: Pool::LanceCpu,
        apply: Apply::Env("LANCE_CPU_THREADS"),
        variable: Some("LANCE_CPU_THREADS"),
        variable_min: 1,
        // Lance's own rule applied to the budget: its compute default is the
        // cores minus its reservation.
        meaning: as_written,
        derive: Derive::FromBudget(|n, reserved| n.saturating_sub(reserved).max(1)),
    },
    PoolSpec {
        pool: Pool::LanceIo,
        apply: Apply::Own("LANCE_IO_THREADS"),
        variable: Some("LANCE_IO_THREADS"),
        variable_min: 0,
        meaning: as_written,
        derive: Derive::Own,
    },
    PoolSpec {
        pool: Pool::Rayon,
        apply: Apply::Env("RAYON_NUM_THREADS"),
        variable: Some("RAYON_NUM_THREADS"),
        variable_min: 0,
        meaning: zero_is_every_cpu,
        derive: Derive::FromBudget(|n, _| n),
    },
    PoolSpec {
        pool: Pool::ScanPartitions,
        apply: Apply::ByLance,
        variable: None,
        variable_min: 0,
        meaning: as_written,
        derive: Derive::Follows(Pool::LanceCpu),
    },
    PoolSpec {
        pool: Pool::MaintenanceConcurrency,
        apply: Apply::Env("OMNIGRAPH_MAINTENANCE_CONCURRENCY"),
        variable: Some("OMNIGRAPH_MAINTENANCE_CONCURRENCY"),
        variable_min: 1,
        meaning: as_written,
        derive: Derive::FromBudget(|n, _| n.min(DEFAULT_MAINTENANCE_WIDTH)),
    },
    PoolSpec {
        pool: Pool::LoadConcurrency,
        // The `stage_write_concurrency` setting's own variable, read by
        // `settings::from_env` after this module has installed the budget.
        apply: Apply::Env("OMNIGRAPH_LOAD_CONCURRENCY"),
        variable: Some("OMNIGRAPH_LOAD_CONCURRENCY"),
        variable_min: 1,
        meaning: as_written,
        derive: Derive::FromBudget(|n, _| n.min(load_width_default())),
    },
];

/// Variables a pool reads and panics on, which are not pool sizes.
const GUARDED_VARIABLES: &[(&str, usize)] = &[("LANCE_IO_CORE_RESERVATION", 0)];

/// Where the allowance came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AllowanceSource {
    /// The `cpu_threads` setting.
    Configured,
    /// A container CPU limit or an affinity mask makes fewer CPUs available
    /// than the host has online.
    Container,
    /// Every online CPU of the host.
    Host,
}

/// The CPUs this process may use.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct Allowance {
    pub threads: usize,
    pub source: AllowanceSource,
}

/// What the host offers, read once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Machine {
    /// `std::thread::available_parallelism`: cgroup-quota and affinity aware.
    pub available: usize,
    /// CPUs the host has online.
    pub online: usize,
}

impl Machine {
    /// Read the host.
    pub fn detect() -> Self {
        let available = std::thread::available_parallelism().map_or(1, NonZeroUsize::get);
        let online = std::fs::read_to_string("/sys/devices/system/cpu/online")
            .ok()
            .and_then(|text| count_cpu_list(&text))
            .unwrap_or(available);
        Self { available, online }
    }
}

/// The number of CPUs in a kernel CPU list such as `0-3,8,10-11`.
fn count_cpu_list(text: &str) -> Option<usize> {
    let mut total = 0usize;
    for part in text.trim().split(',') {
        let (low, high) = match part.split_once('-') {
            Some((low, high)) => (
                low.trim().parse::<usize>().ok()?,
                high.trim().parse::<usize>().ok()?,
            ),
            None => {
                let one = part.trim().parse::<usize>().ok()?;
                (one, one)
            }
        };
        total += high.checked_sub(low)? + 1;
    }
    (total > 0).then_some(total)
}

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

/// The resolved budget.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CpuBudget {
    /// The `cpu_threads` setting; `None` is no budget.
    pub cpu_threads: Option<usize>,
    pub allowance: Allowance,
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

/// Resolve a budget from `cpu_threads`, a variable lookup and the host,
/// without touching the process environment.
///
/// # Errors
///
/// [`SessionSettingsError::Environment`] naming the variable, for a pool
/// variable that is not an integer in range, or that raises its pool above the
/// size `cpu_threads` derives.
pub fn resolve(
    cpu_threads: Option<NonZeroUsize>,
    lookup: &dyn Fn(&str) -> Option<String>,
    machine: Machine,
) -> Result<CpuBudget, SessionSettingsError> {
    for (variable, min) in GUARDED_VARIABLES {
        read_variable(lookup, variable, *min)?;
    }
    // A set reservation is already validated above; an unset one is Lance's
    // own default, which cannot panic.
    let reserved = match read_variable(lookup, "LANCE_IO_CORE_RESERVATION", 0)? {
        Some(value) => value,
        None => *lance_core::utils::tokio::IO_CORE_RESERVATION,
    };
    let budget = cpu_threads.map(NonZeroUsize::get);
    let allowance = match budget {
        Some(threads) => Allowance {
            threads,
            source: AllowanceSource::Configured,
        },
        None => Allowance {
            threads: machine.available,
            source: if machine.available < machine.online {
                AllowanceSource::Container
            } else {
                AllowanceSource::Host
            },
        },
    };
    let mut pools: Vec<EffectivePool> = Vec::with_capacity(POOLS.len());
    let mut set = Vec::new();
    for spec in POOLS {
        if let Derive::Follows(other) = spec.derive {
            // The pool takes another's size, which the table lists before it.
            let followed = pools
                .iter()
                .find(|entry| entry.pool == other)
                .expect("invariant: a followed pool is listed before its follower");
            pools.push(EffectivePool {
                pool: spec.pool,
                threads: followed.threads,
                source: followed.source,
            });
            continue;
        }
        // What the library takes from the variable's value, not its text.
        let user = match spec.variable {
            Some(variable) => read_variable(lookup, variable, spec.variable_min)?
                .map(|value| (value, (spec.meaning)(value, &machine))),
            None => None,
        };
        let derived = match (budget, spec.derive) {
            (Some(n), Derive::FromBudget(derive)) => Some(derive(n, reserved)),
            _ => None,
        };
        let (threads, source) = match (derived, user) {
            (Some(derived), Some((written, size))) => {
                if size > derived {
                    let meaning = if written == size {
                        format!("{written} exceeds {derived}")
                    } else {
                        format!("{written} means {size}, above {derived}")
                    };
                    return Err(refuse(
                        spec.variable
                            .expect("invariant: a user value has a variable"),
                        format!(
                            "{meaning}, the size `cpu_threads={}` gives this pool; \
                             unset it, lower it, or raise `cpu_threads`",
                            allowance.threads
                        ),
                    ));
                }
                (Some(size), PoolSource::Environment)
            }
            (Some(derived), None) => {
                if let Apply::Env(variable) = spec.apply {
                    set.push((variable, derived.to_string()));
                }
                (Some(derived), PoolSource::Budget)
            }
            (None, Some((_, size))) => (Some(size), PoolSource::Environment),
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
        allowance,
        pools,
        set,
    })
}

/// The cores one heavy maintenance step (an index build or a compaction) can
/// occupy at once: the larger of the Rayon pool and Lance's compute pool, which
/// is where a vector or HNSW build (Rayon) and a full-text or scalar build
/// (Lance compute and Tokio) run, and neither can be narrowed per call in the
/// pinned Lance. It is the installed budget's size, else the host's allowance,
/// and at least one. This is the weight of such a step in compute units.
pub fn heavy_step_cores() -> u32 {
    let cores = installed()
        .map(|budget| {
            [Pool::Rayon, Pool::LanceCpu]
                .into_iter()
                .filter_map(|pool| budget.threads(pool))
                .max()
                .unwrap_or(budget.allowance.threads)
        })
        .unwrap_or_else(|| Machine::detect().available);
    u32::try_from(cores.max(1)).unwrap_or(u32::MAX)
}

impl CpuBudget {
    /// A pool's effective size.
    pub fn threads(&self, pool: Pool) -> Option<usize> {
        self.pools
            .iter()
            .find(|entry| entry.pool == pool)
            .and_then(|entry| entry.threads)
    }

    /// The size this budget wants a pool to have, which [`install`] checks
    /// against the pool itself.
    fn wanted(&self, pool: Pool) -> Option<usize> {
        self.pools
            .iter()
            .find(|entry| entry.pool == pool && entry.source != PoolSource::Default)
            .and_then(|entry| entry.threads)
    }
}

/// Why a budget could not be installed.
#[derive(Debug, thiserror::Error)]
pub enum CpuBudgetError {
    /// A pool was initialised, by an earlier use or another setting, before
    /// the budget was installed, and cannot be resized.
    #[error(
        "the {pool:?} pool already has {actual} threads and cannot become {wanted}: \
         install the CPU budget before any use of Lance"
    )]
    PoolFixed {
        pool: Pool,
        wanted: usize,
        actual: usize,
    },
}

static INSTALLED: OnceLock<CpuBudget> = OnceLock::new();

/// The budget this process installed, or `None` before [`install`] (a test, or
/// an embedding host that did not install one).
pub fn installed() -> Option<&'static CpuBudget> {
    INSTALLED.get()
}

/// Install a resolved budget as this process's: set its derived variables,
/// check the pools took them, complete the sizes Lance and Tokio choose
/// themselves, and record it for [`installed`]. A second call returns the first
/// budget unchanged.
///
/// An embedding host calls this itself, before it starts a thread or touches
/// Lance; the process doors do it first in `main` through
/// `omnigraph_server::process_runtime`. The engine reads no setting.
///
/// # Errors
///
/// [`CpuBudgetError::PoolFixed`] when Lance's compute pool already exists with
/// another size.
///
/// # Safety
///
/// Writing the environment races any thread that reads it: call this before
/// the process starts a thread or a runtime.
pub unsafe fn install(mut budget: CpuBudget) -> Result<&'static CpuBudget, CpuBudgetError> {
    if INSTALLED.get().is_none() {
        for (variable, value) in &budget.set {
            // SAFETY: the caller guarantees no other thread exists yet.
            unsafe { std::env::set_var(variable, value) };
        }
        // Lance's compute pool is the truth for the pools that follow it.
        let lance_cpu = lance_core::utils::tokio::get_num_compute_intensive_cpus();
        if let Some(wanted) = budget.wanted(Pool::LanceCpu)
            && wanted != lance_cpu
        {
            return Err(CpuBudgetError::PoolFixed {
                pool: Pool::LanceCpu,
                wanted,
                actual: lance_cpu,
            });
        }
        for entry in &mut budget.pools {
            match entry.pool {
                Pool::LanceCpu | Pool::ScanPartitions => entry.threads = Some(lance_cpu),
                Pool::TokioWorkers if entry.threads.is_none() => {
                    entry.threads = Some(budget.allowance.threads);
                }
                _ => {}
            }
        }
        let _ = INSTALLED.set(budget);
    }
    Ok(INSTALLED.get().expect("invariant: set above or earlier"))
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
    /// A heavy step claims at least one core, and no more than the host or the
    /// budget's own pools give it.
    #[test]
    fn a_heavy_step_claims_between_one_core_and_the_host() {
        let cores = heavy_step_cores();
        assert!(cores >= 1);
        let host = Machine::detect();
        assert!(
            usize::try_from(cores).unwrap() <= host.available.max(host.online),
            "{cores} cores against {host:?}"
        );
    }

    use super::*;
    use std::collections::HashMap;

    const HOST: Machine = Machine {
        available: 8,
        online: 8,
    };

    fn none(_: &str) -> Option<String> {
        None
    }

    fn derived(cpu_threads: usize, reserved: usize) -> Vec<(Pool, Option<usize>)> {
        let mut sizes: Vec<(Pool, Option<usize>)> = Vec::new();
        for spec in POOLS {
            let size = match spec.derive {
                Derive::FromBudget(derive) => Some(derive(cpu_threads, reserved)),
                Derive::Own => None,
                // A follower has no formula: it is the size of its pool.
                Derive::Follows(other) => sizes.iter().find(|(pool, _)| *pool == other).unwrap().1,
            };
            sizes.push((spec.pool, size));
        }
        sizes
    }

    /// The derivation table as data: one row per budget, one column per pool in
    /// [`POOLS`] order: tokio, lance cpu, lance io (never derived), rayon, scan
    /// partitions (a follower: its pool's size), maintenance width, load
    /// width; Lance's reservation is 2.
    #[test]
    fn cpu_threads_derives_every_pool() {
        let rows: &[(usize, [Option<usize>; 7])] = &[
            (
                1,
                [Some(1), Some(1), None, Some(1), Some(1), Some(1), Some(1)],
            ),
            (
                2,
                [Some(2), Some(1), None, Some(2), Some(1), Some(2), Some(2)],
            ),
            (
                4,
                [Some(4), Some(2), None, Some(4), Some(2), Some(4), Some(4)],
            ),
            (
                8,
                [Some(8), Some(6), None, Some(8), Some(6), Some(8), Some(8)],
            ),
            (
                32,
                [
                    Some(32),
                    Some(30),
                    None,
                    Some(32),
                    Some(30),
                    Some(8),
                    Some(8),
                ],
            ),
            (
                1024,
                [
                    Some(1024),
                    Some(1022),
                    None,
                    Some(1024),
                    Some(1022),
                    Some(8),
                    Some(8),
                ],
            ),
        ];
        for (n, expected) in rows {
            let got: Vec<Option<usize>> =
                derived(*n, 2).into_iter().map(|(_, size)| size).collect();
            assert_eq!(&got, expected, "cpu_threads = {n}");
        }
    }

    /// The compute pool subtracts Lance's own reservation, whatever it is.
    #[test]
    fn the_compute_pool_subtracts_the_reservation_lance_holds() {
        for (reserved, expected) in [(0usize, 4usize), (1, 3), (2, 2), (3, 1), (9, 1)] {
            let value = reserved.to_string();
            let lookup = |name: &str| (name == "LANCE_IO_CORE_RESERVATION").then(|| value.clone());
            let budget = resolve(NonZeroUsize::new(4), &lookup, HOST).unwrap();
            assert_eq!(
                budget.threads(Pool::LanceCpu),
                Some(expected),
                "reserved {reserved}"
            );
            assert_eq!(budget.threads(Pool::ScanPartitions), Some(expected));
        }
    }

    #[test]
    fn every_pool_has_exactly_one_row() {
        let mut seen = std::collections::HashSet::new();
        for spec in POOLS {
            assert!(seen.insert(format!("{:?}", spec.pool)), "{:?}", spec.pool);
            if let Derive::Follows(other) = spec.derive {
                assert!(POOLS.iter().any(|row| row.pool == other));
            }
        }
    }

    #[test]
    fn a_budget_sets_every_derived_variable_and_leaves_io_alone() {
        let budget = resolve(NonZeroUsize::new(4), &none, HOST).unwrap();
        let mut set = budget.set.clone();
        set.sort();
        let names: Vec<_> = set.iter().map(|(name, _)| *name).collect();
        assert_eq!(
            names,
            [
                "LANCE_CPU_THREADS",
                "OMNIGRAPH_LOAD_CONCURRENCY",
                "OMNIGRAPH_MAINTENANCE_CONCURRENCY",
                "RAYON_NUM_THREADS",
            ]
        );
        assert!(
            !names.contains(&"LANCE_IO_THREADS"),
            "I/O width is not a core count"
        );
        assert_eq!(budget.threads(Pool::LanceIo), None);
        assert_eq!(
            budget.allowance,
            Allowance {
                threads: 4,
                source: AllowanceSource::Configured
            }
        );
    }

    #[test]
    fn no_budget_sets_nothing_and_admits_without_a_limit() {
        let budget = resolve(None, &none, HOST).unwrap();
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
    fn the_allowance_names_who_chose_it() {
        let host = Machine {
            available: 32,
            online: 32,
        };
        let limited = Machine {
            available: 4,
            online: 32,
        };
        assert_eq!(
            resolve(None, &none, host).unwrap().allowance,
            Allowance {
                threads: 32,
                source: AllowanceSource::Host
            }
        );
        assert_eq!(
            resolve(None, &none, limited).unwrap().allowance,
            Allowance {
                threads: 4,
                source: AllowanceSource::Container
            }
        );
        assert_eq!(
            resolve(NonZeroUsize::new(2), &none, limited)
                .unwrap()
                .allowance,
            Allowance {
                threads: 2,
                source: AllowanceSource::Configured
            }
        );
    }

    #[test]
    fn the_cpu_list_counts_the_online_cpus() {
        assert_eq!(count_cpu_list("0-31\n"), Some(32));
        assert_eq!(count_cpu_list("0-3,8,10-11"), Some(7));
        assert_eq!(count_cpu_list("0"), Some(1));
        assert_eq!(count_cpu_list("3-1"), None);
        assert_eq!(count_cpu_list("x"), None);
        assert_eq!(count_cpu_list(""), None);
    }

    /// On an unconfigured host the pools keep their own defaults, and those
    /// equal the derivation of the allowance: the claim that no budget changes
    /// nothing. Std rounds a fractional CPU quota down and the `num_cpus` Lance
    /// uses rounds it up, so Lance's count is the derivation of the allowance
    /// or of one more. Skipped when the environment already pins a pool.
    #[test]
    fn the_library_defaults_equal_the_derivation_of_the_allowance() {
        if ["LANCE_CPU_THREADS", "LANCE_IO_CORE_RESERVATION"]
            .iter()
            .any(|name| std::env::var_os(name).is_some())
        {
            return;
        }
        let machine = Machine::detect();
        let reserved = *lance_core::utils::tokio::IO_CORE_RESERVATION;
        let spec = POOLS
            .iter()
            .find(|spec| spec.pool == Pool::LanceCpu)
            .unwrap();
        let Derive::FromBudget(derive) = spec.derive else {
            unreachable!()
        };
        let lance = lance_core::utils::tokio::get_num_compute_intensive_cpus();
        assert!(
            lance == derive(machine.available, reserved)
                || lance == derive(machine.available + 1, reserved),
            "lance {lance}, allowance {}",
            machine.available
        );
    }

    /// A follower has no knob and no formula: it reports its pool's size, and
    /// its pool's source.
    #[test]
    fn a_follower_has_its_pools_size() {
        for budget in [None, NonZeroUsize::new(6)] {
            let resolved = resolve(budget, &none, HOST).unwrap();
            let scan = resolved
                .pools
                .iter()
                .find(|p| p.pool == Pool::ScanPartitions)
                .unwrap();
            let lance = resolved
                .pools
                .iter()
                .find(|p| p.pool == Pool::LanceCpu)
                .unwrap();
            assert_eq!((scan.threads, scan.source), (lance.threads, lance.source));
        }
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
                match resolve(budget, &lookup, HOST) {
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
    fn a_pool_variable_may_lower_a_pool_but_never_raise_it_above_the_budget() {
        let env: HashMap<&str, &str> = [("RAYON_NUM_THREADS", "3")].into();
        let lookup = |name: &str| env.get(name).map(|v| v.to_string());
        let lowered = resolve(NonZeroUsize::new(4), &lookup, HOST).unwrap();
        assert_eq!(lowered.threads(Pool::Rayon), Some(3));
        assert!(
            lowered
                .set
                .iter()
                .all(|(name, _)| *name != "RAYON_NUM_THREADS")
        );

        let env: HashMap<&str, &str> = [("RAYON_NUM_THREADS", "9")].into();
        let lookup = |name: &str| env.get(name).map(|v| v.to_string());
        match resolve(NonZeroUsize::new(4), &lookup, HOST) {
            Err(SessionSettingsError::Environment { variable, message }) => {
                assert_eq!(variable, "RAYON_NUM_THREADS");
                assert!(message.contains("cpu_threads=4"), "{message}");
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(
            resolve(None, &lookup, HOST).unwrap().threads(Pool::Rayon),
            Some(9)
        );
    }

    /// Lance's I/O width is concurrency against storage, not cores: a budget
    /// neither derives it nor refuses a value above the budget.
    #[test]
    fn the_io_width_is_lances_own_and_independent_of_the_budget() {
        let env: HashMap<&str, &str> = [("LANCE_IO_THREADS", "64")].into();
        let lookup = |name: &str| env.get(name).map(|v| v.to_string());
        let budget = resolve(NonZeroUsize::new(2), &lookup, HOST).unwrap();
        assert_eq!(budget.threads(Pool::LanceIo), Some(64));
        assert!(
            budget
                .set
                .iter()
                .all(|(name, _)| *name != "LANCE_IO_THREADS")
        );
    }

    #[test]
    fn the_runtime_is_built_from_the_derived_worker_count() {
        for n in [1, 3, 5] {
            let budget = resolve(NonZeroUsize::new(n), &none, HOST).unwrap();
            let workers = budget.threads(Pool::TokioWorkers).unwrap();
            let runtime = build_runtime(workers).unwrap();
            assert_eq!(runtime.metrics().num_workers(), n);
        }
    }
}
