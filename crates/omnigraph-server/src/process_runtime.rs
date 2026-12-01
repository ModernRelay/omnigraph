//! The process door's one start-up step: read `cpu_threads`, size every pool
//! from it and build the runtime. `omnigraph-server` and the CLI call
//! [`init`] first in `main`; the derivation table is `omnigraph::cpu_budget`.

use std::num::NonZeroUsize;

use omnigraph::settings::SessionSettingsError;

/// Why a process could not start its runtime.
#[derive(Debug, thiserror::Error)]
pub enum ProcessRuntimeError {
    #[error(transparent)]
    Settings(#[from] SessionSettingsError),
    #[error(transparent)]
    Budget(#[from] omnigraph::cpu_budget::CpuBudgetError),
    #[error("could not start the Tokio runtime: {0}")]
    Runtime(#[from] std::io::Error),
}

/// Read `cpu_threads` from the environment, validate every pool variable,
/// install the derived sizes and build the Tokio runtime from them.
///
/// Call it first in `main`, before any thread exists: it writes the
/// environment the Lance and Rayon pools read at first use. Calling it again
/// returns a runtime sized by the first call's budget.
///
/// # Errors
///
/// A refused setting or pool variable naming it, or a runtime the OS could not
/// start.
pub fn init() -> Result<tokio::runtime::Runtime, ProcessRuntimeError> {
    let (settings, _) = omnigraph::settings::from_env()?;
    let cpu_threads: Option<NonZeroUsize> = settings.cpu_threads();
    let budget = omnigraph::cpu_budget::resolve(
        cpu_threads,
        &|name| std::env::var(name).ok(),
        omnigraph::cpu_budget::Machine::detect(),
    )?;
    // SAFETY: the contract of this function is that it runs first in `main`.
    let budget = unsafe { omnigraph::cpu_budget::install(budget)? };
    Ok(omnigraph::cpu_budget::runtime(budget)?)
}
