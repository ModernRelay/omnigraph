//! Which catalog implementation serves the graphs of this process: told to
//! the binary, never read from the store (the catalog writer RFC's selection
//! in the corpus job's second run). The GQT runner tells it from its
//! `graph_log` input before it opens a graph; a process nobody told is on the
//! chain, pays one atomic load per question and takes no lock. The module is
//! compiled only in a harness build, one with the crate's `dst` feature, and
//! in this crate's own tests: a release build has the chain alone and no
//! switch to ask.

use std::sync::atomic::{AtomicBool, Ordering};

/// A catalog implementation the graphs of a process are served by.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CatalogFormat {
    /// The first implementation: a branch's commits are its `__manifest` versions.
    #[default]
    Chain,
    /// The graph log: a branch's commits are entries under `__log/entries/`,
    /// its `__manifest` the anchor they stand on.
    Log,
}

/// Whether this process was told the log.
static LOG_CONFIGURED: AtomicBool = AtomicBool::new(false);

/// Tell the process the format of every graph it opens or creates: the GQT
/// runner's `graph_log` input, read before its first open.
pub fn configure_default(format: CatalogFormat) {
    LOG_CONFIGURED.store(format == CatalogFormat::Log, Ordering::Release);
}

/// The format this process was told.
fn configured_default() -> CatalogFormat {
    match LOG_CONFIGURED.load(Ordering::Acquire) {
        true => CatalogFormat::Log,
        false => CatalogFormat::Chain,
    }
}

/// The format of the graph at `root_uri`: the process's, which a unit test of
/// this crate overrides for the root it owns.
pub(crate) fn configured(root_uri: &str) -> CatalogFormat {
    #[cfg(test)]
    if let Some(format) = test_roots::configured(root_uri) {
        return format;
    }
    let _ = root_uri;
    configured_default()
}

/// [`configured`] for the graph a `__manifest` dataset belongs to.
pub(crate) fn configured_for(dataset: &lance::Dataset) -> CatalogFormat {
    #[cfg(test)]
    if let Some(format) =
        crate::layout::graph_root_of(dataset).and_then(|root| test_roots::configured(&root))
    {
        return format;
    }
    let _ = dataset;
    configured_default()
}

#[cfg(test)]
pub(crate) use test_roots::configure;

/// The roots this crate's unit tests configured for themselves: they run side
/// by side in one process, each on a root of its own, so a test of the log
/// chooses the log for its root alone.
#[cfg(test)]
mod test_roots {
    use std::collections::BTreeMap;
    use std::sync::{Mutex, MutexGuard, OnceLock};

    use super::CatalogFormat;

    fn roots() -> MutexGuard<'static, BTreeMap<String, CatalogFormat>> {
        static ROOTS: OnceLock<Mutex<BTreeMap<String, CatalogFormat>>> = OnceLock::new();
        ROOTS
            .get_or_init(Default::default)
            .lock()
            .expect("catalog format test roots lock poisoned")
    }

    /// Configure the format of the graph at `root_uri`, spelled as the opens spell it.
    pub(crate) fn configure(root_uri: &str, format: CatalogFormat) {
        roots().insert(root_uri.trim_end_matches('/').to_string(), format);
    }

    pub(super) fn configured(root_uri: &str) -> Option<CatalogFormat> {
        roots().get(root_uri.trim_end_matches('/')).copied()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_root_a_test_configured_wins_over_the_process_and_a_slash_does_not_matter() {
        assert_eq!(configured("memory://unconfigured"), CatalogFormat::Chain);
        configure("memory://logged/", CatalogFormat::Log);
        assert_eq!(configured("memory://logged"), CatalogFormat::Log);
        assert_eq!(configured("memory://unconfigured"), CatalogFormat::Chain);
        configure("memory://logged", CatalogFormat::Chain);
        assert_eq!(configured("memory://logged/"), CatalogFormat::Chain);
    }
}
