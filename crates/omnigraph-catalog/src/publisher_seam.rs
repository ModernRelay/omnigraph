//! The publisher seam: where a `dst` build may decorate the publisher a
//! coordinator is about to hold (RFC "Infrastructure for specialized storage
//! formats: the catalog writer", §The publisher seam). Nothing is installed in
//! a build without the `dst` feature, which has no installer.

use std::sync::Arc;

use crate::publisher::ManifestBatchPublisher;

/// The arguments the select place chose its publisher from. A decoration that
/// writes under the root, or that builds a publisher of its own, starts here.
#[cfg(feature = "dst")]
pub struct PublisherSite<'a> {
    pub root_uri: &'a str,
    pub active_branch: Option<&'a str>,
    pub native: Option<&'a str>,
    pub control_session: &'a Arc<lance::session::Session>,
    pub admission: Option<u64>,
}

/// What the publisher seam holds: a decorator over the publisher a
/// coordinator is about to hold. Handed its own kind as `base`, a decorator
/// returns it unchanged.
#[cfg(feature = "dst")]
pub trait DecoratePublisher: omnigraph_seams::Behavior + Send + Sync {
    fn wrap(
        &self,
        base: Arc<dyn ManifestBatchPublisher>,
        site: &PublisherSite<'_>,
    ) -> Arc<dyn ManifestBatchPublisher>;
}

/// The publisher seam, consulted at the one place a coordinator's publisher
/// is chosen, so every publisher of a process is decorated or none is.
#[cfg(feature = "dst")]
pub static PUBLISHER: omnigraph_seams::Seam<
    dyn DecoratePublisher,
    omnigraph_seams::Global<dyn DecoratePublisher>,
> = omnigraph_seams::Seam::new(
    "publisher",
    omnigraph_seams::Op::Unreachable,
    omnigraph_seams::Global::new(),
);

/// Apply the installed publisher decoration, or return `base` unchanged.
#[cfg(feature = "dst")]
pub(crate) fn decorate(
    base: Arc<dyn ManifestBatchPublisher>,
    root_uri: &str,
    active_branch: Option<&str>,
    native: Option<&str>,
    control_session: &Arc<lance::session::Session>,
    admission: Option<u64>,
) -> Arc<dyn ManifestBatchPublisher> {
    let site = PublisherSite {
        root_uri,
        active_branch,
        native,
        control_session,
        admission,
    };
    match PUBLISHER.with(|decorator| decorator.wrap(Arc::clone(&base), &site)) {
        Some(wrapped) => wrapped,
        None => base,
    }
}

/// Without the `dst` feature no decoration authority exists.
#[cfg(not(feature = "dst"))]
#[inline(always)]
pub(crate) fn decorate(
    base: Arc<dyn ManifestBatchPublisher>,
    _root_uri: &str,
    _active_branch: Option<&str>,
    _native: Option<&str>,
    _control_session: &Arc<lance::session::Session>,
    _admission: Option<u64>,
) -> Arc<dyn ManifestBatchPublisher> {
    base
}
