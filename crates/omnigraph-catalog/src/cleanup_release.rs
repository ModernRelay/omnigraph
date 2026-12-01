//! A cleanup release is a control fact in the version file of main's
//! `__manifest`. Preparation keeps the predecessor in force while merge
//! pins are inventoried. Only completion advances the retention decision.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Write};

use lance::Dataset;
use serde::{Deserialize, Serialize};

use crate::commit_graph::GraphCommit;
use crate::error::{OmniError, Result};
use crate::migrations::CLEANUP_RELEASE_STAMP;
use crate::publisher::{ManifestBatchPublisher, RowIntent};
use crate::{GraphLineageRow, MAIN_BRANCH_HEAD_KEY};

/// The maximum serialized release, including both sides of a preparation.
/// One bounded config entry travels with each subsequent manifest version.
pub const MAX_CLEANUP_RELEASE_BYTES: usize = 1024 * 1024;
pub(crate) const RELEASE_KEY: &str = "omnigraph.cleanup_release";

/// The producing native branch lifetime and its exact graph-content publication.
/// Control-only versions of the same head have the same coordinate here.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReleaseSnapshot {
    pub native: String,
    pub commit: String,
    pub version: u64,
}

impl ReleaseSnapshot {
    /// Canonical content at an already pinned native version, including a
    /// fork that still carries its parent's head or a control-only successor.
    pub async fn from_dataset(dataset: &Dataset) -> Result<Self> {
        Self::from_lineage(
            &crate::state::read_manifest_rows_projected(dataset)
                .await?
                .head,
        )
    }
    pub fn from_lineage(row: &GraphLineageRow) -> Result<Self> {
        Self::published(
            row.graph_branch.as_deref(),
            row.native_branch.as_deref(),
            &row.graph_commit_id,
            row.graph_manifest_version,
        )
    }

    pub fn from_commit(commit: &GraphCommit) -> Result<Self> {
        if !commit.kind.is_published() {
            return Err(OmniError::manifest_conflict(
                "a cleanup release names only published graph commits",
            ));
        }
        Self::published(
            commit.graph_branch.as_deref(),
            commit.native_branch.as_deref(),
            &commit.graph_commit_id,
            commit.graph_manifest_version,
        )
    }

    fn published(
        logical: Option<&str>,
        native: Option<&str>,
        commit: &str,
        version: u64,
    ) -> Result<Self> {
        let native = native.unwrap_or(MAIN_BRANCH_HEAD_KEY);
        if crate::branch_names::logical_branch_name(native)
            != logical.unwrap_or(MAIN_BRANCH_HEAD_KEY)
        {
            return Err(OmniError::manifest_conflict(
                "a graph commit's native origin does not match its branch",
            ));
        }
        let snapshot = Self {
            native: native.to_owned(),
            commit: commit.to_owned(),
            version,
        };
        snapshot.validate()?;
        Ok(snapshot)
    }

    /// The exact native Lance version carrying this content publication.
    pub fn physical_version(&self) -> lance::dataset::refs::Ref {
        lance::dataset::refs::Ref::Version(
            (self.native != MAIN_BRANCH_HEAD_KEY).then(|| self.native.clone()),
            Some(self.version),
        )
    }

    fn validate(&self) -> Result<()> {
        if self.commit.is_empty()
            || self.version == 0
            || (self.native != MAIN_BRANCH_HEAD_KEY
                && lance::dataset::refs::check_valid_branch(&self.native).is_err())
        {
            return Err(OmniError::manifest_conflict(format!(
                "invalid snapshot in cleanup release: native={:?}, commit={:?}, version={}",
                self.native, self.commit, self.version
            )));
        }
        Ok(())
    }
}

/// Floors apply within a single native lifetime. Exact fork and merge bases
/// survive below a floor. A newly created lifetime has no floor yet; retirement
/// is permanent even after cleanup drops its branch row.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReleaseRoots {
    pub floors: BTreeMap<String, ReleaseSnapshot>,
    pub bases: BTreeSet<ReleaseSnapshot>,
    pub retired: BTreeSet<String>,
}

impl ReleaseRoots {
    pub fn independently_retains(&self, at: &ReleaseSnapshot) -> bool {
        self.bases.contains(at)
            || (!self.retired.contains(&at.native)
                && self
                    .floors
                    .get(&at.native)
                    .is_none_or(|floor| at.version > floor.version || at == floor))
    }

    fn validate(&self) -> Result<()> {
        for (native, floor) in &self.floors {
            if native != &floor.native || self.retired.contains(native) {
                return Err(OmniError::manifest_conflict(
                    "invalid lifetime for a cleanup release floor",
                ));
            }
            floor.validate()?;
        }
        for base in &self.bases {
            base.validate()?;
        }
        for native in &self.retired {
            if native == MAIN_BRANCH_HEAD_KEY
                || lance::dataset::refs::check_valid_branch(native).is_err()
            {
                return Err(OmniError::manifest_conflict(
                    "invalid retired lifetime in cleanup release",
                ));
            }
        }
        Ok(())
    }

    fn advance_from(&mut self, previous: &Self) -> Result<()> {
        // A less aggressive cleanup policy cannot re-admit released history.
        self.retired.extend(previous.retired.iter().cloned());
        self.floors
            .retain(|native, _| !self.retired.contains(native));
        for (native, old) in &previous.floors {
            if self.retired.contains(native) {
                continue;
            }
            let floor = self
                .floors
                .entry(native.clone())
                .or_insert_with(|| old.clone());
            if floor.version == old.version && floor != old {
                return Err(OmniError::manifest_conflict(
                    "cleanup floors disagree on a commit at the same native version",
                ));
            }
            if floor.version < old.version {
                floor.clone_from(old);
            }
        }
        for base in &self.bases {
            if !previous.independently_retains(base) {
                return Err(OmniError::SnapshotReleased {
                    graph_commit_id: base.commit.clone(),
                });
            }
        }
        self.validate()
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReleaseDecision {
    pub roots: ReleaseRoots,
    /// Exact native merge-input tag (including nonce and target witness) to
    /// its canonical input. These exceptions grant no other reader a fork.
    pub pins: BTreeMap<String, ReleaseSnapshot>,
}

impl ReleaseDecision {
    pub fn independently_retains(&self, at: &ReleaseSnapshot) -> bool {
        self.roots.independently_retains(at)
    }
    pub fn permits_pin(&self, at: &ReleaseSnapshot, name: &str) -> bool {
        self.independently_retains(at) || self.pins.get(name) == Some(at)
    }
    /// Check the publishing coordinate a native merge-input pin records before
    /// opening its files. A possible match still requires checking its commit.
    pub fn may_retain_pin_at(&self, native: &str, version: u64, name: &str) -> bool {
        (!self.roots.retired.contains(native)
            && self
                .roots
                .floors
                .get(native)
                .is_none_or(|floor| version >= floor.version))
            || self
                .roots
                .bases
                .iter()
                .any(|base| base.native == native && base.version == version)
            || self
                .pins
                .get(name)
                .is_some_and(|at| at.native == native && at.version == version)
    }
}

/// The same floors can be proposed by two different inventories, for example
/// when a newly created branch inherits an existing fork point.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReleasePreparation {
    roots: ReleaseRoots,
    live: BTreeSet<String>,
}

impl ReleasePreparation {
    fn validate(&self) -> Result<()> {
        self.roots.validate()?;
        if self.live.iter().any(|native| {
            self.roots.retired.contains(native)
                || (native != MAIN_BRANCH_HEAD_KEY
                    && lance::dataset::refs::check_valid_branch(native).is_err())
        }) {
            return Err(OmniError::manifest_conflict(
                "invalid live lifetime in cleanup preparation",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CleanupRelease {
    /// One identity per preparation, retained by its completion.
    id: Option<String>,
    pub completed: Option<ReleaseDecision>,
    pub preparing: Option<ReleasePreparation>,
}

impl CleanupRelease {
    /// Decode the supplied version of main. An absent entry on a fresh graph
    /// is the initial decision with no reclaimed history.
    pub fn read(main: &Dataset) -> Result<Self> {
        if main.manifest().branch.is_some() {
            return Err(OmniError::manifest_internal(
                "a cleanup release must be read from main",
            ));
        }
        let Some(raw) = main.manifest().config.get(RELEASE_KEY) else {
            return Ok(Self::default());
        };
        Self::require_stamp(crate::migrations::guard_stamp(main)?)?;
        if raw.len() > MAX_CLEANUP_RELEASE_BYTES {
            return Err(too_large(raw.len()));
        }
        let release: Self = serde_json::from_str(raw).map_err(|error| {
            OmniError::manifest_conflict(format!("invalid cleanup release: {error}"))
        })?;
        release.identity()?;
        if release.completed.is_none() && release.preparing.is_none() {
            return Err(OmniError::manifest_conflict(
                "cleanup release has no decision",
            ));
        }
        if let Some(completed) = &release.completed {
            completed.roots.validate()?;
            validate_pins(&completed.pins)?;
        }
        if let Some(proposed) = &release.preparing {
            proposed.validate()?;
            if let Some(previous) = &release.completed {
                let mut advanced = proposed.roots.clone();
                advanced.advance_from(&previous.roots)?;
                if advanced != proposed.roots {
                    return Err(OmniError::manifest_conflict(
                        "cleanup preparation regresses the completed release",
                    ));
                }
            }
        }
        // There is one canonical encoding. In particular a duplicate map key
        // must not silently discard a retained root during serde decoding.
        if release.encode()? != *raw {
            return Err(OmniError::manifest_conflict("noncanonical cleanup release"));
        }
        Ok(release)
    }

    pub(crate) fn require_stamp(stamp: u32) -> Result<()> {
        if stamp < CLEANUP_RELEASE_STAMP {
            return Err(OmniError::manifest(format!(
                "durable cleanup releases require a fresh graph at format v{CLEANUP_RELEASE_STAMP}; this graph is v{stamp}"
            )));
        }
        Ok(())
    }

    pub fn completed_retains(&self, at: &ReleaseSnapshot) -> bool {
        self.completed
            .as_ref()
            .is_none_or(|decision| decision.independently_retains(at))
    }
    pub fn independently_retains(&self, at: &ReleaseSnapshot) -> bool {
        self.completed_retains(at)
            && self
                .preparing
                .as_ref()
                .is_none_or(|proposed| proposed.roots.independently_retains(at))
    }
    pub fn completed_permits_pin(&self, at: &ReleaseSnapshot, name: &str) -> bool {
        self.completed
            .as_ref()
            .is_none_or(|decision| decision.permits_pin(at, name))
    }
    pub fn permits_pin(&self, at: &ReleaseSnapshot, name: &str) -> bool {
        if self.preparing.is_some() {
            self.independently_retains(at)
        } else {
            self.completed_permits_pin(at, name)
        }
    }
    /// A preparation cannot authorize deletion. Callers can prove the bytes
    /// under the completed decision before a CAS checks the full release.
    pub fn check_completed_snapshot(&self, at: &ReleaseSnapshot, pin: Option<&str>) -> Result<()> {
        if !pin.map_or_else(
            || self.completed_retains(at),
            |name| self.completed_permits_pin(at, name),
        ) {
            return Err(OmniError::SnapshotReleased {
                graph_commit_id: at.commit.clone(),
            });
        }
        Ok(())
    }

    pub fn check_snapshot(&self, at: &ReleaseSnapshot, pin: Option<&str>) -> Result<()> {
        self.check_completed_snapshot(at, pin)?;
        if self.preparing.is_some() && !self.independently_retains(at) {
            return Err(OmniError::manifest_read_set_changed(
                "cleanup_release",
                None,
                self.id.clone(),
            ));
        }
        Ok(())
    }

    fn advance_roots(&self, mut roots: ReleaseRoots) -> Result<ReleaseRoots> {
        roots.validate()?;
        if let Some(previous) = &self.completed {
            roots.advance_from(&previous.roots)?;
        }
        Ok(roots)
    }

    /// Compare the actual retention decision. A replay writes no record, so it
    /// does not need space for a predecessor and a redundant preparation.
    pub fn unchanged(
        &self,
        roots: &ReleaseRoots,
        pins: &BTreeMap<String, ReleaseSnapshot>,
    ) -> Result<bool> {
        let Some(previous) = &self.completed else {
            return Ok(false);
        };
        if self.preparing.is_some() {
            return Ok(false);
        }
        let roots = self.advance_roots(roots.clone())?;
        Ok(roots == previous.roots && self.pin_exceptions(&roots, pins.clone())? == previous.pins)
    }

    pub fn prepare(&self, roots: ReleaseRoots, live: BTreeSet<String>) -> Result<Self> {
        let proposal = ReleasePreparation {
            roots: self.advance_roots(roots)?,
            live,
        };
        proposal.validate()?;
        if self.preparing.as_ref() == Some(&proposal) {
            return Ok(self.clone());
        }
        let next = Self {
            id: Some(crate::dst_ids::new_ulid().to_string()),
            completed: self.completed.clone(),
            preparing: Some(proposal),
        };
        next.encode()?;
        Ok(next)
    }

    fn pin_exceptions(
        &self,
        roots: &ReleaseRoots,
        mut pins: BTreeMap<String, ReleaseSnapshot>,
    ) -> Result<BTreeMap<String, ReleaseSnapshot>> {
        validate_pins(&pins)?;
        for (name, at) in &pins {
            if !self.completed_permits_pin(at, name) {
                return Err(OmniError::SnapshotReleased {
                    graph_commit_id: at.commit.clone(),
                });
            }
        }
        pins.retain(|_, at| !roots.independently_retains(at));
        Ok(pins)
    }

    pub fn complete(&self, pins: BTreeMap<String, ReleaseSnapshot>) -> Result<Self> {
        let proposal = self.preparing.as_ref().ok_or_else(|| {
            OmniError::manifest_conflict(
                "cannot complete a cleanup release without its preparation",
            )
        })?;
        let next = Self {
            id: self.id.clone(),
            completed: Some(ReleaseDecision {
                roots: proposal.roots.clone(),
                pins: self.pin_exceptions(&proposal.roots, pins)?,
            }),
            preparing: None,
        };
        next.encode()?;
        Ok(next)
    }

    /// Publish over exactly the main version that authorized this decision.
    /// A config-only conflict invalidates the collector's capture too.
    pub async fn cas(
        &self,
        publisher: &dyn ManifestBatchPublisher,
        expected_main_version: u64,
        next: &Self,
    ) -> Result<u64> {
        match (&next.preparing, &next.completed) {
            (Some(proposed), previous)
                if previous == &self.completed
                    && (self.id != next.id || self.preparing.as_ref() == Some(proposed)) =>
            {
                // A candidate superseding an interrupted preparation still
                // advances from the same completed decision.
                proposed.validate()?;
                let mut checked = proposed.roots.clone();
                if let Some(previous) = previous {
                    checked.advance_from(&previous.roots)?;
                }
                if checked != proposed.roots {
                    return Err(OmniError::manifest_conflict(
                        "cleanup preparation regresses its predecessor",
                    ));
                }
            }
            (None, Some(decision))
                if self.preparing.is_some() && self.complete(decision.pins.clone())? == *next => {}
            _ => {
                return Err(OmniError::manifest_conflict(
                    "invalid cleanup release transition",
                ));
            }
        }
        let intent = RowIntent::cleanup_release(self.clone(), expected_main_version, next)?;
        let published = publisher.publish_rows(&intent).await?;
        Ok(published.dataset.version().version)
    }

    pub(crate) fn identity(&self) -> Result<&str> {
        self.id
            .as_deref()
            .filter(|id| omnigraph_core::graph_commit_id::canonical_ulid(id).is_some())
            .ok_or_else(|| {
                OmniError::manifest_conflict(
                    "cleanup release needs a canonical preparation identity",
                )
            })
    }

    pub(crate) fn encode(&self) -> Result<String> {
        // Enforce the byte budget while serializing. The decoded decision can
        // be large even when each individual exception is small.
        #[derive(Default)]
        struct Limited {
            bytes: Vec<u8>,
            attempted: usize,
        }
        impl Write for Limited {
            fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
                self.attempted = self.bytes.len().saturating_add(buf.len());
                if self.attempted > MAX_CLEANUP_RELEASE_BYTES {
                    return Err(io::Error::new(
                        io::ErrorKind::FileTooLarge,
                        "cleanup release",
                    ));
                }
                self.bytes.extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        let mut out = Limited::default();
        serde_json::to_writer(&mut out, self).map_err(|_| too_large(out.attempted))?;
        Ok(String::from_utf8(out.bytes).expect("JSON is UTF-8"))
    }
}

fn validate_pins(pins: &BTreeMap<String, ReleaseSnapshot>) -> Result<()> {
    for (name, at) in pins {
        if crate::branch_names::merge_input_owner(name)?.is_none() {
            return Err(OmniError::manifest_conflict(
                "invalid merge-input nonce in cleanup release",
            ));
        }
        at.validate()?;
    }
    Ok(())
}

fn too_large(attempted: usize) -> OmniError {
    OmniError::resource_limit(
        "cleanup_release_bytes",
        MAX_CLEANUP_RELEASE_BYTES as u64,
        attempted as u64,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn snapshot(native: &str, version: u64) -> ReleaseSnapshot {
        ReleaseSnapshot {
            native: native.into(),
            commit: format!("{native}-{version}"),
            version,
        }
    }

    #[test]
    fn a_nonce_exception_cannot_become_a_fork_or_survive_a_different_witness() {
        let old = snapshot("main", 1);
        let floor = snapshot("main", 2);
        let tag = format!(
            "{}{}_n_01ARZ3NDEKTSV4RRFFQ69G5FAV",
            crate::branch_names::MERGE_INPUT_PREFIX,
            "f".repeat(64)
        );
        let roots = ReleaseRoots {
            floors: [("main".into(), floor.clone())].into(),
            ..Default::default()
        };
        let first = CleanupRelease::default()
            .prepare(roots.clone(), Default::default())
            .unwrap();
        assert!(first.check_snapshot(&old, Some(&tag)).is_err());
        let completed = first.complete([(tag.clone(), old.clone())].into()).unwrap();
        assert!(completed.check_snapshot(&old, Some(&tag)).is_ok());
        assert!(matches!(
            completed.check_snapshot(&old, None),
            Err(OmniError::SnapshotReleased { .. })
        ));
        assert!(completed.check_snapshot(&old, Some("other nonce")).is_err());
        assert!(completed.check_snapshot(&floor, None).is_ok());
        let mut promoted = roots;
        promoted.bases.insert(old.clone());
        assert!(matches!(
            completed.prepare(promoted, Default::default()),
            Err(OmniError::SnapshotReleased { .. })
        ));
        let next = completed
            .prepare(ReleaseRoots::default(), Default::default())
            .unwrap()
            .complete(Default::default())
            .unwrap();
        assert!(!next.permits_pin(&old, &tag));
        assert!(next.independently_retains(&floor));
    }

    #[test]
    fn resuming_a_large_completed_release_needs_no_preparation_space() {
        let roots = ReleaseRoots {
            bases: (1..=9_000)
                .map(|version| ReleaseSnapshot {
                    native: "main".into(),
                    version,
                    commit: ulid::Ulid::from(version as u128).to_string(),
                })
                .collect(),
            ..Default::default()
        };
        let completed = CleanupRelease::default()
            .prepare(roots.clone(), Default::default())
            .unwrap()
            .complete(Default::default())
            .unwrap();
        assert!(completed.encode().unwrap().len() > MAX_CLEANUP_RELEASE_BYTES / 2);
        assert!(completed.unchanged(&roots, &Default::default()).unwrap());
        let mut changed = roots;
        changed.bases.pop_first();
        assert!(!completed.unchanged(&changed, &Default::default()).unwrap());
        assert!(matches!(completed.prepare(changed, Default::default()),
            Err(OmniError::ResourceLimitExceeded { resource, .. }) if resource == "cleanup_release_bytes"));
    }

    #[test]
    fn changed_live_inventory_requires_a_new_preparation_even_with_the_same_roots() {
        let left = "feature-1".to_owned();
        let right = "feature-2".to_owned();
        let first = CleanupRelease::default()
            .prepare(ReleaseRoots::default(), [left.clone()].into())
            .unwrap();
        assert_eq!(
            first
                .prepare(ReleaseRoots::default(), [left.clone()].into())
                .unwrap(),
            first
        );
        let second = first
            .prepare(ReleaseRoots::default(), [left, right].into())
            .unwrap();
        assert_ne!(first.id, second.id);
        assert_eq!(
            first.complete(Default::default()).unwrap().completed,
            second.complete(Default::default()).unwrap().completed
        );
    }

    #[test]
    fn release_counts_encoded_bytes_and_keeps_retired_lifetimes_distinct() {
        let retired = "feature.01ARZ3NDEKTSV4RRFFQ69G5FAV";
        let replacement = "feature.01ARZ3NDEKTSV4RRFFQ69G5FAW";
        let roots = ReleaseRoots {
            retired: [retired.to_owned()].into(),
            ..Default::default()
        };
        let completed = CleanupRelease::default()
            .prepare(roots, Default::default())
            .unwrap()
            .complete(Default::default())
            .unwrap();
        assert!(!completed.independently_retains(&snapshot(retired, 77)));
        assert!(completed.independently_retains(&snapshot(replacement, 77)));
        let repeat = completed
            .prepare(ReleaseRoots::default(), Default::default())
            .unwrap();
        assert!(!repeat.independently_retains(&snapshot(retired, 77)));
        let large = ReleaseSnapshot {
            commit: "\"".repeat(MAX_CLEANUP_RELEASE_BYTES / 2),
            ..snapshot("main", 1)
        };
        let too_large = ReleaseRoots {
            bases: [large].into(),
            ..Default::default()
        };
        let refusal = CleanupRelease::default()
            .prepare(too_large, Default::default())
            .unwrap_err();
        assert!(
            matches!(refusal, OmniError::ResourceLimitExceeded { resource, limit, actual }
            if resource == "cleanup_release_bytes" && limit == MAX_CLEANUP_RELEASE_BYTES as u64 && actual > limit)
        );
    }
}
