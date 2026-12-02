//! A cleanup release is a control fact in the version file of main's
//! `__manifest`. Preparation keeps the predecessor in force while merge
//! pins are inventoried. Only completion advances the retention decision.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Write};

use lance::Dataset;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};

use crate::commit_graph::GraphCommit;
use crate::error::{OmniError, Result};
use crate::migrations::CLEANUP_RELEASE_STAMP;
use crate::publisher::{ManifestBatchPublisher, RowIntent};
use crate::{BranchRows, GraphLineageRow, MAIN_BRANCH_HEAD_KEY};

/// The maximum serialized decision or proposal in one release publication.
pub const MAX_CLEANUP_RELEASE_BYTES: usize = 1024 * 1024;
pub(crate) const RELEASE_KEY: &str = "omnigraph.cleanup_release";
pub(crate) const BODY_KEY: &str = "omnigraph.cleanup_release.body";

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

/// The range is keyed by the native lifetime. Its first version must match
/// the exact commit at the boundary.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ReleaseFloor {
    commit: String,
    version: u64,
}

impl ReleaseFloor {
    fn covers(&self, at: &ReleaseSnapshot) -> bool {
        at.version > self.version || (at.version == self.version && at.commit == self.commit)
    }
}

impl ReleaseSnapshot {
    pub(crate) fn into_floor(self) -> (String, ReleaseFloor) {
        (
            self.native,
            ReleaseFloor {
                commit: self.commit,
                version: self.version,
            },
        )
    }
}

/// Floors apply within one native lifetime. The registry at the publication
/// supplies the live lifetimes. Later registrations remain eligible until
/// a subsequent cleanup closes them.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReleaseRoots {
    pub(crate) floors: BTreeMap<String, ReleaseFloor>,
    pub bases: BTreeSet<ReleaseSnapshot>,
    #[serde(skip)]
    pub(crate) eligible: BTreeSet<String>,
}

impl ReleaseRoots {
    pub fn at_registry(rows: &crate::BranchRows) -> Self {
        Self {
            eligible: rows.live().map(|row| row.native.clone()).collect(),
            ..Self::default()
        }
    }

    pub(crate) fn observe_registrations(
        &mut self,
        cut: &crate::BranchRows,
        current: &crate::BranchRows,
    ) {
        // Native lifetime IDs never repeat. A registration known now but
        // wholly absent at the cut was created later. Include even a newly
        // retired registration so an already admitted merge nonce can be
        // inventoried by the first cleanup of that lifetime.
        self.eligible = cut.live().map(|row| row.native.clone()).collect();
        self.eligible.extend(
            current
                .live()
                .map(|row| row.native.as_str())
                .chain(current.retired())
                .filter(|native| cut.branch(native).is_none() && !cut.is_retired(native))
                .map(str::to_owned),
        );
    }

    fn lifetime_open(&self, native: &str) -> bool {
        native == MAIN_BRANCH_HEAD_KEY || self.eligible.contains(native)
    }

    pub fn set_floor(&mut self, at: ReleaseSnapshot) {
        let (native, floor) = at.into_floor();
        self.floors.insert(native, floor);
    }

    pub fn floor_version(&self, native: &str) -> Option<u64> {
        self.floors.get(native).map(|floor| floor.version)
    }

    pub fn independently_retains(&self, at: &ReleaseSnapshot) -> bool {
        self.bases.contains(at)
            || (self.lifetime_open(&at.native)
                && self
                    .floors
                    .get(&at.native)
                    .is_none_or(|floor| floor.covers(at)))
    }

    fn validate(&self) -> Result<()> {
        for (native, floor) in &self.floors {
            if !self.lifetime_open(native)
                || floor.commit.is_empty()
                || floor.version == 0
                || (native != MAIN_BRANCH_HEAD_KEY
                    && lance::dataset::refs::check_valid_branch(native).is_err())
            {
                return Err(OmniError::manifest_conflict(
                    "invalid cleanup release floor",
                ));
            }
        }
        for base in &self.bases {
            base.validate()?;
        }
        Ok(())
    }

    fn advance_from(&mut self, previous: &Self) -> Result<()> {
        // A less aggressive cleanup policy cannot re-admit released history.
        for (native, old) in &previous.floors {
            if !self.lifetime_open(native) {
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

    fn remove_covered_bases(&mut self) {
        // Compute coverage only after the previous floor has been applied:
        // a lower candidate floor could hide a still-independent fork base.
        self.bases.retain(|base| {
            !self
                .floors
                .get(&base.native)
                .is_some_and(|floor| floor.covers(base))
        });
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
        (self.roots.lifetime_open(native)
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
    /// Includes even live branches with an inherited head and bases already
    /// covered by a floor. A changed capture must restart pin inventory.
    inventory_sha256: String,
}

impl ReleasePreparation {
    fn validate(&self) -> Result<()> {
        self.roots.validate()?;
        if self.inventory_sha256.len() != 64
            || !self
                .inventory_sha256
                .bytes()
                .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
        {
            return Err(OmniError::manifest_conflict(
                "invalid cleanup inventory digest",
            ));
        }
        Ok(())
    }
}

/// Main inherits only this descriptor. The version it names owns the body on
/// its native transaction. A preparation references a completed publication
/// directly, even when it supersedes an abandoned preparation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum ReleaseHead {
    Completed(ReleaseRef),
    Preparing {
        current: ReleaseRef,
        completed: Option<ReleaseRef>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReleaseRef {
    version: u64,
    id: String,
    sha256: String,
}

impl ReleaseHead {
    fn current(&self) -> &ReleaseRef {
        match self {
            Self::Completed(current) | Self::Preparing { current, .. } => current,
        }
    }

    fn completed(&self) -> Option<&ReleaseRef> {
        match self {
            Self::Completed(current) => Some(current),
            Self::Preparing { completed, .. } => completed.as_ref(),
        }
    }

    fn read(main: &Dataset) -> Result<Option<Self>> {
        if main.manifest().branch.is_some() {
            return Err(OmniError::manifest_internal(
                "a cleanup release must be read from main",
            ));
        }
        let Some(raw) = main.manifest().config.get(RELEASE_KEY) else {
            return Ok(None);
        };
        CleanupRelease::require_stamp(crate::migrations::guard_stamp(main)?)?;
        // Fixed-size IDs, hashes and integer versions bound this independently
        // of the number of floors, bases and pins.
        if raw.len() > 512 {
            return Err(OmniError::manifest_conflict(
                "oversized cleanup release descriptor",
            ));
        }
        let head: Self = decode_canonical(raw)?;
        let current = head.current();
        for reference in std::iter::once(current).chain(head.completed()) {
            if reference.version == 0
                || reference.version > main.version().version
                || omnigraph_core::graph_commit_id::canonical_ulid(&reference.id).is_none()
                || reference.sha256.len() != 64
                || !reference
                    .sha256
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            {
                return Err(OmniError::manifest_conflict(
                    "invalid cleanup release reference",
                ));
            }
        }
        if let Self::Preparing {
            completed: Some(previous),
            ..
        } = &head
            && previous.version >= current.version
        {
            return Err(OmniError::manifest_conflict(
                "cleanup preparation must reference an earlier completion",
            ));
        }
        Ok(Some(head))
    }

    async fn body<T: DeserializeOwned + Serialize>(
        &self,
        main: &Dataset,
        current_rows: &BranchRows,
        roots: fn(&mut T) -> &mut ReleaseRoots,
    ) -> Result<T> {
        let reference = self.current();
        let historical;
        let cut_rows;
        let (cut, rows) = if main.version().version == reference.version {
            (main, current_rows)
        } else {
            historical = main
                .checkout_version(reference.version)
                .await
                .map_err(OmniError::storage)?;
            cut_rows = BranchRows::decode(historical.manifest())?;
            (&historical, &cut_rows)
        };
        let tx = cut
            .read_transaction()
            .await
            .map_err(OmniError::storage)?
            .ok_or_else(|| OmniError::manifest_conflict("cleanup release transaction missing"))?;
        // Compare to the descriptor actually published at this exact version,
        // including the predecessor and the phase. A copied or altered head
        // cannot substitute another valid transaction's retention decision.
        let lance::dataset::transaction::Operation::Overwrite {
            config_upsert_values: Some(config),
            ..
        } = &tx.operation
        else {
            return Err(OmniError::manifest_conflict(
                "invalid cleanup release transaction",
            ));
        };
        if tx.read_version.checked_add(1) != Some(reference.version)
            || config.get(RELEASE_KEY) != Some(&encode_bounded(self)?)
        {
            return Err(OmniError::manifest_conflict(
                "cleanup release transaction does not match its descriptor",
            ));
        }
        let bytes = tx
            .transaction_properties
            .as_ref()
            .and_then(|p| p.get(BODY_KEY))
            .ok_or_else(|| OmniError::manifest_conflict("cleanup release body missing"))?;
        if bytes.len() > MAX_CLEANUP_RELEASE_BYTES {
            return Err(too_large(bytes.len()));
        }
        if format!("{:x}", Sha256::digest(bytes.as_bytes())) != reference.sha256 {
            return Err(OmniError::manifest_conflict(
                "cleanup release body digest mismatch",
            ));
        }
        let mut body = decode_canonical(bytes)?;
        roots(&mut body).observe_registrations(rows, current_rows);
        Ok(body)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CleanupRelease {
    /// One identity per preparation, retained by its completion.
    id: Option<String>,
    pub completed: Option<ReleaseDecision>,
    pub preparing: Option<ReleasePreparation>,
}

impl CleanupRelease {
    /// Decode the supplied version of main. An absent entry on a fresh graph
    /// is the initial decision with no reclaimed history.
    pub async fn read(main: &Dataset) -> Result<Self> {
        let Some(head) = ReleaseHead::read(main)? else {
            return Ok(Self::default());
        };
        let current_rows = BranchRows::decode(main.manifest())?;
        let decision_roots: fn(&mut ReleaseDecision) -> &mut ReleaseRoots = |body| &mut body.roots;
        let id = Some(head.current().id.clone());
        let (completed, preparing) = match &head {
            ReleaseHead::Completed(_) => (
                Some(head.body(main, &current_rows, decision_roots).await?),
                None,
            ),
            ReleaseHead::Preparing { completed, .. } => {
                let proposal = head
                    .body(main, &current_rows, |body: &mut ReleasePreparation| {
                        &mut body.roots
                    })
                    .await?;
                let previous = match completed {
                    None => None,
                    Some(previous) => Some(
                        ReleaseHead::Completed(previous.clone())
                            .body(main, &current_rows, decision_roots)
                            .await?,
                    ),
                };
                (previous, Some(proposal))
            }
        };
        let release = Self {
            id,
            completed,
            preparing,
        };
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
        roots.remove_covered_bases();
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

    pub fn prepare(&self, roots: ReleaseRoots) -> Result<Self> {
        let mut digest = Sha256::new();
        serde_json::to_writer(&mut digest, &(&roots, &roots.eligible)).map_err(|error| {
            OmniError::manifest_internal(format!("encoding cleanup inventory: {error}"))
        })?;
        let proposal = ReleasePreparation {
            roots: self.advance_roots(roots)?,
            inventory_sha256: format!("{:x}", digest.finalize()),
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

    /// Build this publication's inherited descriptor from the loaded main.
    /// In a replacement preparation only the earlier completion remains in force.
    pub(crate) fn descriptor(&self, main: &Dataset, version: u64, sha256: &str) -> Result<String> {
        let current = ReleaseRef {
            id: self.identity()?.to_owned(),
            version,
            sha256: sha256.to_owned(),
        };
        let head = if self.preparing.is_some() {
            ReleaseHead::Preparing {
                current,
                completed: ReleaseHead::read(main)?.and_then(|head| head.completed().cloned()),
            }
        } else {
            ReleaseHead::Completed(current)
        };
        encode_bounded(&head)
    }

    pub(crate) fn encode(&self) -> Result<String> {
        if let Some(proposal) = &self.preparing {
            encode_bounded(proposal)
        } else {
            encode_bounded(
                self.completed.as_ref().ok_or_else(|| {
                    OmniError::manifest_conflict("cleanup release has no decision")
                })?,
            )
        }
    }
}

fn decode_canonical<T: DeserializeOwned + Serialize>(raw: &str) -> Result<T> {
    let decoded = serde_json::from_str(raw).map_err(|error| {
        OmniError::manifest_conflict(format!("invalid cleanup release: {error}"))
    })?;
    // In particular a duplicate map key must not silently discard a retained root.
    if encode_bounded(&decoded)? != raw {
        return Err(OmniError::manifest_conflict("noncanonical cleanup release"));
    }
    Ok(decoded)
}

fn encode_bounded<T: Serialize>(value: &T) -> Result<String> {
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
    serde_json::to_writer(&mut out, value).map_err(|_| too_large(out.attempted))?;
    Ok(String::from_utf8(out.bytes).expect("JSON is UTF-8"))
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
            floors: [floor.clone().into_floor()].into(),
            ..Default::default()
        };
        let first = CleanupRelease::default().prepare(roots.clone()).unwrap();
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
            completed.prepare(promoted),
            Err(OmniError::SnapshotReleased { .. })
        ));
        let next = completed
            .prepare(ReleaseRoots::default())
            .unwrap()
            .complete(Default::default())
            .unwrap();
        assert!(!next.permits_pin(&old, &tag));
        assert!(next.independently_retains(&floor));
    }

    #[test]
    fn a_large_completed_release_can_be_replaced_by_another_bounded_proposal() {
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
            .prepare(roots.clone())
            .unwrap()
            .complete(Default::default())
            .unwrap();
        assert!(completed.encode().unwrap().len() > MAX_CLEANUP_RELEASE_BYTES / 2);
        assert!(completed.unchanged(&roots, &Default::default()).unwrap());
        let mut changed = roots;
        changed.bases.pop_first();
        assert!(!completed.unchanged(&changed, &Default::default()).unwrap());
        let replacement = completed.prepare(changed).unwrap();
        assert!(replacement.encode().unwrap().len() > MAX_CLEANUP_RELEASE_BYTES / 2);
        assert!(replacement.complete(Default::default()).is_ok());
    }

    #[test]
    fn changed_live_inventory_requires_a_new_preparation_even_with_the_same_roots() {
        let left = "feature-1".to_owned();
        let right = "feature-2".to_owned();
        let left_roots = ReleaseRoots {
            eligible: [left.clone()].into(),
            ..Default::default()
        };
        let first = CleanupRelease::default()
            .prepare(left_roots.clone())
            .unwrap();
        assert_eq!(first.prepare(left_roots).unwrap(), first);
        let both = ReleaseRoots {
            eligible: [left, right].into(),
            ..Default::default()
        };
        let second = first.prepare(both).unwrap();
        assert_ne!(first.id, second.id);
        // The registry in each publication reconstructs the different live
        // lifetimes. Neither body needs a copy of the registry.
        assert_eq!(
            first
                .complete(Default::default())
                .unwrap()
                .encode()
                .unwrap(),
            second
                .complete(Default::default())
                .unwrap()
                .encode()
                .unwrap()
        );
    }

    #[test]
    fn covered_bases_are_removed_after_clamping_to_the_completed_floor() {
        let roots = |floor| ReleaseRoots {
            floors: [snapshot("main", floor).into_floor()].into(),
            bases: [snapshot("main", 4), snapshot("main", 8)].into(),
            ..Default::default()
        };
        let completed = CleanupRelease::default()
            .prepare(roots(6))
            .unwrap()
            .complete(Default::default())
            .unwrap();
        let previous = completed.completed.as_ref().unwrap();
        assert_eq!(previous.roots.bases, [snapshot("main", 4)].into());
        let advanced = completed.advance_roots(roots(2)).unwrap();
        assert_eq!(advanced.floors["main"], snapshot("main", 6).into_floor().1);
        assert_eq!(advanced.bases, previous.roots.bases);
        let wire = serde_json::to_value(&advanced).unwrap();
        assert!(wire["floors"]["main"].get("native").is_none());
        assert_eq!(
            serde_json::from_value::<ReleaseRoots>(wire).unwrap(),
            advanced
        );
        // Removing a raw but covered base changes the in-progress inventory.
        let prepared = completed.prepare(roots(6)).unwrap();
        let mut changed = roots(6);
        changed.bases.remove(&snapshot("main", 8));
        assert_ne!(prepared.id, prepared.prepare(changed).unwrap().id);
    }

    #[test]
    fn release_counts_encoded_bytes_and_keeps_retired_lifetimes_distinct() {
        let retired = "feature.01ARZ3NDEKTSV4RRFFQ69G5FAV";
        let replacement = "feature.01ARZ3NDEKTSV4RRFFQ69G5FAW";
        let rows = |names: &[&str]| {
            let entries: Vec<_> = names
                .iter()
                .map(|native| crate::branch_rows::retired_entry(native))
                .collect();
            crate::BranchRows::from_entries(
                None,
                entries.iter().map(|(k, v)| (k.as_str(), v.as_str())),
            )
            .unwrap()
        };
        let cut = rows(&[retired]);
        let current = rows(&[replacement]);
        let mut previous = ReleaseRoots::at_registry(&cut);
        previous.observe_registrations(&cut, &current);
        assert!(!previous.independently_retains(&snapshot(retired, 77)));
        // The replacement was created and retired after the cut. Its nonce
        // may still qualify for the next release's exact pin inventory.
        assert!(previous.independently_retains(&snapshot(replacement, 77)));
        let mut next = ReleaseRoots::at_registry(&current);
        next.advance_from(&previous).unwrap();
        assert!(!next.independently_retains(&snapshot(replacement, 77)));
        next.observe_registrations(&current, &crate::BranchRows::default());
        assert!(!next.independently_retains(&snapshot(retired, 77)));
        assert!(!next.independently_retains(&snapshot(replacement, 77)));
        let wire = serde_json::to_string(&next).unwrap();
        assert!(!wire.contains("feature") && !wire.contains("retired"));
        let large = ReleaseSnapshot {
            commit: "\"".repeat(MAX_CLEANUP_RELEASE_BYTES / 2),
            ..snapshot("main", 1)
        };
        let too_large = ReleaseRoots {
            bases: [large].into(),
            ..Default::default()
        };
        let refusal = CleanupRelease::default().prepare(too_large).unwrap_err();
        assert!(
            matches!(refusal, OmniError::ResourceLimitExceeded { resource, limit, actual }
            if resource == "cleanup_release_bytes" && limit == MAX_CLEANUP_RELEASE_BYTES as u64 && actual > limit)
        );
    }
}
