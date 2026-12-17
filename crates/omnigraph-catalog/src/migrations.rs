//! The storage format of the `__manifest` Lance dataset, named by one stamp.
//!
//! The stamp is `omnigraph:internal_schema_version` in the dataset's schema metadata.
//! A fresh graph receives it in the commit that creates `__manifest`. What each stamp
//! added, and what an older binary would misread without the refusal, is at
//! [`INTERNAL_MANIFEST_SCHEMA_VERSION`] for v1 to v14 and at its own constant from v15.
//!
//! Normal open serves v14 to v20 and converts nothing ([`guard_stamp`]). None requires
//! an older row set to be converted, so a branch is read at the stamp it has. Both RFC
//! 0040 system column vintages (`id`/`src`/`dst` and `__id`/`__src`/`__dst`) live under
//! every served stamp; the vintage is read from the schema IR, never from the stamp.
//!
//! A publish raises a v14 or v15 branch to 16 and writes back the stamp of any other
//! branch ([`stamp_after_publish`]). Above 16 only the stamp-only route of
//! `omnigraph upgrade` raises a branch. The same command converts a v8, v9 or v13
//! standalone root offline, and its intent, receipts and fence live here. Every other
//! graph below v14 is rebuilt by export and load.

use std::collections::{HashMap, HashSet};

use lance::Dataset;
use lance::dataset::refs::BranchIdentifier;
use lance::dataset::transaction::{Operation, UpdateMap};
use omnigraph_compiler::{SYSTEM_COLUMNS_LEGACY, SYSTEM_COLUMNS_V3, SystemColumns};
use omnigraph_formats::catalog::{self, manifest};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::{OmniError, Result};
use crate::history::LegacyLayout;
use crate::legacy::LegacyPlan;
use crate::record::RECORD_COLUMN;
use crate::state::{SchemaContractHead, SchemaContractRow};

/// The stamp a fresh graph is born at, and the highest this binary serves.
///
/// v1 to v13 are no longer served, but a stamp found on disk still needs a meaning.
/// v15 and later are described at their own constants.
///
/// - v1: written before stamps existed. `object_id` has no unenforced primary key.
/// - v2: `object_id` is the unenforced primary key, which engages Lance's bloom-filter
///   conflict resolver at commit time.
/// - v3: the legacy `__run__<id>` staging branches are swept from `__manifest`.
/// - v4: graph lineage is rows of `__manifest`, written in the publish CAS, in place of
///   `_graph_commits.lance` (RFC-013).
/// - v5: rows and physical paths are keyed by the stable table and incarnation ids, not
///   by the mutable table alias (RFC-028).
/// - v6: every node and edge table has exactly its non-null `id` as Lance's unenforced
///   primary key, set when the dataset is created (RFC-023).
/// - v7: registration and tombstone rows are keyed by `(identity, manifest_version)`, and
///   the greatest manifest version is a table's current registration (RFC-0062).
/// - v8: a retired native ref keeps its ancestry in retirement metadata. An older binary
///   would list it as a live branch.
/// - v9: the system columns are spelled `__id`/`__src`/`__dst`, which frees `id`, `src`
///   and `dst` for user properties (RFC-0040). v8 keeps the legacy spellings.
/// - v10: a registration may name a detached Lance version whose linear target is not
///   written yet (RFC 0067). An older binary would open the absent target and report
///   reclaimed history. From here on one stamp covers both vintages.
/// - v11: a pin is never promoted (RFC "Detached-only tables"). A row above
///   `omnigraph.last_linear_version` opens its detached version directly, and a row at
///   or below it keeps the v10 rule. A v10 binary would report such a pin as reclaimed
///   history.
/// - v12: a row is `object_id`, `object_type` and one packed `record` struct
///   (`record.rs`).
/// - v13: the schema contract is one `schema_contract` row in main's `__manifest`,
///   replaced in the commit that applies the schema. A v12 binary would not read it.
/// - v14: a branch's `__manifest` holds the current state, the head commit and a
///   byte-bounded buffer of its latest ancestors. Older commits and schema texts are
///   immutable objects under `__history` (`history.rs`). A v13 binary would read the
///   buffer as the whole history.
///
/// Unreleased experiments used some of the stamps 7 to 19 for other layouts. None
/// shipped, and none has a conversion route.
pub const INTERNAL_MANIFEST_SCHEMA_VERSION: u32 = manifest::V20;

/// The lowest stamp normal open serves. Every later format only adds row kinds, record
/// fields, tags or config entries to this one, so an older branch is read as it is.
pub const MIN_SUPPORTED_INTERNAL_SCHEMA_VERSION: u32 = manifest::V14;

/// v15: the block registry, `history_block` and `history_merge` rows kept in cold
/// fragments that a publish names again instead of rewriting (`commit.rs`). A v14
/// binary refuses the row types.
pub(crate) const BLOCK_REGISTRY_STAMP: u32 = manifest::V15;

/// v15 also admits the reserved `unpublished_<commit id>` tag, which names a detached
/// `__manifest` version holding an unpublished graph commit (RFC "Unpublished graph
/// commits"). A v14 binary would keep such a tag forever and refuse to delete its
/// branch.
pub const UNPUBLISHED_COMMITS_STAMP: u32 = manifest::V15;

pub fn supports_unpublished_commits(stamp: u32) -> bool {
    stamp >= UNPUBLISHED_COMMITS_STAMP
}

pub fn require_unpublished_commits(stamp: u32) -> Result<()> {
    if supports_unpublished_commits(stamp) {
        return Ok(());
    }
    Err(OmniError::manifest(format!(
        "__manifest is stamped at internal schema v{stamp}; unpublished graph commits need \
         v{UNPUBLISHED_COMMITS_STAMP}. Stop every process on the graph, retain a verified \
         backup and run `omnigraph upgrade <graph> --check` and then `omnigraph upgrade <graph>`; \
         the upgrade changes the stamp of each live branch and nothing else."
    )))
}

/// v16: the reserved `unattached_<root>_<commit id>` tag names a detached `__manifest`
/// version holding an unattached graph branch (RFC "Unattached graph branches"). The
/// rows are unchanged, but a v15 binary would protect the tag as a user tag forever and
/// refuse to retire its branch.
pub const UNATTACHED_BRANCHES_STAMP: u32 = manifest::V16;

pub fn supports_unattached_branches(stamp: u32) -> bool {
    stamp >= UNATTACHED_BRANCHES_STAMP
}

pub fn require_unattached_branches(stamp: u32) -> Result<()> {
    if supports_unattached_branches(stamp) {
        return Ok(());
    }
    Err(OmniError::manifest(format!(
        "__manifest is stamped at internal schema v{stamp}; unattached graph branches need \
         v{UNATTACHED_BRANCHES_STAMP}. Stop every process on the graph, retain a verified \
         backup and run `omnigraph upgrade <graph> --check` and then `omnigraph upgrade <graph>`; \
         the upgrade changes the stamp of each live branch and nothing else."
    )))
}

/// v17: control facts, rows that change no `table` row and no schema contract and
/// record no graph commit, the `writer_epoch` row among them (RFC "Graph access and
/// cross-process writes"). A v16 binary refuses the row's type.
pub const CONTROL_FACTS_STAMP: u32 = manifest::V17;

pub(crate) fn supports_control_facts(stamp: u32) -> bool {
    stamp >= CONTROL_FACTS_STAMP
}

pub(crate) fn require_control_facts(stamp: u32) -> Result<()> {
    if supports_control_facts(stamp) {
        return Ok(());
    }
    Err(OmniError::manifest(format!(
        "__manifest is stamped at internal schema v{stamp}; control facts, a branch's writer \
         epoch among them, need v{CONTROL_FACTS_STAMP}. Stop every process on the graph, retain \
         a verified backup and run `omnigraph upgrade <graph> --check` and then `omnigraph \
         upgrade <graph>`; the upgrade changes the stamp of each live branch and nothing else."
    )))
}

/// v18: main's version file records every branch as a `branch` row in its config map,
/// and a deleted branch's chain ends with a tombstone (RFC "Branch existence in the
/// catalog", `branch_rows.rs`). Below it a branch exists as Lance's ref file under
/// `_refs/branches/`. A v17 binary would never read the rows.
pub const BRANCH_ROWS_STAMP: u32 = manifest::V18;

/// v19: a managed claim records the cluster admission generation that owns it in the
/// `writer_epoch` row. A v18 reader rejects the unknown payload field.
pub const ADMISSION_CLAIM_STAMP: u32 = manifest::V19;

/// v20: cleanup records its irreversible retention decisions on main, and every
/// admission of a historical fork or merge pin enforces the completed release
/// (`cleanup_release.rs`).
pub const CLEANUP_RELEASE_STAMP: u32 = manifest::V20;

/// The highest stamp `omnigraph upgrade` writes. It stays below
/// [`CLEANUP_RELEASE_STAMP`], because only new roots can establish the absence of
/// earlier destructive work.
pub const IN_PLACE_UPGRADE_TARGET: u32 = ADMISSION_CLAIM_STAMP;

pub(crate) fn require_admission_claim(stamp: u32) -> Result<()> {
    if stamp < ADMISSION_CLAIM_STAMP {
        return Err(OmniError::manifest(format!(
            "managed branch claims require graph format v{ADMISSION_CLAIM_STAMP}; this branch \
             is v{stamp}. Use a fresh managed graph at the supported format"
        )));
    }
    Ok(())
}

/// `stamp` is main's, whichever branch is asked about.
pub fn supports_branch_rows(stamp: u32) -> bool {
    stamp >= BRANCH_ROWS_STAMP
}

/// `stamp` is main's. A tombstone is gated by main's stamp too, through the delete that
/// publishes it, never by the stamp of the chain it ends: a branch forked from a
/// pre-upgrade version of main carries that version's stamp.
pub fn require_branch_rows(stamp: u32) -> Result<()> {
    if supports_branch_rows(stamp) {
        return Ok(());
    }
    Err(OmniError::manifest(format!(
        "__manifest is stamped at internal schema v{stamp}; branch rows need \
         v{BRANCH_ROWS_STAMP}. Stop every process on the graph, retain a verified backup and \
         run `omnigraph upgrade <graph> --check` and then `omnigraph upgrade <graph>`; the \
         upgrade writes main's branch rows and changes the stamp of each live branch."
    )))
}

/// The stamp a publish writes over a version it loaded at `loaded`: 16 for a v14 or v15
/// branch, else `loaded`. No publish raises a branch to [`CONTROL_FACTS_STAMP`] or
/// above. Only `omnigraph upgrade` does, with every process on the graph stopped.
pub(crate) fn stamp_after_publish(loaded: u32) -> u32 {
    loaded.max(manifest::V16)
}

/// The stamp a fresh graph is born with, the same for both known vintages. An unknown
/// vintage is refused, so a new spelling cannot be born without a decision about its
/// stamp.
pub fn stamp_for_system_columns(system_columns: SystemColumns) -> Result<u32> {
    if system_columns == SYSTEM_COLUMNS_LEGACY || system_columns == SYSTEM_COLUMNS_V3 {
        Ok(INTERNAL_MANIFEST_SCHEMA_VERSION)
    } else {
        Err(OmniError::manifest_internal(format!(
            "system column spellings '{}'/'{}'/'{}' belong to no known vintage",
            system_columns.id, system_columns.src, system_columns.dst
        )))
    }
}

/// The release or exact development build that wrote `stamp`, so that a refusal can
/// tell an operator which binary to export with (`docs/user/operations/upgrade.md`).
///
/// A range holds the release tags that stamped the version. Verify one with
/// `git show vX.Y.Z:<path of this file>`, where the path before 0.12.0 was
/// `crates/omnigraph/src/db/manifest/migrations.rs`. No release stamped v10 to v13, and
/// every main build that did reports itself as 0.11.0, so those arms name build dates.
pub fn release_for_internal_schema_version(stamp: u32) -> &'static str {
    match stamp {
        manifest::V1 => "0.3.1 or earlier",
        catalog::REBUILD_STAMP_2 => "0.4.1 to 0.6.1",
        catalog::REBUILD_STAMP_3 => "0.6.2 to 0.7.2",
        catalog::REBUILD_STAMP_4 => "0.8.x",
        catalog::REBUILD_STAMP_5 => {
            "built from unreleased final-v5 source commit 46b6d9084fb629b88d4ac9e8c546e0a30d213d19"
        }
        manifest::V6 => "0.9.x or 0.10.x",
        manifest::V7 => "an unreleased v7 development build",
        manifest::V8 => "0.11.x (legacy system column spellings)",
        manifest::V9 => "0.11.x",
        manifest::V10 => {
            "a main development build from 2026-09-21 to 2026-09-25 (detached table commits)"
        }
        manifest::V11 => {
            "a main development build from 2026-09-25 to 2026-09-28 (detached-only tables)"
        }
        manifest::V12 => {
            "a main development build from 2026-09-28 to 2026-10-01 (packed catalog record)"
        }
        manifest::V13 => {
            "a main development build from 2026-10-01 to 2026-10-04 (schema contract in manifest)"
        }
        manifest::V14 => {
            "a main development build from 2026-10-04 to 2026-10-10 (history released to immutable extents)"
        }
        manifest::V15 => "a main development build from 2026-10-10 to 2026-10-11 (block registry)",
        manifest::V16 => "0.14.x or 0.15.0",
        manifest::V17 => "0.16.x",
        manifest::V18 => "0.17.x",
        _ => "an unrecognized older release",
    }
}

pub const INTERNAL_SCHEMA_VERSION_KEY: &str = catalog::STAMP_KEY;

/// The schema-metadata entry for `stamp`. It goes into the schema of the write itself,
/// so the stamp lands in the same Lance commit as the version it describes.
pub(crate) fn stamp_entry(stamp: u32) -> (String, String) {
    (INTERNAL_SCHEMA_VERSION_KEY.to_string(), stamp.to_string())
}

/// The stamp, or `None` for an absent or an unparseable one. An open path uses
/// [`guard_stamp`] instead, which tells the two apart.
pub fn read_stamp(dataset: &Dataset) -> Option<u32> {
    dataset
        .schema()
        .metadata
        .get(INTERNAL_SCHEMA_VERSION_KEY)
        .and_then(|s| s.parse().ok())
}

/// The one stamp gate of every open path.
///
/// A stamp that is not a number is refused as corrupt. It never counts as absent,
/// because an absent stamp can lead to the advice to initialize again.
///
/// An absent stamp on a modern layout has two possible causes: an older binary's init
/// that stopped between the Create commit and its separate stamp commit, or metadata
/// damaged later. Nothing left on disk tells them apart, so the guard fails closed, and
/// the message advises a new init only to an operator who knows that init never
/// completed. An absent stamp on an older layout is a genuine v1 graph.
pub fn guard_stamp(dataset: &Dataset) -> Result<u32> {
    if dataset.schema().metadata.contains_key(UPGRADE_PENDING_KEY) {
        return Err(OmniError::manifest(recovery_guidance(dataset)));
    }
    match dataset.schema().metadata.get(INTERNAL_SCHEMA_VERSION_KEY) {
        Some(value) => match value.parse::<u32>() {
            Ok(stamp) => {
                refuse_if_stamp_unsupported(stamp)?;
                Ok(stamp)
            }
            Err(_) => Err(OmniError::manifest(format!(
                "__manifest carries an internal-schema stamp that is not a version \
                 number ('{value}'). The stamp metadata may be corrupt; refusing to \
                 open rather than guess the storage format.",
            ))),
        },
        None if manifest_layout_is_modern(dataset) => Err(OmniError::manifest(
            "__manifest has the current manifest layout but no internal-schema stamp. \
             This may be an interrupted `omnigraph init` from an older binary, which \
             stamped `__manifest` in a separate commit, or damaged or externally \
             modified metadata. OmniGraph cannot safely distinguish those cases and \
             will not open the graph. If you know initialization never completed, \
             delete the graph root and run `omnigraph init` again. Otherwise preserve \
             the root and investigate or restore from a known-good backup; do not \
             reinitialize it in place.",
        )),
        None => {
            refuse_if_stamp_unsupported(manifest::V1)?;
            Ok(manifest::V1)
        }
    }
}

/// Whether the schema has the stable-identity columns of v5 or the packed record of
/// v12. Stamping began before both, so an unstamped graph with either one is not a v1
/// graph.
fn manifest_layout_is_modern(dataset: &Dataset) -> bool {
    (dataset.schema().field("stable_table_id").is_some()
        && dataset.schema().field("table_incarnation_id").is_some())
        || dataset.schema().field(RECORD_COLUMN).is_some()
}

pub(crate) fn guard_row_layout(dataset: &Dataset) -> Result<()> {
    refuse_if_stamp_unsupported(guard_stamp(dataset)?)
}

/// The served range as one predicate, so that no preflight drifts from the open guard.
pub fn is_served_stamp(stamp: u32) -> bool {
    (MIN_SUPPORTED_INTERNAL_SCHEMA_VERSION..=INTERNAL_MANIFEST_SCHEMA_VERSION).contains(&stamp)
}

/// Refuse a stamp outside the served range, in either direction, and name the way out:
/// a newer omnigraph, the offline `omnigraph upgrade`, or export and load. Every open
/// path shares it, so a caller cannot enforce the floor without the ceiling.
pub fn refuse_if_stamp_unsupported(stamp: u32) -> Result<()> {
    if stamp > INTERNAL_MANIFEST_SCHEMA_VERSION {
        return Err(OmniError::manifest(format!(
            "__manifest is stamped at internal schema v{} but this binary reads only v{} to v{} \
             — upgrade omnigraph before opening this graph",
            stamp, MIN_SUPPORTED_INTERNAL_SCHEMA_VERSION, INTERNAL_MANIFEST_SCHEMA_VERSION,
        )));
    }
    if is_upgrade_source(stamp) {
        return Err(OmniError::manifest(format!(
            "__manifest is stamped at internal schema v{stamp}, but this omnigraph reads only v{min} to v{current}. \
             This graph was created by omnigraph {release}. For a standalone root, stop all readers, writers and \
             maintenance, retain a verified backup of the whole root, and run `omnigraph upgrade <graph> --check` \
             and then `omnigraph upgrade <graph>`; the upgrade keeps the graph's branches and commit history. \
             A cluster-managed graph has no in-place route yet: with {release} run \
             `omnigraph export <graph> > graph.jsonl`, then with this binary run \
             `omnigraph init --schema <schema.pg> <new-graph>` and \
             `omnigraph load --mode overwrite --data graph.jsonl <new-graph>`. \
             (Data, vectors, and blobs are preserved by the rebuild; commit history and branches are not.) \
             See docs/user/operations/upgrade.md.",
            min = MIN_SUPPORTED_INTERNAL_SCHEMA_VERSION,
            current = INTERNAL_MANIFEST_SCHEMA_VERSION,
            release = release_for_internal_schema_version(stamp),
        )));
    }
    if stamp < MIN_SUPPORTED_INTERNAL_SCHEMA_VERSION {
        return Err(OmniError::manifest(format!(
            "__manifest is stamped at internal schema v{stamp}, but this omnigraph reads only v{min} to v{current}. \
             This graph was created by omnigraph {release}. Rebuild it: with an omnigraph {release} binary run \
             `omnigraph export <graph> > graph.jsonl`, relocate each record's `data.id` to the top-level `id`, \
             then with this binary run \
             `omnigraph init --schema <schema.pg> <new-graph>` and \
             `omnigraph load --mode overwrite --data graph.jsonl <new-graph>`. \
             (Data, vectors, and blobs are preserved; commit history and branches are not.) \
             See docs/user/operations/upgrade.md.",
            min = MIN_SUPPORTED_INTERNAL_SCHEMA_VERSION,
            current = INTERNAL_MANIFEST_SCHEMA_VERSION,
            release = release_for_internal_schema_version(stamp),
        )));
    }
    Ok(())
}

/// Schema-metadata key the offline storage upgrade sets on main's `__manifest`
/// from its fence to its activation; the value is the [`UpgradeIntent`] JSON.
/// Normal open refuses a graph that carries it.
pub const UPGRADE_PENDING_KEY: &str = catalog::UPGRADE_PENDING_KEY;

/// Schema-metadata key holding the [`BranchReceipt`] JSON a conversion leaves
/// on every ref it converted; it stays after activation.
#[doc(hidden)]
pub const UPGRADE_RECEIPT_KEY: &str = catalog::UPGRADE_RECEIPT_KEY;

/// The most live refs, main included, one upgrade converts.
#[doc(hidden)]
pub const MAX_BRANCHES: usize = 1024;

/// The byte budget of the intent JSON and of a receipt JSON.
#[doc(hidden)]
pub const MAX_INTENT_BYTES: usize = 1024 * 1024;

/// The one protocol this binary runs, for every source format; the intent records it.
#[doc(hidden)]
pub const UPGRADE_PROTOCOL: u32 = catalog::upgrade_intent::V6;

/// A storage format the upgrade converts from: the two stamps of release
/// 0.11.x, whose schema contract is the three schema objects at the graph
/// root, and 13, whose contract is the `schema_contract` row of `__manifest`.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpgradeSource {
    Stamp8,
    Stamp9,
    Stamp13,
}

impl UpgradeSource {
    pub const ALL: [Self; 3] = [Self::Stamp8, Self::Stamp9, Self::Stamp13];

    pub const fn stamp(self) -> u32 {
        match self {
            Self::Stamp8 => manifest::V8,
            Self::Stamp9 => manifest::V9,
            Self::Stamp13 => manifest::V13,
        }
    }

    pub fn from_stamp(stamp: u32) -> Option<Self> {
        Self::ALL.into_iter().find(|source| source.stamp() == stamp)
    }

    pub const fn contract_in_row(self) -> bool {
        matches!(self, Self::Stamp13)
    }
}

#[doc(hidden)]
pub const UPGRADE_SOURCE_FORMATS: [u32; 3] = [
    UpgradeSource::Stamp8.stamp(),
    UpgradeSource::Stamp9.stamp(),
    UpgradeSource::Stamp13.stamp(),
];

/// For a standalone root only: a cluster-managed graph is rebuilt by export and load.
#[doc(hidden)]
pub fn is_upgrade_source(stamp: u32) -> bool {
    UpgradeSource::from_stamp(stamp).is_some()
}

/// A live ref pinned at the version the upgrade converts; `parent_version`
/// is 0 for main and the fork version for a named ref. A receipt an earlier
/// route left carries no `parent_version` and reads as 0.
#[doc(hidden)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SourceBranch {
    pub native: Option<String>,
    pub identity: BranchIdentifier,
    pub version: u64,
    #[serde(default)]
    pub parent_version: u64,
}

/// The `__schema_apply_lock__` ref that a 0.11.x schema apply did not release. The
/// upgrade retires it once main is fenced.
#[doc(hidden)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SourceLock {
    pub native: String,
    pub identity: BranchIdentifier,
}

/// What the fence binds. `branches` holds the live refs at their source versions, main
/// last, and `retire` the refs retired after the fence.
#[doc(hidden)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct UpgradeIntent {
    pub protocol: u32,
    pub attempt: String,
    pub source_format: u32,
    pub target_format: u32,
    pub graph_identity: String,
    pub branches: Vec<SourceBranch>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub retire: Vec<SourceLock>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_contract: Option<UpgradeSchemaContract>,
    pub legacy: LegacyPlan,
}

/// The identity and the hashes of the exact texts of main's schema contract at the
/// fence. `content_sha256` names its archive under `__history/schemas/`, which is
/// written before the fence: a fenced rerun reads the contract from there.
#[doc(hidden)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct UpgradeSchemaContract {
    pub identity: SchemaContractHead,
    pub source_sha256: String,
    pub ir_sha256: String,
    pub content_sha256: String,
}

impl UpgradeSchemaContract {
    pub fn from_row(row: &SchemaContractRow) -> Result<Self> {
        Ok(Self {
            identity: row.head.clone(),
            source_sha256: format!("{:x}", Sha256::digest(row.source.as_bytes())),
            ir_sha256: format!("{:x}", Sha256::digest(row.ir.as_bytes())),
            content_sha256: crate::history::schema_content_hash(row)?,
        })
    }

    pub fn validate_row(&self, row: &SchemaContractRow) -> Result<()> {
        if *self != Self::from_row(row)? {
            return Err(invalid(
                "upgrade schema contract identity or exact text changed",
            ));
        }
        Ok(())
    }
}

/// What a converted ref carries under [`UPGRADE_RECEIPT_KEY`]: a pure
/// function of the intent and the ref's source pin.
#[doc(hidden)]
#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BranchReceipt {
    protocol: u32,
    attempt: String,
    source: SourceBranch,
}

fn invalid(message: impl Into<String>) -> OmniError {
    OmniError::manifest(message)
}

fn valid_sha256(hash: &str) -> bool {
    hash.len() == 64 && hash.bytes().all(|byte| byte.is_ascii_hexdigit())
}

impl UpgradeIntent {
    /// Refuse an intent this binary cannot own: another route, an unknown legacy layout
    /// version, or pins that do not name one main last among distinct live refs.
    pub fn validate(&self) -> Result<()> {
        let known = LegacyLayout::CURRENT.version;
        if self.legacy.layout.version != known {
            return Err(invalid(format!(
                "storage upgrade intent names legacy layout version {}, which this build does \
                 not know (it writes layout version {known}); finish the upgrade with the \
                 executable that fenced the graph",
                self.legacy.layout.version
            )));
        }
        let route = self.protocol == UPGRADE_PROTOCOL
            && is_upgrade_source(self.source_format)
            && self.target_format == IN_PLACE_UPGRADE_TARGET;
        let contract_valid = self.schema_contract.as_ref().is_some_and(|contract| {
            contract.identity.schema_identity_domain == self.graph_identity
                && u64::from(contract.identity.schema_identity_version)
                    != crate::row::INHERITED_SCHEMA_IDENTITY_VERSION
                && contract
                    .identity
                    .schema_ir_hash
                    .strip_prefix("sha256:")
                    .is_some_and(valid_sha256)
                && valid_sha256(&contract.source_sha256)
                && valid_sha256(&contract.ir_sha256)
                && valid_sha256(&contract.content_sha256)
        });
        let mut names = HashSet::new();
        let branches_valid = !self.branches.is_empty()
            && self.branches.len() <= MAX_BRANCHES
            && self
                .branches
                .last()
                .is_some_and(|branch| branch.native.is_none())
            && self.branches.iter().all(|branch| {
                branch.version != 0
                    && branch.native.is_none() == (branch.parent_version == 0)
                    && branch.parent_version <= branch.version
                    && names.insert(branch.native.as_deref())
            });
        let retire_valid = self
            .retire
            .iter()
            .all(|lock| !lock.native.is_empty() && names.insert(Some(lock.native.as_str())));
        if !route
            || !contract_valid
            || !branches_valid
            || !retire_valid
            || !valid_sha256(&self.legacy.directory_sha256)
            || self.attempt.parse::<ulid::Ulid>().is_err()
            || self.graph_identity.is_empty()
        {
            return Err(invalid("unsupported or ambiguous storage upgrade intent"));
        }
        Ok(())
    }
}

/// `None` when `dataset` carries no [`UPGRADE_PENDING_KEY`]. An intent this binary
/// cannot own is an error, never `None`.
#[doc(hidden)]
pub fn intent_from(dataset: &Dataset) -> Result<Option<UpgradeIntent>> {
    let Some(json) = dataset.schema().metadata.get(UPGRADE_PENDING_KEY) else {
        return Ok(None);
    };
    if json.len() > MAX_INTENT_BYTES {
        return Err(invalid(
            "storage upgrade intent exceeds the metadata budget",
        ));
    }
    let intent: UpgradeIntent = serde_json::from_str(json)
        .map_err(|e| invalid(format!("unrecognized upgrade ownership: {e}")))?;
    intent.validate()?;
    Ok(Some(intent))
}

/// The refusal for a graph that carries [`UPGRADE_PENDING_KEY`]: how to resume
/// an intent this binary owns, or how to preserve one it cannot read.
pub fn recovery_guidance(dataset: &Dataset) -> String {
    let unknown = match intent_from(dataset) {
        Ok(Some(intent)) => {
            return format!(
                "storage upgrade recovery required: this graph carries the pending storage \
                 conversion of attempt {} to format v{}. Keep the graph offline: stop all \
                 readers, writers and maintenance, retain the backup taken before the attempt, \
                 and rerun `omnigraph upgrade <graph>` without `--check` with this executable; \
                 the upgrade resumes the existing attempt.",
                intent.attempt, intent.target_format
            );
        }
        Ok(None) => "the marker is absent".to_string(),
        Err(error) => error.to_string(),
    };
    format!(
        "storage upgrade recovery required: this graph carries a pending storage conversion \
         whose ownership this executable cannot establish ({unknown}). Keep the graph offline: \
         stop all readers, writers and maintenance, preserve the graph root and its backup, \
         run `omnigraph upgrade <graph> --check` for read-only diagnostics, and finish the \
         conversion with the omnigraph executable that started it. Never delete the marker."
    )
}

#[doc(hidden)]
pub fn receipt(branch: &SourceBranch, intent: &UpgradeIntent) -> BranchReceipt {
    BranchReceipt {
        protocol: intent.protocol,
        attempt: intent.attempt.clone(),
        source: branch.clone(),
    }
}

/// Whether `dataset`, the head of the ref `source` pins, already carries this
/// intent's conversion: its receipt, the target stamp, and exactly the
/// versions the protocol adds (one on a named ref; the fence and the
/// conversion on main, plus the activation once the key is gone). A receipt
/// an earlier route left on an unconverted head reads as not completed; any
/// other receipt, stamp or version is refused.
#[doc(hidden)]
pub fn branch_completed(
    dataset: &Dataset,
    source: &SourceBranch,
    intent: &UpgradeIntent,
) -> Result<bool> {
    let Some(raw) = dataset.schema().metadata.get(UPGRADE_RECEIPT_KEY) else {
        return Ok(false);
    };
    if raw.len() > MAX_INTENT_BYTES {
        return Err(invalid(
            "storage upgrade receipt exceeds the metadata budget",
        ));
    }
    let found: BranchReceipt =
        serde_json::from_str(raw).map_err(|e| invalid(format!("invalid upgrade receipt: {e}")))?;
    let fenced = dataset.schema().metadata.contains_key(UPGRADE_PENDING_KEY);
    let main = source.native.is_none();
    if found != receipt(source, intent) {
        let source_head = source
            .version
            .checked_add(u64::from(main && fenced))
            .ok_or_else(|| invalid("upgrade version overflow"))?;
        if intent.protocol > found.protocol
            && found.attempt != intent.attempt
            && dataset.version().version == source_head
        {
            return Ok(false);
        }
        return Err(invalid("foreign upgrade receipt"));
    }
    if read_stamp(dataset) != Some(intent.target_format) {
        return Err(invalid("upgrade receipt has an incompatible format"));
    }
    let expected = source
        .version
        .checked_add(if main { 2 } else { 1 })
        .and_then(|converted| converted.checked_add(u64::from(main && !fenced)))
        .ok_or_else(|| invalid("upgrade version overflow"))?;
    if dataset.version().version != expected {
        return Err(invalid(
            "upgraded branch moved while conversion was incomplete",
        ));
    }
    Ok(true)
}

/// The stamp-only route: one metadata-only commit that stamps a ref `target` and keeps
/// every other key and every row.
#[doc(hidden)]
pub fn stamp_operation(target: u32) -> Operation {
    stamp_rows_operation(target, Vec::new())
}

/// [`stamp_operation`] for main when it crosses [`BRANCH_ROWS_STAMP`]. `rows` are the
/// config entries written in the same commit: one `branch` row per live ref and one
/// retired row per retired ref (RFC "Branch existence in the catalog" §Upgrade).
#[doc(hidden)]
pub fn stamp_rows_operation(target: u32, rows: Vec<(String, String)>) -> Operation {
    let config_updates = (!rows.is_empty()).then(|| UpdateMap {
        update_entries: rows.into_iter().map(Into::into).collect(),
        replace: false,
    });
    Operation::UpdateConfig {
        config_updates,
        table_metadata_updates: None,
        field_metadata_updates: HashMap::new(),
        schema_metadata_updates: Some(UpdateMap {
            update_entries: vec![
                (INTERNAL_SCHEMA_VERSION_KEY.to_string(), target.to_string()).into(),
            ],
            replace: false,
        }),
    }
}

/// The fence: the stamp and the intent land on main in one metadata-only commit.
#[doc(hidden)]
pub fn fence_operation(intent: String, target: u32) -> Operation {
    Operation::UpdateConfig {
        config_updates: None,
        table_metadata_updates: None,
        field_metadata_updates: HashMap::new(),
        schema_metadata_updates: Some(UpdateMap {
            update_entries: vec![
                (INTERNAL_SCHEMA_VERSION_KEY.to_string(), target.to_string()).into(),
                (UPGRADE_PENDING_KEY.to_string(), intent).into(),
            ],
            replace: false,
        }),
    }
}

#[cfg(any(test, feature = "test-util"))]
pub async fn set_stamp(dataset: &mut Dataset, version: u32) -> Result<()> {
    dataset
        .update_schema_metadata([(INTERNAL_SCHEMA_VERSION_KEY.to_string(), version.to_string())])
        .await
        .map_err(OmniError::storage)?;
    Ok(())
}

/// Synthesize a graph of another format. Only the stamp changes and the rows keep the
/// current layout, which is enough for the guard: it reads the stamp alone.
#[cfg(any(test, feature = "test-util"))]
pub async fn set_stamp_for_test(dataset: &mut Dataset, version: u32) -> Result<()> {
    set_stamp(dataset, version).await
}

#[cfg(test)]
pub async fn set_raw_stamp_for_test(dataset: &mut Dataset, value: &str) -> Result<()> {
    dataset
        .update_schema_metadata([(INTERNAL_SCHEMA_VERSION_KEY.to_string(), value.to_string())])
        .await
        .map_err(OmniError::storage)?;
    Ok(())
}

/// The state an older binary left when its init died between the Create commit and the
/// stamp commit.
#[cfg(test)]
pub async fn remove_stamp_for_test(dataset: &mut Dataset) -> Result<()> {
    let remaining: Vec<(String, String)> = dataset
        .schema()
        .metadata
        .iter()
        .filter(|(k, _)| k.as_str() != INTERNAL_SCHEMA_VERSION_KEY)
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    dataset
        .update_schema_metadata(remaining)
        .replace()
        .await
        .map_err(OmniError::storage)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unsupported_guard_accepts_exactly_the_supported_range() {
        assert_eq!(stamp_for_system_columns(SYSTEM_COLUMNS_LEGACY).unwrap(), 20);
        assert_eq!(stamp_for_system_columns(SYSTEM_COLUMNS_V3).unwrap(), 20);
        assert!(stamp_for_system_columns(omnigraph_compiler::SYSTEM_COLUMNS_META).is_err());
        assert_eq!(
            (
                MIN_SUPPORTED_INTERNAL_SCHEMA_VERSION,
                INTERNAL_MANIFEST_SCHEMA_VERSION
            ),
            (14, 20)
        );
        assert_eq!(
            (
                UNPUBLISHED_COMMITS_STAMP,
                BLOCK_REGISTRY_STAMP,
                UNATTACHED_BRANCHES_STAMP,
                CONTROL_FACTS_STAMP,
                BRANCH_ROWS_STAMP,
                ADMISSION_CLAIM_STAMP,
                CLEANUP_RELEASE_STAMP
            ),
            (15, 15, 16, 17, 18, 19, INTERNAL_MANIFEST_SCHEMA_VERSION)
        );
        assert!(require_unpublished_commits(15).is_ok());
        let fenced = require_unattached_branches(15).unwrap_err().to_string();
        assert!(
            fenced.contains("unattached graph branches need v16")
                && fenced.contains("`omnigraph upgrade <graph>`"),
            "got: {fenced}"
        );
        assert!(require_unattached_branches(16).is_ok());
        for stamp in MIN_SUPPORTED_INTERNAL_SCHEMA_VERSION..=INTERNAL_MANIFEST_SCHEMA_VERSION {
            assert!(
                refuse_if_stamp_unsupported(stamp).is_ok(),
                "stamp v{stamp} is within [MIN, CURRENT] and must be accepted"
            );
        }
        let below = refuse_if_stamp_unsupported(MIN_SUPPORTED_INTERNAL_SCHEMA_VERSION - 1)
            .expect_err("a sub-floor stamp must be refused")
            .to_string();
        assert!(below.contains("reads only v14 to v20"), "got: {below}");
        assert!(
            below.contains(release_for_internal_schema_version(
                MIN_SUPPORTED_INTERNAL_SCHEMA_VERSION - 1
            )),
            "got: {below}"
        );
        assert!(
            below.contains(
                "For a standalone root, stop all readers, writers and maintenance, retain a \
                 verified backup of the whole root, and run `omnigraph upgrade <graph> --check` \
                 and then `omnigraph upgrade <graph>`"
            ),
            "got: {below}"
        );
        assert!(
            below.contains(
                "A cluster-managed graph has no in-place route yet: with a main development \
                 build from 2026-10-01 to 2026-10-04 (schema contract in manifest) run \
                 `omnigraph export <graph> > graph.jsonl`"
            ),
            "got: {below}"
        );
        let legacy = refuse_if_stamp_unsupported(7)
            .expect_err("a v7 stamp must be refused")
            .to_string();
        assert!(
            legacy.contains("an unreleased v7 development build"),
            "got: {legacy}"
        );
        assert_eq!(UPGRADE_PROTOCOL, 6);
        assert_eq!(
            UPGRADE_SOURCE_FORMATS,
            [8, 9, MIN_SUPPORTED_INTERNAL_SCHEMA_VERSION - 1]
        );
        for stamp in 1..MIN_SUPPORTED_INTERNAL_SCHEMA_VERSION {
            let refusal = refuse_if_stamp_unsupported(stamp)
                .expect_err("a sub-floor stamp is refused")
                .to_string();
            assert!(refusal.contains("omnigraph export"), "v{stamp}: {refusal}");
            assert!(
                refusal.contains(release_for_internal_schema_version(stamp)),
                "v{stamp}: {refusal}"
            );
            if [8, 9, 13].contains(&stamp) {
                assert!(is_upgrade_source(stamp), "v{stamp}");
                assert!(
                    refusal.contains(
                        "run `omnigraph upgrade <graph> --check` and then `omnigraph upgrade \
                         <graph>`"
                    ),
                    "v{stamp}: {refusal}"
                );
            } else {
                assert!(!is_upgrade_source(stamp), "v{stamp}");
                assert!(
                    !refusal.contains("omnigraph upgrade") && !refusal.contains("in-place"),
                    "v{stamp}: {refusal}"
                );
            }
        }
        assert!(!is_upgrade_source(0) && !is_upgrade_source(INTERNAL_MANIFEST_SCHEMA_VERSION));
        let released = refuse_if_stamp_unsupported(9)
            .expect_err("a v9 stamp must be refused")
            .to_string();
        assert!(
            released.contains(
                "This graph was created by omnigraph 0.11.x. For a standalone root, stop all \
                 readers, writers and maintenance"
            ) && released.contains(
                "A cluster-managed graph has no in-place route yet: with 0.11.x run `omnigraph \
                 export <graph> > graph.jsonl`"
            ),
            "got: {released}"
        );
        let future_stamp = INTERNAL_MANIFEST_SCHEMA_VERSION + 1;
        let future = refuse_if_stamp_unsupported(future_stamp)
            .expect_err("the first unsupported future stamp must be refused")
            .to_string();
        assert!(
            future.contains(&format!("internal schema v{future_stamp}")),
            "got: {future}"
        );
        assert!(future.contains("reads only v14 to v20"), "got: {future}");
        assert!(future.contains("upgrade omnigraph"), "got: {future}");
    }

    #[test]
    fn v17_a_publish_writes_back_the_loaded_stamp_with_a_floor_of_16() {
        assert_eq!(
            [14, 15, 16, 17, 18, 19, 20].map(stamp_after_publish),
            [
                16,
                16,
                16,
                CONTROL_FACTS_STAMP,
                BRANCH_ROWS_STAMP,
                ADMISSION_CLAIM_STAMP,
                CLEANUP_RELEASE_STAMP
            ]
        );
    }

    #[test]
    fn v18_branch_rows_need_their_stamp() {
        assert_eq!(BRANCH_ROWS_STAMP, CONTROL_FACTS_STAMP + 1);
        assert!(!supports_branch_rows(CONTROL_FACTS_STAMP));
        assert!(supports_branch_rows(BRANCH_ROWS_STAMP));
        let refused = require_branch_rows(CONTROL_FACTS_STAMP)
            .unwrap_err()
            .to_string();
        assert!(
            refused.contains("branch rows need v18")
                && refused.contains("`omnigraph upgrade <graph>`"),
            "got: {refused}"
        );
        assert!(require_branch_rows(BRANCH_ROWS_STAMP).is_ok());
    }

    #[test]
    fn release_names_the_writing_line_for_each_stamp() {
        assert_eq!(release_for_internal_schema_version(3), "0.6.2 to 0.7.2");
        assert_eq!(release_for_internal_schema_version(4), "0.8.x");
        assert!(release_for_internal_schema_version(5).contains("unreleased final-v5"));
        assert!(release_for_internal_schema_version(5).contains("46b6d908"));
        assert_eq!(release_for_internal_schema_version(6), "0.9.x or 0.10.x");
        assert_eq!(
            release_for_internal_schema_version(7),
            "an unreleased v7 development build"
        );
        assert_eq!(
            [10, 11, 12, 13, 14, 15, 16].map(release_for_internal_schema_version),
            [
                "a main development build from 2026-09-21 to 2026-09-25 (detached table commits)",
                "a main development build from 2026-09-25 to 2026-09-28 (detached-only tables)",
                "a main development build from 2026-09-28 to 2026-10-01 (packed catalog record)",
                "a main development build from 2026-10-01 to 2026-10-04 (schema contract in manifest)",
                "a main development build from 2026-10-04 to 2026-10-10 (history released to immutable extents)",
                "a main development build from 2026-10-10 to 2026-10-11 (block registry)",
                "0.14.x or 0.15.0",
            ]
        );
        assert_eq!(
            release_for_internal_schema_version(99),
            "an unrecognized older release"
        );
        let err = refuse_if_stamp_unsupported(3).unwrap_err().to_string();
        assert!(err.contains("0.6.2 to 0.7.2"), "got: {err}");
        assert!(err.contains("omnigraph export"), "got: {err}");
    }
}
