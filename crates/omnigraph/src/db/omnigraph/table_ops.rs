use super::*;
use crate::dataset_index::is_full_text_index;
use crate::error::{ManifestConflictDetails, ManifestError, missing_graph_type_at_snapshot};
use crate::seams::{decide_seam, fail};
use crate::table_store::{RefreshedIndex, TableStore};
use futures::{StreamExt, TryStreamExt};
use lance::index::DatasetIndexExt;
use lance_table::format::IndexMetadata;
use omnigraph_compiler::types::PropIndexKind;
use omnigraph_core::dataset_index::ScalarIndexFamily;

pub(super) async fn graph_index(db: &Omnigraph) -> Result<Arc<crate::graph_index::GraphIndex>> {
    let (resolved, catalog) = db.capture_current_read_view().await?;
    // Whole-graph entry point: cover every edge type. Query execution scopes to
    // the edges it actually traverses (see `referenced_edge_types`).
    let edge_types: std::collections::HashMap<String, (String, String)> = catalog
        .edge_types
        .iter()
        .map(|(name, et)| (name.clone(), (et.from_type.clone(), et.to_type.clone())))
        .collect();
    db.runtime_cache
        .graph_index(
            &resolved.snapshot,
            &edge_types,
            db.storage_adapter(),
            catalog.system_columns,
        )
        .await
}

pub(super) async fn graph_index_for_snapshot(
    db: &Omnigraph,
    snapshot: &Snapshot,
    edge_types: &std::collections::HashMap<String, (String, String)>,
    system_columns: SystemColumns,
) -> Result<Arc<crate::graph_index::GraphIndex>> {
    db.runtime_cache
        .graph_index(snapshot, edge_types, db.storage_adapter(), system_columns)
        .await
}

pub(super) async fn ensure_indices_as(
    db: &Omnigraph,
    actor: Option<&str>,
) -> Result<IndexBuildResult> {
    let current_branch = db
        .coordinator
        .load_full()
        .current_branch()
        .map(str::to_string);
    ensure_indices_on_as(db, current_branch.as_deref().unwrap_or("main"), actor).await
}

pub(super) async fn ensure_indices_on_as(
    db: &Omnigraph,
    branch: &str,
    actor: Option<&str>,
) -> Result<IndexBuildResult> {
    let branch = normalize_branch_name(branch)?;
    let public_branch = branch.as_deref().unwrap_or("main");
    db.enforce(
        omnigraph_policy::PolicyAction::Maintain,
        &omnigraph_policy::ResourceScope::Branch(public_branch.to_string()),
        actor,
    )?;
    let outcome =
        maintain_indices_for_branch(db, branch.as_deref(), IndexMaintenanceMode::Ensure, actor)
            .await?;
    Ok(IndexBuildResult {
        branch: public_branch.to_string(),
        graph_commit_id: outcome.graph_commit_id,
        indexes: outcome.built_indexes,
        pending: outcome.pending,
    })
}

/// The state of one declared index, as a read observes it. Derived from the
/// published state alone ([invariant 7](../../../../docs/dev/invariants.md):
/// physical acceleration changes cost, never an answer), from the same
/// enumeration (`declared_indexes`) and the same segment rules `index build`
/// plans with, so report and build cannot drift.
/// RFC 0046's `degraded` is `Lagging`. No state says an index refuses a query:
/// no query reads a full-text index, so none can refuse one.
///
/// Every state but `Current` and `Unsupported` is one an Omnigraph command
/// (or, for `Unbuildable`, the data) clears; `Unsupported` is a fact about the
/// schema's declaration, which only a schema change clears.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum IndexState {
    /// Built, and covers every current entity.
    Current,
    /// Declared and never built: lookups scan.
    Missing,
    /// Built, but entities written since are not covered (or coverage is
    /// unknown): those are read by a scan beside the index.
    Lagging,
    /// Declared, and cannot be built yet because of the data (a vector
    /// property with no vectors to train on). Clears when the data allows and
    /// `index build` runs.
    Unbuildable,
    /// Declared, and Omnigraph builds no such index: a multi-property
    /// `@index`, or an `@index` on an edge property. No command
    /// clears it; the schema declaration does. A standing fact, not an alarm.
    Unsupported,
}

impl IndexState {
    pub const ALL: [Self; 5] = [
        Self::Current,
        Self::Missing,
        Self::Lagging,
        Self::Unbuildable,
        Self::Unsupported,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Current => "current",
            Self::Missing => "missing",
            Self::Lagging => "lagging",
            Self::Unbuildable => "unbuildable",
            Self::Unsupported => "unsupported",
        }
    }

    /// Whether the state asks for action: everything but `Current` and the
    /// standing `Unsupported`.
    pub fn needs_attention(self) -> bool {
        !matches!(self, Self::Current | Self::Unsupported)
    }
}

/// What clears a state that is not `current`, as a closed token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexRemedy {
    /// `index build` (a served cluster: the `optimize` operation).
    IndexBuild,
    /// `index rebuild --kind full-text`. Ordinary builds never fold a
    /// full-text index, so an `@index(fulltext)` reads `lagging` after every
    /// later load until this runs: that is its steady state, and it costs no
    /// query anything, since none reads it.
    FullTextRebuild,
    /// Load vectors for the property, then `index build`.
    LoadVectors,
    /// Only a schema change: the declaration is not one an index is built for.
    SchemaChange,
    /// No command repairs it yet (unknown coverage of a BTREE or vector index).
    None,
}

impl IndexRemedy {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::IndexBuild => "index_build",
            Self::FullTextRebuild => "full_text_rebuild",
            Self::LoadVectors => "load_vectors",
            Self::SchemaChange => "schema_change",
            Self::None => "none",
        }
    }
}

/// How many indexes are in each state: the one tally every surface (`/readyz`,
/// `upgrade --check`) derives from a report.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IndexStateCounts {
    pub current: u64,
    pub missing: u64,
    pub lagging: u64,
    pub unbuildable: u64,
    pub unsupported: u64,
}

impl IndexStateCounts {
    fn slot(&mut self, state: IndexState) -> &mut u64 {
        match state {
            IndexState::Current => &mut self.current,
            IndexState::Missing => &mut self.missing,
            IndexState::Lagging => &mut self.lagging,
            IndexState::Unbuildable => &mut self.unbuildable,
            IndexState::Unsupported => &mut self.unsupported,
        }
    }

    pub fn add(&mut self, other: Self) {
        for state in IndexState::ALL {
            let mut other = other;
            *self.slot(state) += *other.slot(state);
        }
    }
}

/// One declared index of one type and what a read finds of it. `reason` is an
/// open token set (a state's machine-readable cause); `message` is free text
/// for people, never contract.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexStatus {
    pub type_key: String,
    /// A declared property, or the identity or endpoint property every type
    /// indexes by default.
    pub property: String,
    pub kind: BuiltIndexKind,
    pub state: IndexState,
    pub reason: Option<&'static str>,
    /// What clears the state, as a token a caller can act on without reading
    /// `message`: see [`IndexRemedy`]. `None` for `current`.
    pub remedy: Option<IndexRemedy>,
    pub message: Option<String>,
    /// Entities the index covers and does not cover (deleted ones excluded).
    /// `None` when coverage is unknown or cannot be counted.
    pub entities_indexed: Option<u64>,
    pub entities_unindexed: Option<u64>,
}

/// The status of every declared index of a branch's types, from one pinned
/// snapshot, in type-key then declaration order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexStatusReport {
    pub graph_branch: String,
    pub graph_manifest_version: u64,
    pub indexes: Vec<IndexStatus>,
}

impl IndexStatusReport {
    /// Indexes in any state but [`IndexState::Current`].
    pub fn not_current(&self) -> impl Iterator<Item = &IndexStatus> {
        self.indexes
            .iter()
            .filter(|index| index.state != IndexState::Current)
    }

    /// Indexes whose state asks for action ([`IndexState::needs_attention`]).
    pub fn needing_attention(&self) -> impl Iterator<Item = &IndexStatus> {
        self.indexes
            .iter()
            .filter(|index| index.state.needs_attention())
    }

    /// The tally of the report by state.
    pub fn counts(&self) -> IndexStateCounts {
        let mut counts = IndexStateCounts::default();
        for index in &self.indexes {
            *counts.slot(index.state) += 1;
        }
        counts
    }
}

/// Entities of one fragment, deletions excluded: `None` when its metadata
/// does not say (legacy fragments).
fn fragment_entities(fragment: &lance_table::format::Fragment) -> Option<u64> {
    let physical = u64::try_from(fragment.physical_rows?).ok()?;
    let deleted = match &fragment.deletion_file {
        None => 0,
        Some(file) => u64::try_from(file.num_deleted_rows?).ok()?,
    };
    Some(physical.saturating_sub(deleted))
}

/// A declaration Omnigraph never builds an index for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum UnsupportedIndex {
    /// A multi-property `@index`.
    Composite,
    /// An `@index` on an edge property: edges receive only the identity and
    /// endpoint BTREEs.
    EdgeProperty,
}

impl UnsupportedIndex {
    fn reason(self) -> &'static str {
        match self {
            Self::Composite => "composite_unsupported",
            Self::EdgeProperty => "edge_index_unsupported",
        }
    }

    fn message(self) -> &'static str {
        match self {
            Self::Composite => {
                "multi-property indexes are not built; declare single-property indexes"
            }
            Self::EdgeProperty => {
                "indexes on edge properties are not built; edges index only their identity and endpoints"
            }
        }
    }
}

/// One declared index of a table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct DeclaredIndex {
    /// The public name: a declared property, the comma-joined properties of a
    /// composite, or `@id`, `@src`, `@dst` for the identity and endpoint
    /// indexes every table has, whatever the storage vintage spells them.
    pub(super) property: String,
    /// The physical column the index is keyed on (the system column for the
    /// logical `@id`, `@src`, `@dst`); equal to `property` for a declared one.
    pub(super) column: String,
    pub(super) kind: BuiltIndexKind,
    /// The declared distance of a vector index: an index built for another
    /// distance is never used, so it does not count as built.
    pub(super) distance: Option<omnigraph_compiler::schema::vector::VectorDistance>,
    pub(super) unsupported: Option<UnsupportedIndex>,
}

/// The indexes a table declares, in declaration order: the one enumeration
/// that `index build` plans from ([`plan_index_work_on_dataset_for_catalog`])
/// and `index status` reports on. Every table has an identity BTREE, and an
/// edge its endpoint BTREEs, under the logical names `@id`, `@src`, `@dst`. A
/// node type's declared `@index` and `@key` properties follow, one entry for
/// each index kind the declaration builds (`NodeType::property_index_kinds`:
/// a plain `@index` on a free-text String is an NGRAM and a BTREE); the ones
/// Omnigraph does not build are marked `unsupported`. Not declared, so not
/// listed: the composite entry a multi-property `@key` implies (an identity,
/// not an index the user wrote).
pub(super) fn declared_indexes(catalog: &Catalog, table_key: &str) -> Vec<DeclaredIndex> {
    let columns = catalog.system_columns;
    let system = |logical: &str, column: &str| DeclaredIndex {
        property: logical.to_string(),
        column: column.to_string(),
        kind: BuiltIndexKind::Btree,
        distance: None,
        unsupported: None,
    };
    let declared_index = |property: String, kind, unsupported| DeclaredIndex {
        column: property.clone(),
        property,
        kind,
        distance: None,
        unsupported,
    };
    if let Some(type_name) = table_key.strip_prefix("edge:") {
        let mut declared = vec![
            system("@id", columns.id),
            system("@src", columns.src),
            system("@dst", columns.dst),
        ];
        if let Some(edge_type) = catalog.edge_types.get(type_name) {
            for index_cols in &edge_type.indices {
                declared.push(declared_index(
                    index_cols.join(","),
                    BuiltIndexKind::Btree,
                    Some(UnsupportedIndex::EdgeProperty),
                ));
            }
        }
        return declared;
    }
    let mut declared = vec![system("@id", columns.id)];
    let Some(node_type) = table_key
        .strip_prefix("node:")
        .and_then(|type_name| catalog.node_types.get(type_name))
    else {
        return declared;
    };
    for index_cols in &node_type.indices {
        if index_cols.len() != 1 {
            // A multi-property `@key` implies this entry; it is the key, not a
            // declared index.
            if node_type.key.as_ref() == Some(index_cols) {
                continue;
            }
            declared.push(declared_index(
                index_cols.join(","),
                BuiltIndexKind::Btree,
                Some(UnsupportedIndex::Composite),
            ));
            continue;
        }
        let property = &index_cols[0];
        if !node_type.properties.contains_key(property) {
            continue;
        }
        // Every type a single-property `@index` may name builds at least one
        // kind: the schema refuses an `@index` on a `Blob`, and a list holds
        // neither a `Blob` nor a `Vector`.
        for kind in node_type.property_index_kinds(property) {
            let kind = BuiltIndexKind::from(*kind);
            declared.push(DeclaredIndex {
                distance: (kind == BuiltIndexKind::Vector)
                    .then(|| node_type.vector_distance(property)),
                ..declared_index(property.clone(), kind, None)
            });
        }
    }
    declared
}

/// The public name of an index's physical column: `@id`, `@src` or `@dst` for
/// a system column (whichever way the storage vintage spells it), the column
/// itself for a declared property. The one place the physical names stop.
pub(super) fn logical_index_property(catalog: &Catalog, column: &str) -> String {
    let columns = catalog.system_columns;
    if column == columns.id {
        "@id".to_string()
    } else if column == columns.src {
        "@src".to_string()
    } else if column == columns.dst {
        "@dst".to_string()
    } else {
        column.to_string()
    }
}

/// Whether `segment` is one of the declared `kind`'s segments.
fn is_segment_of_kind(kind: BuiltIndexKind, segment: &IndexMetadata) -> bool {
    match kind {
        BuiltIndexKind::Btree => crate::dataset_index::is_btree_details(segment),
        BuiltIndexKind::Bitmap => ScalarIndexFamily::of(segment) == Some(ScalarIndexFamily::Bitmap),
        BuiltIndexKind::LabelList => {
            ScalarIndexFamily::of(segment) == Some(ScalarIndexFamily::LabelList)
        }
        BuiltIndexKind::NGram => ScalarIndexFamily::of(segment) == Some(ScalarIndexFamily::NGram),
        BuiltIndexKind::FullText => is_full_text_index(segment),
        BuiltIndexKind::Vector => crate::dataset_index::is_vector_index(segment),
    }
}

/// Whether the declared index exists at all, by the rule the planner builds
/// by: a segment of the kind, an untrained full-text segment (which only
/// declares the analyzer) excepted, and for a vector index only segments
/// built for its declared distance (`TableStore::has_vector_index_for`: one
/// built for another distance is never used, so a build replaces it). A
/// segment that covers no fragment still exists; its lag is a coverage fact,
/// which a build repairs by folding.
fn index_present(declared: &DeclaredIndex, segments: &[&IndexMetadata]) -> bool {
    match declared.kind {
        BuiltIndexKind::FullText => segments
            .iter()
            .any(|segment| !crate::dataset_index::is_untrained_full_text(segment)),
        BuiltIndexKind::Vector => {
            !segments.is_empty()
                && segments.iter().all(|segment| {
                    crate::table_store::exact_vector_index_distance(segment) == declared.distance
                })
        }
        BuiltIndexKind::Btree
        | BuiltIndexKind::Bitmap
        | BuiltIndexKind::LabelList
        | BuiltIndexKind::NGram => !segments.is_empty(),
    }
}

/// The command that builds a declared index that is missing.
const BUILD_REMEDY: &str = "`omnigraph index build` (or a served `optimize`)";
/// The command that rebuilds a full-text index whole. Ordinary builds never
/// fold full-text (`TableStore::can_fold_index`).
const FULL_TEXT_REMEDY: &str = "`omnigraph index rebuild --kind full-text`";

/// Everything the classification of one declared index reads, gathered by
/// [`index_facts`], so [`classify_index`] is a pure function of it.
struct IndexFacts<'a> {
    total_entities: u64,
    /// Whether the property is a field of the table.
    field_present: bool,
    /// The user segments keyed on the property that are of the declared kind.
    segments: Vec<&'a IndexMetadata>,
    /// The current fragments: id and live entities (`None` when the metadata
    /// does not say).
    fragments: Vec<(u64, Option<u64>)>,
    /// Whether a vector property has a vector to train on. Read only when a
    /// vector index is absent; `false` otherwise.
    vector_trainable: bool,
}

/// Classify one declared index. The order is the contract: a declaration no
/// index is built for comes before any emptiness or coverage rule.
fn classify_index(type_key: &str, declared: &DeclaredIndex, facts: &IndexFacts<'_>) -> IndexStatus {
    let kind = declared.kind;
    let total = facts.total_entities;
    let status = |state, reason, remedy, message: Option<String>, indexed, unindexed| IndexStatus {
        type_key: type_key.to_string(),
        property: declared.property.clone(),
        kind,
        state,
        reason,
        remedy,
        message,
        entities_indexed: indexed,
        entities_unindexed: unindexed,
    };
    if let Some(unsupported) = declared.unsupported {
        return status(
            IndexState::Unsupported,
            Some(unsupported.reason()),
            Some(IndexRemedy::SchemaChange),
            Some(unsupported.message().to_string()),
            None,
            None,
        );
    }
    // An empty table has nothing to cover: vacuously current.
    if total == 0 {
        return status(IndexState::Current, None, None, None, Some(0), Some(0));
    }
    if !facts.field_present {
        return status(
            IndexState::Missing,
            Some("not_built"),
            Some(IndexRemedy::IndexBuild),
            Some("the property is not in the table".to_string()),
            Some(0),
            Some(total),
        );
    }
    if !index_present(declared, &facts.segments) {
        if kind == BuiltIndexKind::Vector && !facts.segments.is_empty() {
            return status(
                IndexState::Missing,
                Some("other_distance"),
                Some(IndexRemedy::IndexBuild),
                Some(format!(
                    "the index was built for another distance than the property's, so no search uses it; run {BUILD_REMEDY}"
                )),
                Some(0),
                Some(total),
            );
        }
        if kind == BuiltIndexKind::Vector && !facts.vector_trainable {
            return status(
                IndexState::Unbuildable,
                Some("no_trainable_vectors"),
                Some(IndexRemedy::LoadVectors),
                Some("the property has no non-null vectors to train on yet".to_string()),
                Some(0),
                Some(total),
            );
        }
        return status(
            IndexState::Missing,
            Some("not_built"),
            Some(IndexRemedy::IndexBuild),
            Some(format!("no index is built; run {BUILD_REMEDY}")),
            Some(0),
            Some(total),
        );
    }
    let current: BTreeSet<u64> = facts.fragments.iter().map(|(id, _)| *id).collect();
    let coverage =
        crate::dataset_index::SegmentCoverage::of(facts.segments.iter().copied(), &current);
    // The command that clears a lag depends on the kind: an ordinary build
    // folds every kind but full text, which no query reads, so its lag costs
    // nothing.
    let lag = if kind == BuiltIndexKind::FullText {
        format!(
            "entities written since the index was built are not in it; no query reads a full-text index, so answers and cost are unchanged; run {FULL_TEXT_REMEDY} to cover them"
        )
    } else {
        format!("entities written since the index was built are read by a scan; run {BUILD_REMEDY}")
    };
    if !coverage.known {
        // `index build` skips unknown coverage ("not evidence of work"), so
        // only a whole rebuild records it, and only full-text has one.
        let remedy = if kind == BuiltIndexKind::FullText {
            format!("{FULL_TEXT_REMEDY} rebuilds it with its coverage recorded")
        } else {
            format!("{BUILD_REMEDY} does not repair it, and no other command does yet")
        };
        return status(
            IndexState::Lagging,
            Some("coverage_unknown"),
            Some(if kind == BuiltIndexKind::FullText {
                IndexRemedy::FullTextRebuild
            } else {
                IndexRemedy::None
            }),
            Some(format!(
                "the index records no coverage, so whether entities are missing from it is unknown; {remedy}"
            )),
            None,
            None,
        );
    }
    if !coverage.covers_every(&current) {
        let uncovered: Option<u64> = facts
            .fragments
            .iter()
            .filter(|(id, _)| !coverage.covered.contains(id))
            .map(|(_, entities)| *entities)
            .sum();
        return status(
            IndexState::Lagging,
            Some("uncovered_entities"),
            Some(if kind == BuiltIndexKind::FullText {
                IndexRemedy::FullTextRebuild
            } else {
                IndexRemedy::IndexBuild
            }),
            Some(lag),
            uncovered.map(|uncovered| total.saturating_sub(uncovered)),
            uncovered,
        );
    }
    if kind == BuiltIndexKind::Vector && facts.segments.len() > 1 {
        return status(
            IndexState::Lagging,
            Some("multiple_segments"),
            Some(IndexRemedy::IndexBuild),
            Some(format!(
                "the index is split into {} segments; run {BUILD_REMEDY} to collapse them",
                facts.segments.len()
            )),
            Some(total),
            Some(0),
        );
    }
    status(IndexState::Current, None, None, None, Some(total), Some(0))
}

/// The user segments of the declared kind keyed on the declared column, and
/// the column's field id when the table has it. The one place a declared
/// index meets the table's inventory: `index build` decides "built" from it
/// ([`plan_index_work_on_dataset_for_catalog`]) and `index status` reports from
/// it, so the two cannot differ about what exists. Coverage of those segments
/// is [`crate::dataset_index::SegmentCoverage`]'s one union, the single switch
/// point. Lance 15's `IndexDescription::fragment_coverage()` returns fragment
/// counts only (no covered ids, so no uncovered entity count, and a segment
/// without a bitmap fails the description instead of reading as unknown), so
/// it does not replace the union; adopt it here only if it grows those.
fn declared_segments<'a>(
    dataset: &lance::Dataset,
    inventory: &'a [IndexMetadata],
    declared: &DeclaredIndex,
) -> (Option<i32>, Vec<&'a IndexMetadata>) {
    let field_id = dataset
        .schema()
        .field(&declared.column)
        .map(|field| field.id);
    let segments = field_id
        .map(|field_id| {
            crate::dataset_index::user_segments_for_field(inventory, field_id)
                .filter(|segment| is_segment_of_kind(declared.kind, segment))
                .collect()
        })
        .unwrap_or_default();
    (field_id, segments)
}

/// Whether `index status` asks the data whether a vector property has a
/// vector to train on, when its index is absent. That is a filtered count, a
/// scan and not a metadata read, so the paths that run after every load and on
/// every readiness refresh skip it and report `missing`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrainabilityProbe {
    Probe,
    Skip,
}

/// Read what [`classify_index`] decides from.
async fn index_facts<'a>(
    db: &Omnigraph,
    ds: &SnapshotHandle,
    declared: &DeclaredIndex,
    total_entities: u64,
    inventory: &'a [IndexMetadata],
    probe: TrainabilityProbe,
) -> Result<IndexFacts<'a>> {
    let dataset = ds.dataset();
    let (field_id, segments) = declared_segments(dataset, inventory, declared);
    let needs_training_answer = declared.kind == BuiltIndexKind::Vector
        && declared.unsupported.is_none()
        && field_id.is_some()
        && total_entities > 0
        && segments.is_empty();
    let vector_trainable = needs_training_answer
        && match probe {
            TrainabilityProbe::Probe => vector_column_trainable(db, ds, &declared.column).await?,
            // Not asked: report the index as missing, not unbuildable.
            TrainabilityProbe::Skip => true,
        };
    Ok(IndexFacts {
        total_entities,
        field_present: field_id.is_some(),
        segments,
        fragments: dataset
            .fragments()
            .iter()
            .map(|fragment| (fragment.id, fragment_entities(fragment)))
            .collect(),
        vector_trainable,
    })
}

/// The status of every declared index of `branch`'s types (or only the table
/// keys in `only`), read from one pinned snapshot. A read: it opens each table
/// at its pinned version through the held handle cache and publishes nothing.
pub(super) async fn index_status_on_branch(
    db: &Omnigraph,
    branch: Option<&str>,
    only: Option<&std::collections::BTreeSet<String>>,
    probe: TrainabilityProbe,
) -> Result<IndexStatusReport> {
    let snapshot = db.snapshot_for_branch(branch).await?;
    index_status_on_snapshot(db, branch, snapshot, only, probe).await
}

/// [`index_status_on_branch`] over a snapshot the caller already holds, so a
/// load reports the state at its own commit and not at whatever head a later
/// commit left.
pub(super) async fn index_status_on_snapshot(
    db: &Omnigraph,
    branch: Option<&str>,
    snapshot: crate::db::Snapshot,
    only: Option<&std::collections::BTreeSet<String>>,
    probe: TrainabilityProbe,
) -> Result<IndexStatusReport> {
    let catalog = db.catalog();
    let mut table_keys: Vec<String> = catalog
        .node_types
        .keys()
        .map(|name| format!("node:{name}"))
        .chain(catalog.edge_types.keys().map(|name| format!("edge:{name}")))
        .filter(|key| only.is_none_or(|only| only.contains(key)))
        .collect();
    table_keys.sort();
    let mut indexes = Vec::new();
    for table_key in table_keys {
        let Some(entry) = snapshot.dataset(&table_key) else {
            continue;
        };
        let full_path = format!("{}/{}", db.root_uri, entry.dataset_path);
        let ds = db.open_pinned_for_write(&full_path, entry).await?;
        let total = db.storage().count_rows(&ds, None).await? as u64;
        let inventory = ds
            .dataset()
            .load_indices()
            .await
            .map_err(OmniError::storage)?;
        for declared in declared_indexes(&catalog, &table_key) {
            let facts = index_facts(db, &ds, &declared, total, &inventory, probe).await?;
            indexes.push(classify_index(&table_key, &declared, &facts));
        }
    }
    Ok(IndexStatusReport {
        graph_branch: branch.unwrap_or("main").to_string(),
        graph_manifest_version: snapshot.graph_manifest_version(),
        indexes,
    })
}

/// What one successful index build did on its branch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexBuildResult {
    /// The selected logical graph branch, including `main`.
    pub branch: String,
    /// The publication made by this operation, or `None` when no index had work.
    pub graph_commit_id: Option<String>,
    /// Every index built or refreshed, all published by `graph_commit_id`.
    pub indexes: Vec<BuiltIndex>,
    /// Declared indexes this pass leaves incomplete, each with its reason and remedy.
    pub pending: Vec<PendingIndex>,
}

/// One index an index build published.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BuiltIndex {
    pub type_key: String,
    /// The indexed property: a declared property, or `@id`, `@src` or `@dst`.
    pub property: String,
    pub kind: BuiltIndexKind,
    pub action: BuiltIndexAction,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum BuiltIndexKind {
    Btree,
    Bitmap,
    LabelList,
    NGram,
    FullText,
    Vector,
}

impl BuiltIndexKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Btree => "btree",
            Self::Bitmap => "bitmap",
            Self::LabelList => "label_list",
            Self::NGram => "ngram",
            Self::FullText => "full_text",
            Self::Vector => "vector",
        }
    }
}

impl From<PropIndexKind> for BuiltIndexKind {
    fn from(kind: PropIndexKind) -> Self {
        match kind {
            PropIndexKind::Btree => Self::Btree,
            PropIndexKind::Bitmap => Self::Bitmap,
            PropIndexKind::LabelList => Self::LabelList,
            PropIndexKind::NGram => Self::NGram,
            PropIndexKind::FullText => Self::FullText,
            PropIndexKind::Vector => Self::Vector,
        }
    }
}

impl From<ScalarIndexFamily> for BuiltIndexKind {
    fn from(family: ScalarIndexFamily) -> Self {
        match family {
            ScalarIndexFamily::BTree => Self::Btree,
            ScalarIndexFamily::Bitmap => Self::Bitmap,
            ScalarIndexFamily::LabelList => Self::LabelList,
            ScalarIndexFamily::NGram => Self::NGram,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum BuiltIndexAction {
    /// The table had no usable index on the column; one was built from all
    /// its rows.
    Built,
    /// The index left some of the table's current fragments uncovered; it
    /// was rebuilt whole over all of them.
    Refreshed,
}

impl BuiltIndexAction {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Built => "built",
            Self::Refreshed => "refreshed",
        }
    }
}

/// The indexes replaced by one successfully published full-text rebuild.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FullTextIndexRebuildResult {
    /// The selected logical graph branch, including `main`.
    pub branch: String,
    /// The publication made by this operation, or `None` when no index needs rebuilding.
    pub graph_commit_id: Option<String>,
    pub rebuilt_indexes: Vec<RebuiltFullTextIndex>,
}

/// A full-text property rebuilt from the selected branch's current rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RebuiltFullTextIndex {
    pub type_key: String,
    pub property: String,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum IndexMaintenanceMode {
    Ensure,
    RebuildFullText,
}

struct IndexMaintenanceOutcome {
    pending: Vec<PendingIndex>,
    graph_commit_id: Option<String>,
    /// What an `Ensure` pass published.
    built_indexes: Vec<BuiltIndex>,
    /// What a `RebuildFullText` pass published.
    rebuilt_indexes: Vec<RebuiltFullTextIndex>,
}

pub(super) async fn rebuild_full_text_indices_on_as(
    db: &Omnigraph,
    branch: &str,
    actor: Option<&str>,
) -> Result<FullTextIndexRebuildResult> {
    let branch = normalize_branch_name(branch)?;
    let public_branch = branch.as_deref().unwrap_or("main");
    db.enforce(
        omnigraph_policy::PolicyAction::Maintain,
        &omnigraph_policy::ResourceScope::Branch(public_branch.to_string()),
        actor,
    )?;
    let outcome = maintain_indices_for_branch(
        db,
        branch.as_deref(),
        IndexMaintenanceMode::RebuildFullText,
        actor,
    )
    .await?;
    Ok(FullTextIndexRebuildResult {
        branch: public_branch.to_string(),
        graph_commit_id: outcome.graph_commit_id,
        rebuilt_indexes: outcome.rebuilt_indexes,
    })
}

#[cfg(feature = "failpoints")]
pub(super) async fn failpoint_publish_table_head_without_index_rebuild_for_test(
    db: &Omnigraph,
    branch: &str,
    table_key: &str,
    table_branch: Option<&str>,
) -> Result<u64> {
    let branch = normalize_branch_name(branch)?;
    let snapshot = db.snapshot_for_branch(branch.as_deref()).await?;
    let entry = snapshot
        .dataset(table_key)
        .ok_or_else(|| OmniError::manifest(missing_graph_type_at_snapshot(table_key)))?;
    // Tests name the fork logically; resolve it to the live native ref unless
    // the caller already addresses an exact incarnation.
    let table_branch = match table_branch {
        Some(name)
            if name != "main"
                && crate::branch_names::split_native_branch_name(name)
                    .1
                    .is_none() =>
        {
            let owner = db.native_branch_for(name).await?;
            Some(
                entry
                    .native_dataset_branch
                    .as_deref()
                    .filter(|fork| entry.version_metadata.is_table_fork_of(fork, &owner))
                    .unwrap_or(&owner)
                    .to_string(),
            )
        }
        other => other.map(str::to_string),
    };
    let table_fork_owner = if table_branch == entry.native_dataset_branch {
        entry
            .version_metadata
            .table_fork_owner()
            .map(str::to_string)
    } else {
        // A first-touch fork carries no intent record (RFC 0067); ownership
        // of a fork the entry does not name yet is proven by ref equality.
        None
    };
    let full_path = format!("{}/{}", db.root_uri, entry.dataset_path);
    let ds = db
        .storage()
        .open_dataset_head(&full_path, table_branch.as_deref())
        .await?;
    let state = db.storage().table_state(&full_path, &ds).await?;
    let update = crate::db::DatasetUpdate {
        identity: entry.identity,
        type_key: table_key.to_string(),
        published_dataset_version: state.version,
        native_dataset_branch: table_branch.clone(),
        entity_count: state.row_count,
        version_metadata: state
            .version_metadata
            .with_table_fork_owner(table_fork_owner.as_deref())
            .with_last_linear_version(entry.version_metadata.last_linear_version()),
    };
    let mut expected = crate::db::manifest::ExpectedTableVersions::new();
    expected.insert(
        entry.identity,
        crate::db::manifest::TableVersionExpectation {
            table_key: table_key.to_string(),
            table_version: entry.published_dataset_version,
            native_ref: crate::db::manifest::NativeRefPin::Exact(
                entry.native_dataset_branch.clone(),
            ),
        },
    );
    commit_prepared_updates_on_branch_with_expected(
        db,
        branch.as_deref(),
        &[update],
        &expected,
        None,
    )
    .await
}

decide_seam! {
    pub static ENSURE_INDICES_POST_TABLE_EFFECT = ("ensure_indices.post_table_effect", Unreachable, [Fail]);
}

decide_seam! {
    /// Every detached index commit exists, before the manifest publishes the
    /// pins: nothing is visible and no linear HEAD moved.
    pub static ENSURE_INDICES_POST_PHASE_B_PRE_MANIFEST_COMMIT = ("ensure_indices.post_phase_b_pre_manifest_commit", Unreachable, [Fail]);
}

decide_seam! {
    pub static ENSURE_INDICES_POST_STAGE_PRE_COMMIT_BTREE = ("ensure_indices.post_stage_pre_commit_btree", Unreachable, [Fail]);
}

/// One table the index writer commits to.
struct IndexTarget {
    identity: crate::db::manifest::TableIdentity,
    table_key: String,
    full_path: String,
    expected_version: u64,
    /// The native ref the pin was read from.
    read_ref: Option<String>,
    /// The native ref the effect lands on: the read ref, or the fork a first
    /// touch creates once the lineage intent names it.
    table_branch: Option<String>,
}

/// One table's staged index work, before it is sorted into the pass.
enum StagedTarget {
    Ensure(crate::storage_layer::IndexReconciliation),
    Rebuilt(crate::storage_layer::StagedHandle),
}

async fn maintain_indices_for_branch(
    db: &Omnigraph,
    branch: Option<&str>,
    mode: IndexMaintenanceMode,
    actor: Option<&str>,
) -> Result<IndexMaintenanceOutcome> {
    // Install this handle's pending schema contract, if any, before capturing
    // the index plan's base. The under-gate revalidation below closes the race
    // between this capture and the first table effect.
    let txn = db.open_write_txn(branch).await?;
    let snapshot = txn.base.clone();
    let mut pending_by_table = HashMap::<String, Vec<PendingIndex>>::new();
    let active_branch = txn.branch.clone();
    // Physical fork opens and first-touch targets name the branch's forks by
    // native ref; `active_branch` stays logical for gates and lineage.
    let native_active: Option<String> = match active_branch.as_deref() {
        None => None,
        Some(branch) => Some(match snapshot.native_branch() {
            Some(native) => native.to_string(),
            None => db.native_branch_for(branch).await?,
        }),
    };
    let public_branch = active_branch.as_deref().unwrap_or("main");
    let catalog = Arc::clone(&txn.catalog);

    let mut targets: Vec<IndexTarget> = Vec::new();
    let mut work_by_table = HashMap::<String, PlannedIndexWork>::new();
    let mut existing_targets =
        std::collections::HashMap::<String, crate::storage_layer::SnapshotHandle>::new();
    let mut existing_staged =
        std::collections::HashMap::<String, crate::storage_layer::StagedHandle>::new();

    // Plan and build uncommitted artifacts before taking writer gates. An
    // existing target is opened at its pin, so the complete BTREE/FTS/vector
    // batch stages on the exact version the pin names and is abandoned
    // safely if final authority revalidation loses. A first-touch fork does
    // not exist yet; its artifacts are staged once the fork is created under
    // the gates.
    let mut __dst_nk1: Vec<_> = catalog.node_types.keys().collect();
    __dst_nk1.sort();
    for type_name in __dst_nk1 {
        let table_key = format!("node:{}", type_name);
        let Some(entry) = snapshot.dataset(&table_key) else {
            continue;
        };
        let full_path = format!("{}/{}", db.root_uri, entry.dataset_path);
        let ds = db.open_pinned_for_write(&full_path, entry).await?;
        let work = match mode {
            IndexMaintenanceMode::Ensure => {
                let mut work =
                    plan_index_work_on_dataset_for_catalog(db, &catalog, &table_key, &ds).await?;
                work.refresh = TableStore::has_foldable_unindexed_fragments(ds.dataset()).await?;
                let building = full_text_columns(&work.specs);
                append_deferred_full_text_indexes(
                    &ds,
                    &table_key,
                    public_branch,
                    &building,
                    &mut work.pending,
                )
                .await?;
                work
            }
            IndexMaintenanceMode::RebuildFullText => {
                let node = &catalog.node_types[type_name];
                let declared: Vec<String> = declared_full_text_columns(&catalog, &table_key)?
                    .into_iter()
                    .map(|column| column.column)
                    .collect();
                plan_full_text_rebuild(
                    &table_key,
                    &node.properties,
                    &declared,
                    &|column| full_text_build(node, column),
                    &ds,
                )
                .await?
            }
        };
        if !work.pending.is_empty() {
            pending_by_table.insert(table_key.clone(), work.pending.clone());
        }
        if work.needs_commit() {
            targets.push(IndexTarget {
                identity: entry.identity,
                table_key: table_key.clone(),
                full_path,
                expected_version: entry.published_dataset_version,
                read_ref: entry.native_dataset_branch.clone(),
                table_branch: entry.native_dataset_branch.clone(),
            });
            existing_targets.insert(table_key.clone(), ds);
            work_by_table.insert(table_key, work);
        }
    }
    let mut __dst_ek1: Vec<_> = catalog.edge_types.keys().collect();
    __dst_ek1.sort();
    for edge_name in __dst_ek1 {
        let table_key = format!("edge:{}", edge_name);
        let Some(entry) = snapshot.dataset(&table_key) else {
            continue;
        };
        let full_path = format!("{}/{}", db.root_uri, entry.dataset_path);
        let ds = db.open_pinned_for_write(&full_path, entry).await?;
        let work = match mode {
            IndexMaintenanceMode::Ensure => {
                let mut work =
                    plan_index_work_on_dataset_for_catalog(db, &catalog, &table_key, &ds).await?;
                work.refresh = TableStore::has_foldable_unindexed_fragments(ds.dataset()).await?;
                work
            }
            IndexMaintenanceMode::RebuildFullText => {
                let edge = &catalog.edge_types[edge_name];
                // Ensure only builds edge id/src/dst BTREEs; edge declarations
                // must not introduce FTS during migration. Existing physical
                // edge FTS inventory is still replaced for SDK reads.
                plan_full_text_rebuild(
                    &table_key,
                    &edge.properties,
                    &[],
                    &|column| edge_full_text_build(edge, column),
                    &ds,
                )
                .await?
            }
        };
        if work.needs_commit() {
            targets.push(IndexTarget {
                identity: entry.identity,
                table_key: table_key.clone(),
                full_path,
                expected_version: entry.published_dataset_version,
                read_ref: entry.native_dataset_branch.clone(),
                table_branch: entry.native_dataset_branch.clone(),
            });
            existing_targets.insert(table_key.clone(), ds);
            work_by_table.insert(table_key, work);
        }
    }

    // Validate the entire inventory before building any artifacts. In rebuild
    // mode an unsupported physical FTS index must refuse the whole operation,
    // not leave a subset looking migrated. An ensure target whose only work
    // was a vector index that cannot train stages nothing and is dropped, so
    // it never becomes a publication target beside productive siblings.
    let mut refreshed_by_table = HashMap::<String, Vec<RefreshedIndex>>::new();
    let mut staged_targets = Vec::with_capacity(targets.len());
    // #1385: tables stage concurrently and share one build budget, so at most
    // `INDEX_BUILD_CONCURRENCY` BTREE builds run across the whole pass and a
    // full-text or vector build runs alone. Results are taken in target order,
    // so pending reports, the failpoint and the publication match a serial
    // pass.
    let limit = crate::table_store::MaintenanceBudget::default();
    let staging = targets.iter().map(|target| {
        let ds = existing_targets.get(&target.table_key);
        let work = &work_by_table[&target.table_key];
        let limit = &limit;
        async move {
            let Some(ds) = ds else {
                return Ok(None);
            };
            let context = |error: OmniError| {
                error.with_context(format!(
                    "stage index batch on {} ({:?})",
                    target.table_key, work.specs
                ))
            };
            match mode {
                IndexMaintenanceMode::Ensure => db
                    .storage()
                    .stage_index_reconciliation(ds, &work.specs, limit)
                    .await
                    .map(|reconciliation| Some(StagedTarget::Ensure(reconciliation)))
                    .map_err(context),
                IndexMaintenanceMode::RebuildFullText => db
                    .storage()
                    .stage_create_indices(ds, &work.specs, limit)
                    .await
                    .map(|staged| Some(StagedTarget::Rebuilt(staged)))
                    .map_err(context),
            }
        }
    });
    // Observe failures in target order. Dropping the stream on error cancels
    // outstanding staging; no target has published.
    let staged_by_target: Vec<Option<StagedTarget>> =
        futures::stream::iter(staging.collect::<Vec<_>>())
            .buffered(limit.width())
            .try_collect()
            .await?;
    for (target, staged) in targets.into_iter().zip(staged_by_target) {
        let staged = match staged {
            None => continue,
            Some(StagedTarget::Ensure(reconciliation)) => {
                for (column, reason) in reconciliation.skipped {
                    pending_by_table
                        .entry(target.table_key.clone())
                        .or_default()
                        .push(PendingIndex {
                            type_key: target.table_key.clone(),
                            property: column,
                            reason: format!(
                                "vector index coverage lags and the column cannot train an index: {reason}"
                            ),
                        });
                }
                refreshed_by_table.insert(target.table_key.clone(), reconciliation.refreshed);
                reconciliation.staged
            }
            Some(StagedTarget::Rebuilt(staged)) => Some(staged),
        };
        let Some(staged) = staged else {
            existing_targets.remove(&target.table_key);
            continue;
        };
        fail(&ENSURE_INDICES_POST_STAGE_PRE_COMMIT_BTREE)?;
        existing_staged.insert(target.table_key.clone(), staged);
        staged_targets.push(target);
    }
    let targets = staged_targets;

    let queue_keys: Vec<(String, Option<String>)> = targets
        .iter()
        .map(|target| (target.table_key.clone(), active_branch.clone()))
        .collect();
    let _schema_permit = db.write_queue().acquire_schema_shared().await?;
    let _branch_guard = db
        .write_queue()
        .acquire_branch(active_branch.as_deref())
        .await?;
    let _queue_guards = db.write_queue().acquire_many(&queue_keys).await?;

    let live_snapshot = db.revalidate_write_txn(&txn).await?;
    for target in &targets {
        let prepared_entry = snapshot.dataset(&target.table_key).ok_or_else(|| {
            OmniError::manifest_conflict(format!(
                "{} disappeared from the prepared index plan",
                crate::error::dataset_subject(&target.table_key),
            ))
        })?;
        let prepared_binding = format!(
            "{}:{}:{}",
            prepared_entry.dataset_path,
            prepared_entry
                .native_dataset_branch
                .as_deref()
                .unwrap_or("main"),
            target.expected_version,
        );
        let live_entry = live_snapshot.dataset(&target.table_key).ok_or_else(|| {
            OmniError::manifest_read_set_changed(
                format!("dataset_binding:{}", target.identity),
                Some(prepared_binding.clone()),
                None,
            )
        })?;
        if live_entry.published_dataset_version != target.expected_version
            || live_entry.identity != target.identity
            || live_entry.dataset_path != prepared_entry.dataset_path
            || live_entry.native_dataset_branch != prepared_entry.native_dataset_branch
        {
            return Err(OmniError::manifest_read_set_changed(
                format!("dataset_binding:{}", target.identity),
                Some(prepared_binding),
                Some(format!(
                    "{}:{}:{}",
                    live_entry.dataset_path,
                    live_entry
                        .native_dataset_branch
                        .as_deref()
                        .unwrap_or("main"),
                    live_entry.published_dataset_version,
                )),
            ));
        }
    }

    let graph_commit_id = if targets.is_empty() {
        // Preserve the no-work failpoint contract without manufacturing graph
        // lineage.
        fail(&ENSURE_INDICES_POST_PHASE_B_PRE_MANIFEST_COMMIT)?;
        None
    } else {
        let expected_versions = targets
            .iter()
            .map(|target| {
                (
                    target.identity,
                    crate::db::manifest::TableVersionExpectation {
                        table_key: target.table_key.clone(),
                        table_version: target.expected_version,
                        native_ref: crate::db::manifest::NativeRefPin::Exact(
                            target.read_ref.clone(),
                        ),
                    },
                )
            })
            .collect::<crate::db::manifest::ExpectedTableVersions>();
        let lineage = db
            .new_lineage_intent_for_branch(
                active_branch.as_deref(),
                actor,
                HistoryReleaseBytes::PRODUCTION,
            )
            .await?;

        let mut updates = Vec::with_capacity(targets.len());
        for target in &targets {
            let ds = existing_targets.remove(&target.table_key).ok_or_else(|| {
                OmniError::manifest_internal(format!(
                    "missing index target for table '{}'",
                    target.table_key
                ))
            })?;
            let staged = existing_staged.remove(&target.table_key).ok_or_else(|| {
                OmniError::manifest_internal(format!(
                    "missing staged index batch for table '{}'",
                    target.table_key
                ))
            })?;
            let entry = snapshot.dataset(&target.table_key).ok_or_else(|| {
                OmniError::manifest(missing_graph_type_at_snapshot(&target.table_key))
            })?;
            let witness = txn.authority.staging_witness()?;
            let (detached, identity) = db
                .storage()
                .commit_staged_detached(
                    ds,
                    staged,
                    &witness,
                    &declared_full_text_columns(&catalog, &target.table_key)?,
                )
                .await?;
            let state = db
                .storage()
                .table_state(&target.full_path, &detached)
                .await?;
            let published_dataset_version = target.expected_version + 1;
            let version_metadata = state
                .version_metadata
                .with_table_fork_owner(native_active.as_deref())
                .with_staged(state.version, identity.uuid.clone())
                .with_last_linear_version(entry.version_metadata.last_linear_version());
            updates.push(crate::db::DatasetUpdate {
                identity: target.identity,
                type_key: target.table_key.clone(),
                published_dataset_version,
                native_dataset_branch: target.table_branch.clone(),
                entity_count: state.row_count,
                version_metadata,
            });
            fail(&ENSURE_INDICES_POST_TABLE_EFFECT)?;
        }

        fail(&ENSURE_INDICES_POST_PHASE_B_PRE_MANIFEST_COMMIT)?;
        let published = commit_updates_on_branch_with_expected(
            db,
            active_branch.as_deref(),
            &updates,
            &expected_versions,
            actor,
            &txn,
            lineage,
            Publication::Publish,
            None,
        )
        .await?;
        Some(published.graph_commit_id)
    };

    // Preserve the historical, observable catalog order even though planning
    // and physical effects now happen in separate phases.
    let mut pending = Vec::new();
    let mut __dst_nk2: Vec<_> = catalog.node_types.keys().collect();
    __dst_nk2.sort();
    for type_name in __dst_nk2 {
        if let Some(mut table_pending) = pending_by_table.remove(&format!("node:{type_name}")) {
            pending.append(&mut table_pending);
        }
    }
    // Edge tables declare no vector index, but a physical one that cannot
    // train is still pending work and is reported after the node types.
    let mut __dst_ek2: Vec<_> = catalog.edge_types.keys().collect();
    __dst_ek2.sort();
    for edge_name in __dst_ek2 {
        if let Some(mut table_pending) = pending_by_table.remove(&format!("edge:{edge_name}")) {
            pending.append(&mut table_pending);
        }
    }
    let mut rebuilt_indexes = Vec::new();
    if mode == IndexMaintenanceMode::RebuildFullText && graph_commit_id.is_some() {
        for target in &targets {
            for spec in &work_by_table[&target.table_key].specs {
                if let crate::storage_layer::IndexBuildSpec::FullText { column, .. } = spec {
                    rebuilt_indexes.push(RebuiltFullTextIndex {
                        type_key: target.table_key.clone(),
                        property: column.clone(),
                    });
                }
            }
        }
        rebuilt_indexes.sort_by(|a, b| (&a.type_key, &a.property).cmp(&(&b.type_key, &b.property)));
    }
    let mut built_indexes = Vec::new();
    if mode == IndexMaintenanceMode::Ensure && graph_commit_id.is_some() {
        for target in &targets {
            let built = work_by_table[&target.table_key].specs.iter().map(|spec| {
                let (property, kind) = match spec {
                    crate::storage_layer::IndexBuildSpec::BTree { column, .. } => {
                        (column, BuiltIndexKind::Btree)
                    }
                    crate::storage_layer::IndexBuildSpec::Scalar { column, family } => {
                        (column, BuiltIndexKind::from(*family))
                    }
                    crate::storage_layer::IndexBuildSpec::FullText { column, .. } => {
                        (column, BuiltIndexKind::FullText)
                    }
                    crate::storage_layer::IndexBuildSpec::Vector { column, .. } => {
                        (column, BuiltIndexKind::Vector)
                    }
                };
                (property.clone(), kind, BuiltIndexAction::Built)
            });
            let refreshed = refreshed_by_table
                .remove(&target.table_key)
                .unwrap_or_default()
                .into_iter()
                .map(|index| {
                    let kind = match index.family {
                        _ if index.vector => BuiltIndexKind::Vector,
                        Some(family) => BuiltIndexKind::from(family),
                        None => BuiltIndexKind::Btree,
                    };
                    (index.column, kind, BuiltIndexAction::Refreshed)
                });
            built_indexes.extend(
                built
                    .chain(refreshed)
                    .map(|(column, kind, action)| BuiltIndex {
                        type_key: target.table_key.clone(),
                        property: logical_index_property(&db.catalog(), &column),
                        kind,
                        action,
                    }),
            );
        }
        built_indexes.sort_by(|a, b| {
            (&a.type_key, &a.property, a.kind).cmp(&(&b.type_key, &b.property, b.kind))
        });
    }
    Ok(IndexMaintenanceOutcome {
        pending,
        graph_commit_id,
        built_indexes,
        rebuilt_indexes,
    })
}

/// The columns whose full-text index `specs` build whole.
fn full_text_columns(specs: &[crate::storage_layer::IndexBuildSpec]) -> Vec<&str> {
    specs
        .iter()
        .filter_map(|spec| match spec {
            crate::storage_layer::IndexBuildSpec::FullText { column, .. } => Some(column.as_str()),
            _ => None,
        })
        .collect()
}

decide_seam! {
    /// The metadata read used to report pending full-text coverage.
    pub static FULL_TEXT_COVERAGE_READ = ("index.full_text_coverage_read", Unreachable, [Fail]);
}

/// Full-text coverage index maintenance leaves to the explicit rebuild: a
/// full-text index whose segments leave a current fragment uncovered, or
/// whose coverage is unknown. It is observable status, never folded
/// (`TableStore::can_fold_index`); uncovered rows are still matched with the
/// index's analyzer. `building` names columns the caller builds whole in the
/// same pass, which that build covers. Optimize rechecks after physical work
/// too: stable-ID compaction can change coverage while preserving index
/// artifacts.
pub(super) async fn append_deferred_full_text_indexes(
    snapshot: &crate::storage_layer::SnapshotHandle,
    table_key: &str,
    branch: &str,
    building: &[&str],
    pending: &mut Vec<PendingIndex>,
) -> Result<()> {
    use lance::index::DatasetIndexInternalExt;

    fail(&FULL_TEXT_COVERAGE_READ)?;
    let ds = snapshot.dataset();
    let indices = ds.load_indices().await.map_err(OmniError::storage)?;
    let full_text: std::collections::BTreeMap<_, _> = indices
        .iter()
        .filter(|index| is_full_text_index(index))
        .map(|index| (index.name.as_str(), index))
        .collect();
    let remedy = crate::error::FULL_TEXT_REBUILD_COMMAND.replace("<branch>", branch);
    for (name, index) in full_text {
        if !full_text_index_serves_reads(index) {
            continue;
        }
        let coverage_unknown = indices
            .iter()
            .any(|segment| segment.name == name && segment.fragment_bitmap.is_none());
        if !coverage_unknown
            && ds
                .unindexed_fragments(name)
                .await
                .map_err(OmniError::storage)?
                .is_empty()
        {
            continue;
        }
        for field in index
            .keyed_fields()
            .iter()
            .filter_map(|id| ds.schema().field_by_id(*id))
            .filter(|field| !building.contains(&field.name.as_str()))
        {
            pending.push(PendingIndex {
                type_key: table_key.to_string(),
                property: field.name.clone(),
                reason: format!(
                    "full-text index '{name}' has incomplete or unknown coverage; run {remedy}"
                ),
            });
        }
    }
    Ok(())
}

/// Whether a read uses the full-text index `index`. None does: the exact
/// lexical scan answers every lexical call until a read is admitted to a
/// certified index (lance-fences.md, full-text compatibility). An index no
/// read uses is no pending work, so maintenance never recommends the
/// full-text rebuild for it, a step binaries before this release cannot
/// read back.
fn full_text_index_serves_reads(_index: &lance_table::format::IndexMetadata) -> bool {
    false
}

/// The columns of `table_key` that carry a declared full-text index: every
/// node property declaring `@index(fulltext, ...)`, the one declaration
/// [`PropType::index_kinds`] gives full text, the same rule the index builder
/// follows. Edges declare none.
/// Every detached commit a writer publishes declares them
/// (`TableStore::commit_staged_detached`).
pub(crate) fn declared_full_text_columns(
    catalog: &Catalog,
    table_key: &str,
) -> Result<Vec<crate::storage_layer::FullTextColumn>> {
    let Some(node_type) = table_key
        .strip_prefix("node:")
        .and_then(|type_name| catalog.node_types.get(type_name))
    else {
        return Ok(Vec::new());
    };
    let mut columns: Vec<&String> = node_type
        .indices
        .iter()
        .filter_map(|index_cols| match index_cols.as_slice() {
            [property] if node_type.builds_full_text_index(property) => Some(property),
            _ => None,
        })
        .collect();
    columns.sort();
    columns.dedup();
    columns
        .into_iter()
        .map(|column| {
            Ok(crate::storage_layer::FullTextColumn {
                column: column.clone(),
                analysis: full_text_build(node_type, column)?,
            })
        })
        .collect()
}

/// The analysis `column`'s full-text segments are built with: the profile its
/// accepted schema applies, with the fingerprint the certificate records.
pub(crate) fn full_text_build(
    node_type: &omnigraph_compiler::catalog::NodeType,
    column: &str,
) -> Result<crate::storage_layer::FullTextBuild> {
    let missing = || {
        OmniError::manifest_internal(format!(
            "`{}.{column}` carries no full-text profile and fingerprint in its accepted schema",
            node_type.name
        ))
    };
    Ok(crate::storage_layer::FullTextBuild {
        profile: node_type.full_text_profile(column).ok_or_else(missing)?,
        fingerprint: node_type
            .full_text_fingerprints
            .get(column)
            .cloned()
            .ok_or_else(missing)?,
    })
}

/// The analysis an edge property's full-text segments are built with: an
/// edge property declares none, so it is `english_v1`, with the fingerprint
/// its accepted schema records.
pub(crate) fn edge_full_text_build(
    edge_type: &omnigraph_compiler::catalog::EdgeType,
    column: &str,
) -> Result<crate::storage_layer::FullTextBuild> {
    let fingerprint = edge_type
        .full_text_fingerprints
        .get(column)
        .cloned()
        .ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "`{}.{column}` carries no full-text fingerprint in its accepted schema",
                edge_type.name
            ))
        })?;
    Ok(crate::storage_layer::FullTextBuild {
        profile: omnigraph_compiler::schema::analysis::AnalyzerProfile::DEFAULT,
        fingerprint,
    })
}

/// Whether a vector column currently has at least one non-null vector — the
/// minimum for Lance IVF k-means to train (the `ivf_flat(1)` index we build
/// needs >=1 vector). Used identically by index-work status planning (so an
/// untrainable column is reported as pending instead of planned as a commit
/// that stages nothing) and by the vector build arm (so
/// vector staging is only attempted when it can succeed, keeping genuine
/// build errors fatal instead of swallowed as pending). If index params
/// become size-aware (dev-graph iss-687), this threshold moves with them.
async fn vector_column_trainable(
    db: &Omnigraph,
    ds: &SnapshotHandle,
    column: &str,
) -> Result<bool> {
    Ok(db
        .storage()
        .count_rows(ds, Some(format!("`{column}` IS NOT NULL")))
        .await?
        > 0)
}

/// Describes the index work visible from one already-selected dataset snapshot.
/// `needs_commit` excludes pending-only work (today an untrainable vector
/// column): a table with nothing to stage must not become a publication target
/// beside productive siblings.
pub(super) struct IndexWorkStatus {
    pub(super) needs_commit: bool,
    pub(super) pending: Vec<PendingIndex>,
}

/// Returns the declared scalar/vector index work that
/// `build_indices_on_dataset_for_catalog` would build, plus pending-only work,
/// for one operation-local accepted catalog and one selected dataset snapshot.
/// The table must have at least one row (the ensure_indices loop has
/// `if row_count > 0 { build_indices(...) }`, so empty tables produce
/// zero commits and must NOT become publication targets).
///
/// Per `build_indices_on_dataset_for_catalog`, nodes get BTree (id) plus, for
/// each one-column `@index`/`@key` property, the indexes
/// `PropType::index_kinds` assigns its declaration: a BITMAP for enums and
/// `Bool`, a LABEL_LIST for lists, for free-text Strings a BTREE (a `@key`
/// alone), NGRAM and BTREE (`@index`) or FTS, NGRAM and BTREE
/// (`@index(fulltext, ...)`), a BTREE for the other orderable scalars
/// (DateTime/Date/numeric), or a Vector index. Edges get BTree only (id, src,
/// dst). This helper and the builder share `PropType::index_kinds` so they
/// cannot drift — see its doc comment.
#[derive(Default)]
pub(super) struct PlannedIndexWork {
    pub(super) specs: Vec<crate::storage_layer::IndexBuildSpec>,
    pub(super) pending: Vec<PendingIndex>,
    /// A foldable index leaves a current fragment uncovered, so a branch's
    /// index build rebuilds it whole (`TableStore::stage_index_reconciliation`).
    /// Optimize plans its fold separately and leaves this unset.
    pub(super) refresh: bool,
}

impl PlannedIndexWork {
    fn needs_commit(&self) -> bool {
        !self.specs.is_empty() || self.refresh
    }

    /// A property can reach the catalog's index-intent list through more than
    /// one annotation (for example `@key` plus an explicit `@index`). The old
    /// per-index commit loop observed the first committed index before visiting
    /// the duplicate intent; a one-snapshot batch must deduplicate explicitly.
    fn push_spec(&mut self, spec: crate::storage_layer::IndexBuildSpec) {
        if !self.specs.contains(&spec) {
            self.specs.push(spec);
        }
    }
}

/// Full rebuilds use schema declarations plus the actual physical inventory.
/// An externally named FTS index on a supported property is still replaced;
/// names and the table writer version are not compatibility evidence. So is
/// a full-text index the schema no longer declares on a free-text String (a
/// plain `@index` whose earlier build gave it full text): the rebuild replaces
/// what exists, never removes it, and builds full text anew only for
/// `declared` columns.
async fn plan_full_text_rebuild(
    table_key: &str,
    properties: &HashMap<String, PropType>,
    declared: &[String],
    build: &(dyn Fn(&str) -> Result<crate::storage_layer::FullTextBuild> + Sync),
    ds: &SnapshotHandle,
) -> Result<PlannedIndexWork> {
    let mut columns: BTreeSet<String> = declared.iter().cloned().collect();

    let dataset = ds.dataset();
    let store = dataset
        .object_store(None)
        .await
        .map_err(OmniError::storage)?;
    let raw_indexes = lance_table::io::manifest::read_manifest_indexes(
        &store,
        dataset.manifest_location(),
        dataset.manifest(),
    )
    .await
    .map_err(OmniError::storage)?;
    let indexes = dataset.load_indices().await.map_err(OmniError::storage)?;
    let supported_ids: HashSet<_> = indexes.iter().map(|index| index.uuid).collect();
    // load_indices filters unsupported versions and may infer legacy details.
    // Neither operation proves that the complete physical inventory can be
    // rebuilt. Validate the unfiltered manifest before accepting that view.
    for index in &raw_indexes {
        if index.index_details.is_none() {
            // Supported engine-created v6 indexes (Lance 9/10) carry kind
            // metadata. Older/external unknown-kind artifacts are outside this
            // automatic rebuild: guessing from a text declaration could drop a
            // BTREE companion instead of replacing full-text postings.
            return Err(OmniError::manifest(format!(
                "cannot rebuild full-text indexes on {}: index '{}' has no index-kind \
                 metadata, outside the supported automatic upgrade; see \
                 docs/user/operations/upgrade.md#unsupported-index-inventory for a controlled \
                 export/import rebuild; no indexes were published",
                dataset_subject(table_key),
                index.name,
            )));
        }
        if !supported_ids.contains(&index.uuid) {
            return Err(OmniError::manifest(format!(
                "cannot rebuild full-text indexes on {}: index '{}' has an unsupported \
                 physical format; no indexes were published",
                dataset_subject(table_key),
                index.name,
            )));
        }
    }
    for index in indexes.iter() {
        if !is_full_text_index(index) {
            continue;
        }
        let field = index
            .keyed_field()
            .filter(|_| index.covering_fields.is_empty())
            .and_then(|id| dataset.schema().fields.iter().find(|field| field.id == id));
        let Some(field) = field.filter(|field| {
            properties
                .get(&field.name)
                .is_some_and(PropType::is_free_text_string)
        }) else {
            return Err(OmniError::manifest(format!(
                "cannot rebuild full-text index '{}' on {}: only single, non-list, \
                 free-text String properties in the selected graph schema are supported; \
                 no indexes were published",
                index.name,
                dataset_subject(table_key),
            )));
        };
        columns.insert(field.name.clone());
    }

    // Empty tables are deliberately not skipped: either Lance publishes an
    // actual empty full build, or its error refuses the operation. Returning
    // success while retaining an old incompatible index is not a rebuild.
    Ok(PlannedIndexWork {
        specs: columns
            .into_iter()
            .map(|column| {
                Ok(crate::storage_layer::IndexBuildSpec::FullText {
                    analysis: build(&column)?,
                    column,
                })
            })
            .collect::<Result<_>>()?,
        pending: Vec::new(),
        refresh: false,
    })
}

/// Classify index work against one already-selected dataset snapshot and one
/// operation-local accepted catalog: the declared indexes ([`declared_indexes`],
/// the enumeration `index status` reports on) the table lacks. Keeping the
/// opener outside this helper is load-bearing for named-branch first touch: an
/// inherited graph entry must be checked at its exact pinned version, not at
/// the inherited owner's newer HEAD.
pub(super) async fn plan_index_work_on_dataset_for_catalog(
    db: &Omnigraph,
    catalog: &Catalog,
    table_key: &str,
    ds: &SnapshotHandle,
) -> Result<PlannedIndexWork> {
    if !table_key.starts_with("node:") && !table_key.starts_with("edge:") {
        return Err(OmniError::manifest(format!(
            "invalid table key '{}'",
            table_key
        )));
    }
    if db.storage().count_rows(ds, None).await? == 0 {
        return Ok(PlannedIndexWork::default());
    }
    let mut work = PlannedIndexWork::default();
    let inventory = ds
        .dataset()
        .load_indices()
        .await
        .map_err(OmniError::storage)?;
    for declared in declared_indexes(catalog, table_key) {
        // Declarations Omnigraph never builds (`index status`: `unsupported`)
        // plan no work.
        if declared.unsupported.is_some() {
            continue;
        }
        // "Built" is `index_present` over the segments `index status` reads.
        let (_, segments) = declared_segments(ds.dataset(), &inventory, &declared);
        if index_present(&declared, &segments) {
            continue;
        }
        let column = &declared.column;
        match declared.kind {
            // An untrained segment only declares the analyzer
            // (`TableStore::commit_staged_detached`); the postings are built
            // here once no segment covers a fragment.
            BuiltIndexKind::FullText => {
                let node_type = table_key
                    .strip_prefix("node:")
                    .and_then(|type_name| catalog.node_types.get(type_name))
                    .ok_or_else(|| {
                        OmniError::manifest(format!(
                            "full-text index declared on '{table_key}', which is not a node type"
                        ))
                    })?;
                work.push_spec(crate::storage_layer::IndexBuildSpec::FullText {
                    column: column.clone(),
                    analysis: full_text_build(node_type, column)?,
                });
            }
            // A vector index is built for the field's declared distance; one
            // built for another distance (the field's distance changed) is
            // never used, so it is built anew, replacing the old one.
            BuiltIndexKind::Vector => {
                if vector_column_trainable(db, ds, column).await? {
                    work.push_spec(crate::storage_layer::IndexBuildSpec::Vector {
                        column: column.clone(),
                        distance: declared.distance.unwrap_or_default(),
                    });
                } else {
                    work.pending.push(PendingIndex {
                        type_key: table_key.to_string(),
                        property: declared.property.clone(),
                        reason: "property has no non-null vectors to train on yet".to_string(),
                    });
                }
            }
            // A free-text String's BTREE is named explicitly: a full-text
            // index takes the default name, whether built in the same batch
            // or before (a plain `@index` built full text before only
            // `@index(fulltext, ...)` did), and a replacing build under that
            // name would remove it.
            BuiltIndexKind::Btree => {
                let free_text = table_key
                    .strip_prefix("node:")
                    .and_then(|type_name| catalog.node_types.get(type_name))
                    .and_then(|node_type| node_type.properties.get(column))
                    .is_some_and(PropType::is_free_text_string);
                let name = free_text.then(|| {
                    crate::table_store::scalar_index_name(column, ScalarIndexFamily::BTree)
                });
                work.push_spec(crate::storage_layer::IndexBuildSpec::BTree {
                    column: column.clone(),
                    name,
                });
            }
            BuiltIndexKind::Bitmap | BuiltIndexKind::LabelList | BuiltIndexKind::NGram => {
                let family = match declared.kind {
                    BuiltIndexKind::Bitmap => ScalarIndexFamily::Bitmap,
                    BuiltIndexKind::LabelList => ScalarIndexFamily::LabelList,
                    _ => ScalarIndexFamily::NGram,
                };
                work.push_spec(crate::storage_layer::IndexBuildSpec::Scalar {
                    column: column.clone(),
                    family,
                });
            }
        }
    }
    Ok(work)
}

pub(super) async fn index_work_status_on_dataset_for_catalog(
    db: &Omnigraph,
    catalog: &Catalog,
    table_key: &str,
    ds: &SnapshotHandle,
) -> Result<IndexWorkStatus> {
    let work = plan_index_work_on_dataset_for_catalog(db, catalog, table_key, ds).await?;
    Ok(IndexWorkStatus {
        needs_commit: work.needs_commit(),
        pending: work.pending,
    })
}

/// Result of opening a sub-table for mutation. `handle` is `None` only when a
/// non-strict (Insert/Merge) op on the WriteTxn's own branch skipped the
/// accumulation open (RFC-013 step 3b collapse #1) — there the caller needs just
/// `expected_version`. It is always `Some` for strict operations, the fork
/// path, and the test-only non-transactional opener.
#[derive(Debug)]
pub(crate) struct OpenedForMutation {
    /// Immutable logical table lifetime captured from the same manifest entry
    /// as `expected_version`. Writers carry this through staging and publish;
    /// the mutable alias is never used as OCC identity.
    pub(crate) identity: crate::db::manifest::TableIdentity,
    /// The opened dataset, or `None` on the non-strict-txn open-skip path.
    pub(crate) handle: Option<SnapshotHandle>,
    /// The publisher's CAS fence: the opened handle's version, or — when the open
    /// was skipped — the pinned base entry's version (equal absent uncovered drift).
    pub(crate) expected_version: u64,
    pub(crate) full_path: String,
    pub(crate) table_branch: Option<String>,
    /// The ref the pin was read on, see `NativeRefPin`.
    pub(crate) pinned_native_ref: Option<String>,
    /// The manifest registration the pin was read from (RFC 0067), which the
    /// staging reopen resolves.
    pub(crate) entry: crate::db::DatasetEntry,
}

decide_seam! {
    pub static FORK_BEFORE_CLASSIFY = ("fork.before_classify", AnyWrite, [Fail]);
}

#[cfg(test)]
impl OpenedForMutation {
    /// Raw-write fixtures use the no-transaction path, which must open a handle.
    pub(crate) fn require_handle(self, ctx: &str) -> (SnapshotHandle, String, Option<String>) {
        let handle = self.handle.unwrap_or_else(|| {
            panic!("{ctx}: open_for_mutation returned no handle on a path that requires one")
        });
        (handle, self.full_path, self.table_branch)
    }
}

/// Open a sub-table for mutation. The `op_kind` selects the strict-vs-relaxed
/// pre-stage version-check policy — see [`crate::db::MutationOpKind`] for the
/// rationale per kind. Insert / Merge skip the strict
/// `ensure_expected_version` check (Lance's natural conflict resolver +
/// per-(table, branch) queue + publisher CAS handle drift); Update / Delete /
/// SchemaRewrite keep it (read-modify-write SI).
pub(super) async fn open_for_mutation_on_branch(
    db: &Omnigraph,
    branch: Option<&str>,
    table_key: &str,
    op_kind: crate::db::MutationOpKind,
    txn: Option<&crate::db::WriteTxn>,
) -> Result<OpenedForMutation> {
    // Source the resolved (snapshot, branch). With a `WriteTxn` the contract was
    // validated once at capture, so use the pinned base + resolved branch instead
    // of `resolved_branch_target` (which re-runs `ensure_schema_state_valid`). The
    // base is the same fresh per-branch manifest read the no-txn path would have
    // resolved — only the redundant schema re-validation is dropped. Without a txn
    // this is byte-identical to the prior `resolved_branch_target` call.
    let (snapshot, resolved_branch) = match txn {
        Some(txn) => (txn.base.clone(), txn.branch.clone()),
        None => {
            let resolved = db.resolved_branch_target(branch).await?;
            (resolved.snapshot, resolved.branch)
        }
    };
    let entry = snapshot
        .dataset(table_key)
        .ok_or_else(|| OmniError::manifest(missing_graph_type_at_snapshot(table_key)))?;
    let full_path = format!("{}/{}", db.root_uri, entry.dataset_path);
    let native_active = match resolved_branch.as_deref() {
        Some(branch) => Some(match snapshot.native_branch() {
            Some(native) => native.to_string(),
            None => db.native_branch_for(branch).await?,
        }),
        None => None,
    };

    // Collapse #1 (RFC-013 step 3b): a non-strict op (Insert/Merge) on the txn's
    // own branch needs no dataset open for ACCUMULATION — the only thing the
    // caller reads from this handle on the non-strict path is `.version()` (the
    // publisher's CAS fence), which is exactly the pinned base version. The base
    // already validated the schema contract once, and the staging reopen
    // (`reopen_for_mutation`) plus the publisher CAS in `commit_all` are the real
    // drift guards. So skip `open_dataset_head` entirely and source the
    // expected version from the pinned entry.
    //
    // Gated on `txn.is_some()`: callers without an accumulation transaction
    // always open a handle. STRICT ops (Update/Delete/
    // SchemaRewrite) always open live HEAD + run `ensure_expected_version`
    // (read-modify-write SI), and any write that must FORK (the table isn't yet on
    // the resolved branch) opens too (the fork is a real Lance state advance the
    // manifest snapshot can't substitute for).
    if txn.is_some() && !op_kind.strict_pre_stage_version_check() {
        match resolved_branch.as_deref() {
            // Non-strict, table already on the active branch → no open, no fork.
            Some(_) => {
                return Ok(OpenedForMutation {
                    identity: entry.identity,
                    entry: entry.clone(),
                    handle: None,
                    expected_version: entry.published_dataset_version,
                    full_path,
                    table_branch: entry.native_dataset_branch.clone(),
                    pinned_native_ref: entry.native_dataset_branch.clone(),
                });
            }
            // Main branch, non-strict → no open. (Main never forks.)
            None => {
                return Ok(OpenedForMutation {
                    identity: entry.identity,
                    entry: entry.clone(),
                    handle: None,
                    expected_version: entry.published_dataset_version,
                    full_path,
                    table_branch: None,
                    pinned_native_ref: entry.native_dataset_branch.clone(),
                });
            }
        }
    }

    match resolved_branch.as_deref() {
        None => {
            // RFC 0067: the pinned image, never HEAD. The manifest CAS at
            // publication is the read-set fence for every op kind.
            let ds = db.open_pinned_for_write(&full_path, entry).await?;
            Ok(OpenedForMutation {
                identity: entry.identity,
                entry: entry.clone(),
                handle: Some(ds),
                expected_version: entry.published_dataset_version,
                full_path,
                table_branch: None,
                pinned_native_ref: entry.native_dataset_branch.clone(),
            })
        }
        Some(active_branch) => {
            // RFC-022-enrolled mutation/load adapters create a per-table Lance
            // branch ref only under the final gates. Read and stage from the
            // inherited source entry now; `commit_all` creates the target ref,
            // then commits this transaction detached on the new ref. Legacy
            // writers retain the eager fork path below.
            native_active.as_deref().ok_or_else(|| {
                OmniError::manifest_internal(format!(
                    "branch '{active_branch}' resolved without a native ref"
                ))
            })?;
            let (ds, table_branch) =
                open_owned_dataset_for_branch_write(db, entry, &full_path).await?;
            Ok(OpenedForMutation {
                identity: entry.identity,
                entry: entry.clone(),
                handle: Some(ds),
                expected_version: entry.published_dataset_version,
                full_path,
                table_branch,
                pinned_native_ref: entry.native_dataset_branch.clone(),
            })
        }
    }
}

/// A branch write stages detached on the dataset and native ref the
/// inherited registration names, from that registration's pin (RFC
/// "Detached-only tables", Branches: no table fork).
pub(super) async fn open_owned_dataset_for_branch_write(
    db: &Omnigraph,
    entry: &crate::db::DatasetEntry,
    full_path: &str,
) -> Result<(SnapshotHandle, Option<String>)> {
    let ds = db.open_pinned_for_write(full_path, entry).await?;
    Ok((ds, entry.native_dataset_branch.clone()))
}

/// Index work deferred on this pass. A vector property without trainable
/// vectors can be retried once populated; an existing full-text index with
/// incomplete coverage requires explicit rebuilding. `reason` names the remedy.
/// Reads retain their unindexed fallback; this status alone is not a write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingIndex {
    pub type_key: String,
    pub property: String,
    pub reason: String,
}

pub(super) async fn build_indices_on_dataset(
    db: &Omnigraph,
    table_key: &str,
    ds: &mut SnapshotHandle,
) -> Result<Vec<PendingIndex>> {
    let catalog = db.catalog();
    build_indices_on_dataset_for_catalog(db, &catalog, table_key, ds).await
}

pub(super) async fn build_indices_on_dataset_for_catalog(
    db: &Omnigraph,
    catalog: &Catalog,
    table_key: &str,
    ds: &mut SnapshotHandle,
) -> Result<Vec<PendingIndex>> {
    let work = plan_index_work_on_dataset_for_catalog(db, catalog, table_key, ds).await?;
    if work.specs.is_empty() {
        return Ok(work.pending);
    }

    // A legacy single-table call: it owns its own budget.
    let staged = db
        .storage()
        .stage_create_indices(
            ds,
            &work.specs,
            &crate::table_store::MaintenanceBudget::default(),
        )
        .await
        .map_err(|error| {
            error.with_context(format!(
                "stage index batch on {table_key} ({:?})",
                work.specs
            ))
        })?;
    // Retain the established test seam at the now-batched stage/commit
    // boundary. EnsureIndices itself stages existing targets before its gates;
    // legacy callers of this shared helper still exercise the same no-HEAD-
    // movement guarantee.
    fail(&ENSURE_INDICES_POST_STAGE_PRE_COMMIT_BTREE)?;
    let new_ds = db
        .storage()
        .commit_staged(ds.clone(), staged)
        .await
        .map_err(|error| {
            error.with_context(format!(
                "commit index batch on {table_key} ({:?})",
                work.specs
            ))
        })?;
    *ds = new_ds;
    Ok(work.pending)
}

async fn prepare_updates_for_commit(
    db: &Omnigraph,
    branch: Option<&str>,
    updates: &[crate::db::DatasetUpdate],
    txn: Option<&crate::db::WriteTxn>,
) -> Result<Vec<crate::db::DatasetUpdate>> {
    if updates.is_empty() {
        return Ok(Vec::new());
    }

    // RFC-022 mutation/load adapter: the published pin names exactly one
    // detached logical-data transaction per table. Building missing indexes
    // here would add an extra CreateIndex commit that pin does not name.
    // Indexes are derived state: enrolled mutation/load writes publish the
    // exact data-table result and leave declared-index materialization to the
    // existing ensure_indices/optimize reconciler. Legacy test/merge callers
    // retain the shared rebuild tail below.
    if txn.is_some() {
        return Ok(updates.to_vec());
    }

    // Enrolled mutation/load returned above: derived-index work is deliberately
    // outside their exact physical effect envelope. Legacy callers retain the
    // historical reopen/build path.
    let snapshot = db.snapshot_for_branch(branch).await?;
    let mut prepared = Vec::with_capacity(updates.len());

    for update in updates {
        let Some(entry) = snapshot.dataset(&update.type_key) else {
            return Err(OmniError::manifest(missing_graph_type_at_snapshot(
                &update.type_key,
            )));
        };

        let mut prepared_update = update.clone();
        if prepared_update.entity_count > 0 {
            let full_path = format!("{}/{}", db.root_uri, entry.dataset_path);
            // A legacy caller committed linearly on HEAD, so HEAD is the
            // version its update names; the strict check is a defense-in-depth
            // assertion that the dataset state matches what it just committed.
            let mut ds = db
                .storage()
                .open_dataset_head(&full_path, prepared_update.native_dataset_branch.as_deref())
                .await?;
            db.storage().ensure_expected_version(
                &ds,
                &prepared_update.type_key,
                prepared_update.published_dataset_version,
            )?;
            // Any column not yet buildable (e.g. a vector column whose rows
            // have null embeddings) is deferred and logged inside
            // build_indices; a later ensure_indices/optimize materializes it.
            // Legacy merge/test callers must not fail on it; enrolled
            // mutation/load callers returned before this block.
            let _pending = build_indices_on_dataset(db, &prepared_update.type_key, &mut ds).await?;
            let state = db.storage().table_state(&full_path, &ds).await?;
            prepared_update.published_dataset_version = state.version;
            prepared_update.entity_count = state.row_count;
            prepared_update.version_metadata = state
                .version_metadata
                .with_table_fork_owner(prepared_update.version_metadata.table_fork_owner())
                .with_last_linear_version(entry.version_metadata.last_linear_version());
        }

        prepared.push(prepared_update);
    }

    Ok(prepared)
}

#[cfg(test)]
async fn commit_prepared_updates(
    db: &Omnigraph,
    updates: &[crate::db::DatasetUpdate],
    actor_id: Option<&str>,
) -> Result<u64> {
    let (installed, mut next) = db.installed_coordinator_copy();
    let outcome = next.commit_updates_with_actor(updates, actor_id).await;
    db.install_coordinator(next, &installed);
    let PublishedSnapshot {
        graph_manifest_version: manifest_version,
        ..
    } = outcome?;
    Ok(manifest_version)
}

#[cfg(feature = "failpoints")]
async fn commit_prepared_updates_with_expected(
    db: &Omnigraph,
    updates: &[crate::db::DatasetUpdate],
    expected_table_versions: &crate::db::manifest::ExpectedTableVersions,
    actor_id: Option<&str>,
) -> Result<u64> {
    let (installed, mut next) = db.installed_coordinator_copy();
    let outcome = next
        .commit_updates_with_actor_with_expected(updates, expected_table_versions, actor_id)
        .await;
    db.install_coordinator(next, &installed);
    let PublishedSnapshot {
        graph_manifest_version: manifest_version,
        ..
    } = outcome?;
    Ok(manifest_version)
}

#[cfg(feature = "failpoints")]
pub(super) async fn commit_prepared_updates_on_branch_with_expected(
    db: &Omnigraph,
    branch: Option<&str>,
    updates: &[crate::db::DatasetUpdate],
    expected_table_versions: &crate::db::manifest::ExpectedTableVersions,
    actor_id: Option<&str>,
) -> Result<u64> {
    let current_branch = db
        .coordinator
        .load_full()
        .current_branch()
        .map(str::to_string);
    let requested_branch = branch.map(str::to_string);
    if requested_branch == current_branch {
        return commit_prepared_updates_with_expected(
            db,
            updates,
            expected_table_versions,
            actor_id,
        )
        .await;
    }

    let mut coordinator = db
        .open_coordinator_for_branch(requested_branch.as_deref())
        .await?;
    let PublishedSnapshot {
        graph_manifest_version: manifest_version,
        ..
    } = coordinator
        .commit_updates_with_actor_with_expected(updates, expected_table_versions, actor_id)
        .await?;
    Ok(manifest_version)
}

// Used only by in-tree tests (`#[cfg(test)]`); the runtime path now uses
// `commit_updates_on_branch_with_expected` exclusively.
#[cfg(test)]
pub(super) async fn commit_updates(
    db: &mut Omnigraph,
    updates: &[crate::db::DatasetUpdate],
) -> Result<u64> {
    let current_branch = db
        .coordinator
        .load_full()
        .current_branch()
        .map(str::to_string);
    let prepared = prepare_updates_for_commit(db, current_branch.as_deref(), updates, None).await?;
    commit_prepared_updates(db, &prepared, None).await
}

/// Where a prepared write's publication lands.
pub(crate) enum Publication {
    /// Advance the branch head: the ordinary publish.
    Publish,
    /// Write an unpublished commit (RFC "Unpublished graph commits"): the
    /// branch head is unchanged, and a merge carries its held inputs.
    Propose(Option<crate::db::manifest::UnpublishedMergeInputs>),
    /// Write an unattached snapshot (RFC "Unattached graph branches"): a
    /// root over the live head or a child over its base snapshot; the branch
    /// head is unchanged and the snapshot never publishes.
    Unattached(crate::db::manifest::UnattachedWriteBase),
}

async fn publish_prepared(
    coordinator: &mut crate::db::graph_coordinator::GraphCoordinator,
    changes: &[ManifestChange],
    expected_table_versions: &crate::db::manifest::ExpectedTableVersions,
    lineage_intent: crate::db::manifest::LineageIntent,
    expectation: crate::db::manifest::GraphHeadExpectation,
    publication: Publication,
) -> Result<crate::db::GraphCommit> {
    match publication {
        Publication::Publish => {
            let precondition =
                crate::db::manifest::PublishPrecondition::ExactGraphHead(expectation);
            Ok(coordinator
                .commit_changes_with_intent_and_expected(
                    changes,
                    expected_table_versions,
                    lineage_intent,
                    &precondition,
                )
                .await?
                .commit)
        }
        Publication::Propose(merge) => {
            coordinator
                .propose_changes(
                    changes,
                    expected_table_versions,
                    &lineage_intent,
                    &expectation,
                    merge,
                )
                .await
        }
        Publication::Unattached(base) => {
            let intent = crate::db::manifest::UnattachedIntent {
                branch: expectation.branch.clone(),
                actor_id: lineage_intent.actor_id.clone(),
                created_at: lineage_intent.created_at,
            };
            coordinator
                .propose_unattached(
                    changes,
                    expected_table_versions,
                    &intent,
                    &expectation,
                    &base,
                )
                .await
        }
    }
}

/// What a publication's before-publish hook learns: the lineage intent's
/// nonce, which every attempt's history id carries
/// (`omnigraph_core::graph_commit_id::commit_id_answers` matches one to it),
/// and the head every attempt must read.
#[derive(Debug, Clone)]
pub(crate) struct PublicationIntent {
    pub(crate) nonce: String,
    pub(crate) input_commit: Option<String>,
    pub(crate) input_manifest_version: u64,
}

/// A hook the shared publication helper calls once before publishing.
pub(crate) type BeforePublishHook<'a> = &'a (
        dyn Fn(PublicationIntent) -> futures::future::BoxFuture<'static, Result<()>> + Send + Sync
    );

/// Commit updates with a publisher-level OCC fence. The
/// `expected_table_versions` map asserts the manifest's pre-write per-table
/// versions; mismatches surface as `ManifestConflictDetails::PublishedDatasetVersionMismatch`.
/// `publication` chooses the head-advancing publish or an unpublished commit.
/// `before_publish`, when given, runs once after the updates are prepared and
/// before the publisher's first attempt; its failure publishes nothing.
pub(super) async fn commit_updates_on_branch_with_expected(
    db: &Omnigraph,
    branch: Option<&str>,
    updates: &[crate::db::DatasetUpdate],
    expected_table_versions: &crate::db::manifest::ExpectedTableVersions,
    actor_id: Option<&str>,
    txn: &crate::db::WriteTxn,
    lineage_intent: crate::db::manifest::LineageIntent,
    publication: Publication,
    before_publish: Option<BeforePublishHook<'_>>,
) -> Result<crate::db::GraphCommit> {
    if branch != txn.branch.as_deref() {
        return Err(OmniError::manifest_internal(
            "publication branch differs from its captured write transaction",
        ));
    }
    // Every step before `publish_prepared` reads; the detached effects the
    // updates name are unreachable until the publisher's one CAS, so a failure
    // here is definite.
    let prepared = prepare_updates_for_commit(db, branch, updates, Some(txn))
        .await
        .map_err(OmniError::unpublished)?;

    // Once, not per attempt: every attempt reads the same head and carries
    // the same nonce, so another call would record no new fact. The hook runs
    // before the coordinator lock, and the publisher has not been called, so
    // whatever the hook's own error says, the graph did not move.
    if let Some(before_publish) = before_publish {
        before_publish(PublicationIntent {
            nonce: lineage_intent.graph_commit_id.clone(),
            input_commit: txn.authority.graph_head.clone(),
            input_manifest_version: txn.base.graph_manifest_version(),
        })
        .await
        .map_err(|error| {
            error
                .into_completion_evidence()
                .0
                .with_completion_evidence(crate::error::CompletionEvidence::Unpublished)
        })?;
    }

    debug_assert_eq!(lineage_intent.actor_id.as_deref(), actor_id);
    let changes = prepared
        .iter()
        .cloned()
        .map(ManifestChange::Update)
        .collect::<Vec<_>>();
    let expectation = crate::db::manifest::GraphHeadExpectation::new(
        branch,
        txn.authority.branch_identifier.clone(),
        txn.authority.graph_head.clone(),
    );

    let advances_head = matches!(publication, Publication::Publish);
    let installed = db.coordinator.load_full();
    let bound_view = if branch == installed.current_branch() {
        let captured_view_matches = installed
            .branch_identifier()
            .await
            .map_err(OmniError::unpublished)?
            == txn.authority.branch_identifier
            && installed.exact_graph_head() == txn.authority.graph_head
            && installed.version() == txn.base.graph_manifest_version();
        Some(
            captured_view_matches
                .then(|| crate::db::graph_coordinator::GraphCoordinator::clone(&installed)),
        )
    } else {
        None
    };
    let published = if let Some(captured) = bound_view {
        let mut next = match captured {
            Some(view) => view,
            None => db
                .open_coordinator_for_branch(branch)
                .await
                .map_err(OmniError::unpublished)?,
        };
        let outcome = publish_prepared(
            &mut next,
            &changes,
            expected_table_versions,
            lineage_intent,
            expectation,
            publication,
        )
        .await;
        db.install_coordinator(next, &installed);
        outcome.map_err(|error| caller_precondition_at_publish(txn, branch, error))?
    } else {
        // An operation on a non-bound branch owns its coordinator locally;
        // it must never temporarily change this handle's query/write binding.
        let cache_key = branch.unwrap_or("main");
        let captured = {
            let mut cache = db.merge_authority_cache.lock().await;
            let matches = if let Some((key, coordinator)) = cache.as_ref() {
                key == cache_key
                    && coordinator.current_branch() == branch
                    && coordinator
                        .branch_identifier()
                        .await
                        .map_err(OmniError::unpublished)?
                        == txn.authority.branch_identifier
                    && coordinator.exact_graph_head() == txn.authority.graph_head
                    && coordinator.version() == txn.base.graph_manifest_version()
            } else {
                false
            };
            if matches {
                cache.take().map(|(_, coordinator)| coordinator)
            } else {
                None
            }
        };
        let mut coordinator = match captured {
            Some(coordinator) => coordinator,
            None => db
                .open_coordinator_for_branch(branch)
                .await
                .map_err(OmniError::unpublished)?,
        };
        // The cache supplies only the already captured starting view. The
        // publisher still reads fresh state and enforces ExactGraphHead on
        // every CAS attempt. On error, drop a taken cache view; the next
        // capture must resolve any ambiguous durable publication.
        let published = publish_prepared(
            &mut coordinator,
            &changes,
            expected_table_versions,
            lineage_intent,
            expectation,
            publication,
        )
        .await
        .map_err(|error| caller_precondition_at_publish(txn, branch, error))?;
        *db.merge_authority_cache.lock().await = Some((cache_key.to_string(), coordinator));
        published
    };
    if advances_head {
        demote_superseded_handles(db, &txn.base, updates).await;
    }
    Ok(published)
}

/// The publisher's refusal on the branch head is the caller's `--if-commit`
/// miss when the write carries one: terminal `PreconditionFailed` naming the
/// head the publisher read, as the under-gate revalidation answers it.
fn caller_precondition_at_publish(
    txn: &crate::db::WriteTxn,
    branch: Option<&str>,
    error: OmniError,
) -> OmniError {
    let Some(expected) = txn.caller_expected_graph_head.as_deref() else {
        return error;
    };
    let branch = branch.unwrap_or("main");
    match error {
        OmniError::Manifest(ManifestError {
            details:
                Some(ManifestConflictDetails::ReadSetChanged {
                    ref member,
                    ref actual,
                    ..
                }),
            ..
        }) if *member == format!("graph_head:{branch}") => {
            OmniError::precondition_failed(branch, expected, actual.clone())
        }
        other => other,
    }
}

/// Move the held handle of every pin this publication replaced to the cache's
/// eviction front: still warm for a reader or fork at that pin, first out
/// under the byte budget (issue 859).
async fn demote_superseded_handles(
    db: &Omnigraph,
    base: &crate::db::Snapshot,
    updates: &[crate::db::DatasetUpdate],
) {
    let handles = &db.read_caches().handles;
    for update in updates {
        let Some(entry) = base.dataset(&update.type_key) else {
            continue;
        };
        let replaced = entry.published_dataset_version != update.published_dataset_version
            || entry.native_dataset_branch != update.native_dataset_branch
            || entry.version_metadata.staged_version() != update.version_metadata.staged_version()
            || entry.version_metadata.e_tag() != update.version_metadata.e_tag();
        if replaced {
            handles
                .demote(&omnigraph_core::handle_cache::TableHandleKey::new(
                    &entry.dataset_path,
                    entry.native_dataset_branch.as_deref(),
                    entry.published_dataset_version,
                    entry.version_metadata.staged_version(),
                    entry.version_metadata.e_tag(),
                ))
                .await;
        }
    }
}

/// `classify_index` is a pure function of its facts, so every state and reason
/// token is pinned here with synthetic inventory (a `None` bitmap, a split
/// vector index and a fully deleted fragment cannot be made through the public
/// writers). The integration owner (`scalar_indexes::index_status*`) pins the
/// same classes through the engine; `index_status_agrees_with_index_build`
/// ties the enumeration to the planner's.
#[cfg(test)]
mod index_status_tests {
    use super::*;
    use lance_table::format::pb;

    fn segment(family: &str, fragments: Option<&[u32]>) -> IndexMetadata {
        let mut proto = pb::IndexMetadata {
            uuid: Some(pb::Uuid { uuid: vec![0; 16] }),
            name: "idx".into(),
            fields: vec![1],
            ..Default::default()
        };
        let details = proto.index_details.get_or_insert_default();
        details.type_url = format!("type.googleapis.com/lance.index.pb.{family}");
        let mut metadata = IndexMetadata::try_from(proto).unwrap();
        metadata.fragment_bitmap = fragments.map(|ids| ids.iter().copied().collect());
        metadata
    }

    fn declared(kind: BuiltIndexKind) -> DeclaredIndex {
        DeclaredIndex {
            property: "p".into(),
            column: "p".into(),
            kind,
            distance: None,
            unsupported: None,
        }
    }

    fn facts<'a>(
        total: u64,
        segments: &'a [IndexMetadata],
        fragments: &[(u64, Option<u64>)],
    ) -> IndexFacts<'a> {
        IndexFacts {
            total_entities: total,
            field_present: true,
            segments: segments.iter().collect(),
            fragments: fragments.to_vec(),
            vector_trainable: false,
        }
    }

    fn classify(kind: BuiltIndexKind, facts: &IndexFacts<'_>) -> IndexStatus {
        classify_index("node:T", &declared(kind), facts)
    }

    fn shape(status: &IndexStatus) -> (IndexState, Option<&'static str>, Option<u64>, Option<u64>) {
        (
            status.state,
            status.reason,
            status.entities_indexed,
            status.entities_unindexed,
        )
    }

    #[test]
    fn a_declaration_no_index_is_built_for_is_unsupported_whatever_else_is_true() {
        for (unsupported, reason) in [
            (UnsupportedIndex::Composite, "composite_unsupported"),
            (UnsupportedIndex::EdgeProperty, "edge_index_unsupported"),
        ] {
            let declaration = DeclaredIndex {
                unsupported: Some(unsupported),
                ..declared(BuiltIndexKind::Btree)
            };
            for total in [0, 5] {
                let status = classify_index("node:T", &declaration, &facts(total, &[], &[]));
                assert_eq!(
                    shape(&status),
                    (IndexState::Unsupported, Some(reason), None, None)
                );
                assert!(status.message.is_some());
            }
        }
        assert!(!IndexState::Unsupported.needs_attention());
        assert!(!IndexState::Current.needs_attention());
        assert!(IndexState::Unbuildable.needs_attention());
    }

    // No query reads a full-text index, so none refuses one: a full-text
    // index is classified by whether it exists and what it covers, as every
    // other kind is, and its lag names the rebuild without claiming a scan.
    #[test]
    fn a_full_text_index_is_classified_by_coverage_alone() {
        // An untrained (declaration-only) segment holds no postings: missing.
        let untrained = [segment("InvertedIndexDetails", Some(&[]))];
        let status = classify(
            BuiltIndexKind::FullText,
            &facts(3, &untrained, &[(0, Some(3))]),
        );
        assert_eq!(
            shape(&status),
            (IndexState::Missing, Some("not_built"), Some(0), Some(3))
        );
        let covering = [segment("InvertedIndexDetails", Some(&[0]))];
        let status = classify(
            BuiltIndexKind::FullText,
            &facts(3, &covering, &[(0, Some(3))]),
        );
        assert_eq!(
            shape(&status),
            (IndexState::Current, None, Some(3), Some(0))
        );
        let status = classify(
            BuiltIndexKind::FullText,
            &facts(5, &covering, &[(0, Some(3)), (1, Some(2))]),
        );
        assert_eq!(
            shape(&status),
            (
                IndexState::Lagging,
                Some("uncovered_entities"),
                Some(3),
                Some(2)
            )
        );
        assert_eq!(status.remedy, Some(IndexRemedy::FullTextRebuild));
        let message = status.message.unwrap();
        assert!(
            message.contains("no query reads a full-text index"),
            "{message}"
        );
        assert!(
            message.contains("index rebuild --kind full-text"),
            "{message}"
        );
    }

    // A scalar family counts only its own segments: an NGRAM beside a
    // property's BTREE does not make the BTREE built.
    #[test]
    fn each_scalar_family_counts_only_its_own_segments() {
        let ngram = segment("NGramIndexDetails", Some(&[0]));
        for (kind, family) in [
            (BuiltIndexKind::Btree, "BTreeIndexDetails"),
            (BuiltIndexKind::Bitmap, "BitmapIndexDetails"),
            (BuiltIndexKind::LabelList, "LabelListIndexDetails"),
            (BuiltIndexKind::NGram, "NGramIndexDetails"),
        ] {
            let own = segment(family, Some(&[0]));
            assert!(is_segment_of_kind(kind, &own), "{kind:?}");
            assert_eq!(
                is_segment_of_kind(kind, &ngram),
                kind == BuiltIndexKind::NGram,
                "{kind:?}"
            );
        }
    }

    #[test]
    fn an_empty_table_is_current_and_an_absent_property_is_missing() {
        let status = classify(BuiltIndexKind::Btree, &facts(0, &[], &[]));
        assert_eq!(
            shape(&status),
            (IndexState::Current, None, Some(0), Some(0))
        );
        let mut absent = facts(4, &[], &[(0, Some(4))]);
        absent.field_present = false;
        let status = classify(BuiltIndexKind::Btree, &absent);
        assert_eq!(
            shape(&status),
            (IndexState::Missing, Some("not_built"), Some(0), Some(4))
        );
    }

    #[test]
    fn no_segment_is_missing_and_an_untrainable_vector_is_unbuildable() {
        let fragments = [(0, Some(4))];
        for kind in [BuiltIndexKind::Btree, BuiltIndexKind::FullText] {
            let status = classify(kind, &facts(4, &[], &fragments));
            assert_eq!(
                shape(&status),
                (IndexState::Missing, Some("not_built"), Some(0), Some(4))
            );
            assert!(status.message.unwrap().contains("omnigraph index build"));
        }
        // A full-text segment that only declares the analyzer is not a built index.
        let untrained = [segment("InvertedIndexDetails", Some(&[]))];
        let status = classify(BuiltIndexKind::FullText, &facts(4, &untrained, &fragments));
        assert_eq!(shape(&status).0, IndexState::Missing);
        let status = classify(BuiltIndexKind::Vector, &facts(4, &[], &fragments));
        assert_eq!(
            shape(&status),
            (
                IndexState::Unbuildable,
                Some("no_trainable_vectors"),
                Some(0),
                Some(4)
            )
        );
        let mut trainable = facts(4, &[], &fragments);
        trainable.vector_trainable = true;
        assert_eq!(
            shape(&classify(BuiltIndexKind::Vector, &trainable)).0,
            IndexState::Missing
        );
    }

    // A segment that exists but covers no fragment is the planner's "present":
    // its lag is a coverage fact that a build folds, not a missing index.
    #[test]
    fn a_segment_covering_nothing_is_lagging_not_missing() {
        let segments = [segment("BTreeIndexDetails", Some(&[]))];
        let status = classify(BuiltIndexKind::Btree, &facts(4, &segments, &[(0, Some(4))]));
        assert_eq!(
            shape(&status),
            (
                IndexState::Lagging,
                Some("uncovered_entities"),
                Some(0),
                Some(4)
            )
        );
    }

    #[test]
    fn unknown_coverage_is_lagging_with_a_remedy_that_exists() {
        let segments = [segment("BTreeIndexDetails", None)];
        let fragments = [(0, Some(4))];
        let status = classify(BuiltIndexKind::Btree, &facts(4, &segments, &fragments));
        assert_eq!(
            shape(&status),
            (IndexState::Lagging, Some("coverage_unknown"), None, None)
        );
        // `index build` skips unknown coverage, and the text does not claim it repairs it.
        assert!(
            status
                .message
                .as_deref()
                .unwrap()
                .contains("does not repair it")
        );
        assert_eq!(status.remedy, Some(IndexRemedy::None));
        let full_text = [segment("InvertedIndexDetails", None)];
        let status = classify(BuiltIndexKind::FullText, &facts(4, &full_text, &fragments));
        assert_eq!(
            shape(&status),
            (IndexState::Lagging, Some("coverage_unknown"), None, None)
        );
        assert!(
            status
                .message
                .as_deref()
                .unwrap()
                .contains("index rebuild --kind full-text")
        );
        assert_eq!(status.remedy, Some(IndexRemedy::FullTextRebuild));
        // One segment without a bitmap makes the union unknown, whatever the others cover.
        let mixed = [
            segment("BTreeIndexDetails", Some(&[0])),
            segment("BTreeIndexDetails", None),
        ];
        assert_eq!(
            shape(&classify(
                BuiltIndexKind::Btree,
                &facts(4, &mixed, &fragments)
            ))
            .1,
            Some("coverage_unknown")
        );
    }

    #[test]
    fn uncovered_fragments_count_their_live_entities() {
        // Two fragments of 4 and 3 live entities; the segment covers the first.
        let segments = [segment("BTreeIndexDetails", Some(&[0, 99]))];
        let fragments = [(0, Some(4)), (1, Some(3))];
        let status = classify(BuiltIndexKind::Btree, &facts(7, &segments, &fragments));
        assert_eq!(
            shape(&status),
            (
                IndexState::Lagging,
                Some("uncovered_entities"),
                Some(4),
                Some(3)
            )
        );
        assert!(
            status
                .message
                .as_deref()
                .unwrap()
                .contains("omnigraph index build")
        );
        let full_text = [segment("InvertedIndexDetails", Some(&[0]))];
        let status = classify(BuiltIndexKind::FullText, &facts(7, &full_text, &fragments));
        assert!(
            status
                .message
                .as_deref()
                .unwrap()
                .contains("index rebuild --kind full-text")
        );
        // A legacy fragment that does not say how many it holds leaves the count unknown.
        let legacy = [(0, Some(4)), (1, None)];
        assert_eq!(
            shape(&classify(
                BuiltIndexKind::Btree,
                &facts(7, &segments, &legacy)
            )),
            (IndexState::Lagging, Some("uncovered_entities"), None, None)
        );
        // The rule is about fragments, as the planner's is: an uncovered fragment
        // with no live entity left (all deleted) is still lag, with a zero count.
        let deleted = [(0, Some(4)), (1, Some(0))];
        assert_eq!(
            shape(&classify(
                BuiltIndexKind::Btree,
                &facts(4, &segments, &deleted)
            )),
            (
                IndexState::Lagging,
                Some("uncovered_entities"),
                Some(4),
                Some(0)
            )
        );
    }

    #[test]
    fn overlapping_btree_segments_that_cover_everything_are_current() {
        let segments = [
            segment("BTreeIndexDetails", Some(&[0, 1])),
            segment("BTreeIndexDetails", Some(&[1, 2])),
        ];
        let fragments = [(0, Some(1)), (1, Some(1)), (2, Some(1))];
        let status = classify(BuiltIndexKind::Btree, &facts(3, &segments, &fragments));
        assert_eq!(
            shape(&status),
            (IndexState::Current, None, Some(3), Some(0))
        );
    }

    #[test]
    fn a_split_vector_index_is_lagging_and_a_whole_one_current() {
        let fragments = [(0, Some(2)), (1, Some(2))];
        let split = [
            segment("VectorIndexDetails", Some(&[0])),
            segment("VectorIndexDetails", Some(&[1])),
        ];
        let status = classify(BuiltIndexKind::Vector, &facts(4, &split, &fragments));
        assert_eq!(
            shape(&status),
            (
                IndexState::Lagging,
                Some("multiple_segments"),
                Some(4),
                Some(0)
            )
        );
        assert!(status.message.as_deref().unwrap().contains("2 segments"));
        let whole = [segment("VectorIndexDetails", Some(&[0, 1]))];
        assert_eq!(
            shape(&classify(
                BuiltIndexKind::Vector,
                &facts(4, &whole, &fragments)
            )),
            (IndexState::Current, None, Some(4), Some(0))
        );
        // Only a vector index is collapsed by a build: split BTREE segments are current.
        let btree = [
            segment("BTreeIndexDetails", Some(&[0])),
            segment("BTreeIndexDetails", Some(&[1])),
        ];
        assert_eq!(
            shape(&classify(
                BuiltIndexKind::Btree,
                &facts(4, &btree, &fragments)
            ))
            .0,
            IndexState::Current
        );
    }

    #[test]
    fn counts_tally_every_state_once() {
        let status = |state| IndexStatus {
            type_key: "node:T".into(),
            property: "p".into(),
            kind: BuiltIndexKind::Btree,
            state,
            reason: None,
            remedy: None,
            message: None,
            entities_indexed: None,
            entities_unindexed: None,
        };
        let report = IndexStatusReport {
            graph_branch: "main".into(),
            graph_manifest_version: 1,
            indexes: IndexState::ALL
                .into_iter()
                .chain([IndexState::Lagging])
                .map(status)
                .collect(),
        };
        let counts = report.counts();
        assert_eq!(
            (
                counts.current,
                counts.missing,
                counts.lagging,
                counts.unbuildable,
                counts.unsupported
            ),
            (1, 1, 2, 1, 1)
        );
        let mut sum = IndexStateCounts::default();
        sum.add(counts);
        sum.add(counts);
        assert_eq!(sum.lagging, 4);
        assert_eq!(sum.unsupported, 2);
    }
}
