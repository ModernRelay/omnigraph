use super::*;
use crate::ordered_cursor::{KeyOrder, OrderedRowCursor, WalkSubject};
use futures::TryStreamExt;
use lance_core::is_system_column;
use omnigraph_compiler::SYSTEM_COLUMNS_META;
use std::future::Future;

/// Initial row estimate used by Lance's byte-targeted export scanner.
pub(super) const EXPORT_SCAN_TARGET_ROWS: usize = 8_192;
/// Approximate decoded Arrow byte target for one export scanner batch.
pub(super) const EXPORT_SCAN_TARGET_BYTES: u64 = 32 * 1024 * 1024;
/// Maximum bytes passed to one asynchronous export transport emission.
#[doc(hidden)]
pub const EXPORT_CHUNK_MAX_BYTES: usize = 64 * 1024;

/// One immutable graph cut captured for served export.
///
/// The cut retains immutable Lance version pins and the sole exclusive root
/// export gate while bytes are produced. Ordinary writers may advance HEAD in
/// parallel; cooperative cleanup, schema, branch, and root controls cannot
/// remove or reuse the cut's exact coordinates until it is dropped.
/// Private fields and the absence of `Clone`/serde/default constructors keep
/// the cut non-forgeable.
#[doc(hidden)]
pub struct ExportCut {
    db: Arc<Omnigraph>,
    snapshot: Snapshot,
    catalog: Arc<Catalog>,
    selected_tables: Vec<String>,
    ranged: RangedExternalBlobs,
    _slot: crate::db::write_queue::ExportCutPermit,
}

impl ExportCut {
    async fn emit_chunks<Emit, EmitFuture>(&self, emit: &mut Emit) -> Result<()>
    where
        Emit: FnMut(Vec<u8>) -> EmitFuture,
        EmitFuture: Future<Output = Result<()>>,
    {
        export_selected_tables(
            self.db.as_ref(),
            &self.snapshot,
            self.catalog.as_ref(),
            &self.selected_tables,
            ExportRowOrder::ById,
            self.ranged,
            emit,
        )
        .await
    }

    /// Emit this cut as independently owned bounded chunks.
    ///
    /// The returned cut retains its root slot and exact-version pins. A served
    /// transport keeps it in a terminal frame until every preceding data frame
    /// has drained; a disconnected receiver drops either the in-flight future
    /// or that terminal frame and therefore releases the cut promptly.
    #[doc(hidden)]
    pub async fn write_chunks<Emit, EmitFuture>(self, mut emit: Emit) -> (Self, Result<()>)
    where
        Emit: FnMut(Vec<u8>) -> EmitFuture,
        EmitFuture: Future<Output = Result<()>>,
    {
        let result = self.emit_chunks(&mut emit).await;
        (self, result)
    }

    /// Consume this cut and write its exact pinned contents as JSONL.
    ///
    /// A storage or writer failure after output starts is returned unchanged;
    /// dropping this future or any error path releases the root export gate.
    pub async fn write_to<W: Write>(self, writer: &mut W) -> Result<()> {
        let (_cut, result) = self
            .write_chunks(|chunk: Vec<u8>| {
                std::future::ready(writer.write_all(&chunk).map_err(OmniError::from))
            })
            .await;
        result
    }

    /// Consume this cut and return its exact pinned contents as one JSONL
    /// string. Intended for tests and non-transport callers; served export uses
    /// bounded asynchronous chunks instead of retaining the complete artifact.
    pub async fn into_jsonl(self) -> Result<String> {
        let mut out = Vec::new();
        self.write_to(&mut out).await?;
        String::from_utf8(out)
            .map_err(|err| OmniError::manifest(format!("export produced invalid UTF-8: {err}")))
    }
}

impl Omnigraph {
    /// Capture one immutable served-export cut.
    ///
    /// The exclusive root gate is non-waiting and this is the sole cut-capture
    /// surface used by served transport.
    #[doc(hidden)]
    pub async fn capture_served_export_cut(
        self: &Arc<Self>,
        branch: &str,
        type_names: &[String],
    ) -> Result<ExportCut> {
        let slot = self.write_queue().try_acquire_export_cut().ok_or_else(|| {
            OmniError::ResourceLimitExceeded {
                resource: "stream_export_slots".to_string(),
                limit: 1,
                actual: 2,
            }
        })?;
        let (resolved, catalog) = self.capture_read_view(ReadTarget::branch(branch)).await?;
        let snapshot = resolved.snapshot;
        let selected_tables = export_type_keys(&snapshot, type_names)?;

        Ok(ExportCut {
            db: Arc::clone(self),
            snapshot,
            catalog,
            selected_tables,
            ranged: RangedExternalBlobs::Refuse,
            _slot: slot,
        })
    }

    /// Capture one served baseline handshake: the pre-minted handshake plus an
    /// export cut PINNED at the captured head commit. The transport must emit
    /// the terminal handshake record only after the cut's chunk stream
    /// completed Ok, so an interrupted stream never yields a usable cursor.
    #[doc(hidden)]
    pub async fn capture_served_change_baseline_cut(
        self: &Arc<Self>,
        branch: &str,
        scope: &crate::changes::ChangeFeedScope,
    ) -> Result<(crate::changes::ChangeBaseline, ExportCut)> {
        let parts = capture_baseline_parts(self, branch, scope).await?;
        Ok((
            parts.handshake,
            ExportCut {
                db: Arc::clone(self),
                snapshot: parts.snapshot,
                catalog: parts.catalog,
                selected_tables: parts.selected_tables,
                ranged: RangedExternalBlobs::Describe,
                _slot: parts.slot,
            },
        ))
    }
}

pub(super) async fn entity_at_target(
    db: &Omnigraph,
    target: impl Into<ReadTarget>,
    type_key: &str,
    id: &str,
) -> Result<Option<serde_json::Value>> {
    let snapshot = db.snapshot_of(target).await?;
    entity_from_snapshot(db, &snapshot, type_key, id).await
}

pub(super) async fn entity_at(
    db: &Omnigraph,
    type_key: &str,
    id: &str,
    graph_manifest_version: u64,
) -> Result<Option<serde_json::Value>> {
    let snap = db
        .snapshot_at_graph_manifest_version(graph_manifest_version)
        .await?;
    entity_from_snapshot(db, &snap, type_key, id).await
}

pub(super) async fn export_jsonl(
    db: &Omnigraph,
    branch: &str,
    type_names: &[String],
) -> Result<String> {
    let mut out = Vec::new();
    export_jsonl_to_writer(db, branch, type_names, &mut out).await?;
    String::from_utf8(out)
        .map_err(|err| OmniError::manifest(format!("export produced invalid UTF-8: {}", err)))
}

pub(super) async fn export_jsonl_to_writer<W: Write>(
    db: &Omnigraph,
    branch: &str,
    type_names: &[String],
    writer: &mut W,
) -> Result<()> {
    // Reserve before the first manifest read. Cleanup, schema apply, branch
    // replacement, and root deletion must not remove or reuse the selected
    // coordinates while bytes are still being read.
    let _export_cut = db.write_queue().try_acquire_export_cut().ok_or_else(|| {
        OmniError::ResourceLimitExceeded {
            resource: "stream_export_slots".to_string(),
            limit: 1,
            actual: 2,
        }
    })?;
    let (resolved, catalog) = db.capture_read_view(ReadTarget::branch(branch)).await?;
    let selected_tables = export_type_keys(&resolved.snapshot, type_names)?;
    let mut emit =
        |chunk: Vec<u8>| std::future::ready(writer.write_all(&chunk).map_err(OmniError::from));
    export_selected_tables(
        db,
        &resolved.snapshot,
        catalog.as_ref(),
        &selected_tables,
        ExportRowOrder::ById,
        RangedExternalBlobs::Refuse,
        &mut emit,
    )
    .await
}

/// Stream the same logical row encoding as ordinary export without imposing a
/// physical row order. This is for commutative consumers such as fixture
/// multiset hashing; callers must not infer meaning from emission order.
pub(super) async fn export_jsonl_unordered_to_writer<W: Write>(
    db: &Omnigraph,
    branch: &str,
    type_names: &[String],
    writer: &mut W,
) -> Result<()> {
    let _export_cut = db.write_queue().try_acquire_export_cut().ok_or_else(|| {
        OmniError::ResourceLimitExceeded {
            resource: "stream_export_slots".to_string(),
            limit: 1,
            actual: 2,
        }
    })?;
    let (resolved, catalog) = db.capture_read_view(ReadTarget::branch(branch)).await?;
    let selected_tables = export_type_keys(&resolved.snapshot, type_names)?;
    let mut emit =
        |chunk: Vec<u8>| std::future::ready(writer.write_all(&chunk).map_err(OmniError::from));
    export_selected_tables(
        db,
        &resolved.snapshot,
        catalog.as_ref(),
        &selected_tables,
        ExportRowOrder::Unspecified,
        RangedExternalBlobs::Refuse,
        &mut emit,
    )
    .await
}

/// The baseline handshake: capture one branch head coherently, stream the
/// data-only entity snapshot PINNED at that head into `writer`, and mint the
/// cursor that resumes the change feed immediately after it.
///
/// The export-cut permit is held from before head capture until the last byte,
/// so cleanup, schema apply, branch replacement, and root deletion cannot
/// remove or reuse the selected coordinates mid-handshake — this closes the
/// head-capture/export race a bare head ID plus a later export would have. A
/// failed export returns `Err`, so a usable cursor structurally cannot outlive
/// a broken snapshot.
/// Everything one baseline handshake needs, captured coherently under the
/// export-cut permit the struct retains.
struct BaselineParts {
    slot: crate::db::write_queue::ExportCutPermit,
    snapshot: Snapshot,
    catalog: Arc<Catalog>,
    selected_tables: Vec<String>,
    handshake: crate::changes::ChangeBaseline,
}

async fn capture_baseline_parts(
    db: &Omnigraph,
    branch: &str,
    scope: &crate::changes::ChangeFeedScope,
) -> Result<BaselineParts> {
    let slot = db.write_queue().try_acquire_export_cut().ok_or_else(|| {
        OmniError::ResourceLimitExceeded {
            resource: "stream_export_slots".to_string(),
            limit: 1,
            actual: 2,
        }
    })?;
    let normalized_branch = Some(branch).filter(|branch| *branch != "main");
    let cut = db
        .coordinator
        .load_full()
        .capture_change_cut(normalized_branch)
        .await?;

    // Pin the export at the captured head commit, not the live branch tip: a
    // commit landing after the capture is outside the snapshot and arrives on
    // the first poll from the returned cursor.
    let (resolved, catalog) = db
        .capture_read_view(ReadTarget::Snapshot(super::SnapshotId::new(
            cut.head.clone(),
        )))
        .await?;
    let type_names = scope.type_names.clone().unwrap_or_default();
    let selected_tables: Vec<String> = export_type_keys(&resolved.snapshot, &type_names)?
        .into_iter()
        .filter(|table_key| {
            let kind = if table_key.starts_with("edge:") {
                crate::changes::ChangeEntityKind::Edge
            } else {
                crate::changes::ChangeEntityKind::Node
            };
            scope.wants_kind(kind)
        })
        .collect();
    let resume_cursor = crate::changes::feed::mint_cursor_after(
        &db.schema_view.load().schema_identity_domain,
        &cut,
        scope,
        &cut.head,
    )?;
    Ok(BaselineParts {
        slot,
        snapshot: resolved.snapshot,
        catalog,
        selected_tables,
        handshake: crate::changes::ChangeBaseline {
            snapshot_commit_id: cut.head,
            resume_cursor,
        },
    })
}

/// The baseline handshake: capture one branch head coherently, stream the
/// data-only entity snapshot PINNED at that head into `writer`, and mint the
/// cursor that resumes the change feed immediately after it.
///
/// The export-cut permit is held from before head capture until the last byte,
/// so cleanup, schema apply, branch replacement, and root deletion cannot
/// remove or reuse the selected coordinates mid-handshake — this closes the
/// head-capture/export race a bare head ID plus a later export would have. A
/// failed export returns `Err`, so a usable cursor structurally cannot outlive
/// a broken snapshot.
pub(super) async fn capture_change_baseline<W: Write>(
    db: &Omnigraph,
    branch: &str,
    scope: &crate::changes::ChangeFeedScope,
    writer: &mut W,
) -> Result<crate::changes::ChangeBaseline> {
    let parts = capture_baseline_parts(db, branch, scope).await?;
    let _slot = parts.slot;
    let mut emit =
        |chunk: Vec<u8>| std::future::ready(writer.write_all(&chunk).map_err(OmniError::from));
    export_selected_tables(
        db,
        &parts.snapshot,
        parts.catalog.as_ref(),
        &parts.selected_tables,
        ExportRowOrder::ById,
        RangedExternalBlobs::Describe,
        &mut emit,
    )
    .await?;
    Ok(parts.handshake)
}

async fn entity_from_snapshot(
    db: &Omnigraph,
    snapshot: &Snapshot,
    type_key: &str,
    id: &str,
) -> Result<Option<serde_json::Value>> {
    let Some(entry) = snapshot.dataset(type_key) else {
        return Ok(None);
    };

    let ds = db
        .storage()
        .open_snapshot_at_table(snapshot, type_key)
        .await?;
    let system_columns =
        crate::db::manifest::system_columns_at_image(ds.dataset().schema(), &entry.type_key)?;
    let filter_sql = format!("{} = '{}'", system_columns.id, id.replace('\'', "''"));
    let mut batches = db
        .storage()
        .scan_stream_bounded(
            &ds,
            None,
            Some(&filter_sql),
            None,
            true,
            EXPORT_SCAN_TARGET_ROWS,
            EXPORT_SCAN_TARGET_BYTES,
        )
        .await?;
    while let Some(batch) = batches
        .try_next()
        .await
        .map_err(crate::table_store::TableStore::ordered_scan_error)?
    {
        if batch.num_rows() > 0 {
            let (mut image, files) =
                prepare_row_image(ds.dataset(), &batch, 0, system_columns.id).await?;
            files.finish(&mut image).await?;
            for (physical, logical) in [(system_columns.id, SYSTEM_COLUMNS_META.id)]
                .into_iter()
                .chain(
                    type_key
                        .starts_with("edge:")
                        .then_some([
                            (system_columns.src, SYSTEM_COLUMNS_META.src),
                            (system_columns.dst, SYSTEM_COLUMNS_META.dst),
                        ])
                        .into_iter()
                        .flatten(),
                )
            {
                let value = image.remove(physical).ok_or_else(|| {
                    OmniError::manifest_internal(format!("entity image is missing '{physical}'"))
                })?;
                image.insert(logical.to_string(), value);
            }
            image.retain(|_, value| !value.is_null());
            return Ok(Some(serde_json::Value::Object(image)));
        }
    }
    Ok(None)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExportRowOrder {
    ById,
    Unspecified,
}

/// Emit every selected table's rows in the export line format. `ranged`
/// decides a ranged external Blob reference: export refuses it, because a bare
/// URI reloads as the whole object; the change-feed baseline describes it as
/// change images do, because its consumer starts from exactly this state.
async fn export_selected_tables<Emit, EmitFuture>(
    db: &Omnigraph,
    snapshot: &Snapshot,
    catalog: &Catalog,
    selected_tables: &[String],
    row_order: ExportRowOrder,
    ranged: RangedExternalBlobs,
    emit: &mut Emit,
) -> Result<()>
where
    Emit: FnMut(Vec<u8>) -> EmitFuture,
    EmitFuture: Future<Output = Result<()>>,
{
    let mut chunks = JsonChunks::new(emit);
    for table_key in selected_tables {
        export_table(
            db,
            snapshot,
            catalog,
            table_key,
            row_order,
            ranged,
            &mut chunks,
        )
        .await?;
    }
    chunks.flush().await
}

fn export_type_keys(snapshot: &Snapshot, type_names: &[String]) -> Result<Vec<String>> {
    let available = snapshot
        .datasets()
        .map(|entry| entry.type_key.clone())
        .collect::<BTreeSet<_>>();
    let mut selected = BTreeSet::new();

    for type_name in type_names {
        let mut matched = false;
        let node_key = format!("node:{}", type_name);
        if available.contains(&node_key) {
            selected.insert(node_key);
            matched = true;
        }
        let edge_key = format!("edge:{}", type_name);
        if available.contains(&edge_key) {
            selected.insert(edge_key);
            matched = true;
        }
        if !matched {
            return Err(OmniError::manifest(format!(
                "unknown export type '{}'",
                type_name
            )));
        }
    }

    if selected.is_empty() {
        return Ok(available.into_iter().collect());
    }

    Ok(selected.into_iter().collect())
}

async fn export_table<Emit, EmitFuture>(
    db: &Omnigraph,
    snapshot: &Snapshot,
    catalog: &Catalog,
    table_key: &str,
    row_order: ExportRowOrder,
    ranged: RangedExternalBlobs,
    emit: &mut JsonChunks<'_, Emit>,
) -> Result<()>
where
    Emit: FnMut(Vec<u8>) -> EmitFuture,
    EmitFuture: Future<Output = Result<()>>,
{
    let ds = db
        .storage()
        .open_snapshot_at_table(snapshot, table_key)
        .await?;
    // Blob materialization reaches through to the inner Lance `Dataset`
    // because the batched managed read (`TableStore::managed_blob_payloads`)
    // takes a pinned dataset, not a `TableStorage` handle (the trait covers
    // staged-write and snapshot-scan primitives; blob payload reads sit
    // outside that surface). The ordered walk reads the same pinned dataset.
    let source_ds = ds.dataset();
    let blob_properties = blob_properties_for_table_key(catalog, table_key)?;

    if row_order == ExportRowOrder::ById {
        // Sort keys only and hydrate complete rows in bounded chunks: a
        // complete-row sort fails on a row wider than the ordered-scan sort
        // cap, and on an ordinary row arriving as a slice of a larger decoded
        // batch.
        let mut rows = OrderedRowCursor::open(
            Some(source_ds.clone()),
            KeyOrder {
                key_batch_rows: EXPORT_SCAN_TARGET_ROWS,
                key_batch_bytes: EXPORT_SCAN_TARGET_BYTES,
                chunk_rows: EXPORT_SCAN_TARGET_ROWS,
                chunk_bytes: EXPORT_SCAN_TARGET_BYTES,
                ..KeyOrder::full()
            },
            WalkSubject {
                operation: "export",
                table: table_key.to_string(),
                role: "export",
            },
            catalog.system_columns.id,
        )
        .await?;
        while let Some(batch) = rows.next_ordered_batch().await? {
            emit_export_batch(
                source_ds,
                catalog,
                table_key,
                &batch,
                blob_properties,
                ranged,
                emit,
            )
            .await?;
        }
        return Ok(());
    }

    if blob_properties.is_empty() {
        let mut batches = db
            .storage()
            .scan_stream_bounded(
                &ds,
                None,
                None,
                None,
                false,
                EXPORT_SCAN_TARGET_ROWS,
                EXPORT_SCAN_TARGET_BYTES,
            )
            .await?;
        while let Some(batch) = batches
            .try_next()
            .await
            .map_err(crate::table_store::TableStore::ordered_scan_error)?
        {
            emit_export_rows_from_batch(catalog, table_key, &batch, None, emit).await?;
        }
        return Ok(());
    }

    // Lance's byte target is approximate and overrides its row estimate, so a
    // scanner batch is not a hard memory bound. It holds Blob descriptors
    // only: `emit_export_batch` takes one row's Blob values at a time from the
    // batch's batched reads.
    let mut batches = db
        .storage()
        .scan_stream_bounded(
            &ds,
            None,
            None,
            None,
            true,
            EXPORT_SCAN_TARGET_ROWS,
            EXPORT_SCAN_TARGET_BYTES,
        )
        .await?;
    while let Some(batch) = batches
        .try_next()
        .await
        .map_err(crate::table_store::TableStore::ordered_scan_error)?
    {
        emit_export_batch(
            source_ds,
            catalog,
            table_key,
            &batch,
            blob_properties,
            ranged,
            emit,
        )
        .await?;
    }
    Ok(())
}

/// A batch with Blob properties must carry stable row IDs. Batch small
/// payloads by column and stream larger ones through the same output sink.
async fn emit_export_batch<Emit, EmitFuture>(
    source_ds: &Dataset,
    catalog: &Catalog,
    table_key: &str,
    batch: &RecordBatch,
    blob_properties: &std::collections::HashSet<String>,
    ranged: RangedExternalBlobs,
    emit: &mut JsonChunks<'_, Emit>,
) -> Result<()>
where
    Emit: FnMut(Vec<u8>) -> EmitFuture,
    EmitFuture: Future<Output = Result<()>>,
{
    if blob_properties.is_empty() {
        return emit_export_rows_from_batch(catalog, table_key, batch, None, emit).await;
    }
    let row_ids = batch
        .column_by_name("_rowid")
        .and_then(|col| col.as_any().downcast_ref::<UInt64Array>())
        .ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "expected _rowid column when exporting '{}'",
                table_key
            ))
        })?;
    if row_ids.null_count() != 0 {
        return Err(OmniError::blob_integrity("null export row id"));
    }
    let mut blobs =
        BlobRowReader::open(source_ds, batch, row_ids.values(), blob_properties, ranged).await?;
    for row_index in 0..batch.num_rows() {
        let blob_values = blobs.next_row().await?;
        emit_export_rows_from_batch(
            catalog,
            table_key,
            &batch.slice(row_index, 1),
            Some(&blob_values),
            emit,
        )
        .await?;
    }
    blobs.finish().await
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum LogicalBlobValue {
    /// Managed bytes as `base64:…`, or an external reference to a whole
    /// object as its URI: the load format's own spelling.
    Text(String),
    /// An external descriptor naming a byte range of its object. The load
    /// format has no spelling for it; only a caller that asked to describe
    /// ranges receives one.
    RangedExternal(crate::blob::ExternalBlobRef),
}

/// What a Blob value reader does with a ranged external descriptor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RangedExternalBlobs {
    /// Fail: the output is reloadable, and a bare URI reloads as the whole
    /// object, which would widen the cell.
    Refuse,
    /// Return the exact reference as [`LogicalBlobValue::RangedExternal`],
    /// which the row renderers describe as `{"uri", "offset", "length"}`.
    Describe,
}

/// The ranged external Blob cells of row `row` of `blob_values`, by property.
fn ranged_blob_cells(
    blob_values: Option<&HashMap<String, Vec<Option<LogicalBlobValue>>>>,
    row: usize,
) -> impl Iterator<Item = (&String, &crate::blob::ExternalBlobRef)> {
    blob_values
        .into_iter()
        .flatten()
        .filter_map(move |(name, cells)| match cells.get(row) {
            Some(Some(LogicalBlobValue::RangedExternal(reference))) => Some((name, reference)),
            _ => None,
        })
}

/// Write the ranged external Blob cells of row `row` into that row's JSON
/// object, which [`row_json_lines`] rendered with null in their place, as the
/// exact `{"uri", "offset", "length"}` reference.
fn describe_ranged_blob_cells(
    image: &mut serde_json::Map<String, serde_json::Value>,
    blob_values: Option<&HashMap<String, Vec<Option<LogicalBlobValue>>>>,
    row: usize,
) -> Result<()> {
    for (name, reference) in ranged_blob_cells(blob_values, row) {
        // The descriptor decoder gives every ranged reference a positive
        // length: it refuses an offset with size 0, and offset 0 with size 0
        // is the whole object, never ranged.
        let length = reference.length.ok_or_else(|| {
            OmniError::manifest_internal("a ranged external Blob reference carries no length")
        })?;
        image.insert(
            name.clone(),
            serde_json::json!({
                "uri": reference.uri,
                "offset": reference.offset,
                "length": length,
            }),
        );
    }
    Ok(())
}

type BlobValues = HashMap<String, Vec<Option<LogicalBlobValue>>>;

#[derive(Default)]
struct BlobRow {
    values: BlobValues,
    files: ImageBlobs,
}

// Every nonterminal read must end on a complete base64 triple. Splitting
// the result again at the transport boundary therefore never adds padding.
const RAW_CHUNK: usize = EXPORT_CHUNK_MAX_BYTES / 4 * 3;
const RAW_WINDOW: u64 = crate::BLOB_READ_RANGE_MAX_BYTES / 3 * 3;
const _: () = assert!(RAW_WINDOW > 0 && RAW_CHUNK > 0);

/// A whole-value Lance stream can return one value larger than its
/// physical buffer. Keep that value out of the stream entirely.
pub(super) fn needs_ranges(length: u64, buffer: u64) -> bool {
    length > buffer
}

/// The image already contains the JSON string prefix for each of these
/// properties. Only the unescaped base64 suffixes still need payload I/O.
#[derive(Default)]
pub(crate) struct ImageBlobs(HashMap<String, crate::blob::ManagedFile>);

/// Locate a field borrowed from a serialized frame. The pinned Rust
/// toolchain predates str::substr_range. Never match by field content.
#[doc(hidden)]
pub fn json_field_range(
    json: &str,
    field: &serde_json::value::RawValue,
) -> Option<std::ops::Range<usize>> {
    let field = field.get();
    let start = field.as_ptr().addr().checked_sub(json.as_ptr().addr())?;
    let range = start..start.checked_add(field.len())?;
    std::ptr::eq(json.get(range.clone())?, field).then_some(range)
}

type JsonFields<'a> = HashMap<String, &'a serde_json::value::RawValue>;
type Insertion<'a> = (usize, &'a crate::blob::ManagedFile);

impl ImageBlobs {
    /// Locate the closing quote of each specific field in the encoder's
    /// own output. Borrowing RawValue gives an exact range even when an
    /// unrelated user field contains the same string or a field name.
    fn locate<'a>(
        &'a self,
        json: &str,
        fields: &JsonFields<'_>,
        insertions: &mut Vec<Insertion<'a>>,
    ) -> Result<()> {
        for (name, file) in &self.0 {
            let field = fields.get(name);
            let end = field
                .filter(|value| value.get() == r#""base64:""#)
                .and_then(|value| json_field_range(json, value))
                .ok_or_else(|| OmniError::blob_integrity("managed field missing from encoded row"))?
                .end;
            insertions.push((end - 1, file));
        }
        Ok(())
    }
}

impl ImageBlobs {
    pub(crate) async fn write_properties<F, Fut>(
        &self,
        properties: &serde_json::Map<String, serde_json::Value>,
        encoder: &mut JsonChunks<'_, F>,
    ) -> Result<()>
    where
        F: FnMut(Vec<u8>) -> Fut,
        Fut: Future<Output = Result<()>>,
    {
        let json = serde_json::to_string(properties)
            .map_err(|e| OmniError::manifest_internal(e.to_string()))?;
        encoder.fields(&json, self).await
    }

    fn suffix_bytes(length: u64) -> Result<u64> {
        length
            .div_ceil(3)
            .checked_mul(4)
            .ok_or_else(|| OmniError::blob_integrity("base64 image size exceeds u64"))
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(crate) fn encoded_bytes(&self) -> Result<u64> {
        self.0.values().try_fold(0_u64, |total, file| {
            total
                .checked_add(Self::suffix_bytes(file.len())?)
                .ok_or_else(|| OmniError::blob_integrity("base64 image size exceeds u64"))
        })
    }

    /// Append directly to the owned image. Passing the text back through
    /// Arrow would introduce another copy and a signed 32-bit UTF-8 offset.
    pub(crate) async fn finish(
        self,
        properties: &mut serde_json::Map<String, serde_json::Value>,
    ) -> Result<()> {
        use base64::Engine as _;
        for (name, file) in self.0 {
            let Some(serde_json::Value::String(value)) = properties.get_mut(&name) else {
                return Err(OmniError::blob_integrity(
                    "missing managed Blob in row image",
                ));
            };
            // The page admitted the exact encoded suffix. Reserve it once,
            // before reading, so growing the string never doubles that budget.
            let suffix = usize::try_from(Self::suffix_bytes(file.len())?)
                .map_err(|_| OmniError::blob_integrity("base64 image exceeds address space"))?;
            value
                .try_reserve_exact(suffix)
                .map_err(std::io::Error::other)?;
            let mut pieces = std::pin::pin!(file.chunks(RAW_WINDOW));
            while let Some(piece) = pieces.try_next().await? {
                base64::engine::general_purpose::STANDARD.encode_string(piece, value);
            }
            crate::instrumentation::record_blob_payload_read();
        }
        Ok(())
    }
}

/// Logical cell before transport encoding. A managed payload is verified
/// against its descriptor; external references never enter the payload reader.
pub(super) enum BlobCell {
    Null,
    External(crate::blob::ExternalBlobRef),
    Managed(bytes::Bytes),
    Ranges(crate::blob::ManagedFile),
}

/// One Blob column of a [`BlobRowReader`]: its classified cells in row order
/// and the batched read of its managed cells, in the same order.
pub(super) struct BlobColumnRows<'a> {
    name: &'a str,
    cells: std::vec::IntoIter<crate::blob::BlobDescriptor>,
    files: std::vec::IntoIter<crate::blob::ManagedFile>,
    buffer: u64,
    payloads: crate::table_store::ManagedBlobPayloads<'a>,
}

impl BlobColumnRows<'_> {
    pub(super) async fn next_cell(&mut self) -> Result<BlobCell> {
        use crate::blob::BlobDescriptor;
        let cell = self.cells.next().ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "Blob column '{}' has no row left in its batch",
                self.name
            ))
        })?;
        Ok(match cell {
            BlobDescriptor::Null => BlobCell::Null,
            BlobDescriptor::Managed { length } if needs_ranges(length, self.buffer) => {
                let file = self
                    .files
                    .next()
                    .ok_or_else(|| OmniError::blob_integrity("missing managed Blob file"))?;
                if file.len() != length {
                    return Err(OmniError::blob_integrity("managed file lost row alignment"));
                }
                BlobCell::Ranges(file)
            }
            BlobDescriptor::Managed { length } => {
                BlobCell::Managed(self.payloads.next(length).await?)
            }
            BlobDescriptor::External {
                uri,
                offset,
                length,
            } => BlobCell::External(crate::blob::ExternalBlobRef {
                uri,
                offset,
                length,
            }),
        })
    }
}

/// Classify every cell before opening any payload. Exclude external values
/// from both Lance selections. A whole-value stream can exceed its budget
/// for one row, so select lazy handles for those values in a single batch.
pub(super) struct BlobRowReader<'a> {
    columns: Vec<BlobColumnRows<'a>>,
}

impl<'a> BlobRowReader<'a> {
    /// Classify the `properties` cells of `batch`, whose row `i` has stable row
    /// id `row_ids[i]`, then open each column's batched managed read.
    pub(crate) async fn open(
        source_ds: &Dataset,
        batch: &RecordBatch,
        row_ids: &[u64],
        properties: &'a std::collections::HashSet<String>,
        ranged: RangedExternalBlobs,
    ) -> Result<Self> {
        Self::open_with_buffers(source_ds, batch, row_ids, properties, ranged, |_| {
            Ok(crate::storage_layer::BLOB_READ_IO_BUFFER_BYTES)
        })
        .await
    }

    /// Classify and admit every column before opening the first stream.
    /// Set Lance's physical read budget to the admitted size for each column.
    pub(super) async fn open_with_buffers(
        source_ds: &Dataset,
        batch: &RecordBatch,
        row_ids: &[u64],
        properties: &'a std::collections::HashSet<String>,
        ranged: RangedExternalBlobs,
        mut buffer_for: impl FnMut(&[crate::blob::BlobDescriptor]) -> Result<u64>,
    ) -> Result<Self> {
        let mut names = properties.iter().map(String::as_str).collect::<Vec<_>>();
        names.sort_unstable();
        let mut classified = Vec::with_capacity(names.len());
        for name in names {
            let descriptions = batch
                .column_by_name(name)
                .and_then(|col| col.as_any().downcast_ref::<StructArray>())
                .ok_or_else(|| {
                    OmniError::blob_integrity(format!(
                        "expected blob descriptions for export column '{name}'"
                    ))
                })?;
            let cells = classify_blob_cells(name, descriptions, row_ids, ranged)?;
            let buffer = buffer_for(&cells)?;
            let mut managed_row_ids = Vec::new();
            let mut large = Vec::new();
            for (&id, cell) in row_ids.iter().zip(&cells) {
                if let crate::blob::BlobDescriptor::Managed { length } = cell {
                    if needs_ranges(*length, buffer) {
                        large.push((id, *length));
                    } else {
                        managed_row_ids.push(id);
                    }
                }
            }
            classified.push((name, cells, managed_row_ids, large, buffer));
        }
        let mut columns = Vec::with_capacity(classified.len());
        for (name, cells, managed_row_ids, large, buffer) in classified {
            let files = if large.is_empty() {
                Vec::new()
            } else {
                crate::instrumentation::record_blob_managed_batch_read();
                crate::blob::ManagedFile::select(&Arc::new(source_ds.clone()), name, &large).await?
            };
            columns.push(BlobColumnRows {
                name,
                buffer,
                files: files.into_iter(),
                cells: cells.into_iter(),
                payloads: crate::table_store::TableStore::managed_blob_payloads(
                    source_ds,
                    name,
                    managed_row_ids,
                    buffer,
                )
                .await?,
            });
        }
        Ok(Self { columns })
    }

    pub(super) fn columns(&mut self) -> impl Iterator<Item = (&'a str, &mut BlobColumnRows<'a>)> {
        self.columns.iter_mut().map(|column| (column.name, column))
    }

    /// Keep large values lazy until the sink asks for their field.
    async fn next_row(&mut self) -> Result<BlobRow> {
        let mut row = BlobRow::default();
        for column in &mut self.columns {
            let value = match column.next_cell().await? {
                BlobCell::Null => None,
                BlobCell::External(reference) if reference.whole_object_uri().is_ok() => {
                    Some(LogicalBlobValue::Text(reference.uri))
                }
                BlobCell::External(reference) => Some(LogicalBlobValue::RangedExternal(reference)),
                BlobCell::Ranges(file) => {
                    row.files.0.insert(column.name.to_owned(), file);
                    Some(LogicalBlobValue::Text("base64:".into()))
                }
                BlobCell::Managed(bytes) => Some(LogicalBlobValue::Text(format!(
                    "base64:{}",
                    base64::Engine::encode(&base64::engine::general_purpose::STANDARD, bytes)
                ))),
            };
            row.values.insert(column.name.to_string(), vec![value]);
        }
        Ok(row)
    }

    /// Refuse a read that returned more payloads than the batch's managed
    /// cells.
    pub(crate) async fn finish(self) -> Result<()> {
        for column in self.columns {
            if column.files.len() != 0 || column.cells.len() != 0 {
                return Err(OmniError::blob_integrity("unconsumed Blob descriptors"));
            }
            column.payloads.finish().await?;
        }
        Ok(())
    }
}

/// The change and merge comparison and the materialized row image read the
/// very same stable row, even when two versions map its id to different files.
async fn one_blob_row<'a>(
    dataset: &Dataset,
    row: &RecordBatch,
    properties: &'a std::collections::HashSet<String>,
) -> Result<BlobRowReader<'a>> {
    let id = row
        .column_by_name("_rowid")
        .and_then(|column| column.as_any().downcast_ref::<UInt64Array>())
        .filter(|column| column.len() == 1 && column.is_valid(0))
        .ok_or_else(|| OmniError::blob_integrity("expected one stable row id for a Blob image"))?;
    // A single-row reader has no other rows to coalesce with this one.
    // Defer a value that cannot fit in one output chunk. A page may
    // already be full by the time this candidate's length is known.
    BlobRowReader::open_with_buffers(
        dataset,
        row,
        &[id.value(0)],
        properties,
        RangedExternalBlobs::Describe,
        |_| Ok(RAW_CHUNK as u64),
    )
    .await
}

/// Compare values only after descriptor equality has proved inconclusive.
/// No JSON representation participates. At most one range from each side
/// of one large pair is live, including when both rows carry several Blobs.
pub(crate) async fn managed_blob_rows_equal(
    from: &Dataset,
    left: &RecordBatch,
    to: &Dataset,
    right: &RecordBatch,
    properties: &std::collections::HashSet<String>,
) -> Result<bool> {
    let mut before = one_blob_row(from, left, properties).await?;
    let mut after = one_blob_row(to, right, properties).await?;
    // Both readers walk the same property set in name order.
    for (a, b) in before.columns.iter_mut().zip(&mut after.columns) {
        let equal = match (a.next_cell().await?, b.next_cell().await?) {
            (BlobCell::Managed(a), BlobCell::Managed(b)) => a == b,
            (BlobCell::Ranges(a), BlobCell::Ranges(b)) => a.equal_bytes(&b).await?,
            // The two readers use the same cutoff, so lengths differ.
            (BlobCell::Managed(_), BlobCell::Ranges(_))
            | (BlobCell::Ranges(_), BlobCell::Managed(_)) => false,
            _ => {
                return Err(OmniError::blob_integrity(
                    "expected managed Blob cells on both sides of a comparison",
                ));
            }
        };
        if !equal {
            return Ok(false);
        }
    }
    before.finish().await?;
    after.finish().await?;
    Ok(true)
}

/// Convert one descriptor-scanned row into the same logical value shape used
/// by export, retaining large values as lazy handles. A ranged external
/// descriptor, which export refuses, is described exactly as the object
/// `{"uri", "offset", "length"}` without contacting the object.
///
/// A pinned Lance version is the commit-era schema authority: the image is
/// decoded from the batch's own schema, never the live catalog, so retained
/// commits stay readable after rename/add/drop. Only the exact reserved Lance
/// virtual columns are excluded — a legal user property whose name merely
/// starts with `_row` is preserved.
pub(crate) async fn prepare_row_image(
    source_ds: &Dataset,
    batch: &RecordBatch,
    row: usize,
    id_col: &str,
) -> Result<(serde_json::Map<String, serde_json::Value>, ImageBlobs)> {
    let row_batch = batch.slice(row, 1);
    let blob_properties = row_batch
        .schema()
        .fields()
        .iter()
        .filter_map(|field| {
            let lance_field = lance::datatypes::Field::try_from(field.as_ref())
                .map_err(OmniError::lance_internal);
            match lance_field {
                Ok(field) if field.is_blob() => Some(Ok(field.name.clone())),
                Ok(_) => None,
                Err(error) => Some(Err(error)),
            }
        })
        .collect::<Result<std::collections::HashSet<_>>>()?;
    let mut files = ImageBlobs::default();
    let blob_values = if blob_properties.is_empty() {
        None
    } else {
        let mut reader = one_blob_row(source_ds, &row_batch, &blob_properties).await?;
        let values = reader.next_row().await?;
        reader.finish().await?;
        files = values.files;
        Some(values.values)
    };
    let fields = row_batch
        .schema()
        .fields()
        .iter()
        .filter(|field| !is_system_column(field.name()))
        .map(|field| field.name().clone())
        .collect::<Vec<_>>();
    let lines = row_json_lines(&row_batch, &fields, blob_values.as_ref(), 0, id_col)?;
    let bytes = json_rows(&lines)
        .next()
        .ok_or_else(|| OmniError::manifest_internal("row image rendered no JSON object"))?;
    let mut image: serde_json::Map<String, serde_json::Value> = serde_json::from_slice(bytes)
        .map_err(|err| {
            OmniError::manifest_internal(format!("row image did not parse as a JSON object: {err}"))
        })?;
    for name in fields {
        image.entry(name).or_insert(serde_json::Value::Null);
    }
    describe_ranged_blob_cells(&mut image, blob_values.as_ref(), 0)?;
    Ok((image, files))
}

/// One rendered row's `data` object, with its ranged external Blob cells
/// described. Only a row that holds one is parsed and written again.
fn export_row_data<'a>(
    data: &'a [u8],
    blob_values: Option<&HashMap<String, Vec<Option<LogicalBlobValue>>>>,
    row: usize,
) -> Result<std::borrow::Cow<'a, [u8]>> {
    if ranged_blob_cells(blob_values, row).next().is_none() {
        return Ok(std::borrow::Cow::Borrowed(data));
    }
    let mut object: serde_json::Map<String, serde_json::Value> = serde_json::from_slice(data)
        .map_err(|err| {
            OmniError::manifest_internal(format!(
                "export row did not parse as a JSON object: {err}"
            ))
        })?;
    describe_ranged_blob_cells(&mut object, blob_values, row)?;
    serde_json::to_vec(&object)
        .map(std::borrow::Cow::Owned)
        .map_err(|err| OmniError::manifest_internal(format!("export row did not encode: {err}")))
}

/// Emits one JSON line per row. The logical envelope keys the identity as `id`
/// beside `type` on every vintage, so `data` skips the leading system column and
/// carries user properties only (ADR 0040).
async fn emit_export_rows_from_batch<Emit, EmitFuture>(
    catalog: &Catalog,
    table_key: &str,
    batch: &RecordBatch,
    blobs: Option<&BlobRow>,
    emit: &mut JsonChunks<'_, Emit>,
) -> Result<()>
where
    Emit: FnMut(Vec<u8>) -> EmitFuture,
    EmitFuture: Future<Output = Result<()>>,
{
    let blob_values = blobs.map(|row| &row.values);
    let ids = named_string_column(batch, catalog.system_columns.id)?;
    if let Some(type_name) = table_key.strip_prefix("node:") {
        let node_type = catalog
            .node_types
            .get(type_name)
            .ok_or_else(|| OmniError::manifest(format!("unknown node type '{}'", type_name)))?;
        let fields = node_type
            .arrow_schema
            .fields()
            .iter()
            .skip(1)
            .map(|field| field.name().clone())
            .collect::<Vec<_>>();
        let mut prefix = b"{\"type\":".to_vec();
        json_string_into(&mut prefix, type_name)?;
        prefix.extend_from_slice(b",\"id\":");
        for rows in render_windows(batch.num_rows()) {
            let lines = row_json_lines(
                &batch.slice(rows.start, rows.len()),
                &fields,
                blob_values,
                rows.start,
                catalog.system_columns.id,
            )?;
            for (offset, data) in json_rows(&lines).enumerate() {
                let row = rows.start + offset;
                let data = export_row_data(data, blob_values, row)?;
                let mut line = Vec::with_capacity(prefix.len() + data.len() + 32);
                line.extend_from_slice(&prefix);
                json_string_into(&mut line, ids.value(row))?;
                line.extend_from_slice(b",\"data\":");
                emit.row(line, &data, blobs).await?;
            }
        }
        return Ok(());
    }

    if let Some(edge_name) = table_key.strip_prefix("edge:") {
        let sources = named_string_column(batch, catalog.system_columns.src)?;
        let destinations = named_string_column(batch, catalog.system_columns.dst)?;
        let edge_type = catalog
            .edge_types
            .get(edge_name)
            .ok_or_else(|| OmniError::manifest(format!("unknown edge type '{}'", edge_name)))?;
        let fields = edge_type
            .arrow_schema
            .fields()
            .iter()
            .skip(3)
            .map(|field| field.name().clone())
            .collect::<Vec<_>>();
        for rows in render_windows(batch.num_rows()) {
            let lines = row_json_lines(
                &batch.slice(rows.start, rows.len()),
                &fields,
                blob_values,
                rows.start,
                catalog.system_columns.id,
            )?;
            for (offset, data) in json_rows(&lines).enumerate() {
                let row = rows.start + offset;
                let data = export_row_data(data, blob_values, row)?;
                let mut line = b"{\"edge\":".to_vec();
                json_string_into(&mut line, edge_name)?;
                line.extend_from_slice(b",\"id\":");
                json_string_into(&mut line, ids.value(row))?;
                line.extend_from_slice(b",\"from\":");
                json_string_into(&mut line, sources.value(row))?;
                line.extend_from_slice(b",\"to\":");
                json_string_into(&mut line, destinations.value(row))?;
                line.extend_from_slice(b",\"data\":");
                emit.row(line, &data, blobs).await?;
            }
        }
        return Ok(());
    }

    Err(OmniError::manifest(format!(
        "invalid export table key '{}'",
        table_key
    )))
}

fn json_string_into(out: &mut Vec<u8>, value: &str) -> Result<()> {
    serde_json::to_writer(out, value).map_err(|err| {
        OmniError::manifest_internal(format!("export string {value:?} did not encode: {err}"))
    })
}

/// One pending transport allocation, shared by consecutive JSON lines and
/// tables. A full chunk moves into the callback before another buffer is
/// allocated, so an awaited send never retains a second pending chunk here.
/// Flush at the end of a successful document. Discard on error.
#[must_use]
pub struct JsonChunks<'a, Emit> {
    emit: &'a mut Emit,
    pending: Vec<u8>,
}

impl<'a, Emit> JsonChunks<'a, Emit> {
    /// Bound pending output to one chunk and await its consumer before
    /// accepting the next chunk.
    pub fn new(emit: &'a mut Emit) -> Self {
        Self {
            emit,
            pending: Vec::new(),
        }
    }

    async fn row<EmitFuture>(
        &mut self,
        mut prefix: Vec<u8>,
        data: &[u8],
        blobs: Option<&BlobRow>,
    ) -> Result<()>
    where
        Emit: FnMut(Vec<u8>) -> EmitFuture,
        EmitFuture: Future<Output = Result<()>>,
    {
        let Some(blobs) = blobs.filter(|row| !row.files.0.is_empty()) else {
            prefix.extend_from_slice(data);
            prefix.extend_from_slice(b"}\n");
            return self.bytes(&prefix).await;
        };
        let json =
            std::str::from_utf8(data).map_err(|e| OmniError::manifest_internal(e.to_string()))?;
        self.bytes(&prefix).await?;
        self.fields(json, &blobs.files).await?;
        self.bytes(b"}\n").await
    }

    async fn fields<EmitFuture>(&mut self, json: &str, files: &ImageBlobs) -> Result<()>
    where
        Emit: FnMut(Vec<u8>) -> EmitFuture,
        EmitFuture: Future<Output = Result<()>>,
    {
        if files.is_empty() {
            return self.bytes(json.as_bytes()).await;
        }
        let fields: JsonFields<'_> =
            serde_json::from_str(json).map_err(|e| OmniError::manifest_internal(e.to_string()))?;
        let mut slots = Vec::new();
        files.locate(json, &fields, &mut slots)?;
        self.with_payloads(json, slots).await
    }

    async fn with_payloads<EmitFuture>(
        &mut self,
        json: &str,
        mut slots: Vec<Insertion<'_>>,
    ) -> Result<()>
    where
        Emit: FnMut(Vec<u8>) -> EmitFuture,
        EmitFuture: Future<Output = Result<()>>,
    {
        slots.sort_unstable_by_key(|(at, _)| *at);
        let mut start = 0;
        for (at, file) in slots {
            if at <= start {
                return Err(OmniError::blob_integrity("overlapping managed fields"));
            }
            self.bytes(&json.as_bytes()[start..at]).await?;
            self.payload(file).await?;
            start = at;
        }
        self.bytes(&json.as_bytes()[start..]).await
    }

    async fn payload<EmitFuture>(&mut self, file: &crate::blob::ManagedFile) -> Result<()>
    where
        Emit: FnMut(Vec<u8>) -> EmitFuture,
        EmitFuture: Future<Output = Result<()>>,
    {
        use base64::Engine as _;
        let mut encoded = String::with_capacity(EXPORT_CHUNK_MAX_BYTES);
        let mut parts = std::pin::pin!(file.chunks(RAW_WINDOW));
        while let Some(part) = parts.try_next().await? {
            for chunk in part.chunks(RAW_CHUNK) {
                encoded.clear();
                base64::engine::general_purpose::STANDARD.encode_string(chunk, &mut encoded);
                self.bytes(encoded.as_bytes()).await?;
            }
        }
        crate::instrumentation::record_blob_payload_read();
        Ok(())
    }

    /// Append already encoded bytes, flushing each complete chunk.
    pub async fn bytes<EmitFuture>(&mut self, line: &[u8]) -> Result<()>
    where
        Emit: FnMut(Vec<u8>) -> EmitFuture,
        EmitFuture: Future<Output = Result<()>>,
    {
        let mut remaining = line;
        while !remaining.is_empty() {
            if self.pending.capacity() == 0 {
                self.pending = Vec::with_capacity(EXPORT_CHUNK_MAX_BYTES);
            }
            let count = remaining
                .len()
                .min(EXPORT_CHUNK_MAX_BYTES - self.pending.len());
            self.pending.extend_from_slice(&remaining[..count]);
            remaining = &remaining[count..];
            if self.pending.len() == EXPORT_CHUNK_MAX_BYTES {
                self.flush().await?;
            }
        }
        Ok(())
    }

    /// Await delivery of any remaining bytes.
    pub async fn flush<EmitFuture>(&mut self) -> Result<()>
    where
        Emit: FnMut(Vec<u8>) -> EmitFuture,
        EmitFuture: Future<Output = Result<()>>,
    {
        if !self.pending.is_empty() {
            (self.emit)(std::mem::take(&mut self.pending)).await?;
        }
        Ok(())
    }
}

/// Rows rendered per JSON writer call before filling transport chunks, rather
/// than rendering a whole scanner batch into one scratch allocation.
const EXPORT_RENDER_ROWS: usize = 256;

fn render_windows(rows: usize) -> impl Iterator<Item = std::ops::Range<usize>> {
    (0..rows)
        .step_by(EXPORT_RENDER_ROWS)
        .map(move |start| start..(start + EXPORT_RENDER_ROWS).min(rows))
}

/// `batch` rendered by `QueryResult::to_json_lines` with its columns in `fields`
/// order; a column named in `blob_values` is emitted from those strings (indexed
/// from `first_row`) instead of the batch column. A ranged external value has no
/// string form and renders as null; its caller describes it with
/// [`describe_ranged_blob_cells`]. Iterate the rows with [`json_rows`].
fn row_json_lines(
    batch: &RecordBatch,
    fields: &[String],
    blob_values: Option<&HashMap<String, Vec<Option<LogicalBlobValue>>>>,
    first_row: usize,
    id_col: &str,
) -> Result<Vec<u8>> {
    let source = batch.schema();
    let mut schema_fields: Vec<Arc<Field>> = Vec::new();
    let mut columns: Vec<Arc<dyn Array>> = Vec::new();
    for name in fields {
        if let Some(values) = blob_values.and_then(|values| values.get(name)) {
            schema_fields.push(Arc::new(Field::new(name, DataType::Utf8, true)));
            let cells = values
                .iter()
                .skip(first_row)
                .take(batch.num_rows())
                .map(|cell| match cell {
                    Some(LogicalBlobValue::Text(text)) => Some(text.as_str()),
                    None | Some(LogicalBlobValue::RangedExternal(_)) => None,
                })
                .collect::<StringArray>();
            columns.push(Arc::new(cells));
            continue;
        }
        let (index, _) = source.column_with_name(name).ok_or_else(|| {
            OmniError::manifest_internal(format!("missing column '{}' in export batch", name))
        })?;
        schema_fields.push(source.fields()[index].clone());
        columns.push(batch.column(index).clone());
    }
    let schema = Arc::new(Schema::new(schema_fields));
    let projected = RecordBatch::try_new_with_options(
        schema.clone(),
        columns,
        &arrow_array::RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )
    .map_err(OmniError::arrow_internal)?;
    if let Some(cell) =
        omnigraph_compiler::json_output::unformattable_date(std::slice::from_ref(&projected))
    {
        let id = batch
            .column_by_name(id_col)
            .and_then(|column| column.as_any().downcast_ref::<StringArray>())
            .filter(|ids| ids.is_valid(cell.row))
            .map(|ids| ids.value(cell.row).to_string());
        return Err(OmniError::manifest(match id {
            Some(id) => format!("entity {id:?}: {cell}"),
            None => cell.to_string(),
        }));
    }
    let lines = omnigraph_compiler::result::QueryResult::new(schema, vec![projected])
        .to_json_lines()
        .map_err(|err| {
            OmniError::manifest_internal(format!("row did not render as JSON: {err}"))
        })?;
    let rendered = json_rows(&lines).count();
    if rendered != batch.num_rows() {
        return Err(OmniError::manifest_internal(format!(
            "rendered {} JSON rows for {} batch rows",
            rendered,
            batch.num_rows()
        )));
    }
    Ok(lines)
}

fn json_rows(lines: &[u8]) -> impl Iterator<Item = &[u8]> {
    lines
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
}

/// Classify before opening either Lance selection. Each descriptor has
/// exactly one corresponding row id in the same pinned batch.
fn classify_blob_cells(
    column_name: &str,
    descriptions: &StructArray,
    row_ids: &[u64],
    ranged: RangedExternalBlobs,
) -> Result<Vec<crate::blob::BlobDescriptor>> {
    if row_ids.len() != descriptions.len() {
        return Err(OmniError::blob_integrity(
            "Blob descriptors lost row alignment",
        ));
    }
    let decoder = crate::blob::BlobDescriptorDecoder::try_new(descriptions)?;
    let mut cells = Vec::with_capacity(row_ids.len());
    for row in 0..row_ids.len() {
        let cell = decoder.classify(row)?;
        if let crate::blob::BlobDescriptor::External { offset, length, .. } = &cell
            && ranged == RangedExternalBlobs::Refuse
            && (*offset != 0 || length.is_some())
        {
            let refused = crate::blob::RangedExternalBlob {
                offset: *offset,
                length: *length,
            };
            return Err(OmniError::manifest(format!(
                "export cannot represent {refused} in '{column_name}': export writes an external Blob as a bare URI, which reloads as the whole object"
            )));
        }
        cells.push(cell);
    }

    Ok(cells)
}

pub(super) fn named_string_column<'a>(
    batch: &'a RecordBatch,
    field_name: &str,
) -> Result<&'a StringArray> {
    let column = batch.column_by_name(field_name).ok_or_else(|| {
        OmniError::manifest_internal(format!("missing column '{}' in export batch", field_name))
    })?;
    let array = column
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| {
            OmniError::manifest_internal(format!("expected Utf8 column '{}'", field_name))
        })?;
    if array.null_count() != 0 {
        return Err(OmniError::manifest_internal(format!(
            "unexpected null in export column '{}'",
            field_name
        )));
    }
    Ok(array)
}
