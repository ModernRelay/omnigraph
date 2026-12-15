//! On-demand logical graph fingerprints. The captured catalog and table
//! registrations are the authority on both cold and accelerated reads.
use super::*;
use crate::EntityKind;
use crate::changes::fingerprint::{BatchStream, candidate_batches, full_batches};
use crate::db::DatasetEntry;
use crate::db::manifest::CommitBuffer;
use crate::ordered_cursor::{KeyOrder, OrderedRowCursor, WalkSubject};
use futures::TryStreamExt;
use sha2::{Digest as _, Sha256};
use std::time::Duration;

mod encode;
mod tree;

use encode::Type;
use tree::{Builder, Tree};

type Digest = [u8; 32];
const ALGORITHM: &str = "og-logical-v1";
const MAX_SECONDS: u64 = 900;

/// A complete comparison at one captured commit. Compare algorithm first,
/// then graph_digest. Target coordinates are deliberately outside the hash.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphFingerprint {
    pub commit_id: String,
    pub branch: Option<FingerprintBranch>,
    pub algorithm: &'static str,
    pub schema_digest: [u8; 32],
    pub types: Vec<TypeFingerprint>,
    pub graph_digest: [u8; 32],
}

/// The same branch lifetime as the detailed branch listing. Main and
/// legacy branches without a reliable incarnation have no lifetime ID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FingerprintBranch {
    pub name: String,
    pub lifetime_id: Option<String>,
}

/// A content commitment, including the type's public name and kind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypeFingerprint {
    pub kind: EntityKind,
    pub name: String,
    pub row_count: u64,
    pub content_digest: [u8; 32],
}

#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FingerprintMode {
    Full,
    Flat,
    Reuse,
}

#[doc(hidden)]
#[derive(Debug, Default)]
pub struct FingerprintStats {
    pub payload_bytes: u64,
    pub fallbacks: u64,
    pub reused_types: u64,
    pub incremental_types: u64,
    pub lineage_checks: u64,
}

struct Hash(Sha256);

impl Hash {
    fn new(domain: &[u8]) -> Self {
        let mut hash = Self(Sha256::new());
        hash.bytes(ALGORITHM.as_bytes());
        hash.bytes(domain);
        hash
    }

    fn number(&mut self, n: u64) {
        self.0.update(n.to_be_bytes());
    }
    fn bytes(&mut self, bytes: &[u8]) {
        self.number(bytes.len() as u64);
        self.0.update(bytes);
    }
    fn float(&mut self, value: f32) -> Result<()> {
        if !value.is_finite() {
            return Err(OmniError::manifest("nonfinite fingerprint value"));
        }
        self.0.update(value.to_be_bytes());
        Ok(())
    }
    fn identity(&mut self, ty: &Type<'_>) {
        self.0.update([kind_tag(ty.kind)]);
        self.bytes(ty.name.as_bytes());
    }
    fn finish(self) -> Digest {
        self.0.finalize().into()
    }
}

fn kind_tag(kind: EntityKind) -> u8 {
    match kind {
        EntityKind::Node => 0,
        EntityKind::Edge => 1,
    }
}

fn graph_digest(schema: Digest, types: &[TypeFingerprint]) -> Digest {
    let mut hash = Hash::new(b"graph");
    hash.0.update(schema);
    hash.number(types.len() as u64);
    for ty in types {
        hash.0.update([kind_tag(ty.kind)]);
        hash.bytes(ty.name.as_bytes());
        hash.number(ty.row_count);
        hash.0.update(ty.content_digest);
    }
    hash.finish()
}

fn limit(resource: &str, limit: u64, actual: u64) -> Result<()> {
    if actual > limit {
        return Err(OmniError::ResourceLimitExceeded {
            resource: resource.into(),
            limit,
            actual,
        });
    }
    Ok(())
}

// One handle owns these immutable projections. Keep the first common base
// and the latest result, so visiting sibling forks does not evict the base.
// Each image is independently bounded, including its table registrations.
#[derive(Default)]
pub(crate) struct Cache(std::sync::Mutex<Vec<Arc<Image>>>);

struct Image {
    snapshot: Snapshot,
    contract: SchemaContractIdentity,
    commit_id: String,
    generation: u64,
    trees: HashMap<String, Arc<Tree>>,
    report: GraphFingerprint,
}

impl Cache {
    fn candidates(&self, contract: &SchemaContractIdentity) -> Vec<Arc<Image>> {
        let images = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        images
            .iter()
            .rev()
            .filter(|image| &image.contract == contract && image.intact())
            .cloned()
            .collect()
    }

    fn insert(&self, image: Image) {
        let mut images = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        images.retain(|old| old.contract == image.contract && old.intact());
        if let Some(slot) = images
            .iter_mut()
            .find(|old| old.commit_id == image.commit_id)
        {
            *slot = Arc::new(image);
            return;
        }
        images.truncate(1);
        images.push(Arc::new(image));
    }
}

impl Image {
    fn intact(&self) -> bool {
        self.report.algorithm == ALGORITHM
            && self.report.commit_id == self.commit_id
            && self.trees.len() == self.report.types.len()
            && self.report.graph_digest
                == graph_digest(self.report.schema_digest, &self.report.types)
            && self.report.types.iter().all(|ty| {
                let kind = match ty.kind {
                    EntityKind::Node => "node",
                    EntityKind::Edge => "edge",
                };
                let key = format!("{kind}:{}", ty.name);
                self.snapshot
                    .dataset(&key)
                    .zip(self.trees.get(&key))
                    .is_some_and(|(entry, tree)| {
                        entry.entity_count == ty.row_count
                            && tree.check(entry).ok() == Some(ty.content_digest)
                    })
            })
    }
}

struct Cut {
    coord: Arc<GraphCoordinator>,
    snapshot: Snapshot,
    commit: GraphCommit,
    buffer: Option<CommitBuffer>,
    branch: Option<FingerprintBranch>,
}

/// Proofs are local to this read. Try all identical pins first, then
/// prove each changed base at most once across the entire inventory.
struct Base {
    image: Arc<Image>,
    linear: Option<bool>,
}

impl Cut {
    async fn is_linear(
        &self,
        image: &Image,
        known: &mut Option<bool>,
        stats: &mut FingerprintStats,
    ) -> Result<bool> {
        if let Some(linear) = *known {
            return Ok(linear);
        }
        stats.lineage_checks += 1;
        let linear = self
            .coord
            .descends_in_interval(
                &self.commit,
                self.buffer.as_ref(),
                &image.commit_id,
                image.generation,
                1024,
            )
            .await?;
        *known = Some(linear);
        Ok(linear)
    }
}

impl Omnigraph {
    /// Fingerprint all logical data and the accepted schema of one branch or
    /// retained commit. Shares the exclusive local export slot. Dropping the
    /// future releases the slot and abandons all unfinished work.
    pub async fn fingerprint(&self, target: ReadTarget) -> Result<GraphFingerprint> {
        self.fingerprint_for_bench(target, FingerprintMode::Reuse)
            .await
            .map(|(report, _)| report)
    }

    #[doc(hidden)]
    pub async fn fingerprint_for_bench(
        &self,
        target: ReadTarget,
        mode: FingerprintMode,
    ) -> Result<(GraphFingerprint, FingerprintStats)> {
        let _permit = self.write_queue().try_acquire_export_cut().ok_or_else(|| {
            OmniError::ResourceLimitExceeded {
                resource: "stream_export_slots".into(),
                limit: 1,
                actual: 2,
            }
        })?;
        tokio::time::timeout(
            Duration::from_secs(MAX_SECONDS),
            Box::pin(self.read_fingerprint(target, mode)),
        )
        .await
        .map_err(|_| OmniError::ResourceLimitExceeded {
            resource: "fingerprint_seconds".into(),
            limit: MAX_SECONDS,
            actual: MAX_SECONDS + 1,
        })?
    }

    async fn fingerprint_cut(&self, target: ReadTarget) -> Result<Cut> {
        let _schema = self.write_queue().acquire_schema_shared().await?;
        let bound = self.coordinator.load_full();
        match target {
            ReadTarget::Branch(name) => {
                let branch = normalize_branch_name(&name)?;
                let coord = if bound.current_branch() == branch.as_deref()
                    && bound.head_is_current().await?
                {
                    bound
                } else {
                    let current =
                        Box::pin(self.validated_cached_coordinator(branch.as_deref())).await?;
                    Arc::new(current.as_ref().expect("validated coordinator").1.clone())
                };
                let lifetime_id = omnigraph_catalog::branch_detail::named_lifetime_id(
                    &coord.branch_identifier().await?,
                )?;
                let commit = coord.head_commit();
                Ok(Cut {
                    snapshot: coord.snapshot(),
                    coord,
                    commit,
                    buffer: None,
                    branch: Some(FingerprintBranch { name, lifetime_id }),
                })
            }
            ReadTarget::Snapshot(id) => {
                // Keep the admitted commit and its parents from the same
                // lookup. A main-bound handle need not hold a fork's buffer.
                let resolved = Box::pin(bound.commit_state(&id)).await?;
                let (catalog, live) = self.load_accepted_view_with_schema_gate_held().await?;
                let catalog = self
                    .catalog_for_image_vintage(&resolved.snapshot, catalog)
                    .await?;
                // Run the normal historical admission on a copy. Rebinding
                // aliases in the actual image would change past fingerprints.
                resolved
                    .snapshot
                    .clone()
                    .bind_catalog_aliases(&catalog, &live)?;
                Ok(Cut {
                    coord: bound,
                    snapshot: resolved.snapshot,
                    commit: resolved.commit,
                    buffer: resolved.buffer,
                    branch: None,
                })
            }
        }
    }

    async fn read_fingerprint(
        &self,
        target: ReadTarget,
        mode: FingerprintMode,
    ) -> Result<(GraphFingerprint, FingerprintStats)> {
        let cut = Box::pin(self.fingerprint_cut(target)).await?;
        let (catalog, contract) = self.accepted_catalog_for_snapshot(&cut.snapshot).await?;
        validate_bound_catalog_against_snapshot(&catalog, &cut.snapshot)?;
        let shape = omnigraph_compiler::catalog::schema_ir::logical_schema_shape(&catalog)?;
        let mut schema = Hash::new(b"schema");
        schema.bytes(omnigraph_compiler::schema_shape_json(&shape)?.as_bytes());
        let schema_digest = schema.finish();

        let mut stats = FingerprintStats::default();
        let mut bases = Vec::new();
        if mode == FingerprintMode::Reuse {
            // Exact accepted IR identity is a conservative gate on both
            // paths. It covers public aliases, roles, property IDs and types,
            // even when schema apply leaves a table registration untouched.
            for image in self.read_caches.fingerprints.candidates(&contract) {
                if image.report.schema_digest != schema_digest {
                    continue;
                }
                bases.push(Base {
                    image,
                    linear: None,
                });
            }
        }
        tokio::task::yield_now().await;
        let mut bytes = cut.snapshot.clone_allocation_bytes() as u64;
        let mut trees = HashMap::new();
        let mut types = Vec::new();
        let mut entries: Vec<_> = cut.snapshot.datasets().collect();
        entries.sort_unstable_by_key(|e| (e.type_key.starts_with("edge:"), &e.type_key));
        for entry in entries {
            let key = &entry.type_key;
            let ty = Type::new(&catalog, key)?;
            // A snapshot without attached read caches opens each exact pin
            // afresh, including historical pins that cleanup may have removed.
            let ds = cut.snapshot.open_lance_dataset(key).await?;
            let verified = verify_pin(entry, &ds)?;
            let declared = schema_for_table_key(&catalog, key)?;
            crate::engine::check_stored_schema(
                &ds,
                &declared,
                key,
                true,
                declared.fields().iter().map(|f| f.name().as_str()),
            )
            .await?;
            let content_digest = if mode == FingerprintMode::Flat {
                flat(&ty, entry, &ds, &mut stats).await?
            } else {
                let eligible = if verified {
                    bases.as_mut_slice()
                } else {
                    stats.fallbacks += u64::from(!bases.is_empty());
                    &mut []
                };
                let tree =
                    Box::pin(evaluate(&ty, entry, &ds, &cut, eligible, bytes, &mut stats)).await?;
                bytes += tree.bytes;
                limit("fingerprint_tree_bytes", tree::MAX_TREE_BYTES, bytes)?;
                let digest = tree.check(entry)?;
                trees.insert(key.clone(), tree);
                digest
            };
            types.push(TypeFingerprint {
                kind: ty.kind,
                name: ty.name.into(),
                row_count: entry.entity_count,
                content_digest,
            });
        }
        let report = GraphFingerprint {
            commit_id: cut.commit.graph_commit_id.clone(),
            branch: cut.branch,
            algorithm: if mode == FingerprintMode::Flat {
                "bench-flat"
            } else {
                ALGORITHM
            },
            schema_digest,
            graph_digest: graph_digest(schema_digest, &types),
            types,
        };
        if mode == FingerprintMode::Reuse {
            self.read_caches.fingerprints.insert(Image {
                snapshot: cut.snapshot,
                contract,
                commit_id: cut.commit.graph_commit_id,
                generation: cut.commit.generation,
                trees,
                report: report.clone(),
            });
        }
        Ok((report, stats))
    }
}

// An exact open suffices for a scan. Reuse also requires positive evidence
// of this manifest or its linear twin. On stores without ETags the ordinary
// witness check admits a pin, so check its recorded transaction explicitly.
fn verify_pin(entry: &DatasetEntry, ds: &Dataset) -> Result<bool> {
    let metadata = &entry.version_metadata;
    let matches = if metadata.e_tag().is_some() {
        metadata.witnesses(ds)
    } else if let Some(uuid) = metadata.transaction_uuid() {
        crate::table_store::StagedTransactionIdentity::recorded_by(ds)
            .is_some_and(|identity| identity.uuid == uuid)
    } else {
        return Ok(false);
    };
    if !matches {
        return Err(OmniError::manifest(
            "fingerprint table pin differs from its manifest",
        ));
    }
    Ok(true)
}

async fn evaluate(
    ty: &Type<'_>,
    entry: &DatasetEntry,
    ds: &Dataset,
    cut: &Cut,
    bases: &mut [Base],
    prior: u64,
    stats: &mut FingerprintStats,
) -> Result<Arc<Tree>> {
    let key = &entry.type_key;
    for Base { image, .. } in bases.iter() {
        if let Some((base, tree)) = image.snapshot.dataset(key).zip(image.trees.get(key))
            && base.same_physical_version(entry)
        {
            stats.reused_types += 1;
            return Ok(tree.clone());
        }
    }
    for Base { image, linear } in bases.iter_mut() {
        let snapshot = &image.snapshot;
        let Some((base, tree)) = snapshot.dataset(key).zip(image.trees.get(key)) else {
            continue;
        };
        if base.identity != entry.identity || !cut.is_linear(image, linear, stats).await? {
            continue;
        }
        let source = match snapshot.open_lance_dataset(key).await {
            Ok(ds) => Some(ds),
            Err(OmniError::HistoricalVersionReclaimed { .. }) => None,
            Err(error) => return Err(error),
        };
        if let Some(source) = source
            && verify_pin(base, &source)?
            && let Some((before, after)) = candidate_batches(base, entry, &source, ds).await?
        {
            let mut builder = Builder::from_base(tree);
            consume(ty, &source, before, stats, |id, digest| {
                builder.apply(id, digest, true, prior)
            })
            .await?;
            consume(ty, ds, after, stats, |id, digest| {
                builder.apply(id, digest, false, prior)
            })
            .await?;
            stats.incremental_types += 1;
            return Ok(builder.finish(ty));
        }
        // One candidate attempt per type. Fall back to a single full scan.
        break;
    }
    if !bases.is_empty() {
        stats.fallbacks += 1;
    }
    let mut builder = Builder::default();
    consume(ty, ds, full_batches(ds).await?, stats, |id, digest| {
        builder.apply(id, digest, false, prior)
    })
    .await?;
    Ok(builder.finish(ty))
}

async fn consume(
    ty: &Type<'_>,
    ds: &Dataset,
    mut batches: BatchStream,
    stats: &mut FingerprintStats,
    mut emit: impl FnMut(&str, Digest) -> Result<()>,
) -> Result<()> {
    while let Some(batch) = batches.try_next().await? {
        ty.rows(ds, &batch, stats, &mut emit).await?;
    }
    Ok(())
}

// The benchmark's sequential control hashes the same canonical row hashes,
// ordered by logical ID, without retaining a tree.
async fn flat(
    ty: &Type<'_>,
    entry: &DatasetEntry,
    ds: &Dataset,
    stats: &mut FingerprintStats,
) -> Result<Digest> {
    let mut cursor = OrderedRowCursor::open(
        Some(ds.clone()),
        KeyOrder {
            key_batch_rows: export::EXPORT_SCAN_TARGET_ROWS,
            key_batch_bytes: export::EXPORT_SCAN_TARGET_BYTES,
            chunk_rows: export::EXPORT_SCAN_TARGET_ROWS,
            chunk_bytes: export::EXPORT_SCAN_TARGET_BYTES,
            ..KeyOrder::full()
        },
        WalkSubject {
            operation: "fingerprint",
            table: entry.type_key.clone(),
            role: "flat",
        },
        ty.roles.id,
    )
    .await?;
    let mut hash = Hash::new(b"flat");
    hash.identity(ty);
    hash.number(entry.entity_count);
    let mut count = 0;
    while let Some(batch) = cursor.next_ordered_batch().await? {
        ty.rows(ds, &batch, stats, |_, digest| {
            count += 1;
            hash.0.update(digest);
            Ok(())
        })
        .await?;
    }
    tree::check_count(entry, count)?;
    Ok(hash.finish())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn v1_vectors_and_invalid_cache() {
        let dir = tempfile::tempdir().unwrap();
        let db = crate::Session::from_defaults(
            Arc::new(
                Omnigraph::init(dir.path().to_str().unwrap(), "node A { n: I32 }")
                    .await
                    .unwrap(),
            ),
            omnigraph_compiler::settings::SessionSettings::default(),
        );
        let head = ReadTarget::branch("main");
        let hex = |digest: Digest| digest.map(|byte| format!("{byte:02x}")).concat();
        let empty = db.fingerprint(head.clone()).await.unwrap();
        assert_eq!(
            hex(empty.schema_digest),
            "739ce50f83e2087ee5b214c409daa400aac6d99f21836413a8af5ccfe899c551"
        );
        assert_eq!(
            hex(empty.types[0].content_digest),
            "d7a0963a0deca017f392b5475c65d4af2978370d6786c50475f427673770bf7a"
        );
        assert_eq!(
            hex(empty.graph_digest),
            "81cb5af986ba909429ff6fdf19af4d9c428fa061c04a0e98220762b4554a125f"
        );

        db.load_jsonl(
            r#"{"type":"A","id":"a","data":{"n":-42}}"#,
            crate::loader::LoadMode::Append,
        )
        .await
        .unwrap();
        let full = db.fingerprint(head.clone()).await.unwrap();
        assert_eq!(
            hex(full.types[0].content_digest),
            "ae16c1f26c3b266eeb424545b2797c06dbb05008d8bcf4c84a00b22c379208c2"
        );
        assert_eq!(
            hex(full.graph_digest),
            "c3ea5bd42857cc680036d61cc9cb4ebe55e2f95e018f50849a832da2c31f82f4"
        );
        let cut = db.fingerprint_cut(head.clone()).await.unwrap();
        let ds = cut.snapshot.open_lance_dataset("node:A").await.unwrap();
        let mut entry = cut.snapshot.dataset("node:A").unwrap().clone();
        let mut pin = serde_json::to_value(&entry.version_metadata).unwrap();
        pin["e_tag"] = serde_json::Value::Null;
        entry.version_metadata = serde_json::from_value(pin.clone()).unwrap();
        assert!(verify_pin(&entry, &ds).unwrap());
        pin["transaction_uuid"] = "foreign".into();
        entry.version_metadata = serde_json::from_value(pin.clone()).unwrap();
        assert!(verify_pin(&entry, &ds).is_err());
        pin["transaction_uuid"] = serde_json::Value::Null;
        entry.version_metadata = serde_json::from_value(pin).unwrap();
        assert!(!verify_pin(&entry, &ds).unwrap());

        {
            let mut images = db.read_caches.fingerprints.0.lock().unwrap();
            for image in images.iter_mut() {
                Arc::get_mut(image).unwrap().report.graph_digest[0] ^= 1;
            }
        }
        let (rebuilt, stats) = db
            .fingerprint_for_bench(head, FingerprintMode::Reuse)
            .await
            .unwrap();
        assert_eq!(rebuilt, full);
        assert!(stats.payload_bytes > 0);
        assert_eq!(stats.reused_types + stats.incremental_types, 0);
    }

    #[test]
    fn duplicate_ids_missing_before_images_and_excess_memory_refuse() {
        let mut builder = Builder::default();
        builder.apply("a", [1; 32], false, 0).unwrap();
        assert!(builder.apply("a", [2; 32], false, 0).is_err());
        assert!(builder.apply("b", [2; 32], true, 0).is_err());
        assert!(builder.apply("a", [3; 32], true, 0).is_err());
        assert!(matches!(
            builder.apply("b", [1; 32], false, tree::MAX_TREE_BYTES),
            Err(OmniError::ResourceLimitExceeded { .. })
        ));
    }
}
