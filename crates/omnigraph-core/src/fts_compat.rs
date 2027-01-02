//! Artifact-scoped full-text analyzer compatibility (ADR 0043).
//!
//! Lance's immutable index UUID and file inventory are the storage identity;
//! neither the table's writer version nor the posting format proves which
//! stemmer built an index. This certificate is derived index state, not a
//! graph migration flag or protection against an out-of-band malicious writer.

use std::{borrow::Cow, sync::Arc};

use lance::{Dataset, index::scalar::IndexDetails};
use lance_core::cache::CacheKey;
use lance_index::scalar::InvertedIndexParams;
use lance_table::format::{IndexFile, IndexMetadata};
use object_store::path::Path;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::{OmniError, Result};

pub const CERTIFICATE_FILE: &str = "omnigraph_fts_compat.json";
// Lance 15 uses a new English stop-word list. A certificate from the previous
// generation cannot establish that postings contain terms the new analyzer keeps.
pub const ANALYZER_GENERATION: &str = "lance15.0.0-frostem1.20260821.3-v1";
/// The parameters, and so the analyzer, of every full-text index this release
/// builds. A segment certified for [`ANALYZER_GENERATION`] was built with them.
pub fn index_params() -> InvertedIndexParams {
    InvertedIndexParams::default()
}

const FORMAT_VERSION: u32 = omnigraph_formats::catalog::fts_compat::V1;
pub const MAX_CERTIFICATE_BYTES: u64 = 64 * 1024;
const MAX_PAYLOAD_BYTES: usize = 4096;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Certificate {
    format_version: u32,
    index_uuid: String,
    analyzer_generation: String,
    artifact_digest: String,
}

/// Positive evidence only. No codec: proof never outlives the Lance session's
/// bounded in-memory metadata cache, even with a persistent cache backend.
struct VerifiedCertificateKey(String);

impl CacheKey for VerifiedCertificateKey {
    type ValueType = bool;

    fn key(&self) -> Cow<'_, str> {
        Cow::Borrowed(&self.0)
    }

    fn type_name() -> &'static str {
        "omnigraph.verified-fts-certificate.v1"
    }
}

fn encode_payload(index: &IndexMetadata, files: &[&IndexFile]) -> Result<Vec<u8>> {
    let certificate = Certificate {
        format_version: omnigraph_formats::catalog::fts_compat::FORMAT
            .select(omnigraph_formats::Purpose("build"), FORMAT_VERSION)
            .map_err(|error| OmniError::manifest_internal(error.to_string()))?
            .number(),
        index_uuid: index.uuid.to_string(),
        analyzer_generation: ANALYZER_GENERATION.to_owned(),
        artifact_digest: artifact_digest(index, files)?,
    };
    let payload = serde_json::to_vec(&certificate).map_err(|error| {
        OmniError::manifest_internal(format!("encode FTS certificate: {error}"))
    })?;
    if payload.len() > MAX_PAYLOAD_BYTES {
        return Err(rebuild_required(
            index,
            "new certificate exceeds its size bound",
        ));
    }
    Ok(payload)
}

/// Certify a newly completed, unpublished FTS segment the engine's builder
/// wrote from source rows: all of them, or none (an untrained declaration).
///
/// The caller must own this fresh index UUID and publish the updated metadata
/// through the existing staged CreateIndex transaction. Do not use this to
/// bless an existing index or an incremental merge/remap of unproven postings.
/// The returned file inventory participates in Lance's native index lifecycle.
pub async fn write_certificate(dataset: &Dataset, index: &mut IndexMetadata) -> Result<()> {
    let files = inventory(index)?;
    if files.iter().any(|file| file.path == CERTIFICATE_FILE) || index.base_id.is_some() {
        return Err(rebuild_required(
            index,
            "certificate requires a fresh local index artifact",
        ));
    }
    let payload = encode_payload(index, &files)?;
    let path = certificate_path(dataset, index)?;
    let store = dataset
        .object_store(None)
        .await
        .map_err(OmniError::storage)?;
    let written = store.put(&path, &payload).await.map_err(|error| {
        OmniError::storage_context("write FTS compatibility certificate", error)
    })?;
    if written.size != payload.len() {
        return Err(rebuild_required(
            index,
            "certificate write reported an unexpected size",
        ));
    }
    // Do not expose a reference until the complete certificate write succeeds.
    index
        .files
        .as_mut()
        .expect("inventory validated")
        .push(IndexFile {
            path: CERTIFICATE_FILE.to_owned(),
            size_bytes: written.size as u64,
            file_metadata_size_bytes: None,
        });
    Ok(())
}

/// Verify one exact snapshot-selected FTS index segment before using it.
pub async fn verify_index(dataset: &Dataset, index: &IndexMetadata) -> Result<()> {
    let files = inventory(index)?;
    let certificate_file = files
        .iter()
        .find(|file| file.path == CERTIFICATE_FILE)
        .ok_or_else(|| rebuild_required(index, "analyzer certificate is missing"))?;
    if certificate_file.size_bytes == 0 || certificate_file.size_bytes > MAX_CERTIFICATE_BYTES {
        return Err(rebuild_required(
            index,
            "analyzer certificate has an invalid size",
        ));
    }
    let digest = artifact_digest(index, &files)?;
    let path = certificate_path(dataset, index)?;
    let store = dataset
        .object_store(index.base_id)
        .await
        .map_err(OmniError::storage)?;
    let key = verification_key(
        dataset.uri(),
        &store.store_prefix,
        &path,
        index,
        certificate_file.size_bytes,
        &digest,
    );
    let session = dataset.session();
    let cache = session.file_metadata_cache();
    if cache.get_with_key(&key).await.is_some() {
        return Ok(());
    }
    // Do not use Lance's index-file parser or open_with_size: malformed Lance
    // footers can allocate before validation, and its cached-size SmallReader
    // downloads the whole object even if the inventory understates its size.
    let reader = store
        .open(&path)
        .await
        .map_err(|error| certificate_read_error(index, error))?;
    let actual_size = reader
        .size()
        .await
        .map_err(|error| certificate_read_error(index, error.into()))?;
    if actual_size == 0
        || actual_size as u64 > MAX_CERTIFICATE_BYTES
        || actual_size as u64 != certificate_file.size_bytes
    {
        return Err(rebuild_required(
            index,
            "analyzer certificate size does not match its bounded inventory",
        ));
    }
    if actual_size > MAX_PAYLOAD_BYTES {
        return Err(rebuild_required(
            index,
            "analyzer certificate payload is oversized",
        ));
    }
    let payload = reader
        .get_range(0..actual_size)
        .await
        .map_err(|error| certificate_read_error(index, error.into()))?;
    if payload.len() != actual_size {
        return Err(rebuild_required(
            index,
            "analyzer certificate read was incomplete",
        ));
    }
    let payload = std::str::from_utf8(&payload)
        .map_err(|_| rebuild_required(index, "analyzer certificate is not UTF-8"))?;
    verify_payload(index, payload, &digest)?;
    cache.insert_with_key(&key, Arc::new(true)).await;
    Ok(())
}

fn verification_key(
    dataset_uri: &str,
    store_prefix: &str,
    path: &Path,
    index: &IndexMetadata,
    certificate_size: u64,
    artifact_digest: &str,
) -> VerifiedCertificateKey {
    let mut digest = Sha256::new();
    // A copied dataset may retain every UUID but have different certificate
    // bytes. Base-path changes and certificate-inventory changes also require
    // fresh evidence. Coverage and names remain outside immutable identity.
    for field in [
        dataset_uri,
        store_prefix,
        path.as_ref(),
        &index.uuid.to_string(),
        ANALYZER_GENERATION,
        artifact_digest,
    ] {
        hash_bytes(&mut digest, field.as_bytes());
    }
    digest.update(FORMAT_VERSION.to_le_bytes());
    digest.update(certificate_size.to_le_bytes());
    VerifiedCertificateKey(format!("{:x}", digest.finalize()))
}

pub fn certificate_path(dataset: &Dataset, index: &IndexMetadata) -> Result<Path> {
    // Dataset's private table_view delegates to TableView::indice_files_dir. A base
    // is either a dataset root or already its index directory. URI parsing,
    // credentials, wrappers, and cross-store resolution remain Lance-owned.
    // https://github.com/lance-format/lance/blob/v15.0.0/rust/lance-table-runtime/src/base.rs#L246
    let indices_dir = match index.base_id {
        None => dataset.indices_dir(),
        Some(base_id) => {
            let base = crate::branch_base::bases(dataset)
                .get(&base_id)
                .ok_or_else(|| {
                    rebuild_required(index, "index references an unknown storage base")
                })?;
            let path = base
                .extract_path(dataset.session().store_registry())
                .map_err(OmniError::storage)?;
            if base.is_dataset_root {
                path.join("_indices")
            } else {
                path
            }
        }
    };
    Ok(indices_dir
        .join(index.uuid.to_string())
        .join(CERTIFICATE_FILE))
}

fn certificate_read_error(index: &IndexMetadata, error: lance::Error) -> OmniError {
    if error.is_not_found() {
        rebuild_required(index, "referenced analyzer certificate is missing")
    } else {
        OmniError::storage_context("read FTS compatibility certificate", error)
    }
}

fn verify_payload(index: &IndexMetadata, payload: &str, digest: &str) -> Result<()> {
    #[derive(Deserialize)]
    struct CertificateVersion {
        format_version: u32,
    }
    let malformed = |_| rebuild_required(index, "analyzer certificate payload is malformed");
    let version: CertificateVersion = serde_json::from_str(payload).map_err(malformed)?;
    omnigraph_formats::catalog::fts_compat::FORMAT
        .admit(omnigraph_formats::Purpose("verify"), version.format_version)
        .map_err(|error| {
            rebuild_required(
                index,
                &format!("analyzer certificate format is unsupported: {error}"),
            )
        })?;
    let certificate: Certificate = serde_json::from_str(payload).map_err(malformed)?;
    if certificate.index_uuid != index.uuid.to_string() {
        return Err(rebuild_required(
            index,
            "analyzer certificate belongs to a different index UUID",
        ));
    }
    if certificate.analyzer_generation != ANALYZER_GENERATION {
        return Err(rebuild_required(
            index,
            "index analyzer generation differs from this engine",
        ));
    }
    if certificate.artifact_digest != digest {
        return Err(rebuild_required(
            index,
            "analyzer certificate does not match the index artifact",
        ));
    }
    Ok(())
}

fn inventory(index: &IndexMetadata) -> Result<Vec<&IndexFile>> {
    let mut files: Vec<_> = index
        .files
        .as_ref()
        .ok_or_else(|| rebuild_required(index, "index file inventory is missing"))?
        .iter()
        .collect();
    files.sort_unstable_by(|left, right| left.path.cmp(&right.path));
    if files
        .iter()
        .any(|file| file.path.is_empty() || file.size_bytes == 0)
        || files.windows(2).any(|pair| pair[0].path == pair[1].path)
        || !files.iter().any(|file| file.path != CERTIFICATE_FILE)
    {
        return Err(rebuild_required(
            index,
            "index file inventory is incomplete or ambiguous",
        ));
    }
    Ok(files)
}

fn artifact_digest(index: &IndexMetadata, files: &[&IndexFile]) -> Result<String> {
    let details = index
        .index_details
        .as_ref()
        .filter(|details| IndexDetails(Arc::clone(details)).supports_fts())
        .ok_or_else(|| {
            rebuild_required(index, "full-text index details are missing or unsupported")
        })?;
    let mut digest = Sha256::new();
    digest.update(b"omnigraph.fts-artifact.v1\0");
    digest.update(index.index_version.to_le_bytes());
    hash_bytes(&mut digest, details.type_url.as_bytes());
    hash_bytes(&mut digest, &details.value);
    for file in files.iter().filter(|file| file.path != CERTIFICATE_FILE) {
        hash_bytes(&mut digest, file.path.as_bytes());
        digest.update(file.size_bytes.to_le_bytes());
    }
    // Names, table versions, fragment coverage, and base paths can change
    // without changing the immutable postings. They are not analyzer identity.
    Ok(format!("{:x}", digest.finalize()))
}

fn hash_bytes(digest: &mut Sha256, bytes: &[u8]) {
    digest.update((bytes.len() as u64).to_le_bytes());
    digest.update(bytes);
}

fn rebuild_required(index: &IndexMetadata, reason: &str) -> OmniError {
    OmniError::FullTextIndexRebuildRequired {
        index: index.name.clone(),
        reason: format!("{reason} (index UUID {})", index.uuid),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn analyzer_generation_requires_the_audited_resolved_dependency_set() {
        // An audited, behavior-compatible dependency change may keep this
        // generation. Updating this association requires the ADR 0043 audit;
        // neither a manifest edit nor a lockfile refresh grants that approval.
        const AUDITED_GENERATION: &str = "lance15.0.0-frostem1.20260821.3-v1";
        const AUDITED_VERSIONS: &[(&str, &str)] = &[
            ("lance", "15.0.0"),
            ("lance-index", "15.0.0"),
            ("lance-tokenizer", "15.0.0"),
            ("frostem", "1.20260821.3"),
            ("stop-words", "0.10.0"),
            ("unicode-normalization", "0.1.25"),
        ];
        let workspace: toml::Value = toml::from_str(include_str!("../../../Cargo.toml")).unwrap();
        let core: toml::Value = toml::from_str(include_str!("../Cargo.toml")).unwrap();
        let lock: toml::Value = toml::from_str(include_str!("../../../Cargo.lock")).unwrap();
        assert_eq!(ANALYZER_GENERATION, AUDITED_GENERATION);
        // The splitter and lowercaser also depend on tables outside Cargo.lock.
        assert_eq!(
            std::char::UNICODE_VERSION,
            (17, 0, 0),
            "Rust Unicode tables need an analyzer audit"
        );
        for &(name, version) in AUDITED_VERSIONS {
            let dependency = &workspace["workspace"]["dependencies"][name];
            let pin = dependency
                .as_str()
                .or_else(|| dependency.get("version").and_then(toml::Value::as_str));
            assert_eq!(
                pin,
                Some(format!("={version}").as_str()),
                "{name} pin needs an analyzer audit"
            );
            assert_eq!(
                core["dependencies"][name]["workspace"].as_bool(),
                Some(true),
                "{name} must remain a direct inherited dependency of omnigraph-core"
            );
            let resolved: Vec<_> = lock["package"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|package| package["name"].as_str() == Some(name))
                .map(|package| package["version"].as_str().unwrap())
                .collect();
            assert_eq!(
                resolved,
                vec![version],
                "{name} resolved versions need an analyzer audit"
            );
        }
    }

    fn index() -> IndexMetadata {
        let mut index = IndexMetadata {
            uuid: "11111111-1111-4111-8111-111111111111".parse().unwrap(),
            fields: vec![1],
            covering_fields: vec![],
            name: "body_fts".into(),
            dataset_version: 1,
            fragment_bitmap: None,
            index_details: Some(Arc::new(Default::default())),
            index_version: 2,
            created_at: None,
            base_id: None,
            clustering_id: None,
            metadata: Default::default(),
            files: Some(vec![
                IndexFile {
                    path: "part_0_tokens.lance".into(),
                    size_bytes: 256,
                    file_metadata_size_bytes: None,
                },
                IndexFile {
                    path: "metadata.lance".into(),
                    size_bytes: 128,
                    file_metadata_size_bytes: None,
                },
            ]),
        };
        Arc::get_mut(index.index_details.as_mut().unwrap())
            .unwrap()
            .type_url = "type.googleapis.com/lance.index.pb.InvertedIndexDetails".into();
        index
    }

    fn digest(index: &IndexMetadata) -> String {
        artifact_digest(index, &inventory(index).unwrap()).unwrap()
    }

    #[test]
    fn artifact_proof_tracks_immutable_details_not_coverage_or_location() {
        let original = index();
        let expected = digest(&original);
        let path = Path::from("source/_indices/certificate.json");
        let key = verification_key("source", "store-a", &path, &original, 512, &expected).0;
        for (uri, store, path, certificate_size, artifact) in [
            ("copy", "store-a", path.clone(), 512, expected.as_str()),
            ("source", "store-b", path.clone(), 512, expected.as_str()),
            (
                "source",
                "store-a",
                Path::from("other-base/certificate.json"),
                512,
                expected.as_str(),
            ),
            ("source", "store-a", path.clone(), 513, expected.as_str()),
            ("source", "store-a", path.clone(), 512, "changed-artifact"),
        ] {
            assert_ne!(
                verification_key(uri, store, &path, &original, certificate_size, artifact).0,
                key
            );
        }
        let mut other_uuid = original.clone();
        other_uuid.uuid = "22222222-2222-4222-8222-222222222222".parse().unwrap();
        assert_ne!(
            verification_key("source", "store-a", &path, &other_uuid, 512, &expected).0,
            key
        );
        let mut changed = original.clone();
        changed.name = "renamed".into();
        changed.dataset_version = 20;
        changed.fragment_bitmap = Some([42].into_iter().collect());
        changed.base_id = Some(3);
        changed.files.as_mut().unwrap().reverse();
        changed.files.as_mut().unwrap().push(IndexFile {
            path: CERTIFICATE_FILE.into(),
            size_bytes: 512,
            file_metadata_size_bytes: None,
        });
        assert_eq!(digest(&changed), expected);

        changed.files.as_mut().unwrap()[0].size_bytes += 1;
        assert_ne!(digest(&changed), expected);
        let mut changed = original.clone();
        Arc::make_mut(changed.index_details.as_mut().unwrap())
            .value
            .push(1);
        assert_ne!(digest(&changed), expected);
        let mut changed = original;
        changed.index_version += 1;
        assert_ne!(digest(&changed), expected);
    }

    #[test]
    fn certificate_requires_exact_uuid_generation_artifact_and_known_format() {
        let index = index();
        let digest = digest(&index);
        let emitted = encode_payload(&index, &inventory(&index).unwrap()).unwrap();
        let original = crate::specimen::specimen(
            omnigraph_formats::catalog::fts_compat::FORMAT.id,
            FORMAT_VERSION,
            "certificate.json",
            &emitted,
            crate::specimen::Description {
                input: "Index body_fts with UUID 11111111-1111-4111-8111-111111111111, part_0_tokens.lance (256 bytes) and metadata.lance (128 bytes).",
                expected: "The current analyzer accepts precisely this index UUID and artifact digest.",
                varying: "none",
            },
        );
        assert_eq!(emitted, original);
        verify_payload(&index, std::str::from_utf8(&original).unwrap(), &digest).unwrap();
        let valid: serde_json::Value = serde_json::from_slice(&original).unwrap();
        for (key, value) in [
            ("format_version", serde_json::json!(2)),
            ("index_uuid", serde_json::json!("another UUID")),
            ("analyzer_generation", serde_json::json!("another analyzer")),
            ("artifact_digest", serde_json::json!("another artifact")),
            ("unknown_field", serde_json::json!(true)),
        ] {
            let mut changed = valid.clone();
            changed[key] = value;
            assert!(
                matches!(
                    verify_payload(&index, &changed.to_string(), &digest),
                    Err(OmniError::FullTextIndexRebuildRequired { .. })
                ),
                "accepted changed {key}"
            );
        }
        for future in [
            r#"{"format_version":9,"index_uuid":[]}"#,
            r#"{"new":true,"format_version":9}"#,
        ] {
            let error = verify_payload(&index, future, &digest).unwrap_err();
            assert!(error.to_string().contains("graph.fts_compat"), "{error}");
        }
        for malformed in [
            "{",
            "null",
            "{}",
            r#"{"format_version":9,"format_version":1}"#,
        ] {
            assert!(matches!(
                verify_payload(&index, malformed, &digest),
                Err(OmniError::FullTextIndexRebuildRequired { .. })
            ));
        }
    }

    #[test]
    fn incomplete_or_ambiguous_inventory_cannot_certify_an_index() {
        let original = index();
        for files in [
            None,
            Some(vec![]),
            Some(vec![IndexFile {
                path: CERTIFICATE_FILE.into(),
                size_bytes: 512,
                file_metadata_size_bytes: None,
            }]),
            Some(vec![IndexFile {
                path: "metadata.lance".into(),
                size_bytes: 0,
                file_metadata_size_bytes: None,
            }]),
            Some(vec![original.files.as_ref().unwrap()[0].clone(); 2]),
        ] {
            let mut changed = original.clone();
            changed.files = files;
            assert!(matches!(
                inventory(&changed),
                Err(OmniError::FullTextIndexRebuildRequired { .. })
            ));
        }
        let mut changed = original;
        changed.index_details = None;
        assert!(matches!(
            artifact_digest(&changed, &inventory(&changed).unwrap()),
            Err(OmniError::FullTextIndexRebuildRequired { .. })
        ));
    }
}
