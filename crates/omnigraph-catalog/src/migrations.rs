//! The single manifest format accepted on every branch and retained version.
//! Creation stamps the schema in the same commit as the initial rows.

use lance::Dataset;
use omnigraph_compiler::{SYSTEM_COLUMNS_V3, SystemColumns};
use omnigraph_formats::{
    Purpose,
    catalog::{self, manifest},
};

use crate::error::{OmniError, Result};

pub const INTERNAL_MANIFEST_SCHEMA_VERSION: u32 = manifest::V20;
pub const MIN_SUPPORTED_INTERNAL_SCHEMA_VERSION: u32 = INTERNAL_MANIFEST_SCHEMA_VERSION;
pub const INTERNAL_SCHEMA_VERSION_KEY: &str = catalog::STAMP_KEY;

/// Schema-metadata key of a `__manifest` version that folds the log of a
/// second catalog implementation: the newest number of that implementation
/// folded into the version's rows. Written by a publication the
/// implementation's commit point sends through the chain's path with the key
/// and by its checkpoint, and dropped by every later write of a version. A
/// harness build alone has such an implementation.
#[cfg(any(test, feature = "dst"))]
pub(crate) const DRAINED_THROUGH_KEY: &str = "omnigraph:catalog_drained_through";

/// Schema-metadata key a second catalog implementation's checkpoint alone is
/// written with: the position of the entry whose rows the version copies.
/// Every later write of a version drops it. A branch created at a checkpoint
/// copies the version with the key, where it names a position of the source's
/// log and is not read.
#[cfg(any(test, feature = "dst"))]
pub(crate) const CHECKPOINT_OF_KEY: &str = "omnigraph:catalog_checkpoint_of";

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
/// completed. No unstamped layout can be read.
pub fn guard_stamp(dataset: &Dataset) -> Result<u32> {
    guard_metadata(&dataset.schema().metadata)
}

pub(crate) fn guard_metadata(metadata: &std::collections::HashMap<String, String>) -> Result<u32> {
    // These keys can survive a stamp change. Refuse their presence without
    // trying to parse an intent or receipt from an obsolete protocol.
    for key in [catalog::UPGRADE_PENDING_KEY, catalog::UPGRADE_RECEIPT_KEY] {
        if metadata.contains_key(key) {
            let stamp = metadata
                .get(INTERNAL_SCHEMA_VERSION_KEY)
                .and_then(|s| s.parse().ok());
            return Err(OmniError::manifest(format!(
                "__manifest carries unsupported storage metadata '{key}'. Resolve any pending work with the build that started it. {}",
                export_guidance(stamp)
            )));
        }
    }
    match metadata.get(INTERNAL_SCHEMA_VERSION_KEY) {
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
        None => Err(OmniError::manifest(
            "__manifest has no internal-schema stamp. \
             This may be an interrupted `omnigraph init` from an older binary, which \
             stamped `__manifest` in a separate commit, or damaged or externally \
             modified metadata. Omnigraph cannot safely distinguish those cases and \
             will not open the graph. If you know initialization never completed, \
             delete the graph root and run `omnigraph init` again. Otherwise preserve \
             the root and investigate or restore from a known-good backup; do not \
             reinitialize it in place.",
        )),
    }
}

pub(crate) fn stamp_after_publish(loaded: u32) -> Result<u32> {
    let input = manifest::FORMAT
        .admit(Purpose("publish"), loaded)
        .map_err(|error| {
            OmniError::manifest(format!("{error}. {}", export_guidance(Some(loaded))))
        })?;
    manifest::FORMAT
        .select(Purpose("publish"), input.number())
        .map(|output| output.number())
        .map_err(|error| OmniError::manifest_internal(error.to_string()))
}

pub fn stamp_for_system_columns(system_columns: SystemColumns) -> Result<u32> {
    if system_columns != SYSTEM_COLUMNS_V3 {
        return Err(OmniError::manifest_internal(format!(
            "unsupported system columns '{}'/'{}'/'{}'",
            system_columns.id, system_columns.src, system_columns.dst
        )));
    }
    manifest::FORMAT
        .select(Purpose("create"), INTERNAL_MANIFEST_SCHEMA_VERSION)
        .map(|output| output.number())
        .map_err(|error| OmniError::manifest_internal(error.to_string()))
}

pub(crate) fn guard_row_layout(dataset: &Dataset) -> Result<()> {
    guard_stamp(dataset).map(|_| ())
}

/// Admission predicate for callers that only have the stamp.
pub fn is_served_stamp(stamp: u32) -> bool {
    manifest::FORMAT.admit(Purpose("open"), stamp).is_ok()
}

pub fn refuse_if_stamp_unsupported(stamp: u32) -> Result<()> {
    manifest::FORMAT
        .admit(Purpose("open"), stamp)
        .map(|_| ())
        .map_err(|error| {
            OmniError::manifest(format!(
                "__manifest is stamped at internal schema v{stamp}, but this binary reads only v{INTERNAL_MANIFEST_SCHEMA_VERSION}. {error}. {}",
                export_guidance(Some(stamp))
            ))
        })
}

/// Diagnostic hints only. Several builds can write the same stamp, and a
/// branch can keep its stamp across releases. Only the registry admits reads.
fn export_guidance(stamp: Option<u32>) -> String {
    const GUIDE: &str = "https://github.com/ModernRelay/omnigraph/blob/main/docs/user/operations/upgrade.md#rebuild";
    const EXPORT_BUILDS: &[(u32, &str)] = &[
        (1, "Omnigraph 0.3.1 or earlier"),
        (2, "Omnigraph 0.4.1 to 0.6.1"),
        (3, "Omnigraph 0.6.2 to 0.7.2"),
        (4, "Omnigraph 0.8.x"),
        (
            5,
            "the development build at 46b6d9084fb629b88d4ac9e8c546e0a30d213d19",
        ),
        (6, "Omnigraph 0.9.x or 0.10.x"),
        (7, "the unreleased v7 development build"),
        (8, "Omnigraph 0.11.x with legacy system columns"),
        (9, "Omnigraph 0.11.x"),
        (10, "a development build from 2026-09-21 to 2026-09-25"),
        (11, "a development build from 2026-09-25 to 2026-09-28"),
        (12, "a development build from 2026-09-28 to 2026-10-01"),
        (13, "a development build from 2026-10-01 to 2026-10-04"),
        (14, "Omnigraph 0.12.0 or 0.13.0"),
        (15, "a development build from 2026-10-11 to 2026-10-12"),
        (16, "Omnigraph 0.14.0 or 0.15.0"),
        (17, "Omnigraph 0.16.0"),
        (18, "Omnigraph 0.17.0 or 0.17.1"),
        (19, "Omnigraph 0.18.0 or 0.18.1 after in-place conversion"),
    ];
    let hint = stamp.and_then(|number| EXPORT_BUILDS.iter().find(|(n, _)| *n == number));
    let Some((number, build)) = hint else {
        return format!(
            "Preserve the graph and use a compatible Omnigraph build to read or export it. See {GUIDE}"
        );
    };
    format!(
        "Preserve the source root. For v{number}, look for {build}. Use the build that wrote the graph \
         to export each branch you need. Rebuild each at a fresh root. Commit history and shared branch \
         ancestry do not transfer. See {GUIDE}"
    )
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
    fn unsupported_guard_accepts_only_the_current_stamp() {
        assert!(
            stamp_for_system_columns(omnigraph_compiler::SystemColumns {
                id: "id",
                src: "src",
                dst: "dst",
            })
            .is_err()
        );
        assert!(stamp_for_system_columns(omnigraph_compiler::SYSTEM_COLUMNS_META).is_err());
        assert_eq!(stamp_for_system_columns(SYSTEM_COLUMNS_V3).unwrap(), 20);
        for (stamp, release) in [
            (2, "0.4.1 to 0.6.1"),
            (5, "46b6d908"),
            (9, "0.11.x"),
            (13, "2026-10-01"),
            (14, "0.12.0 or 0.13.0"),
            (16, "0.14.0 or 0.15.0"),
            (17, "0.16.0"),
            (18, "0.17.0 or 0.17.1"),
            (19, "0.18.0 or 0.18.1"),
        ] {
            let refusal = refuse_if_stamp_unsupported(stamp).unwrap_err();
            assert!(refusal.to_string().contains(release), "{refusal}");
        }
        // A completed conversion can leave its receipt beside the v19 stamp.
        // The hint must survive this earlier refusal, even with unreadable metadata.
        for key in [catalog::UPGRADE_RECEIPT_KEY, catalog::UPGRADE_PENDING_KEY] {
            let metadata = std::collections::HashMap::from([
                stamp_entry(19),
                (key.to_owned(), "unreadable".to_owned()),
            ]);
            let refusal = guard_metadata(&metadata).unwrap_err().to_string();
            assert!(
                refusal.contains(key) && refusal.contains("0.18.1"),
                "{refusal}"
            );
        }
        for stamp in (0..=21).chain([u32::MAX]) {
            assert_eq!(is_served_stamp(stamp), stamp == 20);
            if stamp == 20 {
                assert_eq!(stamp_after_publish(stamp).unwrap(), stamp);
            } else {
                let open = refuse_if_stamp_unsupported(stamp).unwrap_err();
                assert!(open.to_string().contains("reads only v20"), "{open}");
                for error in [open, stamp_after_publish(stamp).unwrap_err()] {
                    let message = error.to_string();
                    assert!(message.contains("graph.catalog"), "{message}");
                    assert!(
                        message.contains("docs/user/operations/upgrade.md#rebuild"),
                        "{message}"
                    );
                    assert!(!message.contains("omnigraph upgrade"), "{message}");
                    if (1..20).contains(&stamp) {
                        assert!(
                            message.contains(&format!("For v{stamp}, look for ")),
                            "{message}"
                        );
                        assert!(message.contains("export each branch"), "{message}");
                        assert!(message.contains("Commit history"), "{message}");
                    } else {
                        assert!(message.contains("compatible Omnigraph build"), "{message}");
                        assert!(!message.contains("look for"), "{message}");
                    }
                }
            }
        }
    }
}
