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
            return Err(OmniError::manifest(format!(
                "__manifest carries unsupported storage metadata '{key}'. Preserve the graph and use a compatible Omnigraph build."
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
            OmniError::manifest(format!("{error}. Use a compatible Omnigraph build."))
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
    manifest::FORMAT.admit(Purpose("open"), stamp).map(|_| ()).map_err(|error|
        OmniError::manifest(format!(
            "__manifest is stamped at internal schema v{stamp}, but this binary reads only v{INTERNAL_MANIFEST_SCHEMA_VERSION}. {error}. Preserve the graph and use a compatible Omnigraph build to read or export it."
        )))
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
        assert!(stamp_for_system_columns(omnigraph_compiler::SYSTEM_COLUMNS_LEGACY).is_err());
        assert!(stamp_for_system_columns(omnigraph_compiler::SYSTEM_COLUMNS_META).is_err());
        assert_eq!(stamp_for_system_columns(SYSTEM_COLUMNS_V3).unwrap(), 20);
        for stamp in (0..=21).chain([u32::MAX]) {
            assert_eq!(is_served_stamp(stamp), stamp == 20);
            if stamp == 20 {
                assert_eq!(stamp_after_publish(stamp).unwrap(), stamp);
            } else {
                assert!(stamp_after_publish(stamp).is_err());
                let message = refuse_if_stamp_unsupported(stamp).unwrap_err().to_string();
                assert!(
                    message.contains("graph.catalog") && message.contains("reads only v20"),
                    "{message}"
                );
            }
        }
    }
}
