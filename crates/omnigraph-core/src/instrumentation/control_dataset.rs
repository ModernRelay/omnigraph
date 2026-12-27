use std::sync::Arc;

use lance::Dataset;
use lance::dataset::refs::Refs;
use lance::io::WrappingObjectStore;
use lance_core::deepsize::DeepSizeOf;
use lance_table::io::commit::ManifestLocation;
use object_store::ObjectStoreExt;

use crate::error::{OmniError, Result};

fn retained_bytes(dataset: &Dataset) -> usize {
    let manifest = dataset.manifest();
    let location = dataset.manifest_location();
    std::mem::size_of::<Dataset>()
        .saturating_add(manifest.deep_size_of())
        .saturating_add(dataset.uri().len().saturating_mul(4))
        .saturating_add(location.path.as_ref().len().saturating_mul(4))
        .saturating_add(location.e_tag.as_ref().map_or(0, String::capacity))
        .saturating_add(location.identity.as_ref().map_or(0, String::capacity))
        .saturating_add(manifest.fragments.len().saturating_mul(128))
        .saturating_add(1024)
}

async fn rebind(
    dataset: &Dataset,
    wrapper: Option<Arc<dyn WrappingObjectStore>>,
) -> Result<Dataset> {
    let mut params = dataset.store_params().cloned().ok_or_else(|| {
        OmniError::manifest_internal("control dataset has no object-store parameters".to_string())
    })?;
    params.object_store_wrapper = wrapper.clone();
    let (store, _) = lance::io::ObjectStore::from_uri_and_params(
        dataset.session().store_registry(),
        dataset.uri(),
        &params,
    )
    .await
    .map_err(OmniError::storage)?;
    let mut rebound = dataset.with_object_store(Arc::clone(&store), Some(params));
    rebound.refs = Refs::new(
        Arc::clone(&store),
        dataset.commit_handler(),
        dataset.branch_location(),
    );
    if let Some(wrapper) = wrapper {
        super::record_probed_store(&wrapper, store);
    }
    Ok(rebound)
}

/// Retain bounded acknowledged control metadata without retaining a query's IO scope.
/// Shared session/provider resources remain owned by their existing owners.
pub async fn retain_control_dataset(dataset: &Dataset, budget: usize) -> Option<Dataset> {
    let manifest = dataset.manifest();
    if manifest.branch.is_some()
        || !crate::branch_base::bases(dataset).is_empty()
        || manifest
            .schema
            .fields_pre_order()
            .any(|field| field.dictionary.is_some())
        || retained_bytes(dataset) > budget
    {
        return None;
    }
    rebind(dataset, None).await.ok()
}

/// Qualify a retained main control image against fresh storage metadata.
/// Missing or changed ETags, or changed commit-store identities, return a cache miss
/// without consulting session metadata caches.
///
/// For ordinary non-detached handles without a commit-store identity, probe
/// `v` and `v + 1` with two concurrent `HEAD` requests instead of listing
/// `_versions/`, falling back to `resolve_latest_location` when an identity is
/// present, `v + 1` exists, or either `HEAD` fails (#837).
pub async fn current_control_dataset(
    dataset: &Dataset,
    wrapper: Option<Arc<dyn WrappingObjectStore>>,
) -> Result<Option<Dataset>> {
    if dataset.manifest().branch.is_some()
        || !crate::branch_base::bases(dataset).is_empty()
        || dataset
            .manifest_location()
            .e_tag
            .as_ref()
            .is_none_or(String::is_empty)
    {
        return Ok(None);
    }
    let rebound = rebind(dataset, wrapper).await?;
    let store = rebound
        .object_store(None)
        .await
        .map_err(OmniError::storage)?;
    let Some(latest) = resolve_latest_control_location(&rebound, &store).await? else {
        return Ok(None);
    };
    let held = rebound.manifest_location();
    Ok(same_location(held, &latest).then_some(rebound))
}

async fn resolve_latest_control_location(
    rebound: &Dataset,
    store: &lance::io::ObjectStore,
) -> Result<Option<ManifestLocation>> {
    let held = rebound.manifest_location();
    if held.identity.is_none()
        && !rebound.commit_handler().supports_predecessor_condition()
        && !lance_table::format::is_detached_version(held.version)
    {
        let base = rebound.branch_location().path;
        let at = held.naming_scheme.manifest_path(&base, held.version);
        let next = held.naming_scheme.manifest_path(&base, held.version + 1);
        let (at_head, next_head) = futures::join!(store.inner.head(&at), store.inner.head(&next));
        if let (Ok(meta), Err(object_store::Error::NotFound { .. })) = (at_head, next_head) {
            return Ok(Some(ManifestLocation {
                version: held.version,
                path: at,
                size: Some(meta.size),
                naming_scheme: held.naming_scheme,
                e_tag: meta.e_tag,
                last_modified: Some(meta.last_modified),
                identity: None,
            }));
        }
    }
    match rebound
        .commit_handler()
        .resolve_latest_location(&rebound.branch_location().path, store)
        .await
    {
        Ok(location) => Ok(Some(location)),
        Err(lance::Error::DatasetNotFound { .. }) => Ok(None),
        Err(error) => Err(OmniError::storage(error)),
    }
}

fn same_location(held: &ManifestLocation, latest: &ManifestLocation) -> bool {
    held.path == latest.path
        && held.version == latest.version
        && held.naming_scheme == latest.naming_scheme
        && held.identity == latest.identity
        && latest
            .e_tag
            .as_ref()
            .is_some_and(|tag| !tag.is_empty() && Some(tag) == held.e_tag.as_ref())
        && !matches!((held.size, latest.size), (Some(a), Some(b)) if a != b)
}

#[cfg(test)]
mod tests {
    use lance_table::io::commit::ManifestNamingScheme;

    use super::*;

    #[test]
    fn control_dataset_requires_matching_nonempty_generation_tokens() {
        let held = ManifestLocation {
            version: 2,
            path: "root/__manifest/_versions/2.manifest".into(),
            size: Some(1024),
            naming_scheme: ManifestNamingScheme::V1,
            e_tag: Some("original".to_string()),
            last_modified: None,
            identity: None,
        };
        assert!(same_location(&held, &held));
        for (old, new) in [
            (Some("original"), None),
            (None, None),
            (None, Some("new")),
            (Some(""), Some("")),
            (Some("original"), Some("recreated")),
        ] {
            let mut before = held.clone();
            before.e_tag = old.map(str::to_string);
            let mut after = held.clone();
            after.e_tag = new.map(str::to_string);
            assert!(!same_location(&before, &after), "old={old:?}, new={new:?}");
        }
        for (old, new, matches) in [
            (None, None, true),
            (Some("record"), Some("record"), true),
            (Some("record"), Some("replacement"), false),
            (Some("record"), None, false),
            (None, Some("record"), false),
        ] {
            let mut before = held.clone();
            before.identity = old.map(str::to_string);
            let mut after = held.clone();
            after.identity = new.map(str::to_string);
            assert_eq!(
                same_location(&before, &after),
                matches,
                "old={old:?}, new={new:?}"
            );
            // A matching commit-store identity never substitutes for a fresh
            // object-generation token.
            after.e_tag = None;
            assert!(!same_location(&before, &after));
        }
        let mut changed = held.clone();
        changed.size = Some(2048);
        assert!(!same_location(&held, &changed));
        changed = held.clone();
        changed.path = "root/__history/_versions/2.manifest".into();
        assert!(!same_location(&held, &changed));
        changed = held.clone();
        changed.version = 3;
        assert!(!same_location(&held, &changed));
    }
}
