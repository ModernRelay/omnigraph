//! Where the files a graph branch inherits are read.
//!
//! Lance creates a branch as a shallow clone. It records the source branch's
//! absolute URI as a `BasePath`, gives every inherited file that base's id, and
//! copies the source's own bases forward. A graph root that was copied or moved
//! would therefore read inherited files at the location each branch was created
//! at. [`follow_opened_root`] derives every such address from the location the
//! dataset was opened at, in memory. No stored byte changes
//! (docs/rfcs/2026-12-23-relocated-cluster-and-graph-roots.md).
//!
//! Only `__manifest` is ever branched, and only Omnigraph writes it, so the name
//! a base carries and the path recorded with it always agree. A base for which
//! they do not, and any base of a table, is refused: another writer or damage
//! put it there, and its files can lie outside the opened root.
//!
//! Every dataset the graph reads comes through here: the opener in
//! [`crate::instrumentation`] applies [`follow_opened_root`], and [`checkout`] is
//! the only checkout. `forbidden_apis.rs` refuses a bare Lance checkout, a read of
//! `base_paths` and a write of `Dataset::manifest` anywhere else. `cleanup` is the
//! exception: it also keeps versions and table branches that other tools wrote,
//! reads no rows from them, and must neither refuse nor reinterpret their bases.

use std::collections::HashMap;
use std::sync::Arc;

use lance::Dataset;
use lance::dataset::refs::{Ref, check_valid_branch};
use lance::datatypes::Field;
use lance_table::format::{BasePath, Manifest};

/// The directory of the graph's catalog dataset under a graph root.
pub const MANIFEST_DIR: &str = "__manifest";

/// The refusal of a dataset with a base that is not a branch of the opened
/// `__manifest`. It leaves out the recorded path, which can hold credentials.
#[derive(Debug)]
pub struct UnrecognizedBase {
    dataset: String,
    id: u32,
    name: Option<String>,
}

impl std::fmt::Display for UnrecognizedBase {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Omnigraph refused dataset '{}': its base {}",
            self.dataset, self.id
        )?;
        if let Some(name) = &self.name {
            write!(f, " ('{name}')")?;
        }
        f.write_str(
            " is not a branch of the graph's __manifest, and a graph reads only files under \
             the root it was opened at",
        )
    }
}

impl std::error::Error for UnrecognizedBase {}

/// Point every base of `dataset` at the location its name selects under the
/// opened root, or refuse the dataset when one is not a branch of the graph's
/// `__manifest`. A dataset whose bases already name the opened root is returned
/// as it is.
pub async fn follow_opened_root(dataset: Dataset) -> lance::Result<Dataset> {
    let Some(bases) = bases_at_opened_root(&dataset)? else {
        return Ok(dataset);
    };
    // Lance keeps the store it first read a base through, and clones of a handle
    // share it: with the old store the new path would be read from the old bucket.
    // Installing the primary store again is what empties that cache. `None` keeps the
    // options the dataset was opened with, so a bound graph stays on its own endpoint.
    let primary = dataset.object_store(None).await?;
    let mut rebound = dataset.with_object_store(primary, None);
    manifest_mut(&mut rebound).base_paths = bases;
    Ok(rebound)
}

// Both root relocation and historical names start from this handle's manifest.
// Neither may change the manifest shared with another reader of the same version.
fn manifest_mut(dataset: &mut Dataset) -> &mut Manifest {
    Arc::make_mut(&mut dataset.manifest)
}

/// Give the pinned handle local column names without committing a schema change.
/// The caller can only name fields. In particular, it cannot restore an old base
/// or change which files a field id selects.
pub fn with_field_names(
    mut dataset: Dataset,
    name_for: impl Fn(&Field) -> Option<String>,
) -> Dataset {
    for at in 0..dataset.schema().fields.len() {
        let field = &dataset.schema().fields[at];
        if let Some(name) = name_for(field)
            && name != field.name
        {
            manifest_mut(&mut dataset).schema.fields[at].name = name;
        }
    }
    dataset
}

/// Check `target` out of `dataset`: the one checkout of a dataset the graph reads. The
/// latest version of a native branch is `(native, None)`.
pub async fn checkout(dataset: &Dataset, target: impl Into<Ref>) -> lance::Result<Dataset> {
    follow_opened_root(dataset.checkout_version(target).await?).await
}

/// The bases of a dataset that came through this module, by id. Each names a
/// location under the opened root.
pub fn bases(dataset: &Dataset) -> &HashMap<u32, BasePath> {
    &dataset.manifest.base_paths
}

/// The bases of a manifest as they are stored, for `cleanup`. A path here is where
/// the writer saw the files, and says nothing about the opened root.
pub fn recorded_bases(manifest: &Manifest) -> &HashMap<u32, BasePath> {
    &manifest.base_paths
}

/// Whether `dataset` needs files outside the opened root, which a copy of the
/// root would not hold.
pub fn has_external_bases(dataset: &Dataset) -> bool {
    bases_at_opened_root(dataset).is_err()
}

/// The bases of `dataset` at the opened root, `None` when they already name it.
fn bases_at_opened_root(dataset: &Dataset) -> lance::Result<Option<HashMap<u32, BasePath>>> {
    let recorded = &dataset.manifest.base_paths;
    if recorded.is_empty() {
        return Ok(None);
    }
    let main = dataset.branch_location().find_main()?;
    let mut opened = recorded.clone();
    for base in opened.values_mut() {
        // `find_branch` only builds a path, also for a name that no branch can have.
        // For the empty name that is main's.
        let selected = match base.name.as_deref() {
            None | Some("main") => Ok(main.clone()),
            Some(name) => check_valid_branch(name).and_then(|()| main.find_branch(Some(name))),
        }
        .ok();
        match selected.filter(|selected| is_branch_of(&main.uri, &selected.uri, base)) {
            Some(selected) => base.path = selected.uri,
            None => {
                return Err(lance::Error::external(Box::new(UnrecognizedBase {
                    dataset: crate::storage::redacted_storage_uri(dataset.uri()),
                    id: base.id,
                    name: base.name.clone(),
                })));
            }
        }
    }
    Ok((opened != *recorded).then_some(opened))
}

/// Whether `base` was recorded for the branch of the `__manifest` at `main` that
/// its name selects, now at `selected`: whatever root the graph had then, the path
/// ends with `/__manifest` for main and `/__manifest/tree/<name>` for a branch.
fn is_branch_of(main: &str, selected: &str, base: &BasePath) -> bool {
    let (main, selected) = (path_of(main), path_of(selected));
    let suffix = main
        .strip_suffix(MANIFEST_DIR)
        .and_then(|root| root.strip_suffix('/'))
        .and_then(|root| selected.strip_prefix(root));
    base.is_dataset_root && suffix.is_some_and(|suffix| path_of(&base.path).ends_with(suffix))
}

/// The path of a URI without its query or a trailing slash. Lance spells a local
/// Windows path with backslashes.
fn path_of(uri: &str) -> String {
    let path = uri.split_once('?').map_or(uri, |(path, _)| path);
    let path = if cfg!(windows) {
        path.replace('\\', "/")
    } else {
        path.to_string()
    };
    path.trim_end_matches('/').to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lance_clone::fresh_dataset;

    fn base(path: &str, name: Option<&str>) -> BasePath {
        BasePath::new(1, path.into(), name.map(str::to_string), true)
    }

    /// The dataset at `<root>/<dir>`, as if its manifest had been stored with `base`.
    async fn with_base(root: &std::path::Path, dir: &str, base: BasePath) -> Dataset {
        let mut dataset = fresh_dataset(root.join(dir).to_str().unwrap()).await;
        let mut manifest = Manifest::clone(&dataset.manifest);
        manifest.base_paths = HashMap::from([(base.id, base)]);
        dataset.manifest = Arc::new(manifest);
        dataset
    }

    #[tokio::test]
    async fn a_branch_base_follows_the_opened_root_issue_1233() {
        // (recorded path, name, location under the opened `__manifest`)
        for (recorded, name, selected) in [
            ("/old/root/__manifest", None, ""),
            // Lance accepts `main` as the name of the default branch.
            ("s3://bucket/old/__manifest/", Some("main"), ""),
            ("s3+ddb://bucket/old/__manifest?ddbTableName=t", None, ""),
            ("/old/__manifest/tree/a.01J", Some("a.01J"), "/tree/a.01J"),
            // A `/` in a branch name is a nested directory.
            (
                "/old/__manifest/tree/t/b.01K",
                Some("t/b.01K"),
                "/tree/t/b.01K",
            ),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let stored = with_base(dir.path(), MANIFEST_DIR, base(recorded, name)).await;
            assert!(!has_external_bases(&stored), "{recorded}");
            let opened = format!("{}{selected}", stored.uri());
            let rebound = follow_opened_root(stored).await.unwrap();
            assert_eq!(bases(&rebound)[&1].path, opened, "{recorded}");

            let again = follow_opened_root(rebound.clone()).await.unwrap();
            assert!(Arc::ptr_eq(&again.manifest, &rebound.manifest));

            let unchanged = with_field_names(again, |field| Some(field.name.clone()));
            assert!(Arc::ptr_eq(&unchanged.manifest, &rebound.manifest));
            let renamed = with_field_names(unchanged, |field| {
                (field.name == "value").then(|| "amount".to_owned())
            });
            assert_eq!(bases(&renamed)[&1].path, opened);
            assert_eq!(rebound.schema().fields[1].name, "value");
            assert_eq!(renamed.schema().fields[1].name, "amount");
            assert_eq!(renamed.schema().fields[1].id, rebound.schema().fields[1].id);
            assert_eq!(renamed.version().version, rebound.version().version);
        }
    }

    #[tokio::test]
    async fn any_other_base_refuses_the_dataset_issue_1233() {
        let table = "nodes-01J";
        let data_only = BasePath {
            is_dataset_root: false,
            ..base("/old/root/__manifest", None)
        };
        for (dir, refused) in [
            // The name and the path select different branches.
            (MANIFEST_DIR, base("/old/__manifest/tree/b", Some("a"))),
            (MANIFEST_DIR, base("/old/__manifest", Some("a"))),
            (MANIFEST_DIR, base("/old/__manifest/tree/a", None)),
            // Another dataset, one whose name ends the same way, and a file directory.
            (MANIFEST_DIR, base("s3://key:secret@bucket/other", None)),
            (MANIFEST_DIR, base("/old/root/x__manifest", None)),
            (MANIFEST_DIR, data_only),
            // Names that no branch can have, each with the path it would select.
            (MANIFEST_DIR, base("/old/__manifest", Some(""))),
            (
                MANIFEST_DIR,
                base("/old/__manifest/tree/foo.lock", Some("foo.lock")),
            ),
            (
                MANIFEST_DIR,
                base("/old/__manifest/tree/../a", Some("../a")),
            ),
            // Omnigraph never branches a table, not even from the table itself.
            (table, base("/old/root/nodes-01J", None)),
            (table, base("/old/root/__manifest", None)),
        ] {
            let dir_path = tempfile::tempdir().unwrap();
            let case = format!("{dir}: {refused:?}");
            let recorded = refused.path.clone();
            let stored = with_base(dir_path.path(), dir, refused).await;
            assert!(has_external_bases(&stored), "{case}");
            let uri = stored.uri().to_string();
            let error = crate::error::OmniError::storage(
                follow_opened_root(stored).await.expect_err(&case),
            );
            assert_eq!(
                error.storage_failure().map(|failure| failure.kind),
                Some(crate::error::StorageFailureKind::Permanent),
                "{case}: {error}"
            );
            let message = error.to_string();
            assert!(
                message.contains(&uri)
                    && message.contains("its base 1")
                    && message.contains("Omnigraph refused"),
                "{message}"
            );
            assert!(
                !message.contains(&recorded) && !message.contains("lance"),
                "{message}"
            );
        }
    }

    /// Lance keeps the store it first read a base through. After a move to another
    /// bucket that store reads the old bucket, whatever path the base has by then.
    #[tokio::test]
    async fn a_base_store_opened_before_the_rule_is_not_read_issue_1233() {
        use futures::TryStreamExt;
        use object_store::ObjectStoreExt;

        let run = ulid::Ulid::new().to_string().to_lowercase();
        // The authorities of `shared-memory://` are separate stores, as buckets are.
        let original = format!("shared-memory://original-{run}/root/{MANIFEST_DIR}");
        let copy = format!("shared-memory://copy-{run}/root/{MANIFEST_DIR}");
        let mut main = fresh_dataset(&original).await;
        let version = main.version().version;
        main.create_branch("feature", version, None).await.unwrap();
        let (from, root) = lance::io::ObjectStore::from_uri(&original).await.unwrap();
        let (to, _) = lance::io::ObjectStore::from_uri(&copy).await.unwrap();
        let objects: Vec<_> = from.read_dir_all(&root, None).try_collect().await.unwrap();
        for object in objects {
            let stored = from.inner.get(&object.location).await.unwrap();
            to.put(&object.location, &stored.bytes().await.unwrap())
                .await
                .unwrap();
            from.inner.delete(&object.location).await.unwrap();
        }

        // forbidden-api-allow: test-only stock open, whose base store is the old bucket's
        let stale = lance::dataset::builder::DatasetBuilder::from_uri(&copy)
            .with_branch("feature", None)
            .load()
            .await
            .unwrap();
        let (id, base) = stale.manifest.base_paths.iter().next().unwrap();
        assert_eq!(base.path, original);
        stale.object_store(Some(*id)).await.unwrap();
        stale
            .scan()
            .try_into_batch()
            .await
            .expect_err("Lance reads the emptied bucket");

        let rebound = follow_opened_root(stale).await.unwrap();
        assert_eq!(rebound.scan().try_into_batch().await.unwrap().num_rows(), 2);
    }
}
