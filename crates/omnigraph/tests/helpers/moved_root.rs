//! A graph root copied whole to another location, on any backend (the relocated roots
//! RFC, #1233).

use std::collections::BTreeMap;

use futures::TryStreamExt;
use object_store::path::Path;
use omnigraph::db::{CleanupPolicyOptions, GraphFingerprint, OptimizeRequest};

use super::*;

/// The size of every object under `uri`, by its path in that root.
pub async fn root_objects(uri: &str) -> BTreeMap<String, u64> {
    let (store, root) = lance::io::ObjectStore::from_uri(uri).await.unwrap();
    let objects = store.read_dir_all(&root, None).try_collect::<Vec<_>>();
    let relative = |path: &Path| Path::from_iter(path.prefix_match(&root).unwrap());
    objects
        .await
        .unwrap_or_default()
        .iter()
        .map(|object| (relative(&object.location).to_string(), object.size))
        .collect()
}

/// Copy every object of the root `from` into the root `to`.
pub async fn copy_root(from: &str, to: &str) {
    let (source, from) = lance::io::ObjectStore::from_uri(from).await.unwrap();
    let (target, to) = lance::io::ObjectStore::from_uri(to).await.unwrap();
    let objects = source.read_dir_all(&from, None).try_collect::<Vec<_>>();
    for object in objects.await.unwrap() {
        let key = object.location.prefix_match(&from).unwrap();
        let key = to.parts().chain(key).collect();
        let bytes = source.read_one_all(&object.location).await.unwrap();
        target.put(&key, &bytes).await.unwrap();
    }
}

/// Delete every object of the root `uri`.
pub async fn empty_root(uri: &str) {
    let (store, root) = lance::io::ObjectStore::from_uri(uri).await.unwrap();
    store.remove_dir_all(root).await.unwrap();
    assert!(root_objects(uri).await.is_empty(), "{uri}");
}

pub async fn insert_person_on(db: &Session, branch: &str, name: &str) {
    let person = mixed_params(&[("$name", name)], &[("$age", 30)]);
    mutate_branch(db, branch, MUTATION_QUERIES, "insert_person", &person)
        .await
        .unwrap_or_else(|error| panic!("{branch}: {error}"));
}

/// The `Person` rows and the whole content of `target`, read by a new process's handle.
async fn read_cold(uri: &str, target: &ReadTarget) -> (usize, GraphFingerprint) {
    let db = Omnigraph::open(uri).await.unwrap();
    let snapshot = db.snapshot_of(target.clone()).await.unwrap();
    let people = snapshot.open_dataset("node:Person").await.unwrap();
    let rows = people.count_rows(None).await.unwrap();
    (rows, db.fingerprint(target.clone()).await.unwrap())
}

async fn clean(uri: &str) {
    let db = Omnigraph::open(uri).await.unwrap();
    let keep_one = CleanupPolicyOptions {
        keep_versions: Some(1),
        older_than: None,
    };
    let rows = db.cleanup_as(keep_one, None).await.unwrap();
    assert!(rows.iter().all(|row| row.error.is_none()), "{rows:?}");
}

/// Build a graph at `source`, copy its root to `copy`, and check that the copy is whole:
/// first beside the original, which it must not change, then without it.
pub async fn assert_a_moved_graph_is_whole(source: &str, copy: &str) {
    // `Unused` is never written, so its version is known by its content alone.
    let schema = format!("{TEST_SCHEMA}\nnode Unused {{ name: String @key }}\n");
    let db = init_and_load_at(source, &schema).await;
    // Every row a branch of `main` has read so far is in `main`'s files.
    db.branch_create("unwritten").await.unwrap();
    db.branch_create("written").await.unwrap();
    insert_person_on(&db, "written", "Eve").await;
    let tagged = db.resolve_snapshot("written").await.unwrap();
    let manifest_uri = format!("{source}/__manifest");
    let native = graph_native_ref(source, "written").await;
    let head = open_dataset_head(&manifest_uri, Some("written")).await;
    let version = (native.as_str(), head.version().version);
    head.tags().create("keep", version).await.unwrap();
    insert_person_on(&db, "written", "Fay").await;
    // The files of these two are in another branch, for one of them a deleted one. A `/`
    // in a name is a directory.
    let written = ReadTarget::branch("written");
    db.branch_create_from(written, "team/child").await.unwrap();
    db.branch_create("parent").await.unwrap();
    insert_person_on(&db, "parent", "Pat").await;
    let parent = ReadTarget::branch("parent");
    db.branch_create_from(parent, "orphan").await.unwrap();
    db.branch_delete("parent").await.unwrap();
    insert_person_on(&db, "main", "Mia").await;
    drop(db);

    let branches = [
        ("main", 5),
        ("unwritten", 4),
        ("written", 6),
        ("team/child", 6),
        ("orphan", 5),
    ];
    let mut targets: Vec<_> = branches
        .iter()
        .map(|(name, rows)| (ReadTarget::branch(*name), *rows))
        .collect();
    targets.push((ReadTarget::snapshot(tagged), 5));
    let mut reads = Vec::new();
    for (target, rows) in targets {
        let read = read_cold(source, &target).await;
        assert_eq!(read.0, rows, "{target:?}");
        reads.push((target, read));
    }
    let same = async |uri: &str| {
        for (target, read) in &reads {
            assert_eq!(&read_cold(uri, target).await, read, "{target:?} at {uri}");
        }
    };

    copy_root(source, copy).await;
    let original = root_objects(source).await;
    assert_eq!(root_objects(copy).await, original);
    same(copy).await;
    clean(copy).await;
    assert!(root_objects(copy).await.len() < original.len());
    assert_eq!(root_objects(source).await, original);

    empty_root(source).await;
    same(copy).await;
    let db = session(Omnigraph::open(copy).await.unwrap());
    for (name, _) in branches {
        let external = db.manifest_has_external_base_paths(Some(name)).await;
        assert!(!external.unwrap(), "{name}");
    }
    for name in ["unwritten", "team/child", "orphan"] {
        insert_person_on(&db, name, &format!("New-{name}")).await;
    }
    let child = ReadTarget::branch("team/child");
    db.branch_create_from(child, "grandchild").await.unwrap();
    db.branch_merge("orphan", "main").await.unwrap();
    db.optimize_as(None, OptimizeRequest::default())
        .await
        .unwrap();
    drop(db);
    clean(copy).await;
    for (name, rows) in [
        ("main", 7),
        ("unwritten", 5),
        ("written", 6),
        ("team/child", 7),
        ("orphan", 6),
        ("grandchild", 7),
    ] {
        let read = read_cold(copy, &ReadTarget::branch(name)).await;
        assert_eq!(read.0, rows, "{name}");
    }
    let (tagged, read) = reads.last().unwrap();
    assert_eq!(&read_cold(copy, tagged).await, read);
    let left = root_objects(source).await;
    assert!(left.is_empty(), "written at the old root: {left:?}");
}
