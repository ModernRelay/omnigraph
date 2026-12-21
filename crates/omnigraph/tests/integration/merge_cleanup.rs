//! Merge inputs remain usable across aggressive detached-version cleanup.

use crate::helpers;

use omnigraph::Session;
use omnigraph::db::{CleanupPolicyOptions, MergeOutcome, Omnigraph, ReadTarget, SnapshotId};
use omnigraph::error::OmniError;
use omnigraph::loader::LoadMode;

use crate::helpers::collector::keep_one;

async fn set_age(db: &Session, branch: &str, name: &str, age: i32) {
    db.load(
        branch,
        &format!(r#"{{"type":"Person","data":{{"name":"{name}","age":{age}}}}}"#),
        LoadMode::Replace,
    )
    .await
    .unwrap();
}

/// The previous merge's source head is the next merge's base even after
/// both branches advance. Keeping only heads and initial forks loses it.
#[tokio::test]
async fn repeated_merge_keeps_its_selected_base_through_cleanup() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(
        Omnigraph::init(uri, "node Person {\n    name: String @key\n    age: I32\n}")
            .await
            .unwrap(),
    );
    set_age(&db, "main", "p", 0).await;
    set_age(&db, "main", "q", 0).await;
    db.branch_create("source").await.unwrap();
    db.branch_create("target").await.unwrap();
    for age in 1..=3 {
        set_age(&db, "source", "p", age).await;
        set_age(&db, "target", "q", age).await;
        let rows = db.cleanup_as(keep_one(), None).await.unwrap();
        assert!(rows.iter().all(|row| row.error.is_none()), "{rows:?}");
        let reopened = helpers::session(Omnigraph::open(uri).await.unwrap());
        assert_eq!(
            reopened
                .branch_merge("source", "target")
                .await
                .unwrap()
                .outcome,
            MergeOutcome::Merged,
        );
        let snapshot = helpers::snapshot_branch(&reopened, "target").await.unwrap();
        let person = snapshot.open_dataset("node:Person").await.unwrap();
        assert_eq!(person.count_rows(None).await.unwrap(), 2);
        assert_eq!(
            person
                .count_rows(Some(format!("age = {age}")))
                .await
                .unwrap(),
            2,
            "merge {age} must retain changes from both branches",
        );
    }

    // The previous merge protects the exact source it imported below the
    // floor. A missing manifest for that base is damage, even after cleanup.
    let base_pin = helpers::pinned_version(&db, "source", "node:Person").await;
    set_age(&db, "source", "p", 4).await;
    set_age(&db, "target", "q", 4).await;
    let rows = db.cleanup_as(keep_one(), None).await.unwrap();
    assert!(rows.iter().all(|row| row.error.is_none()), "{rows:?}");
    let table = helpers::collector::table_uri(&db, "Person").await;
    std::fs::remove_file(
        std::path::Path::new(&table).join(format!("_versions/d{base_pin}.manifest")),
    )
    .unwrap();
    let reopened = helpers::session(Omnigraph::open(uri).await.unwrap());
    let head = reopened
        .list_commits(Some("target"))
        .await
        .unwrap()
        .remove(0);
    for result in [
        reopened.branch_merge_dry_run("source", "target").await,
        reopened.branch_merge("source", "target").await,
    ] {
        let error = result.unwrap_err().into_completion_evidence().0;
        assert!(
            !matches!(
                error,
                OmniError::SnapshotReleased { .. } | OmniError::HistoricalVersionReclaimed { .. }
            ),
            "{error:?}"
        );
        assert!(
            error.to_string().contains(&base_pin.to_string()),
            "{error:?}"
        );
    }
    assert_eq!(
        reopened.list_commits(Some("target")).await.unwrap()[0],
        head
    );
}

/// A fork and a fast-forward retain their common base on its original
/// incarnation across cleanup, restart and reuse of the owner's name.
#[tokio::test]
async fn imported_merge_base_survives_owner_retirement_and_recreation() {
    for (source_parent, recreate) in [("main", false), ("main", true), ("carrier", true)] {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = helpers::session(
            Omnigraph::init(uri, "node Person {\n    name: String @key\n    age: I32\n}")
                .await
                .unwrap(),
        );
        set_age(&db, "main", "p", 0).await;
        set_age(&db, "main", "q", 0).await;
        db.branch_create("carrier").await.unwrap();
        set_age(&db, "carrier", "p", 1).await;
        let original = db.list_commits(Some("carrier")).await.unwrap().remove(0);
        db.branch_create_from(source_parent, "source")
            .await
            .unwrap();
        db.branch_create("target").await.unwrap();
        if source_parent == "main" {
            assert_eq!(
                db.branch_merge("carrier", "source").await.unwrap().outcome,
                MergeOutcome::FastForward,
            );
        }
        assert_eq!(
            db.branch_merge("carrier", "target").await.unwrap().outcome,
            MergeOutcome::FastForward,
        );
        set_age(&db, "source", "p", 2).await;
        set_age(&db, "target", "q", 2).await;
        set_age(&db, "carrier", "p", 3).await;
        db.branch_delete("carrier").await.unwrap();
        if recreate {
            db.branch_create("carrier").await.unwrap();
            set_age(&db, "carrier", "p", 99).await;
        }
        db.branch_create("zz-unrelated").await.unwrap();
        db.branch_delete("zz-unrelated").await.unwrap();
        let retired_trees = dir.path().join("__manifest/tree");
        let unrelated = std::fs::read_dir(&retired_trees)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| {
                path.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("zz-unrelated.")
            })
            .expect("unrelated retirement archive exists before cleanup");
        let rows = db.cleanup_as(keep_one(), None).await.unwrap();
        assert!(rows.iter().all(|row| row.error.is_none()), "{rows:?}");
        assert!(
            !unrelated.exists(),
            "examining an unrelated archive must not retain it as a lineage provider"
        );
        drop(db);
        let reopened = helpers::session(Omnigraph::open(uri).await.unwrap());
        assert_eq!(
            reopened
                .merge_base("source", "target")
                .await
                .unwrap()
                .merge_base,
            original,
            "the common base still belongs to the original carrier"
        );
        assert_eq!(
            reopened
                .branch_merge("source", "target")
                .await
                .unwrap()
                .outcome,
            MergeOutcome::Merged,
            "retired merge-base owner, replacement present={recreate}",
        );
        let snapshot = helpers::snapshot_branch(&reopened, "target").await.unwrap();
        let person = snapshot.open_dataset("node:Person").await.unwrap();
        assert_eq!(person.count_rows(None).await.unwrap(), 2);
        assert_eq!(
            person
                .count_rows(Some("age = 2".to_string()))
                .await
                .unwrap(),
            2
        );
        if recreate {
            let replacement = helpers::snapshot_branch(&reopened, "carrier")
                .await
                .unwrap();
            let person = replacement.open_dataset("node:Person").await.unwrap();
            assert_eq!(person.count_rows(None).await.unwrap(), 2);
            assert_eq!(
                person
                    .count_rows(Some("name = 'p' AND age = 99".to_string()))
                    .await
                    .unwrap(),
                1,
                "merging the child must preserve the replacement's independent write"
            );
        }
    }
}

/// A historical fork can select an earlier merge base that was already released.
/// Keep the fork live through the next sweep to prove both decisions persist.
#[tokio::test]
async fn a_retained_fork_cannot_restore_a_released_merge_base_issue_1589() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(
        Omnigraph::init(uri, "node Person {\n    name: String @key\n    age: I32\n}")
            .await
            .unwrap(),
    );
    let db = helpers::with_setting(&db, "history_release_bytes", "1024");
    set_age(&db, "main", "p", 0).await;
    set_age(&db, "main", "q", 0).await;
    db.branch_create("feature").await.unwrap();
    set_age(&db, "feature", "q", 1).await;
    set_age(&db, "main", "p", 1).await;
    let released = db.list_commits(Some("main")).await.unwrap().remove(0);
    let first = db
        .branch_merge("main", "feature")
        .await
        .unwrap()
        .commit
        .unwrap();
    set_age(&db, "main", "p", 2).await;
    db.branch_merge("main", "feature").await.unwrap();
    set_age(&db, "main", "p", 3).await;

    let keep_two = CleanupPolicyOptions {
        keep_versions: Some(2),
        older_than: None,
    };
    let rows = db.cleanup_as(keep_two.clone(), None).await.unwrap();
    assert!(rows.iter().all(|row| row.error.is_none()), "{rows:?}");
    let fork = db
        .branch_create_from(
            ReadTarget::snapshot(SnapshotId::new(&first.graph_commit_id)),
            "fork",
        )
        .await
        .unwrap();
    assert_eq!(fork.from_commit_id, first.graph_commit_id);
    assert_eq!(
        db.merge_base("main", "fork")
            .await
            .unwrap()
            .merge_base
            .graph_commit_id,
        released.graph_commit_id,
    );

    let reopened = helpers::session(Omnigraph::open(uri).await.unwrap());
    let reopened = helpers::with_setting(&reopened, "history_release_bytes", "1024");
    for age in 1..=5 {
        set_age(&reopened, "main", "other", age).await;
    }
    let block = omnigraph_core::graph_commit_id::parse_history_block_id(&released.graph_commit_id)
        .unwrap()
        .unwrap()
        .block;
    let archived = dir
        .path()
        .join("__history")
        .join("blocks")
        .join(block.to_string());
    assert!(
        archived.is_dir(),
        "the selected base must have reached immutable history"
    );

    for result in [
        reopened.branch_merge_dry_run("main", "fork").await,
        reopened.branch_merge("main", "fork").await,
    ] {
        let error = result.unwrap_err().into_completion_evidence().0;
        assert!(
            matches!(&error, OmniError::SnapshotReleased { graph_commit_id }
            if *graph_commit_id == released.graph_commit_id),
            "{error:?}"
        );
    }
    assert_eq!(
        reopened.list_commits(Some("fork")).await.unwrap()[0].graph_commit_id,
        first.graph_commit_id
    );
    let rows = reopened.cleanup_as(keep_two, None).await.unwrap();
    assert!(rows.iter().all(|row| row.error.is_none()), "{rows:?}");
    assert!(
        rows.iter().any(|row| row.old_versions_removed > 0),
        "{rows:?}"
    );
}
