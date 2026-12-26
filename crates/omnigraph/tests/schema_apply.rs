#![recursion_limit = "512"]

mod helpers;

#[path = "../../omnigraph-formats/tests/specimen/mod.rs"]
mod specimen;

use base64::Engine;
use lance::index::DatasetIndexExt;
use std::collections::HashMap;
#[cfg(feature = "failpoints")]
use std::sync::Arc;

use omnigraph::db::{
    MergeOutcome, Omnigraph, PreparedSchemaApply, PreparedSchemaSettlement, ReadTarget,
    SchemaApplyReconciliation, SchemaApplySettlement, SchemaNonPublicationProof,
};
use omnigraph::error::{ManifestErrorKind, OmniError};
use omnigraph::loader::LoadMode;
use omnigraph::{BlobContent, ExternalBlobBase, ExternalBlobExecutionScope, ExternalBlobPolicy};
use omnigraph_compiler::schema::analysis::AnalyzerProfile;
use omnigraph_compiler::schema::ast::Cardinality;
use omnigraph_compiler::{SchemaMigrationStep, SchemaTypeKind};
use omnigraph_core::graph_commit_id::intent_nonce;
use omnigraph_formats::cluster::{prepared_schema_apply, prepared_schema_settlement};
use sha2::{Digest, Sha256};

use helpers::*;

#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn warmed_wildcard_rechecks_members_after_schema_apply_issue_659() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let source = r#"query neighbor_since() {
        match { $p: Person, $f: Person, $p $e:* $f, $p.name = "Alice" }
        return { $f.name, $e.since }
    }"#;
    assert_eq!(
        query_main(&db, source, "neighbor_since", &params(&[]))
            .await
            .unwrap()
            .num_rows(),
        2
    );
    let owner = Omnigraph::open(dir.path().to_str().unwrap()).await.unwrap();
    owner
        .apply_schema(&format!("{TEST_SCHEMA}\nedge Likes: Person -> Person\n"))
        .await
        .unwrap();
    let error = query_main(&db, source, "neighbor_since", &params(&[]))
        .await
        .expect_err("new member lacks the property");
    let message = error.to_string();
    assert!(
        message.contains("since")
            && message.contains("every selected edge")
            && message.contains("Likes"),
        "{message}"
    );
}

async fn assert_exact_id_primary_key(db: &Omnigraph, table_key: &str) {
    let snapshot = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
    let dataset = snapshot.open_dataset(table_key).await.unwrap();
    let primary_key = dataset
        .schema()
        .unenforced_primary_key()
        .iter()
        .map(|field| field.name.clone())
        .collect::<Vec<_>>();
    assert_eq!(
        primary_key,
        ["__id"],
        "schema apply must preserve exactly `__id` as the Lance unenforced primary key for {table_key}"
    );
}

#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn plan_schema_reports_supported_additive_change() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = Omnigraph::init(uri, TEST_SCHEMA).await.unwrap();

    let desired = TEST_SCHEMA.replace(
        "    age: I32?\n}",
        "    age: I32?\n    nickname: String?\n}",
    );

    let plan = db.plan_schema(&desired).await.unwrap();
    assert!(plan.supported);
    assert!(plan.steps.iter().any(|step| matches!(
        step,
        SchemaMigrationStep::AddProperty {
            type_kind: SchemaTypeKind::Node,
            type_name,
            property_name,
            ..
        } if type_name == "Person" && property_name == "nickname"
    )));

    let preview = db.preview_schema_apply(&desired).await.unwrap();
    assert_eq!(preview.catalog.node_types.len(), 2);

    let contract = db.schema_contract_digest();
    // The served observational planner uses the accepted in-memory contract;
    // it must neither reopen this root nor wait on a schema gate.
    let parked = dir.path().with_extension("parked");
    std::fs::rename(dir.path(), &parked).unwrap();
    let observed = db.plan_schema_at_contract(&desired, &contract).unwrap();
    std::fs::rename(&parked, dir.path()).unwrap();
    assert_eq!(observed, plan);
    db.apply_schema(&desired).await.unwrap();
    assert!(db.plan_schema_at_contract(&desired, &contract).is_err());
}

#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn apply_schema_interface_evolution_is_identity_only_and_durable() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = Omnigraph::init(uri, TEST_SCHEMA).await.unwrap();
    let mut table_versions_before = db
        .snapshot_of(ReadTarget::branch("main"))
        .await
        .unwrap()
        .datasets()
        .map(|entry| {
            (
                entry.type_key.clone(),
                entry.dataset_path.clone(),
                entry.published_dataset_version,
            )
        })
        .collect::<Vec<_>>();
    table_versions_before.sort();

    let original = checked_fingerprint(&db, "main").await;
    let with_interface = format!("interface Named {{\n    name: String\n}}\n\n{TEST_SCHEMA}");
    let added = db.apply_schema(&with_interface).await.unwrap();
    assert!(added.supported && added.applied);
    let named = checked_fingerprint(&db, "main").await;
    assert_ne!(original.schema_digest, named.schema_digest);
    assert_ne!(original.graph_digest, named.graph_digest);
    assert_eq!(original.types, named.types);
    assert!(added.steps.iter().any(|step| matches!(
        step,
        SchemaMigrationStep::AddType {
            type_kind: SchemaTypeKind::Interface,
            name,
        } if name == "Named"
    )));
    let interface_id = db.catalog().type_id("Named").unwrap();
    let name_property_id = db.catalog().property_id("Named", "name").unwrap();

    let extended_interface =
        format!("interface Named {{\n    name: String\n    alias: String?\n}}\n\n{TEST_SCHEMA}");
    let extended = db.apply_schema(&extended_interface).await.unwrap();
    assert!(extended.supported && extended.applied);
    let aliased = checked_fingerprint(&db, "main").await;
    assert_ne!(named.schema_digest, aliased.schema_digest);
    assert_ne!(named.graph_digest, aliased.graph_digest);
    assert_eq!(named.types, aliased.types);
    assert!(extended.steps.iter().any(|step| matches!(
        step,
        SchemaMigrationStep::AddProperty {
            type_kind: SchemaTypeKind::Interface,
            type_name,
            property_name,
            ..
        } if type_name == "Named" && property_name == "alias"
    )));
    assert_eq!(db.catalog().type_id("Named"), Some(interface_id));
    assert_eq!(
        db.catalog().property_id("Named", "name"),
        Some(name_property_id)
    );
    assert!(db.catalog().property_id("Named", "alias").is_some());

    let mut table_versions_after = db
        .snapshot_of(ReadTarget::branch("main"))
        .await
        .unwrap()
        .datasets()
        .map(|entry| {
            (
                entry.type_key.clone(),
                entry.dataset_path.clone(),
                entry.published_dataset_version,
            )
        })
        .collect::<Vec<_>>();
    table_versions_after.sort();
    assert_eq!(table_versions_after, table_versions_before);

    let contract_row = omnigraph_catalog::ManifestCoordinator::open(uri)
        .await
        .unwrap()
        .read_schema_contract()
        .await
        .expect("the apply's publish replaced the schema_contract row");
    let accepted_ir = db.catalog().bound_schema_ir().unwrap().clone();
    assert_eq!(
        contract_row.head.schema_ir_hash,
        omnigraph_compiler::schema_ir_hash(&accepted_ir).unwrap()
    );
    assert_eq!(contract_row.source, extended_interface);
    assert_eq!(
        contract_row.ir,
        omnigraph_compiler::schema_ir_pretty_json(&accepted_ir).unwrap()
    );

    drop(db);
    let reopened = Omnigraph::open(uri).await.unwrap();
    assert_eq!(reopened.catalog().type_id("Named"), Some(interface_id));
    assert_eq!(
        reopened.catalog().property_id("Named", "name"),
        Some(name_property_id)
    );
    assert!(reopened.catalog().property_id("Named", "alias").is_some());
}

#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn long_lived_handle_uses_the_schema_catalog_bound_to_its_write_token() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let schema_owner = Omnigraph::init(uri, TEST_SCHEMA).await.unwrap();
    // Open before the migration: this handle's process-local ArcSwap catalog is
    // intentionally stale after `schema_owner` completes the apply.
    let stale_handle = helpers::session(Omnigraph::open(uri).await.unwrap());

    let desired = format!(
        "{}\nnode Project {{\n    name: String @key\n}}\n",
        TEST_SCHEMA.replace(
            "    age: I32?\n}",
            "    age: I32?\n    nickname: String?\n}",
        )
    );
    schema_owner.apply_schema(&desired).await.unwrap();
    let reopened_after_apply = Omnigraph::open(uri).await.unwrap();
    assert_eq!(reopened_after_apply.catalog().node_types.len(), 3);
    // The same apply exercises both physical schema shapes: Person is rebuilt
    // through a staged overwrite for the added property, while Project is a
    // newly created table incarnation. Neither may drop the immutable v6 PK.
    assert_exact_id_primary_key(&schema_owner, "node:Person").await;
    assert_exact_id_primary_key(&schema_owner, "node:Project").await;
    assert_stable_property_markers(&schema_owner, "node:Person").await;
    assert_stable_property_markers(&schema_owner, "node:Project").await;

    let projects = stale_handle
        .query(
            ReadTarget::branch("main"),
            "query projects() { match { $p: Project } return { $p.name } }",
            "projects",
            &params(&[]),
        )
        .await
        .expect("read capture must refresh the manifest before joining the promoted SchemaIR");
    assert_eq!(projects.num_rows(), 0);

    let mutation = r#"
query insert_with_nickname($name: String, $age: I32, $nickname: String) {
    replace Person { name: $name, age: $age, nickname: $nickname }
}
"#;
    let inserted = stale_handle
        .mutate(
            "main",
            mutation,
            "insert_with_nickname",
            &mixed_params(
                &[("$name", "mutated-after-schema"), ("$nickname", "fresh")],
                &[("$age", 31)],
            ),
        )
        .await
        .expect("mutation must typecheck and build its batch with the token-bound catalog");
    assert_eq!(inserted.affected_nodes, 1);

    let loaded = stale_handle
        .load(
            "main",
            r#"{"type":"Person","data":{"name":"loaded-after-schema","age":32,"nickname":"fresh"}}"#,
            LoadMode::Replace,
        )
        .await
        .expect("load parsing and validation must use the same token-bound catalog");
    assert_eq!(loaded.nodes_loaded.get("Person"), Some(&1));
    assert_eq!(count_rows(&stale_handle, "node:Person").await, 2);

    // The same stale handle must bind branch-merge planning and conservative
    // branch-control table gates to the accepted contract captured under the
    // schema gate. The warm handle catalog predates Project; consulting it here
    // would fail with `unknown node type` (or omit Project's control queue).
    stale_handle.branch_create("source").await.unwrap();
    stale_handle.branch_create("target").await.unwrap();
    let project_mutation = r#"
query insert_project($name: String) {
    replace Project { name: $name }
}
"#;
    stale_handle
        .mutate(
            "source",
            project_mutation,
            "insert_project",
            &params(&[("$name", "fresh-catalog-project")]),
        )
        .await
        .expect("source write must use the token-bound post-apply catalog");
    let project_uri = helpers::collector::table_uri(&stale_handle, "Project").await;
    let project_published = |snapshot: omnigraph::db::Snapshot| {
        snapshot
            .dataset("node:Project")
            .unwrap()
            .published_dataset_version
    };
    let project_before_indices = project_published(
        stale_handle
            .snapshot_of(ReadTarget::branch("source"))
            .await
            .unwrap(),
    );
    let detached_before_indices = helpers::collector::detached_versions(&project_uri).await;
    stale_handle
        .ensure_indices_on_as("source", None)
        .await
        .expect("index planning must use the same token-bound post-apply catalog");
    let project_after_indices = project_published(
        stale_handle
            .snapshot_of(ReadTarget::branch("source"))
            .await
            .unwrap(),
    );
    let detached_after_indices = helpers::collector::detached_versions(&project_uri).await;
    assert!(
        project_after_indices > project_before_indices
            || detached_after_indices != detached_before_indices,
        "the stale handle must discover and build Project's declared key index, publishing a higher pin and a new detached commit on the inherited location: {project_before_indices} -> {project_after_indices}, {detached_before_indices:?} -> {detached_after_indices:?}"
    );
    assert_eq!(
        stale_handle
            .branch_merge("source", "target")
            .await
            .expect("merge planning must use the schema-gated post-apply catalog")
            .outcome,
        MergeOutcome::FastForward
    );
    assert_eq!(
        count_rows_branch(&stale_handle, "target", "node:Project").await,
        1
    );
}

/// Native branch controls must enumerate their conservative table envelope
/// from the accepted catalog captured under the schema gate, not a long-lived
/// handle's pre-apply ArcSwap. Park delete after that envelope is held and prove
/// a legacy Project-only index reconciler cannot cross its table queue.
#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial]
async fn stale_handle_branch_delete_gates_tables_added_by_schema_apply() {
    use omnigraph::seams::catalog;

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let schema_owner = helpers::session(Omnigraph::init(uri, TEST_SCHEMA).await.unwrap());
    let stale_control = Arc::new(Omnigraph::open(uri).await.unwrap());
    let desired = format!("{TEST_SCHEMA}\nnode Project {{\n    name: String @key\n}}\n");
    schema_owner.apply_schema(&desired).await.unwrap();
    schema_owner.branch_create("target").await.unwrap();
    schema_owner
        .load(
            "target",
            r#"{"type":"Project","data":{"name":"pending-index"}}"#,
            LoadMode::Replace,
        )
        .await
        .unwrap();
    let index_reconciler = Arc::new(Omnigraph::open(uri).await.unwrap());

    let delete_rv =
        helpers::failpoint::Rendezvous::park_first(&catalog::BRANCH_DELETE_POST_TABLE_GATES);
    let delete_handle = Arc::clone(&stale_control);
    let delete_task = tokio::spawn(async move { delete_handle.branch_delete("target").await });
    delete_rv.wait_until_reached().await;

    let index_handle = Arc::clone(&index_reconciler);
    let mut index_task =
        tokio::spawn(async move { index_handle.ensure_indices_on_as("target", None).await });
    let index_blocked =
        tokio::time::timeout(std::time::Duration::from_millis(250), &mut index_task)
            .await
            .is_err();
    delete_rv.release();
    assert!(
        index_blocked,
        "stale control catalog omitted the newly-added Project table gate"
    );
    delete_task.await.unwrap().unwrap();

    if tokio::time::timeout(std::time::Duration::from_secs(10), &mut index_task)
        .await
        .is_err()
    {
        index_task.abort();
        let _ = index_task.await;
        panic!("index reconciler did not finish after branch delete released its table gate");
    }
}

#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial]
async fn mutation_waits_for_mid_apply_schema_gate_then_reprepares() {
    use omnigraph::seams::catalog;

    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(init_and_load(&dir).await);
    let desired = TEST_SCHEMA.replace(
        "    age: I32?\n}",
        "    age: I32?\n    nickname: String?\n}",
    );

    // First park the mutation after all validation/staging but before it enters
    // the schema→branch→table effect gates. This fixes the otherwise tiny race
    // window deterministically.
    let mutation_rv =
        helpers::failpoint::Rendezvous::park_first(&catalog::MUTATION_POST_STAGE_PRE_EFFECT_GATE);
    let mutation_db = Arc::clone(&db);
    let mutation_task = tokio::spawn(async move {
        mutation_db
            .mutate(
                "main",
                MUTATION_QUERIES,
                "insert_person",
                &mixed_params(&[("$name", "schema-gated")], &[("$age", 33)]),
            )
            .await
    });
    mutation_rv.wait_until_reached().await;

    let schema_rv =
        helpers::failpoint::Rendezvous::park_first(&catalog::SCHEMA_APPLY_POST_LOCK_PRE_EFFECT);
    let schema_db = Arc::clone(&db);
    let schema_task = tokio::spawn(async move { schema_db.apply_schema(&desired).await });
    schema_rv.wait_until_reached().await;

    mutation_rv.release();
    // Give the already-runnable mutation repeated scheduler turns. It must stay
    // pending on the schema gate — its SHARED permit parks behind the apply's
    // held EXCLUSIVE permit (RFC 2026-09-18-shared-schema-gate); completing
    // here means it either advanced under an in-flight migration or returned
    // a spurious post-prepare failure.
    for _ in 0..128 {
        tokio::task::yield_now().await;
        if mutation_task.is_finished() {
            break;
        }
    }
    assert!(
        !mutation_task.is_finished(),
        "mutation must remain behind the schema-control gate while apply is in flight",
    );

    schema_rv.release();
    schema_task.await.unwrap().unwrap();
    let result = mutation_task
        .await
        .unwrap()
        .expect("insert-only mutation must reprepare under the promoted schema");
    assert_eq!(result.affected_nodes, 1);
    assert_eq!(count_rows(&db, "node:Person").await, 5);
}

/// A writer holds its shared schema permit through publication.
#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial]
async fn parked_writer_blocks_schema_apply() {
    use omnigraph::seams::catalog;

    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(init_and_load(&dir).await);
    let desired = TEST_SCHEMA.replace("    age: I32?\n}", "    age: I32?\n    motto: String?\n}");

    let in_envelope =
        helpers::failpoint::Rendezvous::park_first(&catalog::MUTATION_POST_FINALIZE_PRE_PUBLISHER);
    let writer_db = Arc::clone(&db);
    let writer = tokio::spawn(async move {
        writer_db
            .mutate(
                "main",
                MUTATION_QUERIES,
                "insert_person",
                &mixed_params(&[("$name", "gate-holder")], &[("$age", 27)]),
            )
            .await
    });
    in_envelope.wait_until_reached().await;

    let post_gate =
        helpers::failpoint::Rendezvous::park_first(&catalog::SCHEMA_APPLY_POST_LOCK_PRE_EFFECT);
    let queued = helpers::failpoint::Rendezvous::park_first(&catalog::SCHEMA_GATE_EXCLUSIVE_QUEUED);
    let schema_db = Arc::clone(&db);
    let schema_task = tokio::spawn(async move { schema_db.apply_schema(&desired).await });
    queued.wait_until_reached().await;
    assert!(
        !post_gate.reached(),
        "schema apply must wait behind a writer's held shared schema permit; it \
         crossed its effect gate while the writer was parked",
    );
    assert!(!schema_task.is_finished());
    queued.release();

    in_envelope.release();
    writer
        .await
        .unwrap()
        .expect("the parked writer must publish after release");
    post_gate.wait_until_reached().await;
    post_gate.release();
    schema_task
        .await
        .unwrap()
        .expect("schema apply must complete once the writer's envelope releases");
    assert_eq!(count_rows(&db, "node:Person").await, 5);
}

/// Issue 643, schema-apply boundary, and the merge's tripwire (the writer's
/// is `parked_writer_blocks_schema_apply`): a merge parked before its
/// manifest commit holds its SHARED schema permit, so a schema apply waits at
/// the exclusive side. Past the gate the apply refuses at once, because the
/// merge's source branch exists, so an apply that returns while the merge is
/// parked means the merge let its permit go early. After the merge publishes,
/// the apply refuses and the merge's result is intact.
#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial]
async fn parked_merge_blocks_schema_apply_issue_643() {
    use omnigraph::seams::catalog;

    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    db.branch_create("s").await.unwrap();
    for (branch, name, age) in [("s", "On-s", 61), ("main", "On-main", 62)] {
        db.mutate(
            branch,
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", name)], &[("$age", age)]),
        )
        .await
        .unwrap();
    }
    let db = Arc::new(db);
    let desired = TEST_SCHEMA.replace("    age: I32?\n}", "    age: I32?\n    motto: String?\n}");

    let parked = helpers::failpoint::Rendezvous::park_first(
        &catalog::BRANCH_MERGE_POST_PHASE_B_PRE_MANIFEST_COMMIT,
    );
    let merge_db = Arc::clone(&db);
    let merge = tokio::spawn(async move { merge_db.branch_merge("s", "main").await });
    parked.wait_until_reached().await;

    let schema_db = Arc::clone(&db);
    let mut schema_task = tokio::spawn(async move { schema_db.apply_schema(&desired).await });
    assert!(
        tokio::time::timeout(std::time::Duration::from_secs(1), &mut schema_task)
            .await
            .is_err(),
        "schema apply must wait behind a merge's held shared schema permit; it \
         answered while the merge was parked",
    );

    parked.release();
    assert_eq!(
        merge
            .await
            .unwrap()
            .expect("the merge must publish after release")
            .outcome,
        omnigraph::db::MergeOutcome::Merged
    );
    let refusal = schema_task
        .await
        .unwrap()
        .expect_err("schema apply refuses while the merge's source branch exists");
    assert!(
        refusal
            .to_string()
            .contains("schema apply requires a graph with only main"),
        "{refusal}"
    );
    assert_eq!(count_rows(&db, "node:Person").await, 6);
}

/// Read-only opens hold the schema gate through coherent catalog capture.
#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial]
async fn read_only_open_holds_schema_gate_through_catalog_capture() {
    use omnigraph::seams::catalog;

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let owner = Arc::new(init_and_load(&dir).await);
    let original_contract = owner.schema_contract_digest();
    let desired = TEST_SCHEMA.replace(
        "    age: I32?\n}",
        "    age: I32?\n    nickname: String?\n}",
    );

    let open_rv =
        helpers::failpoint::Rendezvous::park_first(&catalog::OPEN_BEFORE_SCHEMA_CONTRACT_READ);
    let open_uri = uri.clone();
    let open_task = tokio::spawn(async move { Omnigraph::open_read_only(&open_uri).await });
    open_rv.wait_until_reached().await;

    let apply_rv =
        helpers::failpoint::Rendezvous::park_first(&catalog::SCHEMA_APPLY_POST_LOCK_PRE_EFFECT);
    let apply_owner = Arc::clone(&owner);
    let apply_task = tokio::spawn(async move { apply_owner.apply_schema(&desired).await });
    assert!(
        tokio::time::timeout(
            std::time::Duration::from_millis(200),
            apply_rv.wait_until_reached(),
        )
        .await
        .is_err(),
        "schema apply must remain behind the ReadOnly catalog-capture gate",
    );

    open_rv.release();
    let opened = open_task.await.unwrap().unwrap();
    assert_eq!(opened.schema_contract_digest(), original_contract);
    assert!(
        !opened.catalog().node_types["Person"]
            .properties
            .contains_key("nickname"),
        "the serialized open must publish the complete pre-apply catalog"
    );
    apply_rv.wait_until_reached().await;
    apply_rv.release();
    let applied = apply_task.await.unwrap().unwrap();
    let current = Omnigraph::open_read_only(&uri).await.unwrap();
    assert_eq!(current.schema_contract_digest(), applied.contract);
    assert_ne!(current.schema_contract_digest(), original_contract);
    assert_eq!(
        opened.schema_contract_digest(),
        original_contract,
        "the getter is coherent handle-local evidence, not a hidden refresh"
    );
    assert!(
        current.catalog().node_types["Person"]
            .properties
            .contains_key("nickname"),
        "the next open must publish the complete post-apply catalog"
    );
}

/// Refresh must reacquire the schema gate after sidecar healing and retain it
/// through the ArcSwap publication. Otherwise a concurrent three-file schema
/// promotion can be interleaved with its contract read.
#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial]
async fn refresh_holds_schema_gate_through_catalog_publication() {
    use omnigraph::seams::catalog;

    let dir = tempfile::tempdir().unwrap();
    let owner = Arc::new(init_and_load(&dir).await);
    let stale = Arc::new(Omnigraph::open(dir.path().to_str().unwrap()).await.unwrap());
    let desired = TEST_SCHEMA.replace(
        "    age: I32?\n}",
        "    age: I32?\n    nickname: String?\n}",
    );

    let reload_rv =
        helpers::failpoint::Rendezvous::park_first(&catalog::SCHEMA_RELOAD_BEFORE_CONTRACT_READ);
    let refresh_handle = Arc::clone(&stale);
    let refresh_task = tokio::spawn(async move { refresh_handle.refresh().await });
    reload_rv.wait_until_reached().await;

    let apply_rv =
        helpers::failpoint::Rendezvous::park_first(&catalog::SCHEMA_APPLY_POST_LOCK_PRE_EFFECT);
    let apply_owner = Arc::clone(&owner);
    let apply_task = tokio::spawn(async move { apply_owner.apply_schema(&desired).await });
    assert!(
        tokio::time::timeout(
            std::time::Duration::from_millis(200),
            apply_rv.wait_until_reached(),
        )
        .await
        .is_err(),
        "schema apply must remain behind refresh's catalog-publication gate",
    );

    reload_rv.release();
    refresh_task.await.unwrap().unwrap();
    apply_rv.wait_until_reached().await;
    apply_rv.release();
    apply_task.await.unwrap().unwrap();

    stale.refresh().await.unwrap();
    assert!(
        stale.catalog().node_types["Person"]
            .properties
            .contains_key("nickname"),
        "a post-apply refresh must publish the complete new catalog"
    );
}

#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn plan_schema_on_unrefreshed_handle_plans_against_the_applied_contract() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let schema_owner = Omnigraph::init(uri, TEST_SCHEMA).await.unwrap();
    let stale_handle = Omnigraph::open(uri).await.unwrap();

    let with_nickname = TEST_SCHEMA.replace("age: I32?", "age: I32?\n    nickname: String?");
    schema_owner.apply_schema(&with_nickname).await.unwrap();

    let plan = stale_handle.plan_schema(TEST_SCHEMA).await.unwrap();
    assert!(
        plan.steps.iter().any(|step| matches!(
            step,
            SchemaMigrationStep::DropProperty { type_name, property_name, .. }
                if type_name == "Person" && property_name == "nickname"
        )),
        "an unrefreshed handle plans against the applied contract, so the original schema drops the added property: {:?}",
        plan.steps
    );
    assert!(
        stale_handle
            .plan_schema(&with_nickname)
            .await
            .unwrap()
            .steps
            .is_empty()
    );
}

#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn apply_schema_noop_returns_not_applied() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = init_and_load(&dir).await;
    let before = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
    let before_commits = db.list_commits(None).await.unwrap();
    let before_contract = omnigraph_catalog::ManifestCoordinator::read_schema_contract_at(
        uri,
        None,
        before.graph_manifest_version(),
    )
    .await
    .unwrap();

    let result = db.apply_schema(TEST_SCHEMA).await.unwrap();
    assert!(result.supported);
    assert!(!result.applied);
    assert!(result.steps.is_empty());
    assert!(result.commit.is_none());
    assert_eq!(
        result.contract.source_hash,
        format!("{:x}", Sha256::digest(TEST_SCHEMA.as_bytes()))
    );
    assert_eq!(
        result.contract.schema_ir_hash,
        before_contract.head.schema_ir_hash
    );
    assert_eq!(
        result.graph_manifest_version,
        before.graph_manifest_version()
    );
    assert_eq!(db.list_commits(None).await.unwrap(), before_commits);
    assert_eq!(db.schema_contract_digest(), result.contract);

    // A desired source whose accepted identity is unchanged (a comment, an
    // explicit `l2`, layout) plans no step and publishes nothing: the stored
    // source stays the accepted one, which an older binary re-parses on open.
    // This Rust owner checks publication and table pins, which the
    // query-level logic-test format does not expose.
    for desired in [
        format!("// Deployment source revision\n{TEST_SCHEMA}\n"),
        format!("\n{TEST_SCHEMA}\n\n"),
    ] {
        assert!(db.plan_schema(&desired).await.unwrap().steps.is_empty());
        let unchanged = db.apply_schema(&desired).await.unwrap();
        assert!(unchanged.supported && !unchanged.applied);
        assert!(unchanged.steps.is_empty());
        assert!(unchanged.commit.is_none());
        assert_eq!(unchanged.contract, result.contract);
        assert_eq!(
            unchanged.graph_manifest_version,
            before.graph_manifest_version()
        );
        let after = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
        assert_eq!(
            after.graph_manifest_version(),
            before.graph_manifest_version()
        );
        assert_eq!(db.list_commits(None).await.unwrap(), before_commits);
        let after_contract = omnigraph_catalog::ManifestCoordinator::read_schema_contract_at(
            uri,
            None,
            after.graph_manifest_version(),
        )
        .await
        .unwrap();
        assert_eq!(after_contract.source, before_contract.source);
        assert_eq!(after_contract.head, before_contract.head);
        assert_eq!(db.schema_source().as_str(), TEST_SCHEMA);
        assert_eq!(db.schema_contract_digest(), result.contract);
    }

    let reopened = Omnigraph::open(uri).await.unwrap();
    assert_eq!(reopened.schema_source().as_str(), TEST_SCHEMA);
    assert_eq!(reopened.schema_contract_digest(), result.contract);

    // A source change that does change the accepted identity publishes it.
    let desired = format!("{TEST_SCHEMA}\nnode Spare {{ name: String @key }}\n");
    let changed = reopened.apply_schema(&desired).await.unwrap();
    assert!(changed.supported && changed.applied);
    assert_eq!(
        changed.commit.as_ref().unwrap().parent_commit_id.as_deref(),
        Some(before_commits[0].graph_commit_id.as_str())
    );
    assert_eq!(
        changed.contract.source_hash,
        format!("{:x}", Sha256::digest(desired.as_bytes()))
    );
    assert_eq!(reopened.schema_source().as_str(), desired);
    let repeated = reopened.apply_schema(&desired).await.unwrap();
    assert!(!repeated.applied);
    assert!(repeated.commit.is_none());
    assert_eq!(repeated.contract, changed.contract);
    reopened.branch_create("feature").await.unwrap();
    assert_eq!(
        Omnigraph::open_read_only(uri)
            .await
            .unwrap()
            .schema_contract_digest(),
        changed.contract,
        "reading accepted contract identity does not require a single branch"
    );

    // An explicit `l2` is the omitted distance: the same accepted identity,
    // so the apply publishes nothing and the stored source keeps no
    // `distance` an older binary cannot parse.
    let vectors = tempfile::tempdir().unwrap();
    let vectors_uri = vectors.path().to_str().unwrap();
    let omitted = "node Doc { slug: String @key emb: Vector(2) }\n";
    let db = Omnigraph::init(vectors_uri, omitted).await.unwrap();
    let head = db.list_commits(None).await.unwrap();
    let explicit = omitted.replace("Vector(2)", "Vector(2, distance: l2)");
    let result = db.apply_schema(&explicit).await.unwrap();
    assert!(!result.applied && result.commit.is_none());
    assert_eq!(db.list_commits(None).await.unwrap(), head);
    assert_eq!(
        Omnigraph::open(vectors_uri)
            .await
            .unwrap()
            .schema_source()
            .as_str(),
        omitted
    );
}

fn schema_storage_bytes(
    root: &std::path::Path,
) -> std::collections::BTreeMap<std::path::PathBuf, Vec<u8>> {
    fn visit(
        root: &std::path::Path,
        path: &std::path::Path,
        files: &mut std::collections::BTreeMap<std::path::PathBuf, Vec<u8>>,
    ) {
        for entry in std::fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if entry.file_type().unwrap().is_dir() {
                visit(root, &path, files);
            } else {
                files.insert(
                    path.strip_prefix(root).unwrap().to_path_buf(),
                    std::fs::read(path).unwrap(),
                );
            }
        }
    }
    let mut files = std::collections::BTreeMap::new();
    visit(root, root, &mut files);
    files
}

#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn prepared_schema_receipt_reconciles_its_own_publication_after_restart_and_later_write() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = init_and_load(&dir).await;
    let before = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
    let predecessor = db.list_commits(None).await.unwrap()[0].clone();
    let files_before = schema_storage_bytes(dir.path());
    let desired = TEST_SCHEMA.replace("age: I32?", "age: I32?\n    nickname: String?");
    let (prepared, migration) = db
        .prepare_schema_apply_with_plan_as(&desired, Some("deployer"))
        .await
        .unwrap();
    assert!(migration.supported);
    assert!(migration.steps.iter().any(|step| matches!(
        step,
        SchemaMigrationStep::AddProperty { type_name, property_name, .. }
            if type_name == "Person" && property_name == "nickname"
    )));
    assert!(!prepared.is_noop());
    assert_eq!(prepared.actor(), Some("deployer"));
    assert_eq!(
        prepared.base_manifest_version(),
        before.graph_manifest_version()
    );
    let commit_id = prepared.graph_commit_id().unwrap().to_string();
    let prepared: PreparedSchemaApply =
        serde_json::from_slice(&serde_json::to_vec(&prepared).unwrap()).unwrap();
    assert_eq!(
        schema_storage_bytes(dir.path()),
        files_before,
        "preparation must not stage or publish anything"
    );
    assert!(matches!(
        db.reconcile_schema_apply_as(&prepared, Some("deployer"))
            .await
            .unwrap(),
        SchemaApplyReconciliation::Unknown
    ));
    assert_eq!(
        schema_storage_bytes(dir.path()),
        files_before,
        "missing evidence must not trigger execution or cleanup"
    );
    drop(db);

    let db = helpers::session(Omnigraph::open(uri).await.unwrap());
    let result = db
        .apply_prepared_schema_as(&prepared, Some("deployer"))
        .await
        .unwrap();
    let commit = result.commit.as_ref().unwrap();
    assert!(result.applied);
    assert_eq!(result.steps, migration.steps);
    assert_eq!(
        intent_nonce(&commit.graph_commit_id).unwrap(),
        commit_id,
        "the published ID carries the intent nonce"
    );
    assert_eq!(
        commit.parent_commit_id.as_deref(),
        Some(predecessor.graph_commit_id.as_str())
    );
    assert_eq!(commit.actor_id.as_deref(), Some("deployer"));
    assert_eq!(commit.graph_manifest_version, result.graph_manifest_version);
    assert_eq!(&result.contract, prepared.desired_contract());
    assert_eq!(
        db.get_commit(&commit.graph_commit_id).await.unwrap(),
        *commit
    );
    db.load_jsonl(
        r#"{"type":"Person","data":{"name":"After publication"}}"#,
        LoadMode::Replace,
    )
    .await
    .unwrap();
    assert_ne!(
        db.list_commits(None).await.unwrap()[0].graph_commit_id,
        commit_id
    );
    drop(db);

    let files_after = schema_storage_bytes(dir.path());
    let observer = Omnigraph::open_read_only(uri).await.unwrap();
    match observer
        .reconcile_schema_apply_as(&prepared, Some("deployer"))
        .await
        .unwrap()
    {
        SchemaApplyReconciliation::Committed {
            commit: found,
            contract,
        } => {
            assert_eq!(found, *commit);
            assert_eq!(contract, result.contract);
        }
        other => panic!("expected exact committed evidence, got {other:?}"),
    }
    assert_eq!(observer.schema_source().as_str(), desired);
    assert_eq!(
        schema_storage_bytes(dir.path()),
        files_after,
        "read-only reconciliation must change no object bytes or inventory"
    );
    drop(observer);

    // Model loss of the exact retained publication version. Current cleanup
    // prunes table pins but keeps catalog manifests; deleting this precise
    // metadata object makes the evidence loss explicit without changing HEAD.
    let published = lance::Dataset::open(&format!("{uri}/__manifest"))
        .await
        .unwrap()
        .checkout_version(commit.graph_manifest_version)
        .await
        .unwrap();
    published
        .object_store(None)
        .await
        .unwrap()
        .delete(&published.manifest_location().path)
        .await
        .unwrap();
    let db = Omnigraph::open_read_only(uri).await.unwrap();
    let after_prune = schema_storage_bytes(dir.path());
    assert!(matches!(
        db.reconcile_schema_apply_as(&prepared, Some("deployer"))
            .await
            .unwrap(),
        SchemaApplyReconciliation::Unknown
    ));
    assert_eq!(
        schema_storage_bytes(dir.path()),
        after_prune,
        "pruned publication evidence must remain unknown without recreating it"
    );
}

#[cfg(feature = "failpoints")]
#[tokio::test]
#[serial_test::serial]
async fn prepared_schema_reconciliation_distinguishes_unpublished_effects_from_lost_acknowledgement()
 {
    use omnigraph::seams::catalog;

    // The crash matrix owns table durability; this test owns the prepared
    // operation's identity and read-only positive-evidence classification.
    for (seam, published) in [
        (&catalog::SCHEMA_APPLY_POST_TABLE_COMMIT, false),
        (&catalog::SCHEMA_APPLY_AFTER_MANIFEST_COMMIT, true),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = init_and_load(&dir).await;
        let before = db.list_commits(None).await.unwrap();
        let desired = TEST_SCHEMA.replace("age: I32?", "age: I32?\n    nickname: String?");
        let prepared = db.prepare_schema_apply_as(&desired, None).await.unwrap();
        let error = {
            let _failure = seam.fail_once_at(1);
            db.apply_prepared_schema_as(&prepared, None)
                .await
                .unwrap_err()
        };
        assert!(
            error.to_string().contains(seam.name()),
            "expected reached fault {}, got {error}",
            seam.name()
        );
        if published {
            assert!(
                matches!(&error, OmniError::RecoveryRequired { operation_id, .. } if intent_nonce(operation_id).unwrap() == prepared.graph_commit_id().unwrap())
            );
        }
        let files = schema_storage_bytes(dir.path());
        let cold = Omnigraph::open_read_only(uri).await.unwrap();
        for observer in [db.db().as_ref(), &cold] {
            match observer
                .reconcile_schema_apply_as(&prepared, None)
                .await
                .unwrap()
            {
                SchemaApplyReconciliation::Committed { commit, contract } if published => {
                    assert_eq!(
                        intent_nonce(&commit.graph_commit_id).unwrap(),
                        prepared.graph_commit_id().unwrap()
                    );
                    assert_eq!(
                        commit.parent_commit_id.as_deref(),
                        Some(before[0].graph_commit_id.as_str())
                    );
                    assert_eq!(&contract, prepared.desired_contract());
                }
                SchemaApplyReconciliation::Unknown if !published => {
                    assert_eq!(observer.list_commits(None).await.unwrap(), before);
                }
                other => panic!("wrong reconciliation at {}: {other:?}", seam.name()),
            }
        }
        assert_eq!(schema_storage_bytes(dir.path()), files);
        let fence = db
            .prepare_schema_settlement_as(&prepared, Some("recovery"))
            .await
            .unwrap();
        let result = if published {
            db.settle_prepared_schema_as(&prepared, &fence, Some("recovery"))
                .await
                .unwrap()
        } else {
            // Lose both the neutral publication acknowledgement and the
            // publisher's immediate readback; settlement uses the persisted
            // fence identity to recover its own exact receipt.
            let _ack = catalog::PUBLISH_POST_MERGE_PRE_ACK.fail_once_at(1);
            let _readback = catalog::PUBLISH_READ_BACK.fail_once_at(1);
            db.settle_prepared_schema_as(&prepared, &fence, Some("recovery"))
                .await
                .unwrap()
        };
        match result {
            SchemaApplySettlement::Committed { commit, .. } if published => {
                assert_eq!(
                    intent_nonce(&commit.graph_commit_id).unwrap(),
                    prepared.graph_commit_id().unwrap()
                );
            }
            SchemaApplySettlement::NotPublished {
                proof: SchemaNonPublicationProof::Fence { commit, .. },
            } if !published => {
                assert_eq!(
                    intent_nonce(&commit.graph_commit_id).unwrap(),
                    fence.graph_commit_id().unwrap()
                );
                assert_eq!(db.schema_source().as_str(), TEST_SCHEMA);
                assert!(db.apply_prepared_schema_as(&prepared, None).await.is_err());
            }
            other => panic!("wrong fault settlement: {other:?}"),
        }
    }
}

// Decode and re-encode the untouched record first. Only the temporary root
// and generated fields are rebound for inspection on this run's graph.
fn prepared_schema_sample<T: serde::Serialize + serde::de::DeserializeOwned>(
    id: &str,
    version: u32,
    issued: &T,
    varying: &[&str],
) -> (T, T) {
    let bytes = serde_json::to_vec(issued).unwrap();
    let original = specimen::specimen(
        id,
        version,
        "body.json",
        &bytes,
        specimen::Description {
            input: "Load test.pg and test data, then prepare optional Person.nickname as deployer and settlement as recovery",
            expected: "The settlement binds the exact intent and inspection finds no publication",
            varying: &varying.join(", "),
        },
    );
    let captured: T = serde_json::from_slice(&original).unwrap();
    assert_eq!(
        serde_json::to_vec(&captured).unwrap(),
        original,
        "{id} encoding"
    );
    let current = serde_json::to_value(issued).unwrap();
    assert_eq!(current["version"], version);
    let mut rebound = serde_json::to_value(&captured).unwrap();
    for &path in varying {
        let old = rebound.pointer_mut(path).unwrap();
        let fresh = current.pointer(path).unwrap();
        for value in [&*old, fresh] {
            if path == "/lineage/created_at" {
                assert!(value.as_i64().unwrap() > 0);
            } else {
                assert!(!value.as_str().unwrap().is_empty(), "{id} {path}");
            }
        }
        *old = fresh.clone();
    }
    assert_eq!(rebound, current, "{id} stable fields");
    (captured, serde_json::from_value(rebound).unwrap())
}

#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn prepared_schema_rejects_malformed_serialized_intents_before_effects() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let desired = TEST_SCHEMA.replace("age: I32?", "age: I32?\n    nickname: String?");
    let prepared = db
        .prepare_schema_apply_as(&desired, Some("deployer"))
        .await
        .unwrap();
    let (saved_intent, prepared) = prepared_schema_sample(
        prepared_schema_apply::FORMAT.id,
        prepared_schema_apply::V2,
        &prepared,
        &[
            "/root",
            "/authority/head_commit_id",
            "/base_contract/schema_identity_domain",
            "/base_contract/schema_ir_hash",
            "/desired_contract/schema_identity_domain",
            "/desired_contract/schema_ir_hash",
            "/lineage/graph_commit_id",
            "/lineage/created_at",
        ],
    );
    assert_eq!(
        saved_intent.base_contract().schema_identity_domain,
        saved_intent.desired_contract().schema_identity_domain
    );
    let before = schema_storage_bytes(dir.path());
    let commits = db.list_commits(None).await.unwrap();
    assert!(commits.len() >= 2);
    for actor in [None, Some("different-deployer")] {
        assert!(db.apply_prepared_schema_as(&prepared, actor).await.is_err());
        assert!(
            db.reconcile_schema_apply_as(&prepared, actor)
                .await
                .is_err()
        );
        assert_eq!(schema_storage_bytes(dir.path()), before);
    }
    for (pointer, replacement, actor) in [
        ("/version", serde_json::json!(1), "deployer"),
        (
            "/desired_contract/source_hash",
            serde_json::json!("00".repeat(32)),
            "deployer",
        ),
        (
            "/desired_contract/schema_ir_hash",
            serde_json::json!("00".repeat(32)),
            "deployer",
        ),
        ("/actor", serde_json::json!("substituted"), "substituted"),
        (
            "/lineage/graph_commit_id",
            serde_json::json!(commits[0].graph_commit_id),
            "deployer",
        ),
        (
            "/lineage/graph_commit_id",
            serde_json::json!(commits[1].graph_commit_id),
            "deployer",
        ),
        (
            "/lineage/graph_commit_id",
            serde_json::json!("not-a-commit-id"),
            "deployer",
        ),
    ] {
        let mut encoded = serde_json::to_value(&prepared).unwrap();
        *encoded
            .pointer_mut(pointer)
            .expect("intent field must exist") = replacement;
        let altered: PreparedSchemaApply = serde_json::from_value(encoded).unwrap();
        assert!(
            db.apply_prepared_schema_as(&altered, Some(actor))
                .await
                .is_err(),
            "tampering {pointer} must refuse execution"
        );
        assert_eq!(
            schema_storage_bytes(dir.path()),
            before,
            "tampering {pointer} must have no effects"
        );
    }
    let fence = db
        .prepare_schema_settlement_as(&prepared, Some("recovery"))
        .await
        .unwrap();
    let (saved_fence, fence) = prepared_schema_sample(
        prepared_schema_settlement::FORMAT.id,
        prepared_schema_settlement::V2,
        &fence,
        &[
            "/original_digest",
            "/lineage/graph_commit_id",
            "/lineage/created_at",
        ],
    );
    let digest = Sha256::digest(serde_json::to_vec(&saved_intent).unwrap());
    assert_eq!(
        serde_json::to_value(&saved_fence).unwrap()["original_digest"],
        format!("{digest:x}")
    );
    assert_eq!(
        db.inspect_prepared_schema_settlement_as(&prepared, &fence, Some("recovery"))
            .await
            .unwrap(),
        SchemaApplySettlement::Unknown
    );
    assert_eq!(schema_storage_bytes(dir.path()), before);
    for (pointer, replacement) in [
        ("/version", serde_json::json!(1)),
        ("/original_digest", serde_json::json!("00".repeat(32))),
        (
            "/lineage/graph_commit_id",
            serde_json::json!(prepared.graph_commit_id().unwrap()),
        ),
        (
            "/lineage/graph_commit_id",
            serde_json::json!(commits[1].graph_commit_id),
        ),
        ("/lineage/graph_commit_id", serde_json::json!("invalid")),
    ] {
        let mut encoded = serde_json::to_value(&fence).unwrap();
        *encoded.pointer_mut(pointer).unwrap() = replacement;
        let altered: PreparedSchemaSettlement = serde_json::from_value(encoded).unwrap();
        assert!(
            db.settle_prepared_schema_as(&prepared, &altered, Some("recovery"))
                .await
                .is_err(),
            "tampering {pointer} must refuse settlement"
        );
        assert_eq!(
            schema_storage_bytes(dir.path()),
            before,
            "invalid settlement must publish nothing"
        );
    }
}

#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn prepared_schema_rejects_a_different_root_and_stale_predecessor_without_effects() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let desired = TEST_SCHEMA.replace("age: I32?", "age: I32?\n    nickname: String?");
    let prepared = db.prepare_schema_apply_as(&desired, None).await.unwrap();
    let settlement = db
        .prepare_schema_settlement_as(&prepared, None)
        .await
        .unwrap();
    let other_dir = tempfile::tempdir().unwrap();
    // A byte-for-byte clone has the same schema domain, native ref identity and
    // predecessor. Only the canonical root distinguishes it from this intent.
    for (relative, bytes) in schema_storage_bytes(dir.path()) {
        let path = other_dir.path().join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, bytes).unwrap();
    }
    let other = Omnigraph::open(other_dir.path().to_str().unwrap())
        .await
        .unwrap();
    let other_before = schema_storage_bytes(other_dir.path());
    assert!(
        other
            .apply_prepared_schema_as(&prepared, None)
            .await
            .is_err()
    );
    assert!(
        other
            .reconcile_schema_apply_as(&prepared, None)
            .await
            .is_err()
    );
    assert_eq!(schema_storage_bytes(other_dir.path()), other_before);

    db.load_jsonl(
        r#"{"type":"Person","data":{"name":"Intervening writer"}}"#,
        LoadMode::Replace,
    )
    .await
    .unwrap();
    let winner = db.list_commits(None).await.unwrap();
    let files_before = schema_storage_bytes(dir.path());
    assert!(db.apply_prepared_schema_as(&prepared, None).await.is_err());
    assert!(matches!(
        db.reconcile_schema_apply_as(&prepared, None).await.unwrap(),
        SchemaApplyReconciliation::Unknown
    ));
    assert_eq!(db.list_commits(None).await.unwrap(), winner);
    assert_eq!(db.schema_source().as_str(), TEST_SCHEMA);
    assert_eq!(
        schema_storage_bytes(dir.path()),
        files_before,
        "stale intent cannot rebase, stage tables, or rewrite the winner"
    );

    // Foreign replacement at the same main version must invalidate the held
    // engine's cached contract, even though the canonical root is unchanged.
    let noop = db.prepare_schema_apply_as(TEST_SCHEMA, None).await.unwrap();
    let replacement_dir = tempfile::tempdir().unwrap();
    let replacement = init_and_load(&replacement_dir).await;
    replacement
        .load_jsonl(
            r#"{"type":"Person","data":{"name":"Replacement graph"}}"#,
            LoadMode::Replace,
        )
        .await
        .unwrap();
    assert_eq!(
        replacement
            .snapshot_of(ReadTarget::branch("main"))
            .await
            .unwrap()
            .graph_manifest_version(),
        noop.base_manifest_version()
    );
    let replacement_bytes = schema_storage_bytes(replacement_dir.path());
    drop(replacement);
    std::fs::remove_dir_all(dir.path()).unwrap();
    std::fs::create_dir(dir.path()).unwrap();
    for (relative, bytes) in &replacement_bytes {
        let path = dir.path().join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, bytes).unwrap();
    }
    assert!(db.apply_prepared_schema_as(&noop, None).await.is_err());
    assert_eq!(
        db.settle_prepared_schema_as(&prepared, &settlement, None)
            .await
            .unwrap(),
        SchemaApplySettlement::Unknown,
        "a replacement root's occupied version is not evidence for the old original"
    );
    assert!(matches!(
        db.reconcile_schema_apply_as(&noop, None).await.unwrap(),
        SchemaApplyReconciliation::Unknown
    ));
    assert_eq!(
        schema_storage_bytes(dir.path()),
        replacement_bytes,
        "an old no-op intent cannot certify or modify a replacement graph at the same version"
    );
}

#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn prepared_schema_noop_is_bound_to_exact_source_and_live_authority() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let prepared = db.prepare_schema_apply_as(TEST_SCHEMA, None).await.unwrap();
    assert!(prepared.is_noop());
    assert!(prepared.graph_commit_id().is_none());
    let head = db.list_commits(None).await.unwrap()[0].clone();
    let before = schema_storage_bytes(dir.path());
    let result = db.apply_prepared_schema_as(&prepared, None).await.unwrap();
    assert!(!result.applied);
    assert!(result.commit.is_none());
    assert_eq!(&result.contract, prepared.desired_contract());
    match db.reconcile_schema_apply_as(&prepared, None).await.unwrap() {
        SchemaApplyReconciliation::NoOp {
            graph_manifest_version,
            head_commit_id,
            contract,
        } => {
            assert_eq!(graph_manifest_version, prepared.base_manifest_version());
            assert_eq!(
                head_commit_id.as_deref(),
                Some(head.graph_commit_id.as_str())
            );
            assert_eq!(contract, result.contract);
        }
        other => panic!("expected no-op certificate, got {other:?}"),
    }
    assert_eq!(schema_storage_bytes(dir.path()), before);

    // Native branch creation leaves main's version/head untouched. The
    // single-live-branch restriction still must be rechecked for no-op proof.
    db.branch_create("feature").await.unwrap();
    let branched = schema_storage_bytes(dir.path());
    assert!(matches!(
        db.reconcile_schema_apply_as(&prepared, None).await.unwrap(),
        SchemaApplyReconciliation::Unknown
    ));
    assert!(db.apply_prepared_schema_as(&prepared, None).await.is_err());
    assert_eq!(schema_storage_bytes(dir.path()), branched);
    db.branch_delete("feature").await.unwrap();

    // The schema bytes still match after this write, but the captured authority
    // does not. Reconciliation must not invent a fresh no-op certificate.
    db.load_jsonl(
        r#"{"type":"Person","data":{"name":"Later head"}}"#,
        LoadMode::Replace,
    )
    .await
    .unwrap();
    let after = schema_storage_bytes(dir.path());
    assert!(matches!(
        db.reconcile_schema_apply_as(&prepared, None).await.unwrap(),
        SchemaApplyReconciliation::Unknown
    ));
    assert!(db.apply_prepared_schema_as(&prepared, None).await.is_err());
    assert_eq!(schema_storage_bytes(dir.path()), after);
}

#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn apply_schema_rejects_when_non_main_branch_exists() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = Omnigraph::init(uri, TEST_SCHEMA).await.unwrap();
    db.branch_create("feature").await.unwrap();

    let desired = TEST_SCHEMA.replace(
        "    age: I32?\n}",
        "    age: I32?\n    nickname: String?\n}",
    );
    let err = db.apply_schema(&desired).await.unwrap_err();
    assert!(
        err.to_string()
            .contains("schema apply requires a graph with only main")
    );
}

#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn apply_schema_unsupported_plan_does_not_advance_manifest() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = Omnigraph::init(uri, TEST_SCHEMA).await.unwrap();
    let before_version = db
        .snapshot_of(ReadTarget::branch("main"))
        .await
        .unwrap()
        .graph_manifest_version();

    let desired = TEST_SCHEMA.replace("age: I32?", "age: I64?");
    let err = db.apply_schema(&desired).await.unwrap_err();
    assert!(err.to_string().contains("changing property type"));
    assert_eq!(
        db.snapshot_of(ReadTarget::branch("main"))
            .await
            .unwrap()
            .graph_manifest_version(),
        before_version
    );
}

// ─── Destructive / safety-tier behavior ──────────────────────────────────────
//
// Schema migration v1 accepts:
// - Additive change: add type, add nullable property, add index, rename.
// - DropProperty and DropType: retention is stated on `SchemaMigrationStep::DropType`
//   and `DropProperty`; see the cleanup tests below.
//
// Every other destructive shape (narrow type, add required without
// backfill, remove a constraint from a property that stays) still returns an
// `UnsupportedChange` step that surfaces as an error from `apply_schema`.
// These tests pin the current contract so a regression in the planner can't
// silently change behavior.

#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn apply_schema_drops_a_nullable_property_and_preserves_prior_version() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let external_dir = tempfile::tempdir().unwrap();
    let external_path = external_dir.path().join("external.bin");
    std::fs::write(&external_path, b"External").unwrap();
    let external_uri = format!("file://{}", external_path.display());
    let canonical_external_uri =
        url::Url::from_file_path(std::fs::canonicalize(&external_path).unwrap())
            .expect("canonical external Blob path is absolute")
            .to_string();
    let external_policy = ExternalBlobPolicy::allow(vec![
        ExternalBlobBase::new(
            url::Url::from_directory_path(external_dir.path())
                .expect("external blob base is absolute"),
            ExternalBlobExecutionScope::EmbeddedOnly,
        )
        .unwrap(),
    ])
    .unwrap();
    let initial = r#"
node Document {
    title: String @key
    content: Blob?
    note: String?
}
"#;
    let db = helpers::session(
        Omnigraph::init(uri, initial)
            .await
            .unwrap()
            .with_external_blob_policy(external_policy)
            .unwrap(),
    );
    let data = [
        serde_json::json!({
            "type": "Document",
            "data": {
                "title": "valid-empty",
                "content": "base64:",
                "note": "drop me",
            },
        }),
        serde_json::json!({
            "type": "Document",
            "data": {
                "title": "neighbor",
                "content": "base64:TmVpZ2hib3I=",
                "note": "drop me too",
            },
        }),
        serde_json::json!({
            "type": "Document",
            "data": {
                "title": "external",
                "content": external_uri,
                "note": "drop me three",
            },
        }),
        serde_json::json!({
            "type": "Document",
            "data": {"title": "null", "content": null, "note": "drop me four"},
        }),
        serde_json::json!({
            "type": "Document",
            "data": {
                "title": "packed",
                "content": format!(
                    "base64:{}",
                    base64::engine::general_purpose::STANDARD.encode(vec![b'p'; 96 * 1024])
                ),
                "note": "drop me five",
            },
        }),
    ]
    .into_iter()
    .map(|row| row.to_string())
    .collect::<Vec<_>>()
    .join("\n");
    db.load_jsonl(&data, LoadMode::Overwrite).await.unwrap();

    // Admission policy is not durable graph data. Reopen with the default
    // deny policy so the drop proves that a stored descriptor stays in place
    // without re-authorizing or probing its caller-owned target.
    let db = Omnigraph::open(uri).await.unwrap();

    let documents_before = count_rows(&db, "node:Document").await;
    let before_version = db
        .snapshot_of(ReadTarget::branch("main"))
        .await
        .unwrap()
        .graph_manifest_version();

    // Drop `note` from Document. The plan emits
    // `DropProperty`; a metadata-only Project removes the column from the
    // table's schema and keeps every data file. Row counts are unchanged —
    // only the column is dropped from the current schema view.
    let desired = initial.replace("    note: String?\n", "");

    // Confirm the plan emits DropProperty (not UnsupportedChange).
    let plan = db.plan_schema(&desired).await.unwrap();
    assert!(plan.supported, "drop-property plan must be supported");
    assert!(
        plan.steps.iter().any(|step| matches!(
            step,
            SchemaMigrationStep::DropProperty {
                type_kind: SchemaTypeKind::Node,
                type_name,
                property_name,
            } if type_name == "Document" && property_name == "note"
        )),
        "expected DropProperty {{ type=Document, property=note }} in plan; got {plan:?}",
    );

    // The drop reads no row, so the caller-owned target of a stored external
    // descriptor may be unavailable without blocking schema evolution.
    std::fs::remove_file(&external_path).unwrap();
    let files_before = data_file_paths(&db, "node:Document").await;
    let probes = omnigraph::instrumentation::MergeWriteProbes::default();
    let result = omnigraph::instrumentation::with_merge_write_probes(
        probes.clone(),
        db.apply_schema(&desired),
    )
    .await
    .unwrap();
    assert!(result.supported);
    assert!(result.applied);
    // Metadata-only: no managed or external payload is read, and every data
    // file the table had before is still the table's data.
    assert_eq!(probes.blob_managed_batch_read_calls(), 0);
    assert_eq!(probes.blob_payload_read_calls(), 0);
    assert_eq!(probes.external_blob_payload_read_calls(), 0);
    assert_eq!(data_file_paths(&db, "node:Document").await, files_before);
    assert_exact_id_primary_key(&db, "node:Document").await;

    // Manifest advanced; row count unchanged.
    let after_version = db
        .snapshot_of(ReadTarget::branch("main"))
        .await
        .unwrap()
        .graph_manifest_version();
    assert!(
        after_version > before_version,
        "manifest version should advance after the drop; before={before_version}, after={after_version}",
    );
    assert_eq!(count_rows(&db, "node:Document").await, documents_before);

    let empty = read_managed_blob_bytes(
        &db,
        ReadTarget::branch("main"),
        node_blob_cell("Document", "valid-empty", "content"),
    )
    .await;
    assert!(empty.is_empty());
    let neighbor = read_managed_blob_bytes(
        &db,
        ReadTarget::branch("main"),
        node_blob_cell("Document", "neighbor", "content"),
    )
    .await;
    assert_eq!(&neighbor[..], b"Neighbor");
    let packed = read_managed_blob_bytes(
        &db,
        ReadTarget::branch("main"),
        node_blob_cell("Document", "packed", "content"),
    )
    .await;
    assert!(packed == vec![b'p'; 96 * 1024], "the packed value changed");
    let null = db
        .read_blob_at(
            ReadTarget::branch("main"),
            node_blob_cell("Document", "null", "content"),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(null, OmniError::Manifest(ref error) if error.kind == ManifestErrorKind::NotFound),
        "the null cell stays null, got {null:?}"
    );
    let external = db
        .read_blob_at(
            ReadTarget::branch("main"),
            node_blob_cell("Document", "external", "content"),
        )
        .await
        .unwrap();
    match external.content {
        BlobContent::External(reference) => {
            assert_eq!(reference.uri, canonical_external_uri);
            assert_eq!(reference.offset, 0);
            assert_eq!(reference.length, None);
        }
        BlobContent::Managed { .. } => {
            panic!("schema apply must preserve the external Blob descriptor")
        }
    }

    // (a) Current snapshot: `note` is gone from the dataset schema.
    let current_snapshot = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
    let current_ds = current_snapshot
        .open_dataset("node:Document")
        .await
        .unwrap();
    let current_fields = current_ds
        .schema()
        .fields
        .iter()
        .map(|f| f.name.clone())
        .collect::<Vec<_>>();
    assert!(
        !current_fields.iter().any(|f| f == "note"),
        "current Document dataset schema must not include 'note' after the drop; got fields {current_fields:?}",
    );

    // (b) Time travel: at the pre-drop manifest version, the prior
    // Document dataset version still has `note`. The drop is reversible
    // via Lance's version graph until `omnigraph cleanup` runs.
    let pre_drop_snapshot = db
        .snapshot_at_graph_manifest_version(before_version)
        .await
        .unwrap();
    let pre_drop_ds = pre_drop_snapshot
        .open_dataset("node:Document")
        .await
        .unwrap();
    let pre_drop_fields = pre_drop_ds
        .schema()
        .fields
        .iter()
        .map(|f| f.name.clone())
        .collect::<Vec<_>>();
    assert!(
        pre_drop_fields.iter().any(|f| f == "note"),
        "pre-drop Document dataset schema must still include 'note' (time-travel reversibility); got fields {pre_drop_fields:?}",
    );

    // (c) Reopen consistency: close the engine, reopen, verify the
    // drop is preserved (column still absent from current schema).
    let uri = uri.to_string();
    drop(db);
    let reopened = Omnigraph::open(&uri).await.unwrap();
    assert_exact_id_primary_key(&reopened, "node:Document").await;
    let reopened_snapshot = reopened
        .snapshot_of(ReadTarget::branch("main"))
        .await
        .unwrap();
    let reopened_ds = reopened_snapshot
        .open_dataset("node:Document")
        .await
        .unwrap();
    let reopened_fields = reopened_ds
        .schema()
        .fields
        .iter()
        .map(|f| f.name.clone())
        .collect::<Vec<_>>();
    assert!(
        !reopened_fields.iter().any(|f| f == "note"),
        "after reopen, Document dataset schema must still lack 'note'; got fields {reopened_fields:?}",
    );

    // A drop followed by a same-name add mints a new stable property and
    // a new Lance field id.  The current selector must not reinterpret the old
    // snapshot's identically-spelled Blob as that new property lifetime.
    let retired_content_snapshot = reopened.resolve_snapshot("main").await.unwrap();
    let without_content = desired.replace("    content: Blob?\n", "");
    reopened.apply_schema(&without_content).await.unwrap();
    reopened.apply_schema(&desired).await.unwrap();
    let lifetime_error = reopened
        .read_blob_at(
            ReadTarget::snapshot(retired_content_snapshot),
            node_blob_cell("Document", "valid-empty", "content"),
        )
        .await
        .expect_err("same-name Blob re-add must not adopt the retired property lifetime");
    assert!(
        matches!(
            lifetime_error,
            OmniError::Manifest(ref error)
                if error.kind == ManifestErrorKind::BadRequest
                    && error.message
                        == "Blob property 'Document.content' belongs to a different property lifetime at the selected target"
        ),
        "retired Blob property lifetime must fail closed; got {lifetime_error:?}"
    );
}

/// Adding, renaming and dropping properties is metadata-only, on a Blob table
/// (rename + drop + adds: a Project then a Merge) and a plain table (rename +
/// drop: one Project): no row or payload is read, every data file stays the
/// table's data, field ids, stable property markers and index coverage
/// survive, the historical snapshot keeps its shape, one graph commit
/// publishes it, and keyed writes, queries and optimize work afterwards.
#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn apply_schema_column_changes_keep_data_files_ids_and_index_coverage_issue_1014() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let initial = r#"
node Document {
    title: String @key
    rank: I32? @index
    note: String? @index
    content: Blob?
}

node Tag {
    name: String @key
    weight: I32? @index
    color: I32? @index
}
"#;
    let db = helpers::session(Omnigraph::init(uri, initial).await.unwrap());
    let packed = base64::engine::general_purpose::STANDARD.encode(vec![b'p'; 96 * 1024]);
    let dedicated = base64::engine::general_purpose::STANDARD.encode(vec![b'd'; 5 * 1024 * 1024]);
    let rows = [
        serde_json::json!({"type": "Document", "data": {"title": "inline", "rank": 1, "note": "n1", "content": "base64:SW5saW5l"}}),
        serde_json::json!({"type": "Document", "data": {"title": "packed", "rank": 2, "note": "n2", "content": format!("base64:{packed}")}}),
        serde_json::json!({"type": "Document", "data": {"title": "dedicated", "rank": 3, "note": "n3", "content": format!("base64:{dedicated}")}}),
        serde_json::json!({"type": "Document", "data": {"title": "empty", "rank": 4, "note": "n4", "content": "base64:"}}),
        serde_json::json!({"type": "Document", "data": {"title": "null", "rank": 5, "note": "n5", "content": null}}),
        serde_json::json!({"type": "Tag", "data": {"name": "red", "weight": 7, "color": 1}}),
        serde_json::json!({"type": "Tag", "data": {"name": "blue", "weight": 9, "color": 2}}),
    ]
    .iter()
    .map(|row| row.to_string())
    .collect::<Vec<_>>()
    .join("\n");
    db.load_jsonl(&rows, LoadMode::Overwrite).await.unwrap();
    db.ensure_indices_as(None).await.unwrap();

    let db = Box::pin(check_column_changes(db)).await;
    Box::pin(check_writes_to_evolved_tables(db)).await;
}

async fn check_column_changes(db: Session) -> Session {
    use lance::index::DatasetIndexExt;

    const MARKER: &str = "omnigraph.stable_property_id";

    async fn fields(db: &Omnigraph, table_key: &str) -> Vec<(String, i32, Option<String>)> {
        helpers::open_pinned_dataset_for_test(db, "main", table_key)
            .await
            .schema()
            .fields
            .iter()
            .map(|field| {
                (
                    field.name.clone(),
                    field.id,
                    field.metadata.get(MARKER).cloned(),
                )
            })
            .collect()
    }

    async fn coverage(db: &Omnigraph, table_key: &str) -> Vec<(Vec<i32>, Vec<u32>)> {
        let mut coverage = helpers::open_pinned_dataset_for_test(db, "main", table_key)
            .await
            .load_indices()
            .await
            .unwrap()
            .iter()
            .filter(|index| !lance_index::is_system_index(index))
            .map(|index| {
                (
                    index.fields.clone(),
                    index
                        .fragment_bitmap
                        .as_ref()
                        .map(|bitmap| bitmap.iter().collect())
                        .unwrap_or_default(),
                )
            })
            .collect::<Vec<_>>();
        coverage.sort();
        coverage
    }

    fn field<'a>(
        fields: &'a [(String, i32, Option<String>)],
        name: &str,
    ) -> &'a (String, i32, Option<String>) {
        fields
            .iter()
            .find(|(field, _, _)| field == name)
            .unwrap_or_else(|| panic!("no field '{name}' in {fields:?}"))
    }

    let before = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
    let before_snapshot = db.resolve_snapshot("main").await.unwrap();
    let original = checked_fingerprint(&db, "main").await;
    let mut before_state = HashMap::new();
    for table in ["node:Document", "node:Tag"] {
        let coverage_before = coverage(&db, table).await;
        assert!(
            coverage_before.len() >= 3,
            "{table} needs its id and property indexes: {coverage_before:?}"
        );
        before_state.insert(
            table,
            (
                data_file_paths(&db, table).await,
                fields(&db, table).await,
                coverage_before,
            ),
        );
    }

    let desired = r#"
node Document {
    title: String @key
    score: I32? @rename_from(rank) @index
    content: Blob?
    summary: String?
    thumb: Blob?
}

node Tag {
    name: String @key
    strength: I32? @rename_from(weight) @index
}
"#;
    let probes = omnigraph::instrumentation::MergeWriteProbes::default();
    let result = omnigraph::instrumentation::with_merge_write_probes(
        probes.clone(),
        db.apply_schema(desired),
    )
    .await
    .unwrap();
    assert!(result.applied);
    assert_eq!(probes.blob_managed_batch_read_calls(), 0);
    assert_eq!(probes.blob_payload_read_calls(), 0);
    assert_eq!(probes.external_blob_payload_read_calls(), 0);
    let after = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
    assert_eq!(
        after.graph_manifest_version(),
        before.graph_manifest_version() + 1,
        "one graph commit publishes every table's evolution and the contract"
    );
    for table in ["node:Document", "node:Tag"] {
        let entry = after.dataset(table).unwrap();
        assert_eq!(
            entry.published_dataset_version,
            before.dataset(table).unwrap().published_dataset_version + 1
        );
        assert_eq!(
            entry.entity_count,
            before.dataset(table).unwrap().entity_count
        );
    }

    let changed = checked_fingerprint(&db, "main").await;
    assert_ne!(original.schema_digest, changed.schema_digest);
    assert_ne!(original.graph_digest, changed.graph_digest);
    for (old, new) in original.types.iter().zip(&changed.types) {
        assert_eq!(old.name, new.name);
        assert_ne!(old.content_digest, new.content_digest);
    }
    let mut dropped_ids = Vec::new();
    for (table, renamed, from, dropped) in [
        ("node:Document", "score", "rank", "note"),
        ("node:Tag", "strength", "weight", "color"),
    ] {
        let (files_before, fields_before, coverage_before) = &before_state[table];
        assert_eq!(
            &data_file_paths(&db, table).await,
            files_before,
            "{table}: no data file is written or dropped"
        );
        let fields_after = fields(&db, table).await;
        let (_, from_id, from_marker) = field(fields_before, from);
        let (_, renamed_id, renamed_marker) = field(&fields_after, renamed);
        assert_eq!(renamed_id, from_id, "{table}: a rename keeps the field id");
        assert_eq!(
            renamed_marker, from_marker,
            "{table}: and the property identity"
        );
        assert!(from_marker.is_some());
        assert!(fields_after.iter().all(|(name, _, _)| name != dropped));
        for (name, id, marker) in fields_before {
            if name != from && name != dropped {
                assert_eq!(
                    field(&fields_after, name),
                    &(name.clone(), *id, marker.clone()),
                    "{table}: an untouched column keeps its id and identity"
                );
            }
        }
        // A dropped property takes its own indexes with it (the drop's
        // Project removes them); every other index keeps its coverage.
        let (_, dropped_id, _) = field(fields_before, dropped);
        let surviving = coverage_before
            .iter()
            .filter(|(fields, _)| fields != &[*dropped_id])
            .cloned()
            .collect::<Vec<_>>();
        assert!(
            surviving.len() < coverage_before.len(),
            "{table}: the dropped column was indexed before the apply"
        );
        assert_eq!(
            coverage(&db, table).await,
            surviving,
            "{table}: every surviving index keeps its field and fragment coverage"
        );
        dropped_ids.push((table, *dropped_id));
    }
    // Reconciliation builds from the desired declarations, so nothing indexes
    // a dropped column again.
    db.ensure_indices_as(None).await.unwrap();
    for (table, dropped_id) in dropped_ids {
        assert!(
            coverage(&db, table)
                .await
                .iter()
                .all(|(fields, _)| fields != &[dropped_id]),
            "{table}: ensure_indices leaves the dropped column unindexed"
        );
    }
    for table in ["node:Document", "node:Tag"] {
        helpers::assert_stable_property_markers(&db, table).await;
        assert_exact_id_primary_key(&db, table).await;
    }
    let document_fields = fields(&db, "node:Document").await;
    let max_before = before_state["node:Document"]
        .1
        .iter()
        .map(|(_, id, _)| *id)
        .max()
        .unwrap();
    for added in ["summary", "thumb"] {
        let (_, id, marker) = field(&document_fields, added);
        assert!(*id > max_before, "{added} takes a fresh field id");
        assert!(marker.is_some(), "{added} carries its property identity");
    }
    assert_eq!(
        document_fields
            .iter()
            .map(|(name, _, _)| name.as_str())
            .collect::<Vec<_>>(),
        ["__id", "content", "score", "summary", "thumb", "title"],
        "the physical column order follows the catalog, which orders properties by name"
    );

    // Payloads read back unchanged; the added Blob reads as null.
    for (title, expected) in [
        ("inline", b"Inline".to_vec()),
        ("packed", vec![b'p'; 96 * 1024]),
        ("dedicated", vec![b'd'; 5 * 1024 * 1024]),
        ("empty", Vec::new()),
    ] {
        let bytes = read_managed_blob_bytes(
            &db,
            ReadTarget::branch("main"),
            node_blob_cell("Document", title, "content"),
        )
        .await;
        assert!(bytes == expected, "{title}: payload changed");
    }
    for (title, property) in [("null", "content"), ("inline", "thumb")] {
        let error = db
            .read_blob_at(
                ReadTarget::branch("main"),
                node_blob_cell("Document", title, property),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(error, OmniError::Manifest(ref error) if error.kind == ManifestErrorKind::NotFound),
            "{title}.{property} reads as null, got {error:?}"
        );
    }

    // The pre-apply snapshot keeps its own shape and values.
    let historical = db
        .snapshot_at_graph_manifest_version(before.graph_manifest_version())
        .await
        .unwrap()
        .open_dataset("node:Document")
        .await
        .unwrap();
    let historical_names = historical
        .schema()
        .fields
        .iter()
        .map(|field| field.name.clone())
        .collect::<Vec<_>>();
    assert!(historical_names.contains(&"note".to_string()));
    assert!(historical_names.contains(&"rank".to_string()));
    assert!(!historical_names.contains(&"score".to_string()));
    assert_eq!(
        read_managed_blob_bytes(
            &db,
            ReadTarget::snapshot(before_snapshot),
            node_blob_cell("Document", "packed", "content"),
        )
        .await,
        vec![b'p'; 96 * 1024]
    );

    db
}

async fn check_writes_to_evolved_tables(db: Session) {
    // Keyed writes, filtered queries and optimize work on the evolved tables.
    db.load_jsonl(
        &serde_json::json!({
            "type": "Document",
            "data": {"title": "new", "score": 6, "summary": "fresh", "thumb": "base64:VGh1bWI="},
        })
        .to_string(),
        LoadMode::Replace,
    )
    .await
    .unwrap();
    let writes = r#"
query set_summary($title: String, $summary: String) {
    match { $x: Document, $x.title = $title }
    update $x set { summary: $summary }
}

query set_strength($name: String, $strength: I32) {
    match { $x: Tag, $x.name = $name }
    update $x set { strength: $strength }
}
"#;
    mutate_main(
        &db,
        writes,
        "set_summary",
        &params(&[("$title", "dedicated"), ("$summary", "big")]),
    )
    .await
    .unwrap();
    mutate_main(
        &db,
        writes,
        "set_strength",
        &mixed_params(&[("$name", "red")], &[("$strength", 8)]),
    )
    .await
    .unwrap();
    let reads = r#"
query scored($min: I32) {
    match { $d: Document, $d.score >= $min }
    return { $d.title }
}

query summarized() {
    match { $d: Document, $d.summary != "" }
    return { $d.title }
}

query strong($min: I32) {
    match { $t: Tag, $t.strength >= $min }
    return { $t.name }
}
"#;
    let scored = query_main(&db, reads, "scored", &int_params(&[("$min", 3)]))
        .await
        .unwrap();
    assert_eq!(
        first_column_sorted(&scored),
        ["dedicated", "empty", "new", "null"]
    );
    let summarized = query_main(&db, reads, "summarized", &params(&[]))
        .await
        .unwrap();
    assert_eq!(first_column_sorted(&summarized), ["dedicated", "new"]);
    let strong = query_main(&db, reads, "strong", &int_params(&[("$min", 8)]))
        .await
        .unwrap();
    assert_eq!(first_column_sorted(&strong), ["blue", "red"]);
    assert_eq!(
        read_managed_blob_bytes(
            &db,
            ReadTarget::branch("main"),
            node_blob_cell("Document", "new", "thumb"),
        )
        .await,
        b"Thumb"
    );
    assert_eq!(
        read_managed_blob_bytes(
            &db,
            ReadTarget::branch("main"),
            node_blob_cell("Document", "dedicated", "content"),
        )
        .await,
        vec![b'd'; 5 * 1024 * 1024],
        "an update carries the untouched Blob of an evolved row"
    );

    db.optimize_as(None, omnigraph::db::OptimizeRequest::default())
        .await
        .unwrap();
    assert_eq!(
        read_managed_blob_bytes(
            &db,
            ReadTarget::branch("main"),
            node_blob_cell("Document", "packed", "content"),
        )
        .await,
        vec![b'p'; 96 * 1024]
    );
    let scored = query_main(&db, reads, "scored", &int_params(&[("$min", 3)]))
        .await
        .unwrap();
    assert_eq!(
        first_column_sorted(&scored),
        ["dedicated", "empty", "new", "null"]
    );
    let exported = db
        .export_jsonl("main", &["Document".to_string()])
        .await
        .unwrap();
    assert_eq!(exported.lines().count(), 6);
    assert!(exported.contains("\"score\":3"), "{exported}");
    assert!(!exported.contains("\"rank\"") && !exported.contains("\"note\""));
}

/// A ranged external Blob descriptor survives a schema change on its table:
/// the column changes are metadata-only, so the stored descriptor is never
/// rebuilt and cannot be widened to its whole object.
#[tokio::test]
#[cfg(feature = "failpoints")]
#[serial_test::parallel]
async fn schema_apply_preserves_ranged_external_blob_across_column_changes() {
    async fn assert_ranged(db: &Omnigraph, target: ReadTarget, property: &str) {
        let read = db
            .read_blob_at(target, node_blob_cell("Document", "ranged", property))
            .await
            .unwrap();
        match read.content {
            BlobContent::External(reference) => {
                assert_eq!(reference.uri, "s3://bucket/object");
                assert_eq!((reference.offset, reference.length), (4, Some(8)));
            }
            BlobContent::Managed { .. } => panic!("the ranged descriptor must stay external"),
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let initial = r#"
node Document {
    title: String @key
    content: Blob?
}
"#;
    let added = r#"
node Document {
    title: String @key
    content: Blob?
    note: String?
}
"#;
    let renamed = r#"
node Document {
    title: String @key
    body: Blob? @rename_from(content)
}
"#;
    let db = Omnigraph::init(uri, initial).await.unwrap();
    helpers::seed_ranged_external_blob_row(&db, uri).await;
    db.ensure_indices_as(None).await.unwrap();
    let before = db.resolve_snapshot("main").await.unwrap();
    let files_before = data_file_paths(&db, "node:Document").await;

    let probes = omnigraph::instrumentation::MergeWriteProbes::default();
    let apply = |desired: &'static str| {
        omnigraph::instrumentation::with_merge_write_probes(
            probes.clone(),
            db.apply_schema(desired),
        )
    };
    assert!(apply(added).await.unwrap().applied);
    assert_ranged(&db, ReadTarget::branch("main"), "content").await;
    // The snapshot before the add reads the same cell under the same name.
    assert_ranged(&db, ReadTarget::snapshot(before), "content").await;

    assert!(apply(renamed).await.unwrap().applied);
    assert_ranged(&db, ReadTarget::branch("main"), "body").await;

    assert_eq!(probes.blob_payload_read_calls(), 0);
    assert_eq!(probes.external_blob_payload_read_calls(), 0);
    assert_eq!(data_file_paths(&db, "node:Document").await, files_before);
}

/// The data files of a table's pinned version, per fragment id.
async fn data_file_paths(db: &Omnigraph, table_key: &str) -> Vec<(u64, Vec<String>)> {
    helpers::open_pinned_dataset_for_test(db, "main", table_key)
        .await
        .get_fragments()
        .iter()
        .map(|fragment| {
            (
                fragment.id() as u64,
                fragment
                    .metadata()
                    .files
                    .iter()
                    .map(|file| file.path.clone())
                    .collect(),
            )
        })
        .collect()
}

#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn apply_schema_drops_node_and_referencing_edge() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let before_version = db
        .snapshot_of(ReadTarget::branch("main"))
        .await
        .unwrap()
        .graph_manifest_version();

    // Drop the `Company` node type and the `WorksAt` edge that references it.
    // This emits two
    // `DropType` steps; apply tombstones both manifest entries.
    // Lance dataset files are retained, so time-travel back to the
    // pre-drop manifest version still resolves both tables.
    let desired = r#"
node Person {
    name: String @key
    age: I32?
}

edge Knows: Person -> Person {
    since: Date?
}
"#;

    // Confirm the plan emits both DropType steps.
    let plan = db.plan_schema(desired).await.unwrap();
    assert!(plan.supported, "drop-type plan must be supported");
    assert!(
        plan.steps.iter().any(|step| matches!(
            step,
            SchemaMigrationStep::DropType {
                type_kind: SchemaTypeKind::Node,
                name,
            } if name == "Company"
        )),
        "expected DropType {{ Node, Company }} in plan: {plan:?}",
    );
    assert!(
        plan.steps.iter().any(|step| matches!(
            step,
            SchemaMigrationStep::DropType {
                type_kind: SchemaTypeKind::Edge,
                name,
            } if name == "WorksAt"
        )),
        "expected DropType {{ Edge, WorksAt }} in plan: {plan:?}",
    );

    let result = db.apply_schema(desired).await.unwrap();
    assert!(result.supported);
    assert!(result.applied);

    let after_version = db
        .snapshot_of(ReadTarget::branch("main"))
        .await
        .unwrap()
        .graph_manifest_version();
    assert!(
        after_version > before_version,
        "manifest version should advance after the type drop; before={before_version}, after={after_version}",
    );

    // (a) Current snapshot: both manifest entries are gone.
    let current_snapshot = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
    assert!(
        current_snapshot.dataset("node:Company").is_none(),
        "current manifest must not list node:Company after the drop",
    );
    assert!(
        current_snapshot.dataset("edge:WorksAt").is_none(),
        "current manifest must not list edge:WorksAt after the drop",
    );
    // Person + Knows still present (Person wasn't dropped; Knows is in desired).
    assert!(
        current_snapshot.dataset("node:Person").is_some(),
        "node:Person must remain in the manifest",
    );

    // (b) Time travel: at the pre-drop manifest version, both dropped
    // tables are still listed. The drop is reversible via Lance's
    // version graph until `omnigraph cleanup` runs.
    let pre_drop_snapshot = db
        .snapshot_at_graph_manifest_version(before_version)
        .await
        .unwrap();
    assert!(
        pre_drop_snapshot.dataset("node:Company").is_some(),
        "pre-drop manifest must still list node:Company (time-travel reversibility)",
    );
    assert!(
        pre_drop_snapshot.dataset("edge:WorksAt").is_some(),
        "pre-drop manifest must still list edge:WorksAt (time-travel reversibility)",
    );

    // (c) Reopen consistency: drop is preserved across engine restart.
    let uri = dir.path().to_str().unwrap().to_string();
    drop(db);
    let reopened = Omnigraph::open(&uri).await.unwrap();
    let reopened_snapshot = reopened
        .snapshot_of(ReadTarget::branch("main"))
        .await
        .unwrap();
    assert!(
        reopened_snapshot.dataset("node:Company").is_none(),
        "after reopen, node:Company must still be absent from the current manifest",
    );
    assert!(
        reopened_snapshot.dataset("edge:WorksAt").is_none(),
        "after reopen, edge:WorksAt must still be absent from the current manifest",
    );
}

#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn apply_schema_drops_an_edge_type() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let before_version = db
        .snapshot_of(ReadTarget::branch("main"))
        .await
        .unwrap()
        .graph_manifest_version();

    // Drop only the `WorksAt` edge. This
    // emits `DropType { Edge, WorksAt }`; apply tombstones the
    // edge:WorksAt manifest entry. The Company node and Person node
    // remain intact.
    let desired = TEST_SCHEMA.replace("\nedge WorksAt: Person -> Company", "");

    let plan = db.plan_schema(&desired).await.unwrap();
    assert!(plan.supported);
    assert!(
        plan.steps.iter().any(|step| matches!(
            step,
            SchemaMigrationStep::DropType {
                type_kind: SchemaTypeKind::Edge,
                name,
            } if name == "WorksAt"
        )),
        "expected DropType {{ Edge, WorksAt }} in plan: {plan:?}",
    );

    let result = db.apply_schema(&desired).await.unwrap();
    assert!(result.applied);

    let after_version = db
        .snapshot_of(ReadTarget::branch("main"))
        .await
        .unwrap()
        .graph_manifest_version();
    assert!(after_version > before_version);

    let current_snapshot = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
    assert!(
        current_snapshot.dataset("edge:WorksAt").is_none(),
        "current manifest must not list edge:WorksAt",
    );
    // Other tables untouched.
    assert!(current_snapshot.dataset("node:Person").is_some());
    assert!(current_snapshot.dataset("node:Company").is_some());
    assert!(current_snapshot.dataset("edge:Knows").is_some());

    let pre_drop_snapshot = db
        .snapshot_at_graph_manifest_version(before_version)
        .await
        .unwrap();
    assert!(
        pre_drop_snapshot.dataset("edge:WorksAt").is_some(),
        "pre-drop manifest must still list edge:WorksAt",
    );
}

#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn apply_schema_rejects_adding_a_required_property_without_backfill() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let before_version = db
        .snapshot_of(ReadTarget::branch("main"))
        .await
        .unwrap()
        .graph_manifest_version();

    // Add `email: String` (required, non-nullable, no @rename_from). Existing
    // rows have no value to fill in, so this is unsupported in v1.
    let desired = TEST_SCHEMA.replace("    age: I32?\n}", "    age: I32?\n    email: String\n}");
    let err = db.apply_schema(&desired).await.unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("OG-MF-103"),
        "expected schema-lint code OG-MF-103 in error, got: {msg}"
    );
    assert_eq!(
        db.snapshot_of(ReadTarget::branch("main"))
            .await
            .unwrap()
            .graph_manifest_version(),
        before_version
    );
}

/// A new edge type with a non-zero `@card` minimum from an existing node type
/// would leave every existing source node below the minimum, so apply refuses
/// it before effects, like a required property. The same edge from a node type
/// the apply adds is admitted, and the minimum holds from the first write.
#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn apply_schema_rejects_a_card_minimum_edge_from_an_existing_node_type() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let before_version = db
        .snapshot_of(ReadTarget::branch("main"))
        .await
        .unwrap()
        .graph_manifest_version();

    let err = db
        .apply_schema(&format!(
            "{TEST_SCHEMA}\nedge Mentors: Person -> Person @card(1..)\n"
        ))
        .await
        .unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("OG-MF-107") && msg.contains("existing node type 'Person'"),
        "expected schema-lint code OG-MF-107 in error, got: {msg}"
    );
    assert_eq!(
        db.snapshot_of(ReadTarget::branch("main"))
            .await
            .unwrap()
            .graph_manifest_version(),
        before_version,
        "the refused apply must not publish"
    );

    db.apply_schema(&format!(
        "{TEST_SCHEMA}\nnode Team {{\n    name: String @key\n}}\n\
         edge LedBy: Team -> Person @card(1..1)\n"
    ))
    .await
    .expect("a @card minimum from a node type added in the same apply has no existing source");
    let err = db
        .load_jsonl(
            r#"{"type":"Team","data":{"name":"core"}}"#,
            LoadMode::Insert,
        )
        .await
        .expect_err("a Team written without its LedBy edge is below @card(1..1)");
    assert!(
        err.to_string()
            .contains("@card violation on edge LedBy: source 'core' has 0 edges (min 1)"),
        "got: {err}"
    );
}

/// One `Chunk` type with a source edge per source kind (#1403). Declared
/// `@card(1..1)` each, every chunk needs one edge of EVERY kind, so a chunk
/// with only its real source is refused. Relaxing the bounds to `@card(0..1)`
/// is a metadata-only apply: every stored edge count that met the old range
/// meets the wider one, so no table is written and the new bounds hold from
/// the next write. A tighter range would need a scan of the stored counts,
/// so it still plans as unsupported.
#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn relaxing_edge_cardinality_applies_as_metadata_issue_1403() {
    const SOURCES: &str = "node Transcript {\n    slug: String @key\n}\n\
        node WebPage {\n    slug: String @key\n}\n\
        node LinkedInPost {\n    slug: String @key\n}\n\
        node Chunk {\n    slug: String @key\n    source_kind: enum(transcript, webpage, other)?\n}\n";
    let schema = |card: &str| {
        format!(
            "{SOURCES}edge ChunkFromTranscript: Chunk -> Transcript @card({card})\n\
             edge ChunkFromWebPage: Chunk -> WebPage @card({card})\n\
             edge ChunkFromLinkedInPost: Chunk -> LinkedInPost @card({card})\n"
        )
    };
    let web_page_chunk = |chunk: &str, page: &str| {
        format!(
            "{{\"type\":\"WebPage\",\"data\":{{\"slug\":\"{page}\"}}}}\n\
             {{\"type\":\"Chunk\",\"data\":{{\"slug\":\"{chunk}\",\"source_kind\":\"webpage\"}}}}\n\
             {{\"edge\":\"ChunkFromWebPage\",\"from\":\"{chunk}\",\"to\":\"{page}\",\"data\":{{}}}}"
        )
    };
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(Omnigraph::init(uri, &schema("1..1")).await.unwrap());
    // A chunk carrying one edge of every kind is valid under `1..1`.
    db.load_jsonl(
        "{\"type\":\"Transcript\",\"data\":{\"slug\":\"t1\"}}\n\
         {\"type\":\"WebPage\",\"data\":{\"slug\":\"w1\"}}\n\
         {\"type\":\"LinkedInPost\",\"data\":{\"slug\":\"l1\"}}\n\
         {\"type\":\"Chunk\",\"data\":{\"slug\":\"c-all\",\"source_kind\":\"other\"}}\n\
         {\"edge\":\"ChunkFromTranscript\",\"from\":\"c-all\",\"to\":\"t1\",\"data\":{}}\n\
         {\"edge\":\"ChunkFromWebPage\",\"from\":\"c-all\",\"to\":\"w1\",\"data\":{}}\n\
         {\"edge\":\"ChunkFromLinkedInPost\",\"from\":\"c-all\",\"to\":\"l1\",\"data\":{}}",
        LoadMode::Insert,
    )
    .await
    .expect("a chunk with one edge of every source kind meets @card(1..1)");

    // The reported refusal: a web-page chunk lacks the other two sources.
    let err = db
        .load_jsonl(&web_page_chunk("c-web", "w2"), LoadMode::Insert)
        .await
        .expect_err("@card(1..1) on every source edge needs all three");
    assert!(
        err.to_string()
            .contains("@card violation on edge ChunkFrom")
            && err
                .to_string()
                .contains("source 'c-web' has 0 edges (min 1)"),
        "got: {err}"
    );

    let relaxed = schema("0..1");
    let plan = db.plan_schema(&relaxed).await.unwrap();
    assert!(plan.supported, "relaxing @card must plan: {:?}", plan.steps);
    for edge in [
        "ChunkFromTranscript",
        "ChunkFromWebPage",
        "ChunkFromLinkedInPost",
    ] {
        assert!(
            plan.steps.contains(&SchemaMigrationStep::RelaxCardinality {
                type_name: edge.to_string(),
                from: Cardinality {
                    min: 1,
                    max: Some(1)
                },
                to: Cardinality {
                    min: 0,
                    max: Some(1)
                },
            }),
            "expected a RelaxCardinality step for {edge}: {:?}",
            plan.steps
        );
    }

    let edge_versions = |snapshot: &omnigraph::db::Snapshot| {
        [
            "edge:ChunkFromTranscript",
            "edge:ChunkFromWebPage",
            "edge:ChunkFromLinkedInPost",
        ]
        .map(|key| snapshot.dataset(key).unwrap().published_dataset_version)
    };
    let before = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
    let original = checked_fingerprint(&db, "main").await;
    let applied = db
        .apply_schema(&relaxed)
        .await
        .expect("relaxing @card applies");
    assert!(applied.applied);
    let after = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
    assert_eq!(
        edge_versions(&before),
        edge_versions(&after),
        "relaxing @card writes no edge table"
    );
    assert!(after.graph_manifest_version() > before.graph_manifest_version());
    let changed = checked_fingerprint(&db, "main").await;
    assert_ne!(original.schema_digest, changed.schema_digest);
    assert_ne!(original.graph_digest, changed.graph_digest);
    assert_eq!(original.types, changed.types);

    db.load_jsonl(&web_page_chunk("c-web", "w2"), LoadMode::Insert)
        .await
        .expect("a chunk with only its real source loads under @card(0..1)");
    let qr = query_main(
        &db,
        "query sources() { match { $c: Chunk, $c chunkFromWebPage $w, $c.slug = \"c-web\" } return { $c.source_kind, $w.slug } }",
        "sources",
        &params(&[]),
    )
    .await
    .unwrap();
    assert_eq!(qr.num_rows(), 1);

    // The relaxed maximum still holds, and one bad chunk refuses its whole
    // batch: the valid chunk beside it is not published.
    let commits = db.list_commits(None).await.unwrap().len();
    let err = db
        .load_jsonl(
            &format!(
                "{}\n{}\n{{\"edge\":\"ChunkFromWebPage\",\"from\":\"c-two\",\"to\":\"w1\",\"data\":{{}}}}",
                web_page_chunk("c-ok", "w3"),
                web_page_chunk("c-two", "w4")
            ),
            LoadMode::Insert,
        )
        .await
        .expect_err("two web-page sources exceed @card(0..1)");
    assert!(
        err.to_string().contains(
            "@card violation on edge ChunkFromWebPage: source 'c-two' has 2 edges (max 1)"
        ),
        "got: {err}"
    );
    assert_eq!(db.list_commits(None).await.unwrap().len(), commits);
    let qr = query_main(
        &db,
        "query ok() { match { $c: Chunk, $c.slug = \"c-ok\" } return { $c.slug } }",
        "ok",
        &params(&[]),
    )
    .await
    .unwrap();
    assert_eq!(qr.num_rows(), 0, "the refused batch publishes nothing");

    // Lifting the maximum is a relaxation too.
    db.apply_schema(&schema("0.."))
        .await
        .expect("lifting the @card maximum applies");
    // Raising a minimum or lowering a maximum needs the stored counts checked,
    // which apply does not do: both still plan as unsupported.
    for tighter in [schema("1.."), schema("0..1")] {
        let plan = db.plan_schema(&tighter).await.unwrap();
        assert!(!plan.supported, "tightening @card must not plan");
        assert!(
            plan.steps.iter().any(|step| matches!(
                step,
                SchemaMigrationStep::UnsupportedChange { reason, .. }
                    if reason.contains("tightening cardinality on edge 'ChunkFromWebPage'")
            )),
            "got: {:?}",
            plan.steps
        );
    }
}

#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn plan_schema_for_property_type_narrowing_is_not_supported() {
    // Symmetric companion to `apply_schema_unsupported_plan_does_not_advance_manifest`,
    // which exercises widening (I32 -> I64). Narrowing (I64 -> I32) is also
    // unsupported in v1, and should be flagged at plan time so callers can
    // route to a manual-migration path before invoking apply.
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();

    let initial = TEST_SCHEMA.replace("age: I32?", "age: I64?");
    let db = helpers::session(Omnigraph::init(uri, &initial).await.unwrap());
    db.load_jsonl(TEST_DATA, LoadMode::Overwrite).await.unwrap();

    let plan = db.plan_schema(TEST_SCHEMA).await.unwrap();
    assert!(
        !plan.supported,
        "narrowing I64 -> I32 must not be supported"
    );
    assert!(plan.steps.iter().any(|step| matches!(
        step,
        SchemaMigrationStep::UnsupportedChange { code, .. }
            if code.as_deref() == Some("OG-MF-106")
    )));
}

#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn apply_schema_pure_type_rename_preserves_identity_path_and_version() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let initial = TEST_SCHEMA.replace("    age: I32?", "    age: I32?\n    avatar: Blob?");
    let data = TEST_DATA.replace(
        r#"{"name": "Alice", "age": 30}"#,
        r#"{"name": "Alice", "age": 30, "avatar": "base64:QXZhdGFy"}"#,
    );
    let db = helpers::session(Omnigraph::init(uri, &initial).await.unwrap());
    db.load_jsonl(&data, LoadMode::Overwrite).await.unwrap();
    db.ensure_indices_as(None).await.unwrap();
    let before_snapshot_id = db.resolve_snapshot("main").await.unwrap();
    let before_snapshot = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
    let before_version = before_snapshot.graph_manifest_version();
    let before = before_snapshot.dataset("node:Person").unwrap().clone();
    let before_type_id = db.catalog().type_id("Person").unwrap();
    let before_incarnation = db.catalog().table_incarnation_id("Person").unwrap();
    let before_name_property_id = db.catalog().property_id("Person", "name").unwrap();
    let people_before = count_rows(&db, "node:Person").await;
    // Each reader starts from Person. Only the first observes the unchanged
    // pin under Human, the second must account for four untouched rows too.
    let immediate = Omnigraph::open(uri).await.unwrap();
    let delayed = Omnigraph::open(uri).await.unwrap();
    let mut original = checked_fingerprint(&immediate, "main").await;
    assert_eq!(original, checked_fingerprint(&delayed, "main").await);
    let before_avatar = db
        .read_blob_at(
            ReadTarget::branch("main"),
            node_blob_cell("Person", "Alice", "avatar"),
        )
        .await
        .unwrap();
    let BlobContent::Managed {
        etag: before_avatar_etag,
        ..
    } = before_avatar.content
    else {
        panic!("fixture avatar must be managed")
    };

    let desired = r#"
node Human @rename_from(Person) {
    name: String @key
    age: I32?
    avatar: Blob?
}

node Company {
    name: String @key
}

edge Knows: Human -> Human {
    since: Date?
}

edge WorksAt: Human -> Company
"#;

    let result = db.apply_schema(desired).await.unwrap();
    assert!(result.supported && result.applied);
    assert!(result.steps.iter().any(|step| matches!(
        step,
        SchemaMigrationStep::RenameType {
            type_kind: SchemaTypeKind::Node,
            from,
            to,
        } if from == "Person" && to == "Human"
    )));
    assert!(
        !result.steps.iter().any(|step| matches!(
            step,
            SchemaMigrationStep::AddProperty { .. }
                | SchemaMigrationStep::RenameProperty { .. }
                | SchemaMigrationStep::DropProperty { .. }
        )),
        "pure rename unexpectedly planned a table rewrite: {:?}",
        result.steps
    );

    let after_snapshot = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
    let after = after_snapshot.dataset("node:Human").unwrap();
    assert_eq!(after.dataset_path, before.dataset_path);
    assert_eq!(
        after.published_dataset_version,
        before.published_dataset_version
    );
    assert_eq!(db.catalog().type_id("Human"), Some(before_type_id));
    assert_eq!(
        db.catalog().table_incarnation_id("Human"),
        Some(before_incarnation)
    );
    assert_eq!(
        db.catalog().property_id("Human", "name"),
        Some(before_name_property_id)
    );
    assert_eq!(count_rows(&db, "node:Human").await, people_before);
    assert!(after_snapshot.dataset("node:Person").is_none());

    let renamed = checked_fingerprint(&immediate, "main").await;
    assert_ne!(original.schema_digest, renamed.schema_digest);
    assert_ne!(original.graph_digest, renamed.graph_digest);
    let person = original.types.iter().find(|t| t.name == "Person").unwrap();
    let human = renamed.types.iter().find(|t| t.name == "Human").unwrap();
    assert_eq!(human.row_count, 4);
    assert_ne!(person.content_digest, human.content_digest);

    let current_avatar = read_managed_blob_bytes(
        &db,
        ReadTarget::branch("main"),
        node_blob_cell("Human", "Alice", "avatar"),
    )
    .await;
    assert_eq!(&current_avatar[..], b"Avatar");
    let renamed_avatar = db
        .read_blob_at(
            ReadTarget::branch("main"),
            node_blob_cell("Human", "Alice", "avatar"),
        )
        .await
        .unwrap();
    let BlobContent::Managed {
        etag: renamed_avatar_etag,
        ..
    } = renamed_avatar.content
    else {
        panic!("renamed avatar must remain managed")
    };
    assert_eq!(
        renamed_avatar_etag, before_avatar_etag,
        "a pure type alias rename over the same exact table version must preserve the Blob ETag"
    );
    let historical_avatar = read_managed_blob_bytes(
        &db,
        ReadTarget::snapshot(before_snapshot_id.clone()),
        node_blob_cell("Human", "Alice", "avatar"),
    )
    .await;
    assert_eq!(
        &historical_avatar[..],
        b"Avatar",
        "the current type alias must bind the same stable table identity in a pre-rename snapshot"
    );
    let retired_type_error = db
        .read_blob_at(
            ReadTarget::branch("main"),
            node_blob_cell("Person", "Alice", "avatar"),
        )
        .await
        .expect_err("the retired type alias must not remain addressable");
    assert!(matches!(
        retired_type_error,
        OmniError::Manifest(ref error) if error.kind == ManifestErrorKind::BadRequest
    ));

    let historical_snapshot = db
        .snapshot_at_graph_manifest_version(before_version)
        .await
        .unwrap();
    let historical = historical_snapshot.dataset("node:Person").unwrap();
    assert_eq!(historical.dataset_path, before.dataset_path);
    assert_eq!(historical.dataset_path, after.dataset_path);
    assert_eq!(
        historical.published_dataset_version,
        before.published_dataset_version
    );
    assert!(historical_snapshot.dataset("node:Human").is_none());

    db.load_jsonl(
        r#"{"type":"Human","data":{"name":"Eve"}}"#,
        LoadMode::Insert,
    )
    .await
    .unwrap();
    let appended = checked_fingerprint(&delayed, "main").await;
    let five = appended.types.iter().find(|t| t.name == "Human").unwrap();
    assert_eq!(five.row_count, 5);
    assert_ne!(human.content_digest, five.content_digest);
    assert_ne!(renamed.graph_digest, appended.graph_digest);

    // The historical read above uses today's alias. A fingerprint must
    // still name Person and encode the schema that published its rows.
    original.branch = None;
    assert_eq!(
        db.fingerprint(ReadTarget::snapshot(before_snapshot_id))
            .await
            .unwrap(),
        original
    );
}

#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn apply_schema_rename_and_property_drop_then_cleanup_reclaims_source_incarnation() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let before_snapshot = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
    let before_manifest_version = before_snapshot.graph_manifest_version();
    let before = before_snapshot.dataset("node:Person").unwrap().clone();

    let desired = r#"
node Human @rename_from(Person) {
    name: String @key
}

node Company {
    name: String @key
}

edge Knows: Human -> Human {
    since: Date?
}

edge WorksAt: Human -> Company
"#;
    let result = db.apply_schema(desired).await.unwrap();
    assert!(result.applied);
    assert!(result.steps.iter().any(|step| matches!(
        step,
        SchemaMigrationStep::DropProperty { type_name, .. } if type_name == "Human"
    )));

    let after_snapshot = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
    let after = after_snapshot.dataset("node:Human").unwrap();
    assert_eq!(after.dataset_path, before.dataset_path);
    assert!(after.published_dataset_version > before.published_dataset_version);
    assert!(after_snapshot.dataset("node:Person").is_none());
    drop(before_snapshot);
    reclaim_dropped_history(&db).await;
    assert!(
        db.snapshot_at_graph_manifest_version(before_manifest_version)
            .await
            .unwrap()
            .open_dataset("node:Person")
            .await
            .is_err(),
        "cleanup must reclaim the renamed source incarnation's prior version"
    );
}

/// A drop's prior version is a pin that `cleanup` reclaims once `--keep`
/// prunes the `__manifest` version naming it.
async fn reclaim_dropped_history(db: &Session) {
    let stats = db
        .cleanup_as(
            omnigraph::db::CleanupPolicyOptions {
                keep_versions: Some(1),
                older_than: None,
            },
            None,
        )
        .await
        .unwrap();
    for row in &stats {
        assert!(row.error.is_none(), "{row:?}");
    }
}

#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn apply_schema_renames_node_type_via_rename_from_and_preserves_rows() {
    // Covers the stable-type-id contract: renaming a type preserves the
    // underlying Lance dataset (by stable id), so existing rows survive the
    // rename and become queryable under the new table key. This is the
    // "supported" half of the destructive-vs-supported boundary that the
    // rejections above cover.
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let initial = TEST_SCHEMA.replace("    age: I32?", "    age: I32?\n    avatar: Blob?");
    let data = TEST_DATA.replace(
        r#"{"name": "Alice", "age": 30}"#,
        r#"{"name": "Alice", "age": 30, "avatar": "base64:QXZhdGFy"}"#,
    );
    let db = helpers::session(Omnigraph::init(uri, &initial).await.unwrap());
    db.load_jsonl(&data, LoadMode::Overwrite).await.unwrap();
    let before_snapshot_id = db.resolve_snapshot("main").await.unwrap();
    let before = db
        .snapshot_of(ReadTarget::branch("main"))
        .await
        .unwrap()
        .dataset("node:Person")
        .unwrap()
        .clone();
    let before_type_id = db.catalog().type_id("Person").unwrap();
    let before_incarnation = db.catalog().table_incarnation_id("Person").unwrap();
    let before_name_property_id = db.catalog().property_id("Person", "name").unwrap();
    let before_avatar_property_id = db.catalog().property_id("Person", "avatar").unwrap();
    let people_before = count_rows(&db, "node:Person").await;
    assert!(
        people_before > 0,
        "fixture should seed Person rows for this test to be meaningful"
    );

    // Rename Person -> Human, the keying property name -> full_name, and the
    // Blob property avatar -> portrait.
    // Edges that referenced Person must update to Human in the same migration.
    let desired = r#"
node Human @rename_from(Person) {
    full_name: String @key @rename_from(name)
    age: I32?
    portrait: Blob? @rename_from(avatar)
}

node Company {
    name: String @key
}

edge Knows: Human -> Human {
    since: Date?
}

edge WorksAt: Human -> Company
"#;

    let result = db.apply_schema(desired).await.unwrap();
    assert!(result.supported && result.applied);

    // Type rename is emitted as a RenameType step.
    assert!(
        result.steps.iter().any(|step| matches!(
            step,
            SchemaMigrationStep::RenameType {
                type_kind: SchemaTypeKind::Node,
                from,
                to,
            } if from == "Person" && to == "Human"
        )),
        "expected RenameType Person -> Human in {:?}",
        result.steps
    );
    // Property rename rides along under the new type name.
    assert!(
        result.steps.iter().any(|step| matches!(
            step,
            SchemaMigrationStep::RenameProperty {
                type_kind: SchemaTypeKind::Node,
                type_name,
                from,
                to,
            } if type_name == "Human" && from == "name" && to == "full_name"
        )),
        "expected RenameProperty name -> full_name on Human in {:?}",
        result.steps
    );

    // Rows survive: table key now resolves under the new type name and the
    // old key is gone.
    let after_snapshot = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
    let after = after_snapshot.dataset("node:Human").unwrap();
    assert_eq!(after.dataset_path, before.dataset_path);
    assert!(
        after.published_dataset_version > before.published_dataset_version,
        "property rename must rewrite the same table rather than rematerialize it"
    );
    assert_eq!(db.catalog().type_id("Human"), Some(before_type_id));
    assert_eq!(
        db.catalog().table_incarnation_id("Human"),
        Some(before_incarnation)
    );
    assert_eq!(
        db.catalog().property_id("Human", "full_name"),
        Some(before_name_property_id)
    );
    assert_eq!(
        db.catalog().property_id("Human", "portrait"),
        Some(before_avatar_property_id)
    );
    assert_eq!(count_rows(&db, "node:Human").await, people_before);
    assert!(
        after_snapshot.dataset("node:Person").is_none(),
        "old node:Person table key should be unmapped after rename"
    );

    let current_portrait = read_managed_blob_bytes(
        &db,
        ReadTarget::branch("main"),
        node_blob_cell("Human", "Alice", "portrait"),
    )
    .await;
    assert_eq!(&current_portrait[..], b"Avatar");

    let historical_error = db
        .read_blob_at(
            ReadTarget::snapshot(before_snapshot_id),
            node_blob_cell("Human", "Alice", "portrait"),
        )
        .await
        .expect_err("the current property alias must not guess across a v6 historical rewrite");
    assert!(
        matches!(
            historical_error,
            OmniError::Manifest(ref error)
                if error.kind == ManifestErrorKind::BadRequest
                    && error.message
                        == "Blob property 'Human.portrait' is unavailable at the selected target"
        ),
        "the current type alias must bind the pre-rename table, then the unavailable current property alias must be BadRequest; got {historical_error:?}"
    );
    for retired_cell in [
        node_blob_cell("Person", "Alice", "avatar"),
        node_blob_cell("Human", "Alice", "avatar"),
    ] {
        let error = db
            .read_blob_at(ReadTarget::branch("main"), retired_cell)
            .await
            .expect_err("retired type/property aliases must not remain addressable");
        assert!(matches!(
            error,
            OmniError::Manifest(ref manifest)
                if manifest.kind == ManifestErrorKind::BadRequest
        ));
    }
}

#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn fingerprint_uses_effective_key_order_independently_of_property_allocations() {
    const BASE: &str = "node Anchor { name: String @key }";
    for (declaration, endpoints, row) in [
        (
            "node Pair",
            "",
            r#"{"type":"Pair","data":{"aaaa":"A","zzzz":"Z"}}"#,
        ),
        (
            "edge Pair: Anchor -> Anchor",
            "@src, @dst, ",
            r#"{"edge":"Pair","from":"a","to":"a","data":{"aaaa":"A","zzzz":"Z"}}"#,
        ),
    ] {
        let initial = format!(
            "{BASE}\n{declaration} {{ alpha: String zeta: String @key({endpoints}alpha, zeta) }}"
        );
        let desired = format!(
            r#"{BASE}
{declaration} {{
    aaaa: String @rename_from(zeta)
    zzzz: String @rename_from(alpha)
    @key({endpoints}aaaa, zzzz)
}}"#
        );
        let final_schema = format!(
            "{BASE}\n{declaration} {{ aaaa: String zzzz: String @key({endpoints}aaaa, zzzz) }}"
        );
        let key = |db: &Omnigraph| {
            let catalog = db.catalog();
            if endpoints.is_empty() {
                catalog.node_types["Pair"].key.clone().unwrap()
            } else {
                catalog.edge_types["Pair"].key.clone().unwrap()
            }
        };
        let evolved_dir = tempfile::tempdir().unwrap();
        let evolved = Omnigraph::init(evolved_dir.path().to_str().unwrap(), &initial)
            .await
            .unwrap();
        checked_fingerprint(&evolved, "main").await;
        assert!(evolved.apply_schema(&desired).await.unwrap().applied);
        let fresh_dir = tempfile::tempdir().unwrap();
        let fresh = helpers::session(
            Omnigraph::init(fresh_dir.path().to_str().unwrap(), &final_schema)
                .await
                .unwrap(),
        );
        assert!(key(&evolved).ends_with(&["zzzz".into(), "aaaa".into()]));
        assert!(key(&fresh).ends_with(&["aaaa".into(), "zzzz".into()]));
        let crossed = checked_fingerprint(&evolved, "main").await;
        let lexical = checked_fingerprint(&fresh, "main").await;
        assert_eq!(crossed.types, lexical.types);
        assert_ne!(crossed.schema_digest, lexical.schema_digest);
        assert_ne!(crossed.graph_digest, lexical.graph_digest);

        // Adding Pair later shifts both property IDs while preserving the tuple.
        let later_dir = tempfile::tempdir().unwrap();
        let later = helpers::session(
            Omnigraph::init(later_dir.path().to_str().unwrap(), BASE)
                .await
                .unwrap(),
        );
        assert!(later.apply_schema(&final_schema).await.unwrap().applied);
        assert_eq!(key(&later), key(&fresh));
        for property in ["aaaa", "zzzz"] {
            assert_ne!(
                later.catalog().property_id("Pair", property).unwrap(),
                fresh.catalog().property_id("Pair", property).unwrap()
            );
        }
        let data = format!("{{\"type\":\"Anchor\",\"data\":{{\"name\":\"a\"}}}}\n{row}");
        for db in [&fresh, &later] {
            db.load_jsonl(&data, LoadMode::Overwrite).await.unwrap();
        }
        let added = checked_fingerprint(&later, "main").await;
        let seeded = checked_fingerprint(&fresh, "main").await;
        assert_eq!(added.schema_digest, seeded.schema_digest);
        assert_eq!(added.types, seeded.types);
        assert_eq!(added.graph_digest, seeded.graph_digest);
    }
}

#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn composite_key_identity_survives_lexically_crossing_property_renames() {
    let initial = r#"
node Pair {
    alpha: String
    zeta: String
    label: String
    @key(alpha, zeta)
}
"#;
    let desired = r#"
node Pair {
    aaaa: String @rename_from(zeta)
    zzzz: String @rename_from(alpha)
    label: String
    @key(aaaa, zzzz)
}
"#;
    let mutation = r#"
query put_pair($aaaa: String, $zzzz: String, $label: String) {
    replace Pair { aaaa: $aaaa, zzzz: $zzzz, label: $label }
}
"#;

    let dir = tempfile::tempdir().unwrap();
    let db = helpers::session(
        Omnigraph::init(dir.path().to_str().unwrap(), initial)
            .await
            .unwrap(),
    );
    db.load_jsonl(
        r#"{"type":"Pair","data":{"alpha":"A","zeta":"Z","label":"before"}}"#,
        LoadMode::Insert,
    )
    .await
    .unwrap();
    let canonical_id = r#"["A","Z"]"#;
    assert_eq!(
        collect_column_strings(&read_table(&db, "node:Pair").await, "__id"),
        [canonical_id]
    );
    let alpha_id = db.catalog().property_id("Pair", "alpha").unwrap();
    let zeta_id = db.catalog().property_id("Pair", "zeta").unwrap();

    let applied = db.apply_schema(desired).await.unwrap();
    assert!(applied.supported && applied.applied);
    assert_eq!(
        db.catalog().node_types["Pair"].key.as_deref(),
        Some(&["zzzz".to_string(), "aaaa".to_string()][..]),
        "runtime key order follows stable property identity across lexical crossing"
    );
    assert_eq!(db.catalog().property_id("Pair", "zzzz"), Some(alpha_id));
    assert_eq!(db.catalog().property_id("Pair", "aaaa"), Some(zeta_id));
    assert_eq!(
        collect_column_strings(&read_table(&db, "node:Pair").await, "__id"),
        [canonical_id],
        "schema rewrite must retain the existing physical identity"
    );

    db.mutate(
        "main",
        mutation,
        "put_pair",
        &params(&[("$aaaa", "Z"), ("$zzzz", "A"), ("$label", "after")]),
    )
    .await
    .unwrap();

    let rows = read_table(&db, "node:Pair").await;
    assert_eq!(count_rows(&db, "node:Pair").await, 1);
    assert_eq!(collect_column_strings(&rows, "__id"), [canonical_id]);
    assert_eq!(collect_column_strings(&rows, "label"), ["after"]);
    assert_exact_id_primary_key(&db, "node:Pair").await;
}

#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn apply_schema_drop_then_same_name_readd_mints_new_identity_and_path() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = Omnigraph::init(
        uri,
        r#"
node Person { name: String @key }
node Anchor { name: String @key }
"#,
    )
    .await
    .unwrap();
    let db = helpers::session(db);
    db.load_jsonl(
        r#"{"type":"Person","data":{"name":"Eve"}}"#,
        LoadMode::Insert,
    )
    .await
    .unwrap();
    let original = checked_fingerprint(&db, "main").await;
    let before = db
        .snapshot_of(ReadTarget::branch("main"))
        .await
        .unwrap()
        .dataset("node:Person")
        .unwrap()
        .clone();
    let before_type_id = db.catalog().type_id("Person").unwrap();
    let before_incarnation = db.catalog().table_incarnation_id("Person").unwrap();

    db.apply_schema("node Anchor { name: String @key }")
        .await
        .unwrap();
    assert!(
        db.snapshot_of(ReadTarget::branch("main"))
            .await
            .unwrap()
            .dataset("node:Person")
            .is_none()
    );

    db.apply_schema(
        r#"
node Person { name: String @key }
node Anchor { name: String @key }
"#,
    )
    .await
    .unwrap();
    let after_snapshot = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
    let after = after_snapshot.dataset("node:Person").unwrap();
    assert_ne!(db.catalog().type_id("Person"), Some(before_type_id));
    assert_ne!(
        db.catalog().table_incarnation_id("Person"),
        Some(before_incarnation)
    );
    assert_ne!(after.dataset_path, before.dataset_path);
    assert_eq!(after.published_dataset_version, 1);
    let recreated = checked_fingerprint(&db, "main").await;
    assert_eq!(original.schema_digest, recreated.schema_digest);
    assert_ne!(original.graph_digest, recreated.graph_digest);
    assert_eq!(
        recreated
            .types
            .iter()
            .find(|t| t.name == "Person")
            .unwrap()
            .row_count,
        0
    );
}

// ─── Drops reclaim at cleanup, never at apply ────────────────────────────────
//
// Apply reclaims nothing: the prior table version (where a dropped column
// lived) stays pinned by the older `__manifest` versions, so
// `snapshot_at_graph_manifest_version(pre_drop)` still reads it. It becomes
// unreachable once `omnigraph cleanup --keep 1` stops retaining those versions
// and the collector reclaims its manifest. The dropped values stay in the
// current data files until optimize rewrites them;
// `maintenance.rs::optimize_then_cleanup_erases_dropped_property_values` owns
// that erasure.

#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn apply_schema_property_drop_is_reclaimed_by_cleanup_not_apply() {
    use arrow_array::Array;
    use futures::TryStreamExt;

    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let before_version = db
        .snapshot_of(ReadTarget::branch("main"))
        .await
        .unwrap()
        .graph_manifest_version();

    // Drop the `age` column, a metadata-only change of the table.
    let desired = TEST_SCHEMA.replace("    age: I32?\n", "");
    let result = db.apply_schema(&desired).await.unwrap();
    assert!(result.applied);

    // Current snapshot: column gone from the dataset schema.
    let current_snapshot = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
    let current_ds = current_snapshot.open_dataset("node:Person").await.unwrap();
    let current_fields = current_ds
        .schema()
        .fields
        .iter()
        .map(|f| f.name.clone())
        .collect::<Vec<_>>();
    assert!(
        !current_fields.iter().any(|f| f == "age"),
        "current Person schema must not include 'age' after the drop; got {current_fields:?}",
    );

    // Before cleanup the pre-drop snapshot still reads the dropped column's
    // values from its data files.
    let pre_drop = db
        .snapshot_at_graph_manifest_version(before_version)
        .await
        .unwrap();
    let pre_drop_ds = pre_drop.open_dataset("node:Person").await.unwrap();
    let mut scanner = pre_drop_ds.scan();
    scanner.project(&["age"]).unwrap();
    let batches: Vec<arrow_array::RecordBatch> = scanner
        .try_into_stream()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut ages = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column_by_name("age")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow_array::Int32Array>()
                .unwrap()
                .iter()
                .flatten()
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    ages.sort_unstable();
    assert_eq!(
        ages,
        [25, 28, 30, 35],
        "before cleanup, the pre-drop snapshot must still read the dropped 'age' values"
    );

    // The policy cannot reclaim an active historical read. Once every
    // reader is gone, the same policy must reclaim the old version.
    reclaim_dropped_history(&db).await;
    assert!(pre_drop.open_dataset("node:Person").await.is_ok());
    drop((scanner, pre_drop_ds, pre_drop));
    reclaim_dropped_history(&db).await;
    let pre_drop = db
        .snapshot_at_graph_manifest_version(before_version)
        .await
        .unwrap();
    let open_result = pre_drop.open_dataset("node:Person").await;
    assert!(
        matches!(
            open_result,
            Err(OmniError::HistoricalVersionReclaimed { .. })
        ),
        "the pre-drop Person version was reclaimed, got {open_result:?}",
    );
    // A new historical view of a surviving table cannot resurrect an
    // already missing pin or cause the next cleanup to report corruption.
    reclaim_dropped_history(&db).await;
    assert!(pre_drop.open_dataset("node:Company").await.is_ok());
}

// Schema apply records index intent but
// performs no physical index work. That decoupling is load-bearing for a
// `Vector @index` on a 0-row table: Lance cannot train IVF centroids on no
// vectors, yet the logical migration must still succeed. A later
// `ensure_indices` / `optimize` materializes every buildable declaration once
// data exists and reports an untrainable vector column as pending meanwhile.
#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn apply_schema_defers_vector_index_on_empty_table() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();

    // init does not build indices, so the declared-but-unbuilt vector index
    // sits harmless on the empty table (this is how it survived earlier
    // applies that never touched the table).
    // `slug` is the user @key; omnigraph injects its own internal `id` column,
    // so the key field must not be named `id`.
    let v1 = "node Doc {\n    \
        slug: String @key\n    \
        body: String?\n    \
        embedding: Vector(8) @index\n\
        }\n";
    let db = helpers::session(Omnigraph::init(uri, v1).await.unwrap());

    // Add an unrelated scalar @index on `body`. Schema apply must record both
    // declarations without trying to build either one or train the empty vector.
    let v2 = "node Doc {\n    \
        slug: String @key\n    \
        body: String? @index\n    \
        embedding: Vector(8) @index\n\
        }\n";
    let result = db
        .apply_schema(v2)
        .await
        .expect("schema apply must succeed: an empty-table vector @index is deferred, not fatal");
    assert!(result.applied, "the scalar @index change must apply");

    // The deferred declarations are not dropped: after data arrives, the
    // explicit reconciler materializes every buildable index without error.
    db.load_jsonl(r#"{"type":"Doc","data":{"slug":"d1","body":"hello","embedding":[0.1,0.2,0.3,0.4,0.5,0.6,0.7,0.8]}}"#, LoadMode::Replace, )
    .await
    .expect("loading a Doc with an embedding must succeed");
    db.ensure_indices_as(None)
        .await
        .expect("the deferred vector index must build once the table has a trainable vector");
}

// Adding an `@index` to an existing column is a pure metadata change.
// Schema apply records the intent (the catalog/IR now declares the index) but
// must NOT build the index inline, so the table's data and manifest version are
// untouched. The physical index is materialized later by ensure_indices /
// optimize.
#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn index_only_constraint_apply_touches_no_table_data() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let v1 = "node Doc {\n    slug: String @key\n    n: I64\n}\n";
    let db = helpers::session(Omnigraph::init(uri, v1).await.unwrap());
    db.load_jsonl(
        r#"{"type":"Doc","data":{"slug":"d1","n":1}}"#,
        LoadMode::Replace,
    )
    .await
    .expect("load a Doc");

    let before = db
        .snapshot_of(ReadTarget::branch("main"))
        .await
        .unwrap()
        .dataset("node:Doc")
        .unwrap()
        .published_dataset_version;
    let before_commits = db.list_commits(None).await.unwrap();

    // Add an @index on the existing `n` column.
    let v2 = "node Doc {\n    slug: String @key\n    n: I64 @index\n}\n";
    let result = db
        .apply_schema(v2)
        .await
        .expect("index-only apply must succeed");
    assert!(result.applied, "the @index addition must apply");

    let after = db
        .snapshot_of(ReadTarget::branch("main"))
        .await
        .unwrap()
        .dataset("node:Doc")
        .unwrap()
        .published_dataset_version;
    assert_eq!(
        before, after,
        "adding an @index must not bump the table version (no inline index build)"
    );
    let after_commits = db.list_commits(None).await.unwrap();
    assert_eq!(
        after_commits.len(),
        before_commits.len() + 1,
        "metadata-only schema apply must still advance graph_head so it arbitrates concurrent prepared writes"
    );
}

// A full-text call answers with the index's analyzer at every schema apply.
// Lance applies the analyzer only through a segment of the index; with none,
// its flat path tokenizes bare, so "deep" misses "Deep Learning". Declaring a
// full-text `@index` on a populated table, and adding a full-text property,
// each publish an untrained segment that carries the analyzer; an evolution
// keeps the segment of a column it keeps or renames, and `ensure_indices`
// later builds the postings.
#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn full_text_analyzer_survives_schema_evolution_issue_904() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let v1 = "node Doc {\n    slug: String @key\n    body: String\n}\n";
    let db = helpers::session(Omnigraph::init(uri, v1).await.unwrap());
    db.load_jsonl(
        r#"{"type":"Doc","data":{"slug":"d1","body":"Deep Learning"}}
{"type":"Doc","data":{"slug":"d2","body":"deep dive"}}"#,
        LoadMode::Replace,
    )
    .await
    .unwrap();
    let search = |column: &'static str| {
        let db = &db;
        async move {
            let source = format!(
                "query docs($q: String) {{ match {{ $d: Doc, match_terms($d.{column}, terms($q, mode: any)) }} return {{ $d.slug }} }}"
            );
            first_column_sorted(
                &query_main(db, &source, "docs", &params(&[("q", "deep")]))
                    .await
                    .unwrap(),
            )
        }
    };
    let segments = |column: &'static str| {
        let db = &db;
        async move {
            let ds = open_pinned_dataset_for_test(db, "main", "node:Doc").await;
            let field = ds.schema().field(column).unwrap().id;
            ds.load_indices()
                .await
                .unwrap()
                .iter()
                .filter(|index| index.fields.contains(&field))
                .filter(|index| omnigraph_core::dataset_index::is_full_text_index(index))
                .map(|index| index.fragment_bitmap.as_ref().map(|bitmap| bitmap.len()))
                .collect::<Vec<_>>()
        }
    };

    // Declaring the full-text index publishes its analyzer with the contract.
    let declared = "node Doc {\n    slug: String @key\n    body: String @index(fulltext)\n}\n";
    let before = db
        .snapshot_of(ReadTarget::branch("main"))
        .await
        .unwrap()
        .dataset("node:Doc")
        .unwrap()
        .published_dataset_version;
    assert!(db.apply_schema(declared).await.unwrap().applied);
    let after = db
        .snapshot_of(ReadTarget::branch("main"))
        .await
        .unwrap()
        .dataset("node:Doc")
        .unwrap()
        .published_dataset_version;
    assert_eq!(after, before + 1, "the declaration is a table effect");
    assert_eq!(
        segments("body").await,
        [Some(0)],
        "one untrained segment: the analyzer without postings"
    );
    assert_eq!(search("body").await, ["d1", "d2"]);

    // Renaming the column keeps its segment (no second declaration), and an
    // added full-text property gets its own.
    let evolved = "node Doc {\n    slug: String @key\n    text: String @rename_from(body) @index(fulltext)\n    summary: String? @index(fulltext)\n}\n";
    assert!(db.apply_schema(evolved).await.unwrap().applied);
    assert_eq!(segments("text").await, [Some(0)]);
    assert_eq!(segments("summary").await, [Some(0)]);
    assert_eq!(search("text").await, ["d1", "d2"]);
    db.load_jsonl(
        r#"{"type":"Doc","data":{"slug":"d3","text":"Shallow","summary":"Deep Learning"}}"#,
        LoadMode::Replace,
    )
    .await
    .unwrap();
    assert_eq!(search("summary").await, ["d3"]);

    // The reconciler builds the postings over the declarations.
    db.ensure_indices_as(None).await.unwrap();
    assert_eq!(segments("text").await, [Some(2)]);
    assert_eq!(search("text").await, ["d1", "d2"]);
    assert_eq!(search("summary").await, ["d3"]);
}

// Changing a full-text field's profile is a schema change applied in place
// (the GQ 3 RFC, section 4, Schema: Text): the column's
// segments are replaced in the apply's publication by one built with the
// profile and certified with the field's analyzer fingerprint, so a
// certificate of the old analysis does not establish the new one; the
// reconciler rebuilds the postings once, with the profile. An index without
// `analyzer` is `english_v1`, so writing that profile out, or dropping it,
// changes no index. A rename keeps the fingerprint and the index. A reader
// that holds no schema (a raw scan filter) accepts any certified analysis.
#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn full_text_analyzer_change_is_applied_in_place_with_its_profile() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let schema = |column: &str, index: &str, rename: &str| {
        format!("node Doc {{\n    slug: String @key\n    {column}: String {rename}{index}\n}}\n")
    };
    let db = helpers::session(
        Omnigraph::init(uri, &schema("body", "@index(fulltext)", ""))
            .await
            .unwrap(),
    );
    db.load_jsonl(
        r#"{"type":"Doc","data":{"slug":"d1","body":"Runners were RUNNING"}}
{"type":"Doc","data":{"slug":"d2","body":"Café crème"}}"#,
        LoadMode::Replace,
    )
    .await
    .unwrap();
    db.ensure_indices_as(None).await.unwrap();
    let search = |column: &'static str, term: &'static str| {
        let db = &db;
        async move {
            let source = format!(
                "query docs($q: String) {{ match {{ $d: Doc, match_terms($d.{column}, terms($q, mode: any)) }} return {{ $d.slug }} }}"
            );
            first_column_sorted(
                &query_main(db, &source, "docs", &params(&[("q", term)]))
                    .await
                    .unwrap(),
            )
        }
    };
    // The segments over `column`: UUID and covered fragment count.
    let segments = |column: &'static str| {
        let db = &db;
        async move {
            let ds = open_pinned_dataset_for_test(db, "main", "node:Doc").await;
            let field = ds.schema().field(column).unwrap().id;
            let indices = ds.load_indices().await.unwrap();
            let segments = indices
                .iter()
                .filter(|index| index.fields == [field])
                .filter(|index| omnigraph_core::dataset_index::is_full_text_index(index))
                .cloned()
                .collect::<Vec<_>>();
            (ds, segments)
        }
    };
    let fingerprint = |column: &str| {
        db.catalog().node_types["Doc"]
            .full_text_fingerprints
            .get(column)
            .cloned()
    };
    let rebuild_required = |result: omnigraph_core::error::Result<()>| {
        matches!(
            result,
            Err(omnigraph_core::error::OmniError::FullTextIndexRebuildRequired { .. })
        )
    };
    // Qualify `index` for a field declaring `fingerprint` with `profile`, as
    // a binary whose native pipeline has parity with the profile analyzer
    // would; this binary's has none (no NFC step), so it refuses every one.
    let qualify = async |dataset: &lance::Dataset,
                         index: &lance_table::format::IndexMetadata,
                         fingerprint: &str,
                         profile: AnalyzerProfile| {
        let native = omnigraph_core::fts_analysis::measured(profile)
            .unwrap()
            .native
            .clone();
        assert!(rebuild_required(
            omnigraph_core::fts_compat::verify_index(dataset, index, fingerprint, profile).await
        ));
        omnigraph_core::fts_compat::verify_index_against(
            dataset,
            index,
            fingerprint,
            profile,
            &omnigraph_core::fts_analysis::MeasuredAnalysis {
                analyzer: native.clone(),
                native,
            },
        )
        .await
    };

    // An index without `analyzer` is `english_v1`: it stems and folds, and
    // its certificate names that profile's fingerprint.
    assert_eq!(search("body", "run").await, ["d1"]);
    assert_eq!(search("body", "cafe").await, ["d2"]);
    let (gq_2, gq_2_segments) = segments("body").await;
    assert_eq!(gq_2_segments.len(), 1);
    let default_english = fingerprint("body").expect("every full-text field has a fingerprint");
    qualify(
        &gq_2,
        &gq_2_segments[0],
        &default_english,
        AnalyzerProfile::EnglishV1,
    )
    .await
    .unwrap();

    // Declaring `standard_v1` replaces the segment by an untrained one built
    // with the profile and certified for the field's fingerprint.
    let result = db
        .apply_schema(&schema(
            "body",
            r#"@index(fulltext, analyzer: standard_v1)"#,
            "",
        ))
        .await
        .unwrap();
    assert!(result.applied);
    assert!(result.steps.iter().any(|step| matches!(
        step,
        SchemaMigrationStep::ChangeFullTextAnalysis { property_name, .. } if property_name == "body"
    )));
    let standard = fingerprint("body").expect("a declared profile has a fingerprint");
    let (declared, declared_segments) = segments("body").await;
    assert_eq!(declared_segments.len(), 1);
    assert_ne!(declared_segments[0].uuid, gq_2_segments[0].uuid);
    assert_eq!(
        declared_segments[0]
            .fragment_bitmap
            .as_ref()
            .map(|bitmap| bitmap.len()),
        Some(0),
        "the replacement carries the analyzer without postings"
    );
    qualify(
        &declared,
        &declared_segments[0],
        &standard,
        AnalyzerProfile::StandardV1,
    )
    .await
    .unwrap();
    // A certificate of the old analysis does not establish the new one, nor
    // the new one the old.
    assert!(rebuild_required(
        qualify(
            &gq_2,
            &gq_2_segments[0],
            &standard,
            AnalyzerProfile::StandardV1
        )
        .await
    ));
    assert!(rebuild_required(
        qualify(
            &declared,
            &declared_segments[0],
            &default_english,
            AnalyzerProfile::EnglishV1
        )
        .await
    ));
    // `standard_v1` lowercases but neither stems nor folds.
    assert_eq!(search("body", "run").await, Vec::<String>::new());
    assert_eq!(search("body", "running").await, ["d1"]);
    assert_eq!(search("body", "cafe").await, Vec::<String>::new());
    assert_eq!(search("body", "CAFÉ").await, ["d2"]);

    // The reconciler builds the postings once, with the profile.
    db.ensure_indices_as(None).await.unwrap();
    let (built, built_segments) = segments("body").await;
    assert_eq!(built_segments.len(), 1);
    assert_eq!(
        built_segments[0]
            .fragment_bitmap
            .as_ref()
            .map(|bitmap| bitmap.len()),
        Some(1)
    );
    qualify(
        &built,
        &built_segments[0],
        &standard,
        AnalyzerProfile::StandardV1,
    )
    .await
    .unwrap();
    assert_eq!(search("body", "run").await, Vec::<String>::new());
    assert_eq!(search("body", "running").await, ["d1"]);

    // A rename keeps the fingerprint, so the index and its proof stay.
    let renamed = schema(
        "text",
        r#"@index(fulltext, analyzer: standard_v1)"#,
        r#"@rename_from(body) "#,
    );
    assert!(db.apply_schema(&renamed).await.unwrap().applied);
    assert_eq!(fingerprint("text"), Some(standard.clone()));
    let (_, renamed_segments) = segments("text").await;
    assert_eq!(renamed_segments[0].uuid, built_segments[0].uuid);
    assert_eq!(search("text", "running").await, ["d1"]);

    // Changing the profile replaces the index again; `english_v1` stems and
    // folds.
    let english = schema("text", r#"@index(fulltext, analyzer: english_v1)"#, "");
    assert!(db.apply_schema(&english).await.unwrap().applied);
    let english_fingerprint = fingerprint("text").unwrap();
    assert_ne!(english_fingerprint, standard);
    assert_eq!(english_fingerprint, default_english);
    let (changed, changed_segments) = segments("text").await;
    assert_eq!(changed_segments.len(), 1);
    assert_ne!(changed_segments[0].uuid, built_segments[0].uuid);
    qualify(
        &changed,
        &changed_segments[0],
        &english_fingerprint,
        AnalyzerProfile::EnglishV1,
    )
    .await
    .unwrap();
    assert_eq!(search("text", "run").await, ["d1"]);
    assert_eq!(search("text", "cafe").await, ["d2"]);

    // Dropping the written `english_v1` leaves the field `english_v1`: the
    // declaration changes, and the fingerprint and the index stay.
    db.apply_schema(&schema("text", "@index(fulltext)", ""))
        .await
        .unwrap();
    assert_eq!(fingerprint("text"), Some(english_fingerprint.clone()));
    let (removed, removed_segments) = segments("text").await;
    assert_eq!(removed_segments.len(), 1);
    assert_eq!(removed_segments[0].uuid, changed_segments[0].uuid);
    qualify(
        &removed,
        &removed_segments[0],
        &english_fingerprint,
        AnalyzerProfile::EnglishV1,
    )
    .await
    .unwrap();
    assert_eq!(search("text", "run").await, ["d1"]);

    // A plain `@index` declares no full-text index: the apply withdraws the
    // declaration, the built index stays as it is, writes declare no new
    // segment, an index pass neither rebuilds nor removes it, and no answer
    // changes, since the exact scan answers `match_terms` either way.
    db.apply_schema(&schema("text", "@index", ""))
        .await
        .unwrap();
    let doc = &db.catalog().node_types["Doc"];
    assert!(doc.is_lexical_field("text") && !doc.builds_full_text_index("text"));
    assert_eq!(fingerprint("text"), Some(english_fingerprint.clone()));
    let left = |segments: Vec<lance_table::format::IndexMetadata>| {
        segments.iter().map(|index| index.uuid).collect::<Vec<_>>()
    };
    assert_eq!(left(segments("text").await.1), [changed_segments[0].uuid]);
    db.load_jsonl(
        r#"{"type":"Doc","data":{"slug":"d3","text":"runs"}}"#,
        LoadMode::Replace,
    )
    .await
    .unwrap();
    db.ensure_indices_as(None).await.unwrap();
    assert_eq!(left(segments("text").await.1), [changed_segments[0].uuid]);
    assert_eq!(search("text", "run").await, ["d1", "d3"]);
    assert_eq!(search("text", "cafe").await, ["d2"]);
}

// Enum widening (iss-enum-widening-migration): adding variants to an enum is
// a PURE metadata change — the accepted catalog updates, no table data is
// touched, and the widened set is enforced immediately on writes. Narrowing
// stays OG-MF-106-refused.
#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn enum_widening_apply_is_metadata_only_and_accepts_new_variant() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let v1 = "node Ticket {\n    slug: String @key\n    status: enum(todo, doing, done)\n}\n";
    let db = helpers::session(Omnigraph::init(uri, v1).await.unwrap());
    db.load_jsonl(
        r#"{"type":"Ticket","data":{"slug":"t1","status":"todo"}}"#,
        LoadMode::Replace,
    )
    .await
    .expect("load a Ticket with an original variant");

    let before = db
        .snapshot_of(ReadTarget::branch("main"))
        .await
        .unwrap()
        .dataset("node:Ticket")
        .unwrap()
        .published_dataset_version;
    let before_commits = db.list_commits(None).await.unwrap();

    let v2 =
        "node Ticket {\n    slug: String @key\n    status: enum(todo, doing, done, blocked)\n}\n";
    let original = checked_fingerprint(&db, "main").await;
    let result = db.apply_schema(v2).await.expect("enum widening must apply");
    let widened = checked_fingerprint(&db, "main").await;
    assert_ne!(original.schema_digest, widened.schema_digest);
    assert_ne!(original.graph_digest, widened.graph_digest);
    assert!(result.supported, "widening must be a supported plan");
    assert!(result.applied, "widening must apply");

    let after = db
        .snapshot_of(ReadTarget::branch("main"))
        .await
        .unwrap()
        .dataset("node:Ticket")
        .unwrap()
        .published_dataset_version;
    assert_eq!(
        before, after,
        "enum widening must not bump the table version (metadata-only)"
    );
    let after_commits = db.list_commits(None).await.unwrap();
    assert_eq!(
        after_commits.len(),
        before_commits.len() + 1,
        "metadata-only enum widening must still advance graph_head"
    );

    // The NEW variant is accepted on the write path...
    db.load_jsonl(
        r#"{"type":"Ticket","data":{"slug":"t2","status":"blocked"}}"#,
        LoadMode::Replace,
    )
    .await
    .expect("new variant must be accepted after widening");
    // ...an original variant still is...
    db.load_jsonl(
        r#"{"type":"Ticket","data":{"slug":"t3","status":"done"}}"#,
        LoadMode::Replace,
    )
    .await
    .expect("original variant must remain accepted");
    // ...and an out-of-set value is still rejected (the fence didn't widen to
    // free text).
    let err = db
        .load_jsonl(
            r#"{"type":"Ticket","data":{"slug":"t4","status":"bogus"}}"#,
            LoadMode::Replace,
        )
        .await;
    assert!(err.is_err(), "out-of-set enum value must still be rejected");
}

#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn enum_narrowing_apply_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let v1 = "node Ticket {\n    slug: String @key\n    status: enum(todo, doing, done)\n}\n";
    let db = helpers::session(Omnigraph::init(uri, v1).await.unwrap());

    let narrowed = "node Ticket {\n    slug: String @key\n    status: enum(todo, done)\n}\n";
    let err = db.apply_schema(narrowed).await;
    assert!(err.is_err(), "narrowing must refuse at apply");
    let msg = format!("{}", err.unwrap_err());
    assert!(
        msg.contains("OG-MF-106"),
        "refusal must carry the stable lint code, got: {msg}"
    );

    // The graph stays healthy and writable on the original schema.
    db.load_jsonl(
        r#"{"type":"Ticket","data":{"slug":"t1","status":"doing"}}"#,
        LoadMode::Replace,
    )
    .await
    .expect("graph must remain writable after a refused narrowing");
}

#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn schema_settlement_fences_only_the_original_candidate_and_repeats_its_own_receipt() {
    for original_wins in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = init_and_load(&dir).await;
        let before = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
        let desired = TEST_SCHEMA.replace("age: I32?", "age: I32?\n    nickname: String?");
        let original = db
            .prepare_schema_apply_as(&desired, Some("initiator"))
            .await
            .unwrap();
        let encoded = serde_json::to_value(&original).unwrap();
        assert_eq!(encoded["version"], 2);
        let files = schema_storage_bytes(dir.path());
        let fence = db
            .prepare_schema_settlement_as(&original, Some("fence-author"))
            .await
            .unwrap();
        let fence: PreparedSchemaSettlement =
            serde_json::from_slice(&serde_json::to_vec(&fence).unwrap()).unwrap();
        assert_eq!(
            schema_storage_bytes(dir.path()),
            files,
            "issuing settlement has no graph effects"
        );
        let receipt = if original_wins {
            Some(
                db.apply_prepared_schema_as(&original, Some("initiator"))
                    .await
                    .unwrap()
                    .commit
                    .unwrap(),
            )
        } else {
            None
        };
        drop(db);
        let db = helpers::session(Omnigraph::open(uri).await.unwrap());
        let settled = db
            .settle_prepared_schema_as(&original, &fence, Some("adopting-operator"))
            .await
            .unwrap();
        match (&settled, receipt) {
            (SchemaApplySettlement::Committed { commit, contract }, Some(receipt)) => {
                assert_eq!(*commit, receipt);
                assert_eq!(commit.actor_id.as_deref(), Some("initiator"));
                assert_eq!(contract, original.desired_contract());
                assert_eq!(db.schema_source().as_str(), desired);
            }
            (
                SchemaApplySettlement::NotPublished {
                    proof: SchemaNonPublicationProof::Fence { commit, contract },
                },
                None,
            ) => {
                assert_eq!(
                    intent_nonce(&commit.graph_commit_id).unwrap(),
                    fence.graph_commit_id().unwrap()
                );
                assert_eq!(
                    commit.graph_manifest_version,
                    original.base_manifest_version() + 1
                );
                assert_eq!(
                    commit.parent_commit_id.as_deref(),
                    original.base_head_commit_id()
                );
                assert_eq!(commit.actor_id.as_deref(), Some("fence-author"));
                assert_eq!(
                    contract.source_hash,
                    format!("{:x}", Sha256::digest(TEST_SCHEMA.as_bytes()))
                );
                assert_eq!(db.schema_source().as_str(), TEST_SCHEMA);
                let after = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
                for entry in before.datasets() {
                    let kept = after.dataset(&entry.type_key).unwrap();
                    assert_eq!(
                        entry.published_dataset_version,
                        kept.published_dataset_version
                    );
                    assert_eq!(entry.version_metadata, kept.version_metadata);
                }
                assert!(
                    db.apply_prepared_schema_as(&original, Some("initiator"))
                        .await
                        .is_err()
                );
            }
            other => panic!("wrong original/fence winner: {other:?}"),
        }
        let commits = db.list_commits(None).await.unwrap();
        assert_eq!(
            commits[0].graph_manifest_version,
            original.base_manifest_version() + 1
        );
        let files = schema_storage_bytes(dir.path());
        assert_eq!(
            db.settle_prepared_schema_as(&original, &fence, Some("another-operator"))
                .await
                .unwrap(),
            settled
        );
        assert_eq!(
            schema_storage_bytes(dir.path()),
            files,
            "repeating settlement cannot publish a second fence"
        );
        db.load_jsonl(
            r#"{"type":"Person","data":{"name":"Later write"}}"#,
            LoadMode::Replace,
        )
        .await
        .unwrap();
        drop(db);
        let observer = Omnigraph::open_read_only(uri).await.unwrap();
        let files = schema_storage_bytes(dir.path());
        assert_eq!(
            observer
                .settle_prepared_schema_as(&original, &fence, Some("lookup-operator"))
                .await
                .unwrap(),
            settled
        );
        assert_eq!(
            schema_storage_bytes(dir.path()),
            files,
            "later HEAD must not replace the exact result"
        );
    }
}

#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn schema_settlement_proves_foreign_occupancy_but_missing_evidence_stays_unknown() {
    for metadata_only in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = init_and_load(&dir).await;
        let desired = TEST_SCHEMA.replace(
            "node Company {",
            "node Company @description(\"original deployment\") {",
        );
        let original = db.prepare_schema_apply_as(&desired, None).await.unwrap();
        let fence = db
            .prepare_schema_settlement_as(&original, None)
            .await
            .unwrap();
        if metadata_only {
            let mut catalog = omnigraph_catalog::ManifestCoordinator::open(uri)
                .await
                .unwrap();
            let contract = catalog.read_schema_contract().await.unwrap();
            catalog
                .commit_changes(&[omnigraph_catalog::ManifestChange::SchemaContract(contract)])
                .await
                .unwrap();
        } else {
            let foreign = TEST_SCHEMA.replace(
                "node Company {",
                "node Company @description(\"unrelated schema\") {",
            );
            db.apply_schema(&foreign).await.unwrap();
        }
        let candidate_version = original.base_manifest_version() + 1;
        let files = schema_storage_bytes(dir.path());
        let result = db
            .settle_prepared_schema_as(&original, &fence, Some("recovery"))
            .await
            .unwrap();
        match result {
            SchemaApplySettlement::NotPublished {
                proof:
                    SchemaNonPublicationProof::Occupied {
                        graph_manifest_version,
                        head_commit_id,
                        contract,
                    },
            } => {
                assert_eq!(graph_manifest_version, candidate_version);
                assert_ne!(head_commit_id.as_deref(), original.graph_commit_id());
                assert_ne!(&contract, original.desired_contract());
                if metadata_only {
                    assert_eq!(head_commit_id.as_deref(), original.base_head_commit_id());
                }
            }
            other => panic!("expected exact occupied candidate, got {other:?}"),
        }
        assert_eq!(schema_storage_bytes(dir.path()), files);
        assert!(db.apply_prepared_schema_as(&original, None).await.is_err());
        db.load_jsonl(
            r#"{"type":"Person","data":{"name":"Later write"}}"#,
            LoadMode::Replace,
        )
        .await
        .unwrap();
        // Explicitly remove only retained candidate metadata: current cleanup
        // does not prune catalog history. Absence beneath a later HEAD cannot
        // certify the original's outcome or permit a new fence.
        let published = lance::Dataset::open(&format!("{uri}/__manifest"))
            .await
            .unwrap()
            .checkout_version(candidate_version)
            .await
            .unwrap();
        published
            .object_store(None)
            .await
            .unwrap()
            .delete(&published.manifest_location().path)
            .await
            .unwrap();
        let files = schema_storage_bytes(dir.path());
        assert_eq!(
            db.settle_prepared_schema_as(&original, &fence, None)
                .await
                .unwrap(),
            SchemaApplySettlement::Unknown
        );
        assert_eq!(schema_storage_bytes(dir.path()), files);
    }
}

#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn schema_settlement_orders_the_original_against_the_successor_claim_issue_1528() {
    for original_wins in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let first = Omnigraph::init(uri, TEST_SCHEMA)
            .await
            .unwrap()
            .with_writer_admission(1);
        first.claim_branch_writer("main").await.unwrap();
        let desired = TEST_SCHEMA.replace("age: I32?", "age: I32?\n    nickname: String?");
        let original = first
            .prepare_schema_apply_as(&desired, Some("initiator"))
            .await
            .unwrap();
        let fence = first
            .prepare_schema_settlement_as(&original, Some("adopter"))
            .await
            .unwrap();
        let successor = Omnigraph::open(uri).await.unwrap().with_writer_admission(2);
        let receipt = if original_wins {
            Some(
                first
                    .apply_prepared_schema_as(&original, Some("initiator"))
                    .await
                    .unwrap()
                    .commit
                    .unwrap(),
            )
        } else {
            None
        };
        successor.claim_branch_writer("main").await.unwrap();
        assert_eq!(
            successor.schema_source().as_str(),
            if original_wins { &desired } else { TEST_SCHEMA }
        );
        let files = schema_storage_bytes(dir.path());
        let result = successor
            .inspect_prepared_schema_settlement_as(&original, &fence, Some("adopter"))
            .await
            .unwrap();
        match (result, receipt) {
            (SchemaApplySettlement::Committed { commit, contract }, Some(original_receipt)) => {
                assert_eq!(commit, original_receipt);
                assert_eq!(contract, *original.desired_contract());
            }
            (
                SchemaApplySettlement::NotPublished {
                    proof:
                        SchemaNonPublicationProof::Occupied {
                            graph_manifest_version,
                            head_commit_id,
                            contract,
                        },
                },
                None,
            ) => {
                assert_eq!(graph_manifest_version, original.base_manifest_version() + 1);
                assert_eq!(head_commit_id.as_deref(), original.base_head_commit_id());
                assert_eq!(contract, *original.base_contract());
                assert!(
                    first
                        .apply_prepared_schema_as(&original, Some("initiator"))
                        .await
                        .is_err()
                );
            }
            outcome => panic!("incorrect outcome for original_wins={original_wins}: {outcome:?}"),
        }
        assert_eq!(schema_storage_bytes(dir.path()), files);
    }
}

#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn schema_settlement_noop_refuses_stale_authority_without_a_fence() {
    let dir = tempfile::tempdir().unwrap();
    let db = init_and_load(&dir).await;
    let original = db
        .prepare_schema_apply_as(TEST_SCHEMA, Some("initiator"))
        .await
        .unwrap();
    let fence = db
        .prepare_schema_settlement_as(&original, Some("recovery"))
        .await
        .unwrap();
    assert!(fence.graph_commit_id().is_none());
    let files = schema_storage_bytes(dir.path());
    assert!(matches!(
        db.settle_prepared_schema_as(&original, &fence, Some("adopter"))
            .await
            .unwrap(),
        SchemaApplySettlement::NoOp { .. }
    ));
    assert_eq!(schema_storage_bytes(dir.path()), files);
    db.branch_create("other").await.unwrap();
    let files = schema_storage_bytes(dir.path());
    assert_eq!(
        db.settle_prepared_schema_as(&original, &fence, None)
            .await
            .unwrap(),
        SchemaApplySettlement::NoOpRefused
    );
    assert_eq!(schema_storage_bytes(dir.path()), files);
    db.branch_delete("other").await.unwrap();
    db.load_jsonl(
        r#"{"type":"Person","data":{"name":"Later"}}"#,
        LoadMode::Replace,
    )
    .await
    .unwrap();
    let files = schema_storage_bytes(dir.path());
    assert_eq!(
        db.settle_prepared_schema_as(&original, &fence, None)
            .await
            .unwrap(),
        SchemaApplySettlement::NoOpRefused
    );
    assert_eq!(schema_storage_bytes(dir.path()), files);
}

#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial]
async fn prepared_schema_numeric_fence_rejects_metadata_interposed_after_effects() {
    use omnigraph::seams::catalog;
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = init_and_load(&dir).await;
    let before = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
    let desired = TEST_SCHEMA.replace("age: I32?", "age: I32?\n    nickname: String?");
    let original = db.prepare_schema_apply_as(&desired, None).await.unwrap();
    let fence = db
        .prepare_schema_settlement_as(&original, Some("recovery"))
        .await
        .unwrap();
    let apply = Arc::clone(db.db());
    let attempt = original.clone();
    let rendezvous = helpers::failpoint::Rendezvous::park_first(&catalog::PUBLISH_PRE_MERGE);
    let writer = tokio::spawn(async move { apply.apply_prepared_schema_as(&attempt, None).await });
    rendezvous.wait_until_reached().await;
    // Use the catalog publication door without this process's schema gate to
    // model another process winning after our detached effects and CAS checks.
    let mut control = omnigraph_catalog::ManifestCoordinator::open(uri)
        .await
        .unwrap();
    let contract = control.read_schema_contract().await.unwrap();
    control
        .commit_changes(&[omnigraph_catalog::ManifestChange::SchemaContract(contract)])
        .await
        .unwrap();
    assert_eq!(control.version(), original.base_manifest_version() + 1);
    assert_eq!(
        control.exact_graph_head().as_deref(),
        original.base_head_commit_id()
    );
    rendezvous.release();
    let error = writer.await.unwrap().unwrap_err();
    assert!(
        error
            .to_string()
            .contains("prepared_schema_manifest_version"),
        "{error}"
    );
    let reopened = Omnigraph::open_read_only(uri).await.unwrap();
    let after = reopened
        .snapshot_of(ReadTarget::branch("main"))
        .await
        .unwrap();
    assert_eq!(
        after.graph_manifest_version(),
        original.base_manifest_version() + 1
    );
    assert_eq!(reopened.schema_source().as_str(), TEST_SCHEMA);
    for entry in before.datasets() {
        assert_eq!(
            after
                .dataset(&entry.type_key)
                .unwrap()
                .published_dataset_version,
            entry.published_dataset_version
        );
    }
    assert!(matches!(
        reopened
            .settle_prepared_schema_as(&original, &fence, Some("recovery"))
            .await
            .unwrap(),
        SchemaApplySettlement::NotPublished {
            proof: SchemaNonPublicationProof::Occupied { .. }
        }
    ));
}

// Issue #721: a nullable property that every row now fills can be promoted to
// required and unique without rebuilding the graph. Promotion must refuse,
// leaving the accepted schema in force, while a null or a duplicate remains.
const ISSUE_721_V1: &str = "node Decision {\n    slug: String @key\n    ref: String?\n}\n";
const ISSUE_721_V2: &str = "node Decision {\n    slug: String @key\n    ref: String @unique\n}\n";

#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn issue_721_backfilled_nullable_property_promotes_to_required_unique() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(Omnigraph::init(uri, ISSUE_721_V1).await.unwrap());
    db.load_jsonl(
        "{\"type\":\"Decision\",\"data\":{\"slug\":\"a\",\"ref\":\"D-1\"}}\n\
         {\"type\":\"Decision\",\"data\":{\"slug\":\"b\",\"ref\":\"D-2\"}}",
        LoadMode::Replace,
    )
    .await
    .expect("backfilled rows load");

    let original = checked_fingerprint(&db, "main").await;
    let result = db
        .apply_schema(ISSUE_721_V2)
        .await
        .expect("promotion of a fully backfilled, distinct property must apply");
    assert!(result.supported && result.applied);
    let promoted = checked_fingerprint(&db, "main").await;
    assert_ne!(original.schema_digest, promoted.schema_digest);
    assert_ne!(original.graph_digest, promoted.graph_digest);

    db.load_jsonl(
        r#"{"type":"Decision","data":{"slug":"c"}}"#,
        LoadMode::Replace,
    )
    .await
    .expect_err("a missing required value must be rejected after promotion");
    db.load_jsonl(
        r#"{"type":"Decision","data":{"slug":"d","ref":"D-1"}}"#,
        LoadMode::Replace,
    )
    .await
    .expect_err("a duplicate unique value must be rejected after promotion");
    db.load_jsonl(
        r#"{"type":"Decision","data":{"slug":"e","ref":"D-3"}}"#,
        LoadMode::Replace,
    )
    .await
    .expect("a distinct value is accepted");
}

#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn issue_721_promotion_refuses_while_a_null_or_duplicate_remains() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(Omnigraph::init(uri, ISSUE_721_V1).await.unwrap());
    db.load_jsonl(
        "{\"type\":\"Decision\",\"data\":{\"slug\":\"a\",\"ref\":\"D-1\"}}\n\
         {\"type\":\"Decision\",\"data\":{\"slug\":\"b\"}}",
        LoadMode::Replace,
    )
    .await
    .unwrap();
    let error = db
        .apply_schema(ISSUE_721_V2)
        .await
        .expect_err("a null remains");
    assert!(
        error.to_string().contains("Decision")
            && error.to_string().contains("'ref'")
            && error.to_string().contains("OG-MF-104"),
        "{error}"
    );

    db.load_jsonl(
        "{\"type\":\"Decision\",\"data\":{\"slug\":\"b\",\"ref\":\"D-1\"}}",
        LoadMode::Replace,
    )
    .await
    .unwrap();
    let error = db
        .apply_schema(ISSUE_721_V2)
        .await
        .expect_err("a duplicate remains");
    assert!(
        error.to_string().contains("OG-MF-108") && error.to_string().contains("D-1"),
        "{error}"
    );

    // The previous schema stays usable: a null is still accepted.
    db.load_jsonl(
        r#"{"type":"Decision","data":{"slug":"z"}}"#,
        LoadMode::Replace,
    )
    .await
    .expect("failed validation leaves the accepted schema in force");
}

#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn issue_721_promoted_table_still_evolves_and_reopens() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(Omnigraph::init(uri, ISSUE_721_V1).await.unwrap());
    db.load_jsonl(
        r#"{"type":"Decision","data":{"slug":"a","ref":"D-1"}}"#,
        LoadMode::Replace,
    )
    .await
    .unwrap();
    db.apply_schema(ISSUE_721_V2)
        .await
        .expect("promotion applies");

    // A later, unrelated change to the same table still plans and applies.
    let v3 =
        "node Decision {\n    slug: String @key\n    ref: String @unique\n    note: String?\n}\n";
    db.apply_schema(v3)
        .await
        .expect("a later schema change applies");

    // A fresh handle reads the promoted schema and keeps enforcing it.
    let reopened = helpers::session(Omnigraph::open(uri).await.unwrap());
    reopened
        .load_jsonl(
            r#"{"type":"Decision","data":{"slug":"c","note":"n"}}"#,
            LoadMode::Replace,
        )
        .await
        .expect_err("a reopened graph still requires ref");
    reopened
        .load_jsonl(
            r#"{"type":"Decision","data":{"slug":"d","ref":"D-9","note":"n"}}"#,
            LoadMode::Replace,
        )
        .await
        .expect("a complete row loads");
}

#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn issue_721_promotion_tightens_the_lance_column() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(Omnigraph::init(uri, ISSUE_721_V1).await.unwrap());
    db.load_jsonl(
        r#"{"type":"Decision","data":{"slug":"a","ref":"D-1"}}"#,
        LoadMode::Replace,
    )
    .await
    .unwrap();
    let before = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
    assert!(
        before
            .open_dataset("node:Decision")
            .await
            .unwrap()
            .schema()
            .field("ref")
            .unwrap()
            .nullable
    );

    db.apply_schema(ISSUE_721_V2)
        .await
        .expect("promotion applies");

    let after = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
    let dataset = after.open_dataset("node:Decision").await.unwrap();
    assert!(
        !dataset.schema().field("ref").unwrap().nullable,
        "the Lance column is required after promotion"
    );
    assert_eq!(
        after
            .dataset("node:Decision")
            .unwrap()
            .published_dataset_version,
        before
            .dataset("node:Decision")
            .unwrap()
            .published_dataset_version
            + 1,
        "the tightening is one table commit"
    );
}

/// Every value of `column` in `table` at main's head, deleted rows included,
/// as `(deleted, is_null)`.
async fn issue_721_physical_values(
    db: &Omnigraph,
    uri: &str,
    table: &str,
    column: &str,
) -> Vec<(bool, bool)> {
    use arrow_array::Array;
    use futures::TryStreamExt;
    // The snapshot API hides deleted rows, so read the pinned Lance version.
    let snapshot = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
    let entry = snapshot.dataset(table).unwrap().clone();
    let dataset = lance::Dataset::open(&format!("{uri}/{}", entry.dataset_path))
        .await
        .unwrap()
        .checkout_version(entry.version_metadata.staged_version().unwrap())
        .await
        .unwrap();
    let mut scanner = dataset.scan();
    scanner.project(&[column]).unwrap();
    scanner.with_row_id().include_deleted_rows();
    let batches: Vec<_> = scanner
        .try_into_stream()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut values = Vec::new();
    for batch in batches {
        let row_ids = batch.column_by_name("_rowid").unwrap();
        let column = batch.column_by_name(column).unwrap();
        for row in 0..batch.num_rows() {
            values.push((row_ids.is_null(row), column.is_null(row)));
        }
    }
    values
}

// A deleted row keeps its null in the data file. Promotion rewrites the
// fragments holding one, deletions materialized, before tightening the
// column, whatever share of the fragment is deleted: half of it here, and 1
// of 61 rows, below Lance's 10% `materialize_deletions_threshold`, which
// `optimize` would leave in place. A later schema change, optimize and write
// also succeed.
#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn issue_721_deleted_null_row_is_purged_by_promotion() {
    for filled in [1usize, 60] {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = helpers::session(Omnigraph::init(uri, ISSUE_721_V1).await.unwrap());
        let mut rows = (0..filled)
            .map(|i| format!(r#"{{"type":"Decision","data":{{"slug":"s{i}","ref":"D-{i}"}}}}"#))
            .collect::<Vec<_>>();
        rows.push(r#"{"type":"Decision","data":{"slug":"gone"}}"#.to_string());
        db.load_jsonl(&rows.join("\n"), LoadMode::Replace)
            .await
            .unwrap();
        mutate_main(
            &db,
            "query rm($slug: String) { match { $x: Decision, $x.slug = $slug }  delete $x }",
            "rm",
            &params(&[("slug", "gone")]),
        )
        .await
        .unwrap();
        assert!(
            issue_721_physical_values(&db, uri, "node:Decision", "ref")
                .await
                .contains(&(true, true)),
            "the deleted row still holds its null before promotion ({filled} filled)"
        );
        let before = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();

        db.apply_schema(ISSUE_721_V2)
            .await
            .unwrap_or_else(|error| panic!("promotion applies ({filled} filled): {error}"));

        let after = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
        let values = issue_721_physical_values(&db, uri, "node:Decision", "ref").await;
        assert_eq!(
            values.len(),
            filled,
            "only live rows remain ({filled} filled)"
        );
        assert!(values.iter().all(|(_, null)| !null), "no null is stored");
        assert!(
            !after
                .open_dataset("node:Decision")
                .await
                .unwrap()
                .schema()
                .field("ref")
                .unwrap()
                .nullable
        );
        assert_eq!(
            after
                .dataset("node:Decision")
                .unwrap()
                .published_dataset_version,
            before
                .dataset("node:Decision")
                .unwrap()
                .published_dataset_version
                + 1,
            "the rewrite and the tightening publish once"
        );
        let v3 = "node Decision {\n    slug: String @key\n    ref: String @unique\n    note: String?\n}\n";
        db.apply_schema(v3)
            .await
            .expect("a later column addition applies");
        db.optimize_as(None, omnigraph::db::OptimizeRequest::default())
            .await
            .expect("optimize succeeds");
        db.load_jsonl(
            r#"{"type":"Decision","data":{"slug":"d","ref":"D-new","note":"n"}}"#,
            LoadMode::Replace,
        )
        .await
        .expect("a write after the later change succeeds");
    }
}

// A promotion in the same apply as a rename of its property reads the stored
// column under its old name: required and @unique both apply, a null or a
// duplicate under the old name still refuses, and the renamed property keeps
// enforcing both rules.
#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn issue_721_promotion_with_a_rename_in_the_same_apply() {
    let renamed =
        "node Decision {\n    slug: String @key\n    code: String @unique @rename_from(ref)\n}\n";
    for (rows, refusal) in [
        (
            "{\"type\":\"Decision\",\"data\":{\"slug\":\"a\",\"ref\":\"D-1\"}}\n\
             {\"type\":\"Decision\",\"data\":{\"slug\":\"b\"}}",
            Some("OG-MF-104"),
        ),
        (
            "{\"type\":\"Decision\",\"data\":{\"slug\":\"a\",\"ref\":\"D-1\"}}\n\
             {\"type\":\"Decision\",\"data\":{\"slug\":\"b\",\"ref\":\"D-1\"}}",
            Some("OG-MF-108"),
        ),
        (
            "{\"type\":\"Decision\",\"data\":{\"slug\":\"a\",\"ref\":\"D-1\"}}\n\
             {\"type\":\"Decision\",\"data\":{\"slug\":\"b\",\"ref\":\"D-2\"}}",
            None,
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = helpers::session(Omnigraph::init(uri, ISSUE_721_V1).await.unwrap());
        db.load_jsonl(rows, LoadMode::Replace).await.unwrap();
        let plan = db.plan_schema(renamed).await.unwrap();
        assert!(plan.supported, "{plan:?}");
        match refusal {
            Some(code) => {
                let error = db
                    .apply_schema(renamed)
                    .await
                    .expect_err("a row breaks a rule");
                assert!(error.to_string().contains(code), "{error}");
                assert!(!error.to_string().contains("No field named"), "{error}");
            }
            None => {
                db.apply_schema(renamed)
                    .await
                    .expect("the renamed promotion applies");
                db.load_jsonl(
                    r#"{"type":"Decision","data":{"slug":"c"}}"#,
                    LoadMode::Replace,
                )
                .await
                .expect_err("code is required");
                db.load_jsonl(
                    r#"{"type":"Decision","data":{"slug":"c","code":"D-2"}}"#,
                    LoadMode::Replace,
                )
                .await
                .expect_err("code is unique");
                db.load_jsonl(
                    r#"{"type":"Decision","data":{"slug":"c","code":"D-3"}}"#,
                    LoadMode::Replace,
                )
                .await
                .expect("a distinct code loads");
            }
        }
    }
}

// A `@unique` that names a property the same apply adds has no stored column
// to read: every stored row reads null there, and a key with a null part is
// exempt, so it holds by construction. The apply must succeed on a populated
// and on an empty table, at property and at type level, and enforce the rule
// afterwards, never fail inside the row scan with `No field named`.
#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn issue_721_unique_on_a_property_added_in_the_same_apply() {
    let property_level =
        "node Decision {\n    slug: String @key\n    ref: String?\n    code: String? @unique\n}\n";
    let type_level = "node Decision {\n    slug: String @key\n    ref: String?\n    code: String?\n    @unique(ref, code)\n}\n";
    let populated = "{\"type\":\"Decision\",\"data\":{\"slug\":\"a\",\"ref\":\"D-1\"}}\n\
                     {\"type\":\"Decision\",\"data\":{\"slug\":\"b\",\"ref\":\"D-1\"}}";
    for (desired, rows) in [
        (property_level, Some(populated)),
        (type_level, Some(populated)),
        (property_level, None),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let db = helpers::session(Omnigraph::init(uri, ISSUE_721_V1).await.unwrap());
        if let Some(rows) = rows {
            db.load_jsonl(rows, LoadMode::Replace).await.unwrap();
        }
        let plan = db.plan_schema(desired).await.unwrap();
        assert!(plan.supported, "{plan:?}");
        let result = db
            .apply_schema(desired)
            .await
            .unwrap_or_else(|error| panic!("{desired}: {error}"));
        assert!(result.supported && result.applied);

        db.load_jsonl(
            r#"{"type":"Decision","data":{"slug":"c","ref":"D-1","code":"X"}}"#,
            LoadMode::Replace,
        )
        .await
        .expect("a first code loads");
        db.load_jsonl(
            r#"{"type":"Decision","data":{"slug":"d","ref":"D-1","code":"X"}}"#,
            LoadMode::Replace,
        )
        .await
        .expect_err("the new @unique rejects a duplicate key");
    }
}

// An edge property promotes too: refused while an edge holds a null, applied
// once every edge is backfilled, and a null edge write is refused afterwards.
#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn issue_721_edge_property_promotes_to_required() {
    let v1 = "node P {\n    slug: String @key\n}\nedge Cites: P -> P {\n    why: String?\n}\n";
    let v2 = "node P {\n    slug: String @key\n}\nedge Cites: P -> P {\n    why: String\n}\n";
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(Omnigraph::init(uri, v1).await.unwrap());
    db.load_jsonl(
        "{\"type\":\"P\",\"data\":{\"slug\":\"a\"}}\n\
         {\"type\":\"P\",\"data\":{\"slug\":\"b\"}}\n\
         {\"edge\":\"Cites\",\"from\":\"a\",\"to\":\"b\",\"data\":{}}",
        LoadMode::Insert,
    )
    .await
    .unwrap();
    let error = db.apply_schema(v2).await.expect_err("an edge holds a null");
    assert!(error.to_string().contains("OG-MF-104"), "{error}");

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let db = helpers::session(Omnigraph::init(uri, v1).await.unwrap());
    db.load_jsonl(
        "{\"type\":\"P\",\"data\":{\"slug\":\"a\"}}\n\
         {\"type\":\"P\",\"data\":{\"slug\":\"b\"}}\n\
         {\"edge\":\"Cites\",\"from\":\"a\",\"to\":\"b\",\"data\":{\"why\":\"x\"}}",
        LoadMode::Insert,
    )
    .await
    .unwrap();
    db.apply_schema(v2)
        .await
        .expect("a backfilled edge property promotes");
    db.load_jsonl(
        "{\"edge\":\"Cites\",\"from\":\"b\",\"to\":\"a\",\"data\":{}}",
        LoadMode::Insert,
    )
    .await
    .expect_err("an edge without why is refused");
}

// A vector field's distance changes in place (the GQ 3 RFC
// section 4, Schema: Vectors): the apply is metadata-only, reads score and
// rank by the new distance from the exact scan while the index on disk was
// built for the old one, which is never used, and the reconciler rebuilds the
// index with the new distance. A zero vector stored while the field was `l2`
// drops its row from `distance` and `nearest` alike once the field is
// `cosine`, before and after the rebuild, and new zero vectors are refused.
#[tokio::test]
#[cfg_attr(feature = "failpoints", serial_test::parallel)]
async fn vector_distance_change_is_applied_in_place_and_serves_exactly_until_the_rebuild() {
    use omnigraph::instrumentation::{QueryIoProbes, with_query_io_probes};

    const QUERIES: &str = r#"
query scored($q: Vector(4)) {
    match {
        let $pop = { match { $d: Doc } return { $d } },
        from distance($pop, $d.embedding, $q) as $distance,
    }
    return { $d.slug, $distance as $distance }
    order { $distance }
}
query ranked($q: Vector(4)) {
    match {
        let $pop = { match { $d: Doc } return { $d } },
        from nearest($pop, $d.embedding, $q, k: 2) as $distance,
    }
    return { $d.slug, $distance as $distance }
    order { $distance }
}
query ranked_all($q: Vector(4)) {
    match {
        let $pop = { match { $d: Doc } return { $d } },
        from nearest($pop, $d.embedding, $q, k: 5) as $distance,
    }
    return { $d.slug, $distance as $distance }
    order { $distance }
}
"#;
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let schema =
        |ty: &str| format!("node Doc {{\n    slug: String @key\n    embedding: {ty}? @index\n}}\n");
    let db = helpers::session(Omnigraph::init(uri, &schema("Vector(4)")).await.unwrap());
    // Every norm is a power of two, so each path is exact in F32; `c` is a
    // zero vector, which `l2` admits.
    db.load_jsonl(
        r#"{"type":"Doc","data":{"slug":"a","embedding":[1.0,1.0,1.0,1.0]}}
{"type":"Doc","data":{"slug":"b","embedding":[1.0,0.0,0.0,0.0]}}
{"type":"Doc","data":{"slug":"c","embedding":[0.0,0.0,0.0,0.0]}}
{"type":"Doc","data":{"slug":"d","embedding":[-2.0,-2.0,-2.0,-2.0]}}
{"type":"Doc","data":{"slug":"e","embedding":[0.0,0.0,0.0,-4.0]}}"#,
        LoadMode::Replace,
    )
    .await
    .unwrap();
    db.ensure_indices_as(None).await.unwrap();

    // The vector indexes on `embedding`, by the metric their statistics name.
    let index_metrics = || {
        let db = &db;
        async move {
            let ds = open_pinned_dataset_for_test(db, "main", "node:Doc").await;
            let field = ds.schema().field("embedding").unwrap().id;
            let mut metrics = Vec::new();
            for index in ds.load_indices().await.unwrap().iter() {
                if index.fields != [field] {
                    continue;
                }
                fn metric(value: &serde_json::Value) -> Option<String> {
                    match value {
                        serde_json::Value::Object(map) => map
                            .get("metric_type")
                            .and_then(|metric| metric.as_str())
                            .map(str::to_ascii_lowercase)
                            .or_else(|| map.values().find_map(metric)),
                        serde_json::Value::Array(items) => items.iter().find_map(metric),
                        _ => None,
                    }
                }
                let stats: serde_json::Value =
                    serde_json::from_str(&ds.index_statistics(&index.name).await.unwrap()).unwrap();
                metrics.push(metric(&stats).unwrap_or_else(|| panic!("{stats}")));
            }
            (ds.version().version, metrics)
        }
    };
    // The rows of `name` and whether its scan searched an IVF partition.
    let run = |name: &'static str| {
        let db = &db;
        async move {
            let probes = QueryIoProbes::default();
            let result = with_query_io_probes(probes.clone(), async {
                query_main(db, QUERIES, name, &vector_param("$q", &[1.0; 4])).await
            })
            .await
            .unwrap();
            let batch = result.concat_batches().unwrap();
            let slugs = batch
                .column_by_name("d.slug")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow_array::StringArray>()
                .unwrap()
                .clone();
            let distances = batch
                .column_by_name("distance")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow_array::Float32Array>()
                .unwrap()
                .clone();
            let rows = (0..batch.num_rows())
                .map(|row| (slugs.value(row).to_string(), distances.value(row)))
                .collect::<Vec<_>>();
            let indexed = !probes
                .ann_rung_partitions_searched
                .lock()
                .unwrap()
                .is_empty();
            (rows, indexed)
        }
    };
    let rows = |expected: &[(&str, f32)]| {
        expected
            .iter()
            .map(|(slug, distance)| (slug.to_string(), *distance))
            .collect::<Vec<_>>()
    };

    // `l2`: the sum of squared differences, the zero vector included; the
    // index is built for `l2` and `nearest` searches it.
    let l2 = rows(&[("a", 0.0), ("b", 3.0), ("c", 4.0), ("e", 28.0), ("d", 36.0)]);
    let (l2_version, metrics) = index_metrics().await;
    assert_eq!(metrics, ["l2"]);
    assert_eq!(run("scored").await.0, l2);
    assert_eq!(run("ranked").await, (l2[..2].to_vec(), true));

    // The apply is one in-place step that writes no table: the dataset keeps
    // its version and its `l2` index.
    let result = db
        .apply_schema(&schema(r#"Vector(4, distance: cosine)"#))
        .await
        .unwrap();
    assert!(result.applied);
    assert_eq!(
        result.steps,
        vec![SchemaMigrationStep::ChangeVectorDistance {
            type_kind: SchemaTypeKind::Node,
            type_name: "Doc".to_string(),
            property_name: "embedding".to_string(),
            from: omnigraph_compiler::schema::vector::VectorDistance::L2,
            to: omnigraph_compiler::schema::vector::VectorDistance::Cosine,
        }]
    );
    assert_eq!(index_metrics().await, (l2_version, vec!["l2".to_string()]));

    // `cosine` from the exact scan: the `l2` index is never used, and the
    // zero vector stored under `l2` drops from `distance` and `nearest`.
    let cosine = rows(&[("a", 0.0), ("b", 0.5), ("e", 1.5), ("d", 2.0)]);
    assert_eq!(run("scored").await.0, cosine);
    assert_eq!(run("ranked").await, (cosine[..2].to_vec(), false));
    assert_eq!(run("ranked_all").await, (cosine.clone(), false));

    // The reconciler replaces the index with one built for `cosine`, which
    // `nearest` then searches; the answers do not change.
    db.ensure_indices_as(None).await.unwrap();
    assert_eq!(index_metrics().await.1, ["cosine"]);
    assert_eq!(run("scored").await.0, cosine);
    assert_eq!(run("ranked").await, (cosine[..2].to_vec(), true));
    assert_eq!(run("ranked_all").await.0, cosine);
    // Nothing is left to build.
    let (_, metrics_before) = index_metrics().await;
    db.ensure_indices_as(None).await.unwrap();
    assert_eq!(index_metrics().await.1, metrics_before);

    // A new zero vector is refused on every write path; nothing changes.
    let (version, _) = index_metrics().await;
    let refused = db
        .load_jsonl(
            r#"{"type":"Doc","data":{"slug":"z","embedding":[0.0,-0.0,0.0,0.0]}}"#,
            LoadMode::Replace,
        )
        .await
        .unwrap_err()
        .to_string();
    assert!(
        refused.contains("Doc.embedding declares the cosine distance"),
        "{refused}"
    );
    assert_eq!(index_metrics().await.0, version);
    assert_eq!(run("scored").await.0, cosine);

    // Back to `l2`: the zero vector scores again, exactly, until the rebuild.
    db.apply_schema(&schema("Vector(4)")).await.unwrap();
    assert_eq!(run("scored").await.0, l2);
    assert_eq!(run("ranked").await, (l2[..2].to_vec(), false));
    db.ensure_indices_as(None).await.unwrap();
    assert_eq!(index_metrics().await.1, ["l2"]);
    assert_eq!(run("ranked").await, (l2[..2].to_vec(), true));
}
