//! Forbidden-API and graph-write protocol guard tests.
//!
//! Engine code (`exec/`, `db/omnigraph/`, `loader/`, `changes/`) MUST NOT
//! call Lance's inline-commit data-write APIs directly. The
//! `Storage` trait (`crate::storage_layer::TableStorage`) is the canonical
//! surface; graph rows route through the exact-id `stage_keyed_write` adapter,
//! existing tables publish only detached writes. Linear commits on an
//! existing table and bare `stage_append` are compiled only for private
//! primitive tests, never as a graph-visible keyed route.
//!
//! The raw storage modules are crate-private and the trait is sealed (only
//! `TableStore` implements it), so Rust visibility is the primary boundary.
//! This test is **defense in depth**: it catches known cases where engine code
//! reaches around that boundary by importing `lance::dataset::*` types directly.
//!
//! ## How it works
//!
//! The walks cover `crates/omnigraph/src/**/*.rs` plus the `GUARDED_CRATES`
//! sources (`crates/omnigraph-core/src`, `crates/omnigraph-catalog/src`), labeled
//! by crate (`omnigraph-core/<relative>`, `omnigraph-catalog/<relative>`); the
//! durable-call inventory and the callable-gateway registry also walk
//! `crates/omnigraph-storage/src` (`omnigraph-storage/<relative>`), and the
//! public re-export walk reads the engine alone. No walk reads a `tests/`
//! directory. The
//! legacy forbidden-Lance check keeps a lexical deny-list for type and builder
//! construction, while the graph-write guard parses Rust with `syn` so split
//! calls, method syntax, and UFCS are counted structurally. Lines whose
//! preceding line contains the sentinel comment
//! `// forbidden-api-allow: <reason>` are exempt from the lexical deny-list —
//! reviewers see the sentinel in diff and can ask whether the exemption is
//! justified. A qualified durable primitive (`Owner::name`) is matched where
//! its path is spelled, in a call or a struct literal; an import that renames
//! or glob-imports the owner (`use …::Operation::*`) is not resolved, so a
//! qualified entry pins the spelled form, not every reachable one.
//!
//! The graph-write protocol guard is structural rather than grep-based. It
//! parses Rust with `syn`, classifies all public async inherent `Omnigraph`
//! methods plus loader conveniences, and counts registered durable-call shapes
//! by file. The pinned method and UFCS forms, and production items after a test
//! module, therefore cannot evade it. Self-tests also pin the selected
//! rename/macro-token shapes that are rejected. This source scanner is not a
//! Rust macro expander or general function-pointer alias analysis; visibility
//! remains the structural closure.
//!
//! ## What's deliberately outside the lexical deny-list
//!
//! - `crates/omnigraph/src/table_store.rs` — the crate-private storage layer.
//!   The forbidden Lance APIs live here legitimately.
//! - The exact manifest gateway implementations listed below — bootstrap,
//!   namespace plumbing, row-level publishing, and recovery — plus their
//!   out-of-line test module.
//! - `crates/omnigraph/src/storage_layer.rs` — IS the trait module.
//!
//! Every production file in that lexical allow-list is still parsed by the
//! structural registry. Only standalone files compiled exclusively through a
//! parent `#[cfg(test)]` module are omitted from that pass. The callable
//! surfaces of the storage and manifest gateways are also pinned exactly, so a
//! new wrapper cannot hide behind a new primitive name.
//!
//! ## Allow-list shape
//!
//! After the exact EnsureIndices adapter, `db.storage()` (`&dyn TableStorage`)
//! exposes only staged primitives + reads and there is no separate inline
//! residual surface. Vector index creation uses pinned Lance's full-table
//! `execute_uncommitted` path inside `stage_create_indices`; `delete` likewise
//! goes through `stage_delete`.
//! The dead legacy methods
//! (trait `append_batch` / `merge_insert_batches`, inherent
//! `merge_insert_batch{,es}`, `create_{btree,inverted}_index`) were
//! removed entirely. The lexical pass catches direct `lance::*` misuse outside
//! the implementation boundary; the structural pass exact-counts the raw
//! builder/commit shapes inside that boundary as well.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use syn::parse::Parser;
use syn::punctuated::Punctuated;
use syn::visit::{self, Visit};
use syn::{Attribute, Expr, Item, Meta, Token, Type, Visibility};

const FORBIDDEN_PATTERNS: &[&str] = &[
    // Builder types — direct construction is the side door around the
    // staged-write surface.
    "MergeInsertBuilder",
    "InsertBuilder::",
    "DeleteBuilder",
    "CommitBuilder::new",
    ".create_index_builder(",
    ".create_index_segment_builder(",
    // Associated-function forms of inline-commit Lance APIs. These would
    // only appear in source if the file imports `lance::Dataset` and
    // calls the static fn — exactly the misuse we want to catch. These
    // patterns deliberately exclude `.append(` / `.delete(` / `.write(`
    // because those would over-match (`.delete_branch(`, `Vec::append`,
    // arrow-array `.append(`, etc.).
    "Dataset::write",
    "Dataset::append",
    "Dataset::delete",
    "Dataset::merge_insert",
    "Dataset::add_columns",
    "Dataset::update_columns",
    "Dataset::drop_columns",
    "Dataset::truncate_table",
    "Dataset::restore",
    // Raw dataset OPENS — all reads must route through
    // `Snapshot::open_lance_dataset` (the held-handle cache and the shared Session).
    // Only the instrumented opener
    // (`omnigraph-core/instrumentation.rs`) and the storage/manifest layers (allow-listed below)
    // open datasets directly; forbidding these in the read/exec layer keeps a
    // future read from silently bypassing the cache.
    "Dataset::open",
    "DatasetBuilder::from_uri",
    "DatasetBuilder::from_namespace",
    // Lance-specific method names that don't clash with our `TableStore`
    // wrappers (we use `merge_insert_batch{,es}`, `add_columns_to_*`,
    // etc. — never the bare Lance names). Engine code that writes
    // `ds.merge_insert(...)` against a `Dataset` value is reaching
    // around the trait surface.
    ".merge_insert(",
    ".add_columns(",
    ".update_columns(",
    ".drop_columns(",
    ".truncate_table(",
    // `.restore(` is Lance-specific (no other library in this workspace
    // exposes a `.restore(` method); safe to ban without false-positive
    // risk. Used to revert a Lance dataset to a prior version — never
    // an operation engine code should perform directly.
    ".restore(",
    // NOT included: `.append(`, `.delete(`, `.write(`. Each over-matches
    // legitimate non-Lance uses (`Vec::append`, `String::append`, arrow
    // array `BuilderArray::append`, `ObjectStore::delete`, etc.).
    // Engine code calling `ds.append(reader, params)` is handled by the
    // structural inventory for its supported call shape. The lexical pass is
    // intentionally only defense in depth; crate visibility is what prevents
    // downstream SDK callers from obtaining the raw storage surface.
];

/// Exact source-relative files exempt from the lexical Lance guard. These are
/// the legitimate storage-layer
/// or manifest-layer implementations that USE the forbidden APIs to
/// provide the staged primitives or to maintain the system tables
/// (manifest, recovery audit).
const ALLOW_LIST_FILES: &[&str] = &[
    "table_store.rs",                    // The storage layer itself.
    "table_store/staged_tests.rs",       // Unit tests for private staged primitives.
    "storage_layer.rs",                  // The trait module.
    "db/graph_coordinator.rs",           // Drives the manifest publisher / branch coordinator.
    "omnigraph-catalog/graph.rs",        // Bootstraps the manifest and commit datasets.
    "omnigraph-catalog/namespace.rs",    // Opens manifest datasets through the shared namespace.
    "omnigraph-catalog/publisher.rs",    // Lowest row-level manifest publish gateway.
    "omnigraph-catalog/tests.rs",        // Out-of-line tests for the trusted gateways.
    "db/catalog_tests.rs", // Catalog tests that construct `Omnigraph`, so engine-side.
    "core_tests.rs", // Core tests that need `TableStore` or `seams::FailScenario`, so engine-side.
    "omnigraph-core/instrumentation.rs", // The instrumented dataset opener.
    "omnigraph-catalog/migrations.rs",
    "omnigraph-catalog/history.rs",
    "omnigraph-catalog/commit.rs",
    "omnigraph-core/lance_clone.rs",
    "omnigraph-core/lance_commit.rs",
    "engine/plan_source/scan_access/tests.rs",
    "engine/plan_source/scan_access/planning_cost.rs",
];

/// Out-of-line modules are parsed standalone, so the walker cannot see their parent's
/// `mod` gate: `cfg(test)`, or `any(test, feature = "test-util")` for `namespace.rs` and
/// `read_through_contract.rs`; gateway and primitive files stay in, exact-registered below.
const PROTOCOL_SCAN_EXCLUDED_FILES: &[&str] = &[
    "engine/plan_source/key_tests.rs",
    "engine/plan_source/scan_access/tests.rs",
    "engine/plan_source/scan_access/planning_cost.rs",
    "table_store/staged_tests.rs",
    "omnigraph-catalog/namespace.rs",
    "omnigraph-catalog/tests.rs",
    "omnigraph-storage/read_through_contract.rs",
    "db/catalog_tests.rs",
    "core_tests.rs",
    "db/system_roles_tests.rs", // Test-only raw Lance rename fixture.
];

const SENTINEL: &str = "// forbidden-api-allow:";

/// Closed classification of the supported public async inherent `Omnigraph`
/// and loader graph-write surfaces. This lives in the guard, not as a runtime
/// label a new caller could simply lie about. The callsite registry below
/// observes the registered durable-call shapes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WriteProtocol {
    Exact(&'static str),
    Composed(&'static str),
    NativeRefControl,
    PhysicalOnly,
    EphemeralScratch,
    TestOnly,
    Bootstrap,
    ReadOnlyAccess,
    CleanupReleaseDecision,
    ReadTaskCancellation,
}

impl WriteProtocol {
    fn label(self) -> String {
        match self {
            Self::Exact(name) => format!("exact adapter ({name})"),
            Self::Composed(name) => format!("composed protocol ({name})"),
            Self::NativeRefControl => "native ref control".into(),
            Self::PhysicalOnly => "physical-only maintenance".into(),
            Self::EphemeralScratch => "ephemeral scratch".into(),
            Self::TestOnly => "test/failpoint-only".into(),
            Self::Bootstrap => "bootstrap".into(),
            Self::ReadOnlyAccess => "read-only raw snapshot access".into(),
            Self::CleanupReleaseDecision => {
                "compute and validate a cleanup release in memory".into()
            }
            Self::ReadTaskCancellation => {
                "cancel a queued Tokio read worker; no storage effect".into()
            }
        }
    }
}

const MUTATION_V9: WriteProtocol = WriteProtocol::Exact("Mutation v9");
const LOAD_V9: WriteProtocol = WriteProtocol::Exact("Load v9");
const SCHEMA_V9: WriteProtocol =
    WriteProtocol::Exact("schema apply: table pins and schema contract in one manifest CAS");
const MERGE_V9: WriteProtocol = WriteProtocol::Exact("BranchMerge v9");
const CLEANUP_RELEASE_CAS: WriteProtocol = WriteProtocol::Exact(
    "publish the cleanup preparation or completion under the captured main version, predecessor release and writer epoch",
);
const INDICES_V9: WriteProtocol = WriteProtocol::Exact("EnsureIndices v9");
const OPTIMIZE_V9: WriteProtocol =
    WriteProtocol::Exact("Optimize (ADR 0067 detached rewrite and exact pin CAS)");

#[derive(Debug, Clone, Copy)]
struct WriteSurface {
    file: &'static str,
    function: &'static str,
    protocol: WriteProtocol,
}

macro_rules! write_surfaces {
    ($($file:literal => $protocol:expr => [$($function:literal),+ $(,)?]),+ $(,)?) => {
        const WRITE_SURFACES: &[WriteSurface] = &[
            $($(WriteSurface { file: $file, function: $function, protocol: $protocol },)+)+
        ];
    };
}

write_surfaces! {
    "db/omnigraph.rs" => WriteProtocol::Bootstrap => ["init", "init_with_options", "init_with_storage"],
    "db/omnigraph/prepared_create.rs" => WriteProtocol::Bootstrap => ["apply_prepared_graph_create", "apply_prepared_graph_create_with_io_scope", "apply_prepared_graph_create_with_storage"],
    "db/omnigraph/prepared_create.rs" => WriteProtocol::Exact("quiesced birth settlement: exact init claim, bounded original empty tables, no published manifest or refs") => ["settle_prepared_graph_create_after_quiescence", "settle_prepared_graph_create_after_quiescence_with_storage"],
    "db/omnigraph.rs" => WriteProtocol::Composed("read-write admission + owned local-root create-if-absent capability probe") => ["open", "open_with_storage", "open_with_io_scope", "open_clone"],
    "exec/mutation.rs" => MUTATION_V9 => ["mutate", "mutate_with_receipt", "mutate_as", "mutate_as_with_receipt", "mutate_as_with_expected_head", "mutate_as_with_expected_head_receipt", "mutate_as_with_optional_branch_receipt", "mutate_declaration_as_with_receipt"],
    "exec/mutation.rs" => WriteProtocol::Composed("optional branch create, then Mutation v9") => ["mutate_as_with_base_receipt"],
    "exec/blob_write.rs" => MUTATION_V9 => ["put_blob_at_as", "put_blob_body_at_as", "clear_blob_at_as"],
    "loader/mod.rs" => LOAD_V9 => ["load_jsonl", "load_jsonl_file", "load", "load_with_receipt", "load_file", "load_graph_batch"],
    "loader/mod.rs" => WriteProtocol::Composed("optional branch create, then Load v9") => ["load_as", "load_as_with_receipt", "load_file_as", "load_file_as_with_receipt", "load_graph_batch_as", "load_graph_batch_as_with_receipt", "load_with_options_as", "load_graph_batch_with_options_as"],
    "loader/mod.rs" => WriteProtocol::Composed("external object read under the Blob policy, then Load v9 on an existing branch") => ["load_csv_as_with_receipt"],
    "db/omnigraph.rs" => SCHEMA_V9 => ["apply_schema", "apply_schema_as", "apply_schema_as_with_catalog_check", "apply_prepared_schema_as"],
    "db/omnigraph.rs" => WriteProtocol::Exact("schema settlement: strict numeric neutral lineage publication") => ["settle_prepared_schema_as"],
    "exec/merge.rs" => MERGE_V9 => ["branch_merge", "branch_merge_as"],
    "exec/merge.rs" => WriteProtocol::Composed("Merge v9, published either as the target head or as an unpublished commit that keeps its merge-input tags") => ["branch_merge_as_with_options"],
    "db/omnigraph.rs" => WriteProtocol::Exact("unpublished commit publication: the proposal's recorded changes replayed through the manifest publisher under its captured authority, required to allocate the proposal's own id") => ["publish_commit_as"],
    "db/omnigraph.rs" => WriteProtocol::Exact("writer epoch claim: one `__manifest` version whose only change is the `writer_epoch` row, through the manifest publisher under the branch incarnation the door opened; no head moves") => ["claim_branch_writer", "claim_branch_writer_as", "claim_branch_writer_with_outcome_as"],
    "db/omnigraph.rs" => WriteProtocol::Composed("proposal tag removal confirmed by a readback, then merge-input tag release") => ["drop_commit_as"],
    "db/omnigraph.rs" => INDICES_V9 => [
        "ensure_indices_as", "ensure_indices_on_as", "rebuild_full_text_indices_on_as",
    ],
    "db/omnigraph.rs" => WriteProtocol::TestOnly => ["failpoint_publish_table_head_without_index_rebuild_for_test"],
    "db/omnigraph.rs" => OPTIMIZE_V9 => ["optimize_as"],
    "db/omnigraph.rs" => WriteProtocol::PhysicalOnly => ["cleanup_as"],
    "db/omnigraph.rs" => WriteProtocol::NativeRefControl => ["branch_create", "branch_create_as", "branch_create_from", "branch_create_from_as", "branch_delete", "branch_delete_as", "branch_delete_merged_as"],
}

// Every public async inherent Omnigraph or Session method (wherever its impl
// lives) must appear in either this read-only set or WRITE_SURFACES. Within
// that supported API shape this is
// name-independent: a newly named `transact`, `publish`, or `vacuum` method
// cannot evade discovery.
const READ_ONLY_SURFACES: &[(&str, &str)] = &[
    ("db/omnigraph/prepared_create.rs", "prepare_graph_create"),
    (
        "db/omnigraph/prepared_create.rs",
        "prepare_graph_create_with_storage",
    ),
    (
        "db/omnigraph/prepared_create.rs",
        "reconcile_prepared_graph_create",
    ),
    (
        "db/omnigraph/prepared_create.rs",
        "reconcile_prepared_graph_create_with_storage",
    ),
    ("db/omnigraph.rs", "open_read_only"),
    ("db/omnigraph.rs", "probe_external_source"),
    ("db/omnigraph.rs", "refresh"),
    ("db/omnigraph.rs", "cleanup_plan"),
    ("db/omnigraph.rs", "cleanup_plan_missing_paths"),
    ("db/omnigraph.rs", "cleanup_plan_path_snapshot"),
    ("db/omnigraph.rs", "open_read_only_with_storage"),
    ("db/omnigraph.rs", "ensure_no_pending_recovery"),
    ("db/omnigraph.rs", "ensure_no_pending_recovery_with_storage"),
    // Each opens the latest `__manifest` version through the core chokepoint
    // and drops it; it returns only whether Lance found the dataset.
    ("db/omnigraph.rs", "exists"),
    ("db/omnigraph.rs", "exists_with_storage"),
    ("db/omnigraph.rs", "manifest_has_external_base_paths"),
    ("db/omnigraph/export.rs", "capture_served_export_cut"),
    (
        "db/omnigraph/export.rs",
        "capture_served_change_baseline_cut",
    ),
    ("db/omnigraph.rs", "plan_schema"),
    ("db/omnigraph.rs", "preview_schema_apply"),
    ("db/omnigraph.rs", "prepare_schema_apply_as"),
    ("db/omnigraph.rs", "prepare_schema_apply_with_plan_as"),
    ("db/omnigraph.rs", "prepare_schema_settlement_as"),
    ("db/omnigraph.rs", "inspect_prepared_schema_settlement_as"),
    ("db/omnigraph.rs", "reconcile_schema_apply_as"),
    ("db/omnigraph.rs", "snapshot_of"),
    ("db/omnigraph.rs", "graph_manifest_version_of"),
    ("db/omnigraph.rs", "internal_schema_version_of"),
    ("db/omnigraph.rs", "internal_schema_version_at"),
    ("db/omnigraph.rs", "resolved_branch_of"),
    ("db/omnigraph.rs", "sync_branch"),
    ("db/omnigraph.rs", "resolve_snapshot"),
    ("db/omnigraph.rs", "diff_page"),
    ("db/omnigraph.rs", "prepare_diff_page"),
    ("db/omnigraph.rs", "merge_base"),
    ("db/omnigraph.rs", "diff_page_readable"),
    ("exec/merge.rs", "branch_merge_dry_run"),
    ("loader/mod.rs", "load_claim_branch"),
    ("exec/mutation.rs", "mutation_claim_branch"),
    ("session.rs", "branch_read"),
    ("db/omnigraph.rs", "commit_changes_page"),
    ("db/omnigraph.rs", "prepare_commit_changes"),
    ("db/omnigraph.rs", "poll_change_feed"),
    ("db/omnigraph.rs", "prepare_change_feed"),
    ("db/omnigraph.rs", "diff_page_under"),
    ("db/omnigraph.rs", "diff_page_readable_under"),
    ("db/omnigraph.rs", "commit_changes_page_under"),
    ("db/omnigraph.rs", "poll_change_feed_under"),
    ("db/omnigraph.rs", "poll_change_feed_readable_under"),
    ("session.rs", "diff_page"),
    ("session.rs", "diff_page_readable"),
    ("session.rs", "commit_changes_page"),
    ("session.rs", "poll_change_feed"),
    ("db/omnigraph.rs", "capture_change_baseline"),
    ("db/omnigraph.rs", "entity_at_target"),
    ("db/omnigraph.rs", "entity_at"),
    ("db/omnigraph.rs", "snapshot_at_graph_manifest_version"),
    ("db/omnigraph/fingerprint/mod.rs", "fingerprint"),
    ("db/omnigraph/fingerprint/mod.rs", "fingerprint_for_bench"),
    ("db/omnigraph.rs", "export_jsonl"),
    ("db/omnigraph.rs", "export_jsonl_to_writer"),
    ("db/omnigraph.rs", "export_jsonl_unordered_to_writer"),
    ("db/omnigraph.rs", "graph_index"),
    ("blob.rs", "read_blob_at"),
    ("db/omnigraph.rs", "branch_list"),
    ("db/omnigraph.rs", "branch_list_detailed"),
    // The state of each declared index of a branch: a read through the pinned
    // handle cache, no write.
    ("db/omnigraph.rs", "index_status"),
    // The same read without the trainability probe.
    ("db/omnigraph.rs", "index_status_unprobed"),
    ("db/omnigraph.rs", "index_status_unprobed_at_commit"),
    ("db/omnigraph.rs", "get_commit"),
    ("db/omnigraph.rs", "commit_target_branch"),
    ("db/omnigraph.rs", "list_commits"),
    // A fresh read of main's head and its parent chain; no write.
    ("db/omnigraph/resolution.rs", "resolve_publication"),
    ("db/omnigraph.rs", "list_commits_page"),
    ("db/omnigraph.rs", "list_commits_page_readable"),
    ("db/omnigraph.rs", "list_unpublished_commits"),
    ("db/omnigraph.rs", "list_unattached_commits"),
    ("exec/query_doors.rs", "query"),
    ("exec/query_doors.rs", "query_with_head"),
    ("exec/query_doors.rs", "run_query_at"),
    ("exec/query_doors.rs", "explain_query"),
    ("exec/query_doors.rs", "explain_load"),
    ("exec/query_doors.rs", "query_inspected"),
    ("exec/query_doors.rs", "replay_bound_plan"),
];

// Every crate-visible async method on the two low-level coordinators is also
// classified. The types themselves are crate-private, but an unregistered
// crate-visible wrapper would otherwise create a new internal route to the
// manifest publisher without changing the durable gateway count.
const LOW_LEVEL_READ_ONLY_SURFACES: &[(&str, &str, &str)] = &[
    (
        "db/graph_coordinator.rs",
        "GraphCoordinator",
        "check_main_writer",
    ),
    (
        "omnigraph-catalog/lib.rs",
        "ManifestCoordinator",
        "prepare_open_with_contract",
    ),
    (
        "omnigraph-catalog/lib.rs",
        "ManifestCoordinator",
        "open_prepared_with_lineage_and_contract",
    ),
    (
        "db/graph_coordinator.rs",
        "GraphCoordinator",
        "open_with_contract",
    ),
    (
        "omnigraph-catalog/lib.rs",
        "ManifestCoordinator",
        "open_with_lineage_and_contract",
    ),
    (
        "db/graph_coordinator.rs",
        "GraphCoordinator",
        "read_schema_contract",
    ),
    (
        "omnigraph-catalog/lib.rs",
        "ManifestCoordinator",
        "read_schema_contract",
    ),
    (
        "omnigraph-catalog/lib.rs",
        "ManifestCoordinator",
        "read_schema_contract_for_snapshot",
    ),
    (
        "omnigraph-catalog/lib.rs",
        "ManifestCoordinator",
        "internal_schema_stamp_for_snapshot",
    ),
    (
        "db/graph_coordinator.rs",
        "GraphCoordinator",
        "finish_init_with_storage",
    ),
    (
        "db/graph_coordinator.rs",
        "GraphCoordinator",
        "open_exact_genesis_with_storage",
    ),
    (
        "db/graph_coordinator.rs",
        "GraphCoordinator",
        "open_with_session",
    ),
    (
        "db/graph_coordinator.rs",
        "GraphCoordinator",
        "open_branch_with_session",
    ),
    (
        "db/graph_coordinator.rs",
        "GraphCoordinator",
        "branch_identifier",
    ),
    ("db/graph_coordinator.rs", "GraphCoordinator", "refresh"),
    (
        "db/graph_coordinator.rs",
        "GraphCoordinator",
        "probe_latest_incarnation",
    ),
    (
        "db/graph_coordinator.rs",
        "GraphCoordinator",
        "head_is_current",
    ),
    (
        "db/graph_coordinator.rs",
        "GraphCoordinator",
        "load_commits",
    ),
    (
        "db/graph_coordinator.rs",
        "GraphCoordinator",
        "effective_graph_head",
    ),
    (
        "db/graph_coordinator.rs",
        "GraphCoordinator",
        "captured_lineage",
    ),
    ("db/graph_coordinator.rs", "GraphCoordinator", "branch_list"),
    (
        "db/graph_coordinator.rs",
        "GraphCoordinator",
        "all_branches",
    ),
    (
        "db/graph_coordinator.rs",
        "GraphCoordinator",
        "snapshot_at_graph_manifest_version",
    ),
    (
        "db/graph_coordinator.rs",
        "GraphCoordinator",
        "resolve_snapshot_id",
    ),
    (
        "db/graph_coordinator.rs",
        "GraphCoordinator",
        "resolve_target",
    ),
    (
        "db/graph_coordinator.rs",
        "GraphCoordinator",
        "resolve_commit",
    ),
    (
        "db/graph_coordinator.rs",
        "GraphCoordinator",
        "published_record",
    ),
    (
        "db/graph_coordinator.rs",
        "GraphCoordinator",
        "commit_state",
    ),
    (
        "db/graph_coordinator.rs",
        "GraphCoordinator",
        "capture_change_cut",
    ),
    (
        "db/graph_coordinator.rs",
        "GraphCoordinator",
        "build_change_feed_cut",
    ),
    (
        "db/graph_coordinator.rs",
        "GraphCoordinator",
        "head_commit_id",
    ),
    (
        "db/graph_coordinator.rs",
        "GraphCoordinator",
        "list_commits",
    ),
    (
        "db/graph_coordinator.rs",
        "GraphCoordinator",
        "first_parent_page",
    ),
    (
        "db/graph_coordinator.rs",
        "GraphCoordinator",
        "first_parent_below",
    ),
    (
        "db/graph_coordinator.rs",
        "GraphCoordinator",
        "descends_linearly_from",
    ),
    (
        "db/graph_coordinator.rs",
        "GraphCoordinator",
        "descends_in_interval",
    ),
    (
        "omnigraph-catalog/lib.rs",
        "ManifestCoordinator",
        "finish_init",
    ),
    (
        "omnigraph-catalog/lib.rs",
        "ManifestCoordinator",
        "open_exact_genesis",
    ),
    (
        "omnigraph-catalog/lib.rs",
        "ManifestCoordinator",
        "open_with_session",
    ),
    (
        "omnigraph-catalog/lib.rs",
        "ManifestCoordinator",
        "open_at_branch_with_session",
    ),
    (
        "omnigraph-catalog/lib.rs",
        "ManifestCoordinator",
        "snapshot_at_with_session",
    ),
    (
        "omnigraph-catalog/retention.rs",
        "ManifestCoordinator",
        "pinned_graph_commit_with_session",
    ),
    (
        "omnigraph-catalog/retention.rs",
        "ManifestCoordinator",
        "retired_commit_graphs_with_session",
    ),
    (
        "omnigraph-catalog/lib.rs",
        "ManifestCoordinator",
        "collector_branch_under_control_gates",
    ),
    ("omnigraph-catalog/lib.rs", "ManifestCoordinator", "refresh"),
    (
        "omnigraph-catalog/lib.rs",
        "ManifestCoordinator",
        "read_head_at",
    ),
    (
        "omnigraph-catalog/lib.rs",
        "ManifestCoordinator",
        "read_held_at",
    ),
    (
        "omnigraph-catalog/lib.rs",
        "ManifestCoordinator",
        "read_rows_at",
    ),
    (
        "omnigraph-catalog/lib.rs",
        "ManifestCoordinator",
        "record_in_live_branches",
    ),
    (
        "omnigraph-catalog/lib.rs",
        "ManifestCoordinator",
        "record_in_live_branches_with_buffer",
    ),
    (
        "omnigraph-catalog/lib.rs",
        "ManifestCoordinator",
        "record_in_hinted_branch",
    ),
    (
        "omnigraph-catalog/lib.rs",
        "ManifestCoordinator",
        "record_in_hinted_branch_with_buffer",
    ),
    (
        "omnigraph-catalog/lib.rs",
        "ManifestCoordinator",
        "ensure_incarnation_live",
    ),
    (
        "omnigraph-catalog/lib.rs",
        "ManifestCoordinator",
        "incarnation_is_live",
    ),
    (
        "omnigraph-catalog/lib.rs",
        "ManifestCoordinator",
        "native_incarnation_is_live",
    ),
    (
        "omnigraph-catalog/lib.rs",
        "ManifestCoordinator",
        "live_branch_identifier",
    ),
    (
        "omnigraph-catalog/lib.rs",
        "ManifestCoordinator",
        "ensure_retired_incarnation_opens",
    ),
    (
        "omnigraph-catalog/lib.rs",
        "ManifestCoordinator",
        "branch_identifier",
    ),
    (
        "omnigraph-catalog/lib.rs",
        "ManifestCoordinator",
        "probe_latest_incarnation",
    ),
    (
        "omnigraph-catalog/lib.rs",
        "ManifestCoordinator",
        "list_graph_branches",
    ),
    (
        "omnigraph-catalog/unpublished.rs",
        "ManifestCoordinator",
        "unpublished_commit",
    ),
    (
        "omnigraph-catalog/unpublished.rs",
        "ManifestCoordinator",
        "unpublished_from_tag",
    ),
    (
        "omnigraph-catalog/unpublished.rs",
        "ManifestCoordinator",
        "list_unpublished",
    ),
    (
        "omnigraph-catalog/unattached.rs",
        "ManifestCoordinator",
        "unattached_commit",
    ),
    (
        "omnigraph-catalog/unattached.rs",
        "ManifestCoordinator",
        "list_unattached",
    ),
    (
        "omnigraph-catalog/unattached.rs",
        "ManifestCoordinator",
        "unattached_descendants",
    ),
];

const LOW_LEVEL_WRITE_SURFACES: &[(&str, &str, &str, WriteProtocol)] = &[
    (
        "db/graph_coordinator.rs",
        "GraphCoordinator",
        "publish_cleanup_release",
        CLEANUP_RELEASE_CAS,
    ),
    (
        "db/graph_coordinator.rs",
        "GraphCoordinator",
        "init_commit_with_session",
        WriteProtocol::Bootstrap,
    ),
    (
        "db/graph_coordinator.rs",
        "GraphCoordinator",
        "branch_create",
        WriteProtocol::NativeRefControl,
    ),
    (
        "db/graph_coordinator.rs",
        "GraphCoordinator",
        "branch_create_at",
        WriteProtocol::NativeRefControl,
    ),
    (
        "db/graph_coordinator.rs",
        "GraphCoordinator",
        "branch_delete_through_rows",
        WriteProtocol::NativeRefControl,
    ),
    (
        "db/graph_coordinator.rs",
        "GraphCoordinator",
        "commit_updates_with_actor_with_expected",
        WriteProtocol::Exact("shared publisher gateway"),
    ),
    (
        "db/graph_coordinator.rs",
        "GraphCoordinator",
        "commit_changes_with_intent_and_expected",
        WriteProtocol::Exact("shared publisher gateway"),
    ),
    (
        "omnigraph-catalog/lib.rs",
        "ManifestCoordinator",
        "init_commit",
        WriteProtocol::Bootstrap,
    ),
    (
        "omnigraph-catalog/lib.rs",
        "ManifestCoordinator",
        "commit_changes_with_lineage_and_precondition",
        WriteProtocol::Exact("lowest manifest publisher gateway"),
    ),
    (
        "omnigraph-catalog/lib.rs",
        "ManifestCoordinator",
        "create_branch",
        WriteProtocol::NativeRefControl,
    ),
    (
        "omnigraph-catalog/lib.rs",
        "ManifestCoordinator",
        "create_branch_at",
        WriteProtocol::NativeRefControl,
    ),
    (
        "omnigraph-catalog/lib.rs",
        "ManifestCoordinator",
        "delete_branch",
        WriteProtocol::NativeRefControl,
    ),
    (
        "omnigraph-catalog/lib.rs",
        "ManifestCoordinator",
        "delete_branch_through",
        WriteProtocol::NativeRefControl,
    ),
    (
        "omnigraph-catalog/lib.rs",
        "ManifestCoordinator",
        "claim_writer_epoch",
        WriteProtocol::Exact(
            "writer epoch claim through the lowest manifest publisher gateway: one version whose only change is the `writer_epoch` row, the head unchanged",
        ),
    ),
    (
        "db/graph_coordinator.rs",
        "GraphCoordinator",
        "propose_changes",
        WriteProtocol::Exact(
            "unpublished commit gateway: candidate rows detached under the exact captured authority, head unchanged",
        ),
    ),
    (
        "db/graph_coordinator.rs",
        "GraphCoordinator",
        "publish_unpublished",
        WriteProtocol::Exact(
            "publication of an unpublished commit through the shared publisher gateway",
        ),
    ),
    (
        "db/graph_coordinator.rs",
        "GraphCoordinator",
        "claim_writer_epoch",
        WriteProtocol::Exact("writer epoch claim through the shared publisher gateway"),
    ),
    (
        "db/graph_coordinator.rs",
        "GraphCoordinator",
        "propose_unattached",
        WriteProtocol::Exact(
            "unattached snapshot gateway: the complete rows of a root over the live head, or of a child over its base snapshot's detached version, written detached under the root's exact captured authority; the head is unchanged",
        ),
    ),
    (
        "omnigraph-catalog/unpublished.rs",
        "ManifestCoordinator",
        "propose_changes",
        WriteProtocol::Exact(
            "unpublished commit gateway: candidate rows detached under the exact captured authority, head unchanged",
        ),
    ),
    (
        "omnigraph-catalog/unpublished.rs",
        "ManifestCoordinator",
        "publish_unpublished",
        WriteProtocol::Exact(
            "publication of an unpublished commit through the lowest manifest publisher gateway, required to allocate the candidate's own id",
        ),
    ),
    (
        "omnigraph-catalog/unpublished.rs",
        "ManifestCoordinator",
        "drop_unpublished",
        WriteProtocol::Composed(
            "proposal tag removal confirmed by a readback, then merge-input tag release",
        ),
    ),
    (
        "omnigraph-catalog/unattached.rs",
        "ManifestCoordinator",
        "propose_unattached",
        WriteProtocol::Exact(
            "unattached snapshot gateway: the complete rows of a root over the live head, or of a child over its base snapshot's detached version, written detached under the root's exact captured authority; the head is unchanged",
        ),
    ),
    (
        "omnigraph-catalog/unattached.rs",
        "ManifestCoordinator",
        "drop_unattached",
        WriteProtocol::Composed(
            "candidate tag removals descendants first, each confirmed by a readback before the next; the requested id goes last",
        ),
    ),
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GatewayDisposition {
    ReadOrPure,
    StageOnly,
    Durable(WriteProtocol),
}

impl GatewayDisposition {
    fn label(self) -> String {
        match self {
            Self::ReadOrPure => "read/pure".into(),
            Self::StageOnly => "stage-only physical effect".into(),
            Self::Durable(protocol) => protocol.label(),
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct GatewaySurface {
    file: &'static str,
    owner: &'static str,
    function: &'static str,
    disposition: GatewayDisposition,
}

macro_rules! gateway_surfaces {
    ($($file:literal => $owner:literal => $disposition:expr => [$($function:literal),+ $(,)?]),+ $(,)?) => {
        const GATEWAY_SURFACES: &[GatewaySurface] = &[
            $($(GatewaySurface {
                file: $file,
                owner: $owner,
                function: $function,
                disposition: $disposition,
            },)+)+
        ];
    };
}

/// The owner a registry row names for a crate-visible free `fn`.
const FREE_FUNCTION_OWNER: &str = "(free fn)";

/// Files whose crate-visible free `fn`s the registry pins: the index and staging
/// helpers that were `TableStore` methods before the crate split, plus the
/// exact module containing the bounded manifest scan reader.
const FREE_FUNCTION_GATEWAY_FILES: &[&str] = &[
    "omnigraph-core/dataset_index.rs",
    "omnigraph-core/staging.rs",
    "omnigraph-core/instrumentation/small_manifest_reads.rs",
];

// Closed callable surface for the primitive/gateway types themselves. The raw
// call inventory below catches body growth; this registry catches a new wrapper
// or an entirely new primitive name before a crate-internal caller can use it.
gateway_surfaces! {
    "omnigraph-core/instrumentation/small_manifest_reads.rs" => "(free fn)" => GatewayDisposition::ReadOrPure => [
        "manifest_scan_dataset",
    ],
    "omnigraph-storage/lib.rs" => "StorageAdapter" => GatewayDisposition::ReadOrPure => [
        "binding", "io_scope", "read_through_mount", "read_text", "read_text_if_exists", "read_text_if_exists_bounded",
        "read_bytes_if_exists_bounded", "read_text_versioned_if_exists_bounded", "exists",
        "list_dir", "list_dir_bounded", "read_text_versioned",
    ],
    "omnigraph-storage/lib.rs" => "StorageAdapter" => GatewayDisposition::Durable(WriteProtocol::Composed("shared object storage primitive")) => [
        "write_text", "write_bytes", "write_text_if_absent", "rename_text", "delete",
        "write_text_if_match", "delete_prefix",
    ],
    "storage_layer.rs" => "TableStorage" => GatewayDisposition::ReadOrPure => [
        "validate_initial_empty_table",
        "row_preserving_chain",
        "open_snapshot_at_entry", "open_snapshot_at_table", "open_dataset_head",
        "branch_identifier",
        "scan", "scan_with_row_id", "scan_filtered", "scan_filtered_row_addrs", "scan_batches",
        "count_rows", "scan_with_pending", "scan_with_pending_materialized_blobs",
        "scan_update_matches",
        "first_row_id_for_filter", "table_state", "has_btree_index",
        "has_fts_index", "has_fts_postings", "has_vector_index", "root_uri", "dataset_uri", "scan_stream",
        "scan_stream_bounded", "scan_stream_for_rewrite_bounded",
        "scan_proven_insert_delta_bounded",
        "preflight_external_blob_uris", "prepare_keyed_write_batch_with_preflight",
        "prepare_overwrite_blob_references_with_preflight",
        "prepare_keyed_write_batch", "validate_keyed_write_batch", "first_existing_id",
    ],
    "storage_layer.rs" => "TableStorage" => GatewayDisposition::StageOnly => [
        "stage_create", "stage_keyed_write", "stage_proven_strict_insert", "stage_overwrite",
        "stage_overwrite_batches", "stage_overwrite_stream",
        "stage_rename_columns", "stage_schema_evolution", "stage_delete", "stage_delete_rows", "stage_create_indices",
        "stage_compaction", "stage_fragment_rewrite", "stage_index_fold", "stage_index_reconciliation",
        "rebase_staged_write", "stage_keyed_write_beside_removal",
    ],
    "storage_layer.rs" => "TableStorage" => GatewayDisposition::Durable(WriteProtocol::Exact("staged create gateway")) => [
        "commit_staged_create_exact",
    ],
    "storage_layer.rs" => "TableStorage" => GatewayDisposition::Durable(WriteProtocol::Exact("ADR 0067 detached staged commit gateway")) => [
        "commit_staged_detached",
    ],
    "storage_layer.rs" => "TableStorage" => GatewayDisposition::Durable(WriteProtocol::Exact("ADR 0067 detached commit of a relinked edge's removal and of the rows that replace it, both under the writer gates")) => [
        "commit_staged_detached_after_removal",
    ],
    "storage_layer.rs" => "TableStorage" => GatewayDisposition::Durable(WriteProtocol::Exact("detached full-text declaration of a schema-declared index")) => [
        "commit_full_text_declarations",
    ],
    "table_store.rs" => "TableStore" => GatewayDisposition::ReadOrPure => [
        "session", "validate_initial_empty_table",
        "new", "root_uri", "dataset_uri", "open_snapshot_table", "open_at_entry",
        "open_at_entry_verified", "open_dataset_head",
        "named_fork_is_absent",
        "scan_batches", "scan_stream_for_rewrite_bounded",
        "scan_proven_insert_delta_bounded", "include_proven_insert_blob_selection",
        "scan_stream", "scan_stream_bounded",
        "scan_stream_with", "scan_plan_with", "scan_plan_with_filter", "ordered_scan_error", "scan", "scan_with",
        "count_rows", "promotion_check",
        "dataset_version", "table_state", "scan_with_pending",
        "scan_with_pending_materialized_blobs", "scan_update_matches",
        "has_btree_index", "has_fts_index", "has_fts_postings",
        "has_vector_index", "first_row_id_for_filter",
        "with_external_blob_policy", "preflight_external_blob_uris", "external_source",
        "probe_external_source",
        "preflight_persisted_blob_selection", "prepare_keyed_write_batch_with_preflight",
        "prepare_overwrite_blob_references_with_preflight",
        "prepare_keyed_write_batch", "validate_keyed_write_batch", "first_existing_id",
        "predicted_materialized_blob_batch_bytes",
        "materialize_blob_batch_bounded_with_preflight_cache", "managed_blob_payloads",
        "can_fold_index", "has_foldable_unindexed_fragments", "index_is_vector",
        "plan_table_compaction", "compaction_remaps_index", "managed_blob_bytes",
    ],
    "table_store.rs" => "TableStore" => GatewayDisposition::StageOnly => [
        "stage_create", "stage_keyed_write", "stage_proven_strict_insert", "stage_overwrite",
        "stage_overwrite_batches", "stage_overwrite_stream",
        "stage_rename_columns", "renamed_schema", "stage_schema_evolution",
        "plan_schema_evolution", "stage_delete", "stage_delete_rows", "stage_create_indices", "stage_compaction",
        "stage_fragment_rewrite", "stage_index_fold", "stage_index_reconciliation", "stage_full_text_declarations",
        "stage_keyed_write_beside_removal",
    ],
    "table_store.rs" => "TableStore" => GatewayDisposition::Durable(WriteProtocol::Exact("staged create gateway")) => [
        "commit_staged_create_exact",
    ],
    "table_store.rs" => "TableStore" => GatewayDisposition::Durable(WriteProtocol::Exact("ADR 0067 detached staged commit gateway")) => [
        "commit_staged_detached",
    ],
    "table_store.rs" => "TableStore" => GatewayDisposition::Durable(WriteProtocol::Exact("ADR 0067 detached commit of a relinked edge's removal and of the rows that replace it, both under the writer gates")) => [
        "commit_staged_detached_after_removal",
    ],
    "table_store.rs" => "TableStore" => GatewayDisposition::Durable(WriteProtocol::Exact("detached full-text declaration of a schema-declared index")) => [
        "commit_full_text_declarations",
    ],
    "table_store.rs" => "TableStore" => GatewayDisposition::Durable(WriteProtocol::EphemeralScratch) => [
        "append_or_create_batch", "create_empty_dataset", "write_dataset",
    ],
    "omnigraph-core/dataset_index.rs" => "(free fn)" => GatewayDisposition::ReadOrPure => [
        "validate_full_text_scan", "validate_full_text_demand", "is_full_text_index",
        "covers_no_fragment", "is_untrained_full_text", "key_column_index_coverage", "has_unindexed_fragments",
        "user_indices_for_column",
        "has_btree_index_on", "has_fts_index_on", "has_fts_postings_on", "has_vector_index_on",
        "current_fragments", "is_btree_index", "key_column_coverage", "key_column_uncovered_tail",
        "key_column_covered_fragments",
        "full_text_segments_to_verify", "verify_full_text_for_fields", "user_segments_for_field",
        "is_btree_details", "is_vector_index",
    ],
    "omnigraph-core/staging.rs" => "(free fn)" => GatewayDisposition::ReadOrPure => [
        "is_detached_version", "required_transaction",
    ],
    "omnigraph-catalog/publisher.rs" => "ManifestBatchPublisher" => GatewayDisposition::ReadOrPure => [
        "cached_rows",
        "adopt_image",
        "rekey_image",
        "writer_admission",
        "held_writer_version",
        "withdraw_held_version",
        "release_writer_epoch",
    ],
    "omnigraph-catalog/publisher.rs" => "ManifestBatchPublisher" => GatewayDisposition::Durable(WriteProtocol::Exact("manifest publisher gateway")) => [
        "publish_with_precondition",
    ],
    "omnigraph-catalog/publisher.rs" => "ManifestBatchPublisher" => GatewayDisposition::Durable(WriteProtocol::Exact("unpublished commit gateway: the candidate rows as a detached `__manifest` version under the exact captured authority, addressed by a put-if-absent proposal tag; the branch head is unchanged")) => [
        "write_candidate",
    ],
    "omnigraph-catalog/publisher.rs" => "ManifestBatchPublisher" => GatewayDisposition::Durable(WriteProtocol::Exact("unattached snapshot gateway: the complete rows of a root or a child as a detached `__manifest` version under the root's exact captured authority, addressed by a put-if-absent candidate tag and acknowledged only after that authority is revalidated; the branch head is unchanged")) => [
        "write_unattached_candidate",
    ],
    "omnigraph-catalog/publisher.rs" => "ManifestBatchPublisher" => GatewayDisposition::Durable(WriteProtocol::Exact("writer epoch claim gateway: the loaded rows with the `writer_epoch` row one epoch above the one the claim first read, as the next `__manifest` version under the branch incarnation the caller captured; the branch head is unchanged and no graph commit is recorded")) => [
        "claim_writer_epoch",
    ],
    "omnigraph-catalog/publisher.rs" => "ManifestBatchPublisher" => GatewayDisposition::Durable(WriteProtocol::Exact("branch row gateway: the loaded rows unchanged with the intent's entries in the config map, a branch row or a retired row on main under the process's writer epoch or a tree's tombstone under none, as the next `__manifest` version with the loaded fragments named again; the branch head is unchanged and no graph commit is recorded")) => [
        "publish_rows",
    ],
    "omnigraph-catalog/publisher.rs" => "ManifestBatchPublisher" => GatewayDisposition::ReadOrPure => [
        "refuse_if_fenced",
        "main_publisher",
        "bound_to_admission",
    ],
    "omnigraph-catalog/publisher.rs" => "ManifestBatchPublisher" => GatewayDisposition::Durable(WriteProtocol::Exact("branch start gateway: nothing on the chain; under a second catalog implementation the fork point's rows as the branch's first entry, appended by that implementation's commit point before the branch's ref exists; the branch head is unchanged and no graph commit is recorded")) => [
        "branch_started",
    ],
    "omnigraph-catalog/publisher.rs" => "GraphNamespacePublisher" => GatewayDisposition::ReadOrPure => [
        "new_with_session",
        "with_commit_point",
        "chain",
    ],
    "omnigraph-catalog/publisher.rs" => "ChainCommit" => GatewayDisposition::ReadOrPure => [
        "new",
        "remember",
        "cached_rows",
        "rekey_image",
        "open_publish_state",
        "read_back_claim",
    ],
    "omnigraph-catalog/publisher.rs" => "ChainCommit" => GatewayDisposition::Durable(WriteProtocol::Exact("the chain's one `__manifest` version CAS of an attempt, between the two seams of the lost-acknowledgement window; the chain's commit point calls it for a claim")) => [
        "merge_rows",
    ],
    "omnigraph-catalog/publisher.rs" => "ChainCommit" => GatewayDisposition::Durable(WriteProtocol::Exact("the chain's commit of a publication: the version CAS of `merge_rows` and, where the put returned no answer, the read-back of the version it attempted by its head commit; the chain's commit point calls it for every publication, and a second catalog implementation's for one that writes a cold fragment or a schema contract, then appends its own entry over the version")) => [
        "write_version",
    ],
    "omnigraph-catalog/publisher.rs" => "ChainCommit" => GatewayDisposition::Durable(WriteProtocol::Exact("a second catalog implementation's checkpoint: rows its log already holds through a position, written as the anchor's next version with the mark of that position, after the entry that committed them; a copy and no commit, so it crosses no publish seam, has no read-back, and its failure fails no publication")) => [
        "write_checkpoint",
    ],
    "omnigraph-catalog/publisher.rs" => "ChainCommit" => GatewayDisposition::Durable(WriteProtocol::Exact("the chain's config-only `__manifest` version of a row intent, the loaded fragments named again, and, where the put returned no answer, the read-back of the version it attempted by the intent's entries; the chain's commit point calls it for a branch row, and a second catalog implementation's too, then appends its own entry over the version")) => [
        "write_row",
    ],
}

#[derive(Debug, Clone, Copy)]
struct DurableCallsite {
    file: &'static str,
    primitive: &'static str,
    count: usize,
    protocol: WriteProtocol,
}

macro_rules! durable_calls {
    ($(($file:literal, $primitive:literal, $count:literal, $protocol:expr)),+ $(,)?) => {
        const DURABLE_CALLS: &[DurableCallsite] = &[
            $(DurableCallsite { file: $file, primitive: $primitive, count: $count, protocol: $protocol },)+
        ];
    };
}

// Exact per-file counts, not file allow-lists: a second caller in an approved
// adapter is still a new writer and fails this guard. Production storage and
// manifest implementations are included; only standalone test-only sources
// whose parent cfg is invisible to this file walker are excluded.
durable_calls! {
    // Exact token-owned unpublished birth only, after external native/control
    // quiescence. The full bounded deletion set is authenticated first; claim
    // deletion is last, so interrupted settlement can safely finish later.
    ("db/omnigraph/prepared_create.rs", ".delete_prefix(", 2, WriteProtocol::Exact("quiesced token-owned empty birth tables and unpublished manifest files; never graph root or foreign refs")),
    ("db/omnigraph/prepared_create.rs", ".delete(", 1, WriteProtocol::Exact("exact prepared init claim, removed only after all verified birth artifacts")),
    ("omnigraph-core/fts_compat.rs", ".put(", 1, WriteProtocol::Composed("staged index artifact")),
    ("omnigraph-core/lance_commit.rs", "CommitBuilder::new(", 1, WriteProtocol::Exact("the one commit constructor, which runs every commit on the session its `CommitDestination` carries (an opened dataset's own, or one named beside a URI), never Lance's default, and applies the commit-timeout policy (Lance's default in production, none while the simulation clock is installed); every commit the engine and the catalog make calls `commit_builder(` and is counted at its own site")),
    ("table_store.rs", ".put(", 1, WriteProtocol::Composed("deleted-ids record spilled to `_omnigraph/deleted_ids/<uuid>.json` before the detached delete commit that names it in its transaction properties; marked by the collector as one of the root's files")),
    ("omnigraph-core/handle_cache.rs", ".dataset()", 3, WriteProtocol::ReadOnlyAccess),
    // The `__manifest` Create write is the manifest's entire birth: entries,
    // genesis lineage, and the internal-schema stamp all ride the one commit,
    // so the stamp is atomic with birth and no bootstrap write follows it.
    // (A `table_version_management` config key is deliberately not written:
    // neither the pinned Lance substrate nor this crate reads it.)
    ("omnigraph-catalog/graph.rs", "Dataset::write(", 2, WriteProtocol::Bootstrap),
    ("omnigraph-catalog/history.rs", ".commit(", 4, WriteProtocol::ReadOnlyAccess),
    ("omnigraph-catalog/history.rs", ".put_if_absent(", 2, WriteProtocol::Composed("create-only puts of immutable `__history` objects: an extent of settled commit records (`write_extent`), issued by the publisher before its `__manifest` CAS and by branch deletion before the ref is retired, and a schema content object named by its hash")),
    ("omnigraph-catalog/lib.rs", ".into_dataset()", 1, WriteProtocol::ReadOnlyAccess),
    ("omnigraph-catalog/state.rs", ".dataset()", 1, WriteProtocol::ReadOnlyAccess),
    ("omnigraph-catalog/publisher.rs", ".dataset()", 1, WriteProtocol::ReadOnlyAccess),
    ("omnigraph-catalog/publisher.rs", ".publish_with_precondition(", 1, WriteProtocol::Exact("manifest publisher trait forwarding")),
    ("omnigraph-catalog/publisher.rs", ".tags(", 2, WriteProtocol::Composed("proposal or candidate tag put-if-absent at the detached candidate version, and its readback when the creation reports a conflict; one arm shared by the unpublished and the unattached writer")),
    ("omnigraph-catalog/unpublished.rs", ".dataset()", 1, WriteProtocol::ReadOnlyAccess),
    ("omnigraph-catalog/unpublished.rs", ".tags(", 2, WriteProtocol::ReadOnlyAccess),
    ("omnigraph-catalog/unpublished.rs", ".delete(", 1, WriteProtocol::Composed("release one proposal tag: after its publication, on an acknowledged drop, or by cleanup of an expired proposal; absence is the completed outcome")),
    ("omnigraph-catalog/unattached.rs", ".dataset()", 1, WriteProtocol::ReadOnlyAccess),
    ("omnigraph-catalog/unattached.rs", ".tags(", 1, WriteProtocol::ReadOnlyAccess),
    ("omnigraph-catalog/unattached.rs", ".delete(", 1, WriteProtocol::Composed("release one candidate tag: on an acknowledged drop, descendants before their base, or by cleanup of an expired snapshot; absence is the completed outcome")),
    ("omnigraph-catalog/commit.rs", "InsertBuilder::new(", 1, WriteProtocol::Exact("lowest manifest publisher gateway")),
    ("omnigraph-catalog/commit.rs", ".execute_uncommitted(", 1, WriteProtocol::Exact("lowest manifest publisher gateway")),
    ("omnigraph-catalog/commit.rs", "commit_builder(", 1, WriteProtocol::Exact("one manifest builder for both placements: the linear version with zero retries, or a detached candidate version whose only retry is the random version id")),
    ("omnigraph-core/instrumentation.rs", ".write_bytes(", 1, WriteProtocol::Composed("instrumented storage forwarding")),
    ("omnigraph-core/instrumentation.rs", ".write_text(", 1, WriteProtocol::Composed("instrumented storage forwarding")),
    ("omnigraph-core/instrumentation.rs", ".write_text_if_absent(", 1, WriteProtocol::Composed("instrumented storage forwarding")),
    ("omnigraph-core/instrumentation.rs", ".write_text_if_match(", 1, WriteProtocol::Composed("instrumented storage forwarding")),
    ("omnigraph-core/instrumentation.rs", ".rename_text(", 1, WriteProtocol::Composed("instrumented storage forwarding")),
    ("omnigraph-core/instrumentation.rs", ".delete(", 1, WriteProtocol::Composed("instrumented storage forwarding")),
    ("omnigraph-core/instrumentation.rs", ".delete_prefix(", 1, WriteProtocol::Composed("instrumented storage forwarding")),
    ("omnigraph-core/logical_calls.rs", ".put_opts(", 1, WriteProtocol::Composed("logical call counter forwards its caller's put; the counter wraps an object store to count requests by verb and every write it forwards is registered at the caller's site")),
    ("omnigraph-core/logical_calls.rs", ".put_part(", 1, WriteProtocol::Composed("logical call counter forwards its caller's multipart part")),
    ("omnigraph-core/logical_calls.rs", ".complete(", 1, WriteProtocol::Composed("logical call counter forwards its caller's multipart completion")),
    ("omnigraph-core/logical_calls.rs", ".abort(", 1, WriteProtocol::Composed("logical call counter forwards its caller's multipart abort")),
    ("omnigraph-core/lance_access.rs", ".put_opts(", 1, WriteProtocol::Composed("Lance-realm object-store seam forwarding (dst only)")),
    ("omnigraph-core/read_memo.rs", ".put_opts(", 1, WriteProtocol::Composed("statement read-memo forwarding: the memo intercepts immutable-path reads only and passes the caller's put untouched to the wrapped store")),
    // Prefix deletion also removes the exact root marker after descendants;
    // callers supply deletion authority and keep writers excluded throughout.
    ("omnigraph-storage/lib.rs", ".delete(", 4, WriteProtocol::Composed("ordinary object deletion, Azure rename source retirement, prefix descendants and exact root marker removal")),
    // One `.put(` beyond upstream's Azure set: the binary `write_bytes`
    // primitive (graph-index artifact), same atomic-visibility PUT contract
    // as `write_text`.
    ("omnigraph-storage/lib.rs", ".put(", 5, WriteProtocol::Composed("object storage put primitive, including Azure rename destination publication and the binary write_bytes primitive")),
    ("omnigraph-storage/lib.rs", ".put_opts(", 1, WriteProtocol::Composed("object storage conditional put primitive (`send_conditional_put`, shared by create-if-absent and if-match)")),
    ("omnigraph-storage/lib.rs", ".put_multipart(", 1, WriteProtocol::Composed("Azure multipart rename staging")),
    ("omnigraph-storage/lib.rs", ".put_part(", 1, WriteProtocol::Composed("Azure multipart rename staging")),
    ("omnigraph-storage/lib.rs", ".complete(", 1, WriteProtocol::Composed("Azure multipart rename destination publication")),
    ("omnigraph-storage/lib.rs", ".abort(", 1, WriteProtocol::Composed("Azure multipart rename failure cleanup")),
    ("omnigraph-storage/scoped.rs", ".put_opts(", 1, WriteProtocol::Composed("lifetime-owned object put with sticky uncertain completion")),
    ("omnigraph-storage/scoped.rs", ".delete(", 2, WriteProtocol::Composed("lifetime-owned single-key deletion and conditional rename source retirement")),
    ("omnigraph-storage/scoped.rs", ".put_part(", 1, WriteProtocol::Composed("tracked child of an owned multipart upload")),
    ("omnigraph-storage/scoped.rs", ".complete(", 1, WriteProtocol::Composed("owned multipart publication, never success after uncertain part completion")),
    ("omnigraph-storage/scoped.rs", ".abort(", 1, WriteProtocol::Composed("owned multipart cleanup retained across detached abort")),
    ("omnigraph-storage/read_through.rs", ".put(", 2, WriteProtocol::Composed("durable read-through store only, two empty objects under the clone root's reserved `__clone/`: `created`, written once when a mount is first built over a clone root that has none, so that every clone root is told apart from a base; and `deleted/<key>`, the whiteout written before a delete of a base object takes effect so that a later mount over the same clone root hides that object again. A whiteout that lands after its caller gave up hides the base object from the next open on and nothing else, since a later create lives in the clone root; a repeated write lands the same empty object, and the in-memory form never writes either")),
    ("omnigraph-storage/read_through.rs", ".put_opts(", 5, WriteProtocol::Composed("layer put over a frozen directory (the memory layer of a prepared store under DST, or a durable layer): overwrite, create, update of a layer object, update of a directory object landing as a create, and the copy's put")),
    ("omnigraph-storage/read_through.rs", ".delete(", 2, WriteProtocol::Composed("layer delete over a frozen directory, which it masks; and the delete half of the store's own rename, which runs only for a source the base does not hold, so it is a plain clone-root delete after the copy")),
    ("omnigraph-storage/simulated_bucket.rs", ".put(", 1, WriteProtocol::Composed("simulated bucket, compiled into a test or a DST build alone: an empty object put into the bucket's own `InMemory` store, in this process and never durable")),
    ("omnigraph-storage/simulated_bucket.rs", ".put_opts(", 1, WriteProtocol::Composed("simulated bucket, compiled into a test or a DST build alone: its caller's put forwarded to the bucket's own `InMemory` store, in this process and never durable")),
    ("omnigraph-storage/simulated_bucket.rs", ".put_part(", 1, WriteProtocol::Composed("simulated bucket, compiled into a test or a DST build alone: its caller's multipart part forwarded to the bucket's own `InMemory` upload, in this process and never durable")),
    ("omnigraph-storage/simulated_bucket.rs", ".complete(", 1, WriteProtocol::Composed("simulated bucket, compiled into a test or a DST build alone: its caller's multipart completion forwarded to the bucket's own `InMemory` upload, in this process and never durable")),
    ("omnigraph-storage/simulated_bucket.rs", ".abort(", 1, WriteProtocol::Composed("simulated bucket, compiled into a test or a DST build alone: its caller's multipart abort forwarded to the bucket's own `InMemory` upload, in this process and never durable")),
    ("engine/operators/memory.rs", ".abort(", 1, WriteProtocol::ReadTaskCancellation),
    ("omnigraph-storage/lib.rs", ".rename(", 1, WriteProtocol::Composed("object storage rename primitive")),
    ("table_store.rs", ".into_dataset()", 1, WriteProtocol::ReadOnlyAccess),
    ("storage_layer.rs", ".commit_staged_create_exact(", 1, WriteProtocol::Exact("sealed TableStorage create forwarding")),
    ("storage_layer.rs", ".commit_staged_detached(", 1, WriteProtocol::Exact("sealed TableStorage forwarding")),
    ("storage_layer.rs", ".commit_staged_detached_after_removal(", 1, WriteProtocol::Exact("sealed TableStorage forwarding")),
    ("db/omnigraph/promotion.rs", ".into_dataset()", 1, WriteProtocol::ReadOnlyAccess),
    ("db/omnigraph/promotion.rs", "SnapshotHandle::new(", 2, WriteProtocol::ReadOnlyAccess),
    ("storage_layer.rs", ".dataset()", 38, WriteProtocol::Composed("sealed TableStorage forwarding")),
    ("storage_layer.rs", ".into_arc()", 6, WriteProtocol::Composed("sealed TableStorage forwarding")),
    ("storage_layer.rs", "SnapshotHandle::new(", 4, WriteProtocol::Composed("sealed TableStorage forwarding")),
    ("table_store.rs", "Dataset::write(", 2, WriteProtocol::EphemeralScratch),
    ("table_store.rs", "DeleteBuilder::from_expr(", 1, WriteProtocol::Composed("staged delete primitive")),
    ("table_store.rs", ".extend_deletions(", 1, WriteProtocol::Composed("staged delete primitive over row addresses its caller's scan captured: Lance's DeleteBuilder after its scan")),
    ("table_store.rs", "InsertBuilder::new(", 4, WriteProtocol::Composed("staged insert primitive, and the branch-merge scratch append of `append_or_create_batch`, written uncommitted and committed through `commit_builder` so the scratch commit carries the same timeout policy")),
    ("table_store.rs", "MergeInsertBuilder::try_new(", 1, WriteProtocol::Composed("staged merge primitive")),
    ("table_store.rs", "commit_builder(", 3, WriteProtocol::Composed("staged commit primitive, and the branch-merge scratch append's commit")),
    ("table_store.rs", ".create_index_builder(", 6, WriteProtocol::Composed("staged index primitive, ADR 0067 whole-rebuild fold and untrained full-text declaration")),
    ("table_store.rs", ".execute_uncommitted(", 12, WriteProtocol::Composed("staged physical primitive, and the branch-merge scratch append's write")),
    ("table_store.rs", ".delete(", 1, WriteProtocol::Composed("discard of a refused overwrite's own uncommitted fragment files under the dataset's `data/`, named by the finished writers' transactions and referenced by no manifest; a file that stays is logged and left to cleanup, the refusal still wins")),
    ("exec/merge.rs", ".commit_staged_detached(", 1, WriteProtocol::Exact("ADR 0067 detached merge chain")),
    ("exec/merge.rs", ".dataset()", 1, WriteProtocol::Composed("record deleted IDs against the held table snapshot; the merge-input tags are bound through the captured manifest probe, which hands out no dataset")),
    ("db/omnigraph/schema_apply.rs", ".commit_staged_create_exact(", 1, SCHEMA_V9),
    ("db/omnigraph/schema_apply.rs", ".commit_staged_detached(", 3, WriteProtocol::Exact("detached metadata-only schema evolution + #721 promotion fragment rewrite + incompatible original-empty-table retry")),
    ("db/omnigraph/table_ops.rs", ".commit_staged_detached(", 1, WriteProtocol::Exact("ADR 0067 detached index batch")),
    ("exec/staging.rs", ".commit_staged_detached(", 1, WriteProtocol::Exact("Mutation/Load detached staging (ADR 0067)")),
    ("exec/staging.rs", ".commit_staged_detached_after_removal(", 1, WriteProtocol::Exact("Mutation/Load detached staging (ADR 0067) of a table whose relink changed an edge's key: the removal of the old row, then the rows that replace it")),
    ("exec/staging.rs", ".dataset()", 2, WriteProtocol::Exact("Mutation/Load detached staging (ADR 0067)")),
    ("exec/mutation.rs", "commit_updates_on_branch_with_expected(", 1, MUTATION_V9),
    ("loader/mod.rs", "commit_updates_on_branch_with_expected(", 1, LOAD_V9),
    ("exec/merge.rs", "commit_updates_on_branch_with_expected(", 1, MERGE_V9),
    ("db/omnigraph.rs", "commit_updates_on_branch_with_expected(", 1, WriteProtocol::Exact("shared publisher wrapper")),
    ("db/omnigraph/table_ops.rs", "commit_updates_on_branch_with_expected(", 1, WriteProtocol::Exact("shared publisher")),
    ("db/omnigraph/table_ops.rs", ".commit_changes_with_intent_and_expected(", 1, WriteProtocol::Exact("shared publisher")),
    ("db/omnigraph/schema_apply.rs", ".commit_changes_with_intent_and_expected(", 1, SCHEMA_V9),
    ("db/omnigraph/schema_apply/settlement.rs", ".commit_changes_with_intent_and_expected(", 1, WriteProtocol::Exact("schema settlement: strict numeric neutral lineage publication")),
    ("db/graph_coordinator.rs", ".commit_changes_with_intent_and_expected(", 1, WriteProtocol::Exact("publisher gateway")),
    ("db/graph_coordinator.rs", ".commit_changes_with_lineage_and_precondition(", 1, WriteProtocol::Exact("lowest manifest publisher gateway")),
    ("omnigraph-catalog/lib.rs", ".publish_with_precondition(", 1, WriteProtocol::Exact("lowest manifest publisher gateway")),
    ("omnigraph-catalog/publisher.rs", ".commit(", 4, WriteProtocol::Exact("the commit point of a catalog implementation, handed one record where the first writer would write the next `__manifest` version: a publication in `publish_attempts`, a claim in `put_claim`, a row intent in `put_row`, and a branch's start in `branch_started` before the ref exists; the chain's commit point writes through `ChainCommit`'s registered version writes and the graph log's through its own registered put, so each implementation's put is the durable call")),
    ("omnigraph-catalog/graph_log/log.rs", ".put_opts(", 1, WriteProtocol::Composed("the log store: one create-only put of an entry at its position under the store's prefix, the graph's `__log/entries/`; the create is the one put-if-absent that arbitrates the position")),
    ("omnigraph-catalog/graph_log/log.rs", ".put(", 1, WriteProtocol::Composed("the log store's hint: the position of every thirty-second entry, written after that entry outside the entries' prefix, best effort and never the authority, where a cold reader starts its one listing")),
    ("omnigraph-catalog/unpublished.rs", ".commit_changes_with_lineage_and_precondition(", 1, WriteProtocol::Exact("publication of an unpublished commit: its recorded changes through the ordinary publisher under the captured authority, required to allocate the candidate's own id")),
    ("db/omnigraph/table_ops.rs", ".commit_updates_with_actor_with_expected(", 2, WriteProtocol::TestOnly),
    ("db/omnigraph.rs", ".write_text_if_absent(", 2, WriteProtocol::Composed("bootstrap init claim + owned local-root create-if-absent probe")),
    ("db/omnigraph.rs", ".delete(", 2, WriteProtocol::Composed("bootstrap init claim release + owned local-root probe removal")),
    ("db/omnigraph.rs", "GraphCoordinator::init_commit_with_session(", 1, WriteProtocol::Bootstrap),
    ("db/omnigraph/optimize.rs", ".commit_staged_detached(", 3, WriteProtocol::Exact("ADR 0067 detached compaction rewrite, index fold and deferred index build")),
    ("db/omnigraph/optimize.rs", "commit_updates_on_branch_with_expected(", 1, OPTIMIZE_V9),
    ("db/omnigraph/optimize.rs", ".update_config(", 1, WriteProtocol::PhysicalOnly),
    ("db/omnigraph.rs", ".branch_create(", 2, WriteProtocol::NativeRefControl),
    ("db/graph_coordinator.rs", ".create_branch(", 1, WriteProtocol::NativeRefControl),
    ("db/graph_coordinator.rs", ".delete_branch_through(", 1, WriteProtocol::NativeRefControl),
    ("omnigraph-core/lance_clone.rs", "commit_builder(", 1, WriteProtocol::Composed("the shallow-clone commit that is a branch's tree at the fork point its row on main names, with no ref written (ADR \"Branch existence in the catalog\" §Create)")),
    ("omnigraph-core/lance_clone.rs", ".commit(", 1, WriteProtocol::Composed("Lance commit-handler publication forwarding")),
    ("omnigraph-core/lance_clone.rs", ".delete(", 1, WriteProtocol::Composed("Lance commit-handler deletion forwarding")),
    ("omnigraph-core/branch_control.rs", ".put_if_absent(", 1, WriteProtocol::Composed("installs immutable Lance branch identity from the accepted graph branch row and verifies the receipt on an ambiguous write")),
    ("omnigraph-core/branch_control.rs", ".delete(", 1, WriteProtocol::Composed("unlink an unregistered, unprotected native ref after collection of its tree")),
    ("omnigraph-catalog/retention.rs", ".tags(", 1, WriteProtocol::Composed("create a nonce-owned merge-input tag")),
    ("db/graph_coordinator.rs", ".cas(", 1, CLEANUP_RELEASE_CAS),
    ("omnigraph-catalog/cleanup_release.rs", ".publish_rows(", 1, CLEANUP_RELEASE_CAS),
    ("omnigraph-catalog/lib.rs", ".publish_rows(", 3, WriteProtocol::Composed("publish a live branch row on main, a tombstone on the retiring branch, or its retired row on main through the writer-fenced row publisher")),
    ("db/omnigraph/collector.rs", ".complete(", 1, WriteProtocol::CleanupReleaseDecision),
    ("omnigraph-catalog/cleanup_release.rs", ".complete(", 1, WriteProtocol::CleanupReleaseDecision),
    ("omnigraph-catalog/retention.rs", ".delete(", 1, WriteProtocol::Composed("release acknowledged nonce-owned merge tags or tags with proven dead target authority")),
    ("db/omnigraph/collector.rs", ".tags(", 2, WriteProtocol::ReadOnlyAccess),
    ("exec/merge.rs", "TableStore::create_empty_dataset(", 1, WriteProtocol::EphemeralScratch),
    ("exec/merge.rs", "TableStore::append_or_create_batch(", 1, WriteProtocol::EphemeralScratch),
    // Index metadata reads: the full-text rebuild's inventory, node and edge
    // coverage lag, and deferred full-text coverage.
    ("db/omnigraph/table_ops.rs", ".dataset()", 8, WriteProtocol::ReadOnlyAccess),
    // Two pinned entity row scans and one schema read for system-role resolution.
    ("db/omnigraph/fingerprint/mod.rs", ".into_dataset()", 2, WriteProtocol::ReadOnlyAccess),
    ("db/omnigraph/export.rs", ".dataset()", 3, WriteProtocol::ReadOnlyAccess),
    // Blob live-branch recheck: lists the table's refs to prove a vanished
    // fork before the incarnation refusal; read-only access to the handle.
    ("blob.rs", ".into_dataset()", 1, WriteProtocol::ReadOnlyAccess),
    ("blob.rs", ".dataset()", 1, WriteProtocol::ReadOnlyAccess),
    ("exec/blob_write.rs", ".dataset()", 4, WriteProtocol::ReadOnlyAccess),
    // A delete cascade plans its edge-table reads from the edge table's index
    // coverage (`validate::RemovalEdgeReads`); read-only metadata access.
    ("exec/mutation.rs", ".dataset()", 1, WriteProtocol::ReadOnlyAccess),
    // The snapshot a Lance search node already holds, for the node's copy.
    ("engine/live_statistics.rs", ".dataset()", 1, WriteProtocol::ReadOnlyAccess),
    // Commit-change enumeration: pinned parent/child handles for the ordered
    // merge's typed row comparison. Read-only by construction — the enumerator
    // stages no transaction and publishes nothing.
    ("changes/enumerate.rs", ".into_dataset()", 2, WriteProtocol::ReadOnlyAccess),
    ("changes/enumerate.rs", ".dataset()", 3, WriteProtocol::ReadOnlyAccess),
    // Candidate-pruning emitter: pinned parent/child handles for the O(delta)
    // candidate scan + parent before-image probe and the full-merge fallback.
    // Read-only — it stages and publishes nothing.
    ("changes/candidate_scan.rs", ".dataset()", 5, WriteProtocol::ReadOnlyAccess),
    ("db/omnigraph/collector.rs", ".dataset()", 21, WriteProtocol::ReadOnlyAccess),
    ("db/omnigraph/collector.rs", ".put(", 1, WriteProtocol::Composed("a store's clock for the orphan rule, read by a sweep only (a plan takes an advisory clock and writes nothing): one fixed object per store, `_omnigraph/collector_clock` beside `main`'s `__manifest` (or beside a table location on another store), overwritten when the run first needs that store's time and read back for the time the store gives it; outside every table's own files, so nothing collects, reconciles or ages it, and no reader reads its content")),
    ("db/omnigraph/collector.rs", ".delete(", 1, WriteProtocol::Composed("detached-only sweep through the table's own Lance store: unretained manifests (links before tips), then dead staging manifests, then their files. A stopped pass leaves unreferenced files subject to the orphan age")),
    ("db/omnigraph/schema_apply.rs", ".dataset()", 1, SCHEMA_V9),
    // The sixth accessor reports deferred FTS coverage from an immutable
    // snapshot; it only reads index metadata and never stages or publishes.
    ("db/omnigraph/optimize.rs", ".dataset()", 7, WriteProtocol::Composed("Optimize planning, including each plan's measure against its table ceilings, + read-only coverage + the configuration clear's read-back after a failed removal + physical cleanup, including the release of expired proposal tags and of expired unattached tags descendants first, each confirmed by a readback")),
    ("db/omnigraph/optimize.rs", ".into_dataset()", 3, WriteProtocol::PhysicalOnly),
    // The persisted CSR/CSC adjacency artifact (`__graph_index/csr-current.bin`):
    // derived, regenerable topology written ONLY from `optimize`'s tail (never
    // the query path, which only loads), outside graph visibility — a stale or
    // partial object is rejected by its identity stamps + payload digest and
    // rebuilt in memory, so this write can never change a query's result. It
    // runs in a task the run awaits, so a dropped run cannot drop it.
    ("db/omnigraph/optimize.rs", ".write_bytes(", 1, WriteProtocol::PhysicalOnly),
    ("exec/merge.rs", "SnapshotHandle::new(", 3, MERGE_V9),
}

const DURABLE_PRIMITIVES: &[&str] = &[
    ".tags(",
    "write_sidecar(",
    "confirm_occ_sidecar_v9(",
    "confirm_branch_merge_sidecar_v9(",
    "confirm_schema_apply_sidecar_v9(",
    "confirm_ensure_indices_sidecar_v9(",
    "delete_sidecar(",
    "delete_sidecar_after_publish(",
    ".commit(",
    ".commit_staged_create_exact(",
    ".commit_staged_exact(",
    ".commit_staged_detached(",
    ".commit_staged_detached_after_removal(",
    ".promote_detached(",
    ".commit_staged(",
    ".fork_branch_from_state(",
    "commit_updates_on_branch_with_expected(",
    ".commit_changes_with_intent_and_expected(",
    ".commit_changes_with_lineage_and_precondition(",
    ".commit_updates_with_actor_with_expected(",
    ".commit_updates_with_actor(",
    ".publish_with_precondition(",
    ".publish_rows(",
    ".cas(",
    ".publish(",
    ".write_text_if_absent(",
    ".write_text_if_match(",
    ".write_text(",
    ".write_bytes(",
    ".delete(",
    ".delete_prefix(",
    ".put(",
    ".put_opts(",
    ".put_if_absent(",
    ".put_multipart(",
    ".put_part(",
    ".complete(",
    ".abort(",
    ".rename(",
    ".rename_text(",
    "GraphCoordinator::init_commit_with_session(",
    "recover_manifest_drift(",
    "heal_pending_sidecars_roll_forward(",
    "recover_schema_state_files(",
    "compact_files(",
    ".optimize_indices(",
    "cleanup_old_versions(",
    // No engine writer creates a data overlay: Lance drops an index's coverage
    // of a fragment whose overlay is newer than the index, and optimize's
    // index-rows ceiling measures the lag before the rewrite (lance.md, "Index
    // coverage"). A struct literal is the only construction (`visit_expr_struct`).
    "Operation::DataOverlay",
    ".update_config(",
    ".update_schema_metadata(",
    "write_schema_contract_staging(",
    "promote_exact_schema_staging(",
    "discard_exact_schema_staging(",
    ".branch_create(",
    ".branch_delete(",
    ".create_branch(",
    ".delete_branch(",
    ".delete_branch_through(",
    ".replace_metadata(",
    ".force_delete_branch(",
    "TableStore::create_empty_dataset(",
    "TableStore::append_or_create_batch(",
    "TableStore::write_dataset(",
    "Dataset::write(",
    "DeleteBuilder::new(",
    "DeleteBuilder::from_expr(",
    ".extend_deletions(",
    "InsertBuilder::new(",
    "MergeInsertBuilder::try_new(",
    "CommitBuilder::new(",
    "commit_builder(",
    ".create_index_builder(",
    ".execute_uncommitted(",
    ".execute_uncommitted_stream(",
    ".execute_reader(",
    ".raw_dataset_append(",
    ".merge_insert(",
    ".add_columns(",
    ".update_columns(",
    ".drop_columns(",
    ".truncate_table(",
    ".append(RecoveryAuditRecord",
    ".restore(",
    "publish_recovery_commit(",
    "restore_table_to_version(",
    "record_audit(",
    "delete_healed_sidecar(",
    ".dataset()",
    ".into_arc()",
    ".into_dataset()",
    "SnapshotHandle::new(",
];

fn engine_src_root() -> PathBuf {
    let manifest_dir = std::env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR");
    PathBuf::from(manifest_dir).join("src")
}

fn sibling_crate_src(engine_src: &Path, crate_name: &str) -> PathBuf {
    engine_src
        .parent()
        .and_then(Path::parent)
        .expect("engine crate lives below the workspace crates directory")
        .join(crate_name)
        .join("src")
}

/// The crates split out of the engine, walked by every source walk beside it.
const GUARDED_CRATES: &[&str] = &["omnigraph-core", "omnigraph-catalog"];

/// The shared storage crate: walked only by the durable-call inventory and the
/// callable-gateway registry, so its labels resolve but no other walk reads it.
const STORAGE_CRATE: &str = "omnigraph-storage";

/// The file a guard label names: a sibling-crate label resolves into that crate's `src`.
fn guarded_path(engine_src: &Path, label: &str) -> PathBuf {
    for crate_name in GUARDED_CRATES.iter().chain([&STORAGE_CRATE]) {
        if let Some(rest) = label
            .strip_prefix(crate_name)
            .and_then(|rest| rest.strip_prefix('/'))
        {
            return sibling_crate_src(engine_src, crate_name).join(rest);
        }
    }
    engine_src.join(label)
}

/// Every `.rs` file of `crate_name`'s `src`, labeled `<crate_name>/<relative>`.
fn sibling_crate_files(engine_src: &Path, crate_name: &str) -> Vec<(String, PathBuf)> {
    let crate_src = sibling_crate_src(engine_src, crate_name);
    walk_rust_files(&crate_src)
        .into_iter()
        .map(|path| {
            (
                format!("{crate_name}/{}", relative_to_src(&crate_src, &path)),
                path,
            )
        })
        .collect()
}

/// Every `.rs` file of the `GUARDED_CRATES`, labeled by crate, sorted by label.
fn guarded_sibling_files(engine_src: &Path) -> Vec<(String, PathBuf)> {
    let mut files = GUARDED_CRATES
        .iter()
        .flat_map(|crate_name| sibling_crate_files(engine_src, crate_name))
        .collect::<Vec<_>>();
    files.sort_by(|left, right| left.0.cmp(&right.0));
    files
}

/// The engine's files labeled relative to `src`, then `guarded_sibling_files`;
/// `protocol_scan` drops the `PROTOCOL_SCAN_EXCLUDED_FILES`.
fn labeled_scan_files(src: &Path, protocol_scan: bool) -> Vec<(String, PathBuf)> {
    walk_rust_files(src)
        .into_iter()
        .map(|path| (relative_to_src(src, &path), path))
        .chain(guarded_sibling_files(src))
        .filter(|(relative, _)| {
            !(protocol_scan && PROTOCOL_SCAN_EXCLUDED_FILES.contains(&relative.as_str()))
        })
        .collect()
}

fn is_allow_listed(src: &Path, path: &Path) -> bool {
    let relative = relative_to_src(src, path);
    ALLOW_LIST_FILES.contains(&relative.as_str())
}

fn is_protocol_scan_excluded(src: &Path, path: &Path) -> bool {
    let relative = relative_to_src(src, path);
    PROTOCOL_SCAN_EXCLUDED_FILES.contains(&relative.as_str())
}

fn walk_rust_files(root: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    walk_into(root, &mut out);
    out
}

fn walk_into(dir: &Path, out: &mut Vec<PathBuf>) {
    let entries = match std::fs::read_dir(dir) {
        Ok(e) => e,
        Err(_) => return,
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            walk_into(&path, out);
        } else if path.extension().and_then(|s| s.to_str()) == Some("rs") {
            out.push(path);
        }
    }
}

fn relative_to_src(src: &Path, file: &Path) -> String {
    file.strip_prefix(src)
        .unwrap_or(file)
        .to_string_lossy()
        .replace('\\', "/")
}

fn parse_rust_source(contents: &str, context: &str) -> syn::File {
    syn::parse_file(contents)
        .unwrap_or_else(|error| panic!("failed to parse Rust source {context}: {error}"))
}

fn nested_meta(list: &syn::MetaList) -> Vec<Meta> {
    Punctuated::<Meta, Token![,]>::parse_terminated
        .parse2(list.tokens.clone())
        .map(Punctuated::into_iter)
        .map(Iterator::collect)
        .unwrap_or_default()
}

/// True only when the cfg predicate itself proves the item is test-only.
/// Unknown and `not(...)` predicates remain in the scan (fail closed).
/// `any(test, feature = "test-util")` is the crate-boundary form of `cfg(test)`.
fn meta_requires_test(meta: &Meta) -> bool {
    match meta {
        Meta::Path(path) => path.is_ident("test"),
        Meta::List(list) if list.path.is_ident("all") => {
            nested_meta(list).iter().any(meta_requires_test)
        }
        Meta::List(list) if list.path.is_ident("any") => {
            let alternatives = nested_meta(list);
            let is_test = |meta: &Meta| matches!(meta, Meta::Path(path) if path.is_ident("test"));
            (!alternatives.is_empty() && alternatives.iter().all(meta_requires_test))
                || (alternatives.iter().any(is_test)
                    && alternatives
                        .iter()
                        .all(|meta| is_test(meta) || is_test_util_feature(meta)))
        }
        _ => false,
    }
}

fn is_test_util_feature(meta: &Meta) -> bool {
    matches!(
        meta,
        Meta::NameValue(name_value)
            if name_value.path.is_ident("feature")
                && matches!(
                    &name_value.value,
                    Expr::Lit(syn::ExprLit { lit: syn::Lit::Str(value), .. })
                        if value.value() == "test-util"
                )
    )
}

fn cfg_requires_test(attributes: &[Attribute]) -> bool {
    attributes.iter().any(|attribute| {
        let Meta::List(cfg) = &attribute.meta else {
            return false;
        };
        cfg.path.is_ident("cfg") && nested_meta(cfg).iter().any(meta_requires_test)
    })
}

fn has_doc_hidden(attributes: &[Attribute]) -> bool {
    attributes.iter().any(|attribute| {
        if !attribute.path().is_ident("doc") || !matches!(&attribute.meta, Meta::List(_)) {
            return false;
        }
        let mut hidden = false;
        attribute
            .parse_nested_meta(|meta| {
                hidden |= meta.path.is_ident("hidden");
                Ok(())
            })
            .unwrap_or_else(|error| panic!("failed to parse doc attribute: {error}"));
        hidden
    })
}

fn final_path_ident(expr: &Expr) -> Option<String> {
    let Expr::Path(path) = expr else {
        return None;
    };
    path.path
        .segments
        .last()
        .map(|segment| segment.ident.to_string())
}

fn path_ends_with(expr: &Expr, suffix: &[&str]) -> bool {
    let Expr::Path(path) = expr else {
        return false;
    };
    syn_path_ends_with(&path.path, suffix)
}

fn syn_path_ends_with(path: &syn::Path, suffix: &[&str]) -> bool {
    let segments = path
        .segments
        .iter()
        .map(|segment| segment.ident.to_string())
        .collect::<Vec<_>>();
    segments.len() >= suffix.len()
        && segments[segments.len() - suffix.len()..]
            .iter()
            .map(String::as_str)
            .eq(suffix.iter().copied())
}

fn expr_is_struct_named(expr: &Expr, expected: &str) -> bool {
    match expr {
        Expr::Struct(value) => value
            .path
            .segments
            .last()
            .is_some_and(|segment| segment.ident == expected),
        Expr::Reference(reference) => expr_is_struct_named(&reference.expr, expected),
        Expr::Group(group) => expr_is_struct_named(&group.expr, expected),
        Expr::Paren(paren) => expr_is_struct_named(&paren.expr, expected),
        _ => false,
    }
}

fn type_final_ident(ty: &Type) -> Option<&syn::Ident> {
    let Type::Path(path) = ty else {
        return None;
    };
    path.path.segments.last().map(|segment| &segment.ident)
}

fn type_contains_identifier(ty: &Type, expected: &str) -> bool {
    match ty {
        Type::Path(path) => {
            path.path.segments.iter().any(|segment| {
                segment.ident == expected
                    || match &segment.arguments {
                        syn::PathArguments::AngleBracketed(arguments) => {
                            arguments.args.iter().any(|argument| {
                                matches!(argument, syn::GenericArgument::Type(inner) if type_contains_identifier(inner, expected))
                            })
                        }
                        syn::PathArguments::Parenthesized(arguments) => {
                            arguments
                                .inputs
                                .iter()
                                .any(|inner| type_contains_identifier(inner, expected))
                                || matches!(
                                    &arguments.output,
                                    syn::ReturnType::Type(_, inner)
                                        if type_contains_identifier(inner, expected)
                                )
                        }
                        syn::PathArguments::None => false,
                    }
            })
        }
        Type::Reference(reference) => type_contains_identifier(&reference.elem, expected),
        Type::Group(group) => type_contains_identifier(&group.elem, expected),
        Type::Paren(paren) => type_contains_identifier(&paren.elem, expected),
        Type::Ptr(pointer) => type_contains_identifier(&pointer.elem, expected),
        Type::Slice(slice) => type_contains_identifier(&slice.elem, expected),
        Type::Array(array) => type_contains_identifier(&array.elem, expected),
        Type::Tuple(tuple) => tuple
            .elems
            .iter()
            .any(|inner| type_contains_identifier(inner, expected)),
        _ => false,
    }
}

fn return_type_contains_identifier(output: &syn::ReturnType, expected: &str) -> bool {
    matches!(output, syn::ReturnType::Type(_, ty) if type_contains_identifier(ty, expected))
}

fn use_tree_contains_identifier(tree: &syn::UseTree, expected: &str) -> bool {
    match tree {
        syn::UseTree::Path(path) => {
            path.ident == expected || use_tree_contains_identifier(&path.tree, expected)
        }
        syn::UseTree::Name(name) => name.ident == expected,
        syn::UseTree::Rename(rename) => rename.ident == expected,
        syn::UseTree::Group(group) => group
            .items
            .iter()
            .any(|item| use_tree_contains_identifier(item, expected)),
        syn::UseTree::Glob(_) => false,
    }
}

fn use_tree_contains_glob(tree: &syn::UseTree) -> bool {
    match tree {
        syn::UseTree::Path(path) => use_tree_contains_glob(&path.tree),
        syn::UseTree::Group(group) => group.items.iter().any(use_tree_contains_glob),
        syn::UseTree::Glob(_) => true,
        syn::UseTree::Name(_) | syn::UseTree::Rename(_) => false,
    }
}

fn primitive_terminal_identifier(primitive: &str) -> &str {
    primitive
        .trim_start_matches('.')
        .split('(')
        .next()
        .expect("durable primitive identifier")
        .rsplit("::")
        .next()
        .expect("durable primitive terminal identifier")
}

fn is_durable_identifier(identifier: &str) -> bool {
    [
        "Dataset",
        "CommitBuilder",
        "DeleteBuilder",
        "GraphCoordinator",
        "GraphNamespacePublisher",
        "InsertBuilder",
        "ManifestBatchPublisher",
        "ManifestCoordinator",
        "MergeInsertBuilder",
        "RecoveryAudit",
        "SnapshotHandle",
        "StorageAdapter",
        "TableStorage",
        "TableStore",
    ]
    .contains(&identifier)
        || DURABLE_PRIMITIVES.iter().any(|primitive| {
            !primitive.trim_start_matches('.').contains("::")
                && primitive_terminal_identifier(primitive) == identifier
        })
}

fn collect_durable_use_renames(tree: &syn::UseTree, hits: &mut Vec<String>) {
    match tree {
        syn::UseTree::Rename(rename) if is_durable_identifier(&rename.ident.to_string()) => {
            hits.push(format!(
                "durable identifier `{}` renamed to `{}`",
                rename.ident, rename.rename
            ));
        }
        syn::UseTree::Path(path) => collect_durable_use_renames(&path.tree, hits),
        syn::UseTree::Group(group) => {
            for item in &group.items {
                collect_durable_use_renames(item, hits);
            }
        }
        _ => {}
    }
}

#[derive(Default)]
struct CallInventory {
    counts: BTreeMap<String, usize>,
    macro_hits: Vec<String>,
}

impl CallInventory {
    fn record(&mut self, key: impl Into<String>) {
        *self.counts.entry(key.into()).or_default() += 1;
    }
}

impl<'ast> Visit<'ast> for CallInventory {
    fn visit_item_mod(&mut self, node: &'ast syn::ItemMod) {
        if cfg_requires_test(&node.attrs) {
            return;
        }
        visit::visit_item_mod(self, node);
    }

    fn visit_item_fn(&mut self, node: &'ast syn::ItemFn) {
        if cfg_requires_test(&node.attrs) {
            return;
        }
        visit::visit_item_fn(self, node);
    }

    fn visit_item_impl(&mut self, node: &'ast syn::ItemImpl) {
        if cfg_requires_test(&node.attrs) {
            return;
        }
        visit::visit_item_impl(self, node);
    }

    fn visit_impl_item_fn(&mut self, node: &'ast syn::ImplItemFn) {
        if cfg_requires_test(&node.attrs) {
            return;
        }
        visit::visit_impl_item_fn(self, node);
    }

    fn visit_item_macro(&mut self, node: &'ast syn::ItemMacro) {
        if cfg_requires_test(&node.attrs) {
            return;
        }
        visit::visit_item_macro(self, node);
    }

    fn visit_item_use(&mut self, node: &'ast syn::ItemUse) {
        collect_durable_use_renames(&node.tree, &mut self.macro_hits);
        visit::visit_item_use(self, node);
    }

    fn visit_item_type(&mut self, node: &'ast syn::ItemType) {
        if type_final_ident(&node.ty)
            .is_some_and(|identifier| is_durable_identifier(&identifier.to_string()))
        {
            self.macro_hits.push(format!(
                "durable owner `{}` hidden behind type alias `{}`",
                type_final_ident(&node.ty).expect("checked above"),
                node.ident
            ));
        }
        visit::visit_item_type(self, node);
    }

    fn visit_expr_method_call(&mut self, node: &'ast syn::ExprMethodCall) {
        let method = node.method.to_string();
        // The durable primitive is the zero-argument raw-handle accessor
        // `.dataset()`. `Snapshot::dataset(type_key)` is a logical metadata
        // lookup introduced by the graph-vocabulary API and cannot expose a
        // Lance handle. Keep the write guard exact by distinguishing arity.
        if method != "dataset" || node.args.is_empty() {
            self.record(method.clone());
        }
        if method == "append" && node.args.len() == 2 {
            self.record(".raw_dataset_append(");
        }
        if method == "append"
            && node
                .args
                .first()
                .is_some_and(|argument| expr_is_struct_named(argument, "RecoveryAuditRecord"))
        {
            self.record(".append(RecoveryAuditRecord");
        }
        visit::visit_expr_method_call(self, node);
    }

    fn visit_expr_call(&mut self, node: &'ast syn::ExprCall) {
        if let Some(identifier) = final_path_ident(&node.func) {
            // UFCS adds the receiver as the first argument, so
            // `Owner::dataset(owner)` is the zero-argument method form while
            // `Snapshot::dataset(snapshot, type_key)` is the logical lookup.
            if identifier != "dataset" || node.args.len() <= 1 {
                self.record(identifier.clone());
            }
            if identifier == "append" && node.args.len() == 3 {
                self.record(".raw_dataset_append(");
            }
            if identifier == "append"
                && node
                    .args
                    .iter()
                    .any(|argument| expr_is_struct_named(argument, "RecoveryAuditRecord"))
            {
                self.record(".append(RecoveryAuditRecord");
            }
        }
        for primitive in DURABLE_PRIMITIVES {
            let qualified = primitive.trim_start_matches('.').trim_end_matches('(');
            if !qualified.contains("::") {
                continue;
            }
            let suffix = qualified.split("::").collect::<Vec<_>>();
            if path_ends_with(&node.func, &suffix) {
                self.record(*primitive);
            }
        }
        visit::visit_expr_call(self, node);
    }

    /// A struct literal constructs a qualified primitive as a call does:
    /// `Operation::DataOverlay { groups }` is the only shape Lance accepts for
    /// that variant, and a pattern (`| Operation::DataOverlay { .. }`) is not
    /// an expression, so a read-side match never counts.
    fn visit_expr_struct(&mut self, node: &'ast syn::ExprStruct) {
        for primitive in DURABLE_PRIMITIVES {
            let qualified = primitive.trim_start_matches('.').trim_end_matches('(');
            if !qualified.contains("::") {
                continue;
            }
            let suffix = qualified.split("::").collect::<Vec<_>>();
            if syn_path_ends_with(&node.path, &suffix) {
                self.record(*primitive);
            }
        }
        visit::visit_expr_struct(self, node);
    }

    fn visit_macro(&mut self, node: &'ast syn::Macro) {
        let tokens = node.tokens.to_string();
        let macro_name = node
            .path
            .segments
            .last()
            .map(|segment| segment.ident.to_string())
            .unwrap_or_else(|| "macro".into());
        if macro_name == "include" {
            self.macro_hits
                .push("include! can hide unparsed durable calls".into());
        }
        if [
            "Omnigraph",
            "Session",
            "GraphCoordinator",
            "ManifestCoordinator",
        ]
        .iter()
        .any(|owner| tokens.contains(owner))
            && (tokens.contains("pub async fn") || tokens.contains("impl "))
        {
            self.macro_hits.push(format!(
                "{macro_name}! may generate a public graph/coordinator API"
            ));
        }
        for primitive in DURABLE_PRIMITIVES {
            let key = primitive_inventory_key(primitive);
            // Common object-store verbs occur in logging strings inside macro
            // tokens. Their real method calls are exact-counted by the AST
            // visitor, but treating arbitrary literal text as code would make
            // ordinary diagnostics fail the guard.
            if ["put", "put_opts", "rename"].contains(&key.as_str()) {
                continue;
            }
            if !key.contains("::") && !key.contains('(') && tokens.contains(&format!("{key} (")) {
                self.macro_hits
                    .push(format!("{macro_name}! contains `{key}`"));
            }
        }
        for primitive in DURABLE_PRIMITIVES {
            let qualified = primitive.trim_start_matches('.').trim_end_matches('(');
            if !qualified.contains("::") {
                continue;
            }
            let marker = format!("{} (", qualified.replace("::", " :: "));
            if tokens.contains(&marker) {
                self.macro_hits
                    .push(format!("{macro_name}! contains `{primitive}`"));
            }
        }
        if tokens.contains("append (") && tokens.contains("RecoveryAuditRecord") {
            self.macro_hits
                .push(format!("{macro_name}! contains recovery-audit append"));
        }
        visit::visit_macro(self, node);
    }
}

fn primitive_inventory_key(primitive: &str) -> String {
    let identifier = primitive
        .trim_start_matches('.')
        .split('(')
        .next()
        .expect("durable primitive identifier");
    if identifier.contains("::")
        || matches!(
            primitive,
            ".raw_dataset_append(" | ".append(RecoveryAuditRecord"
        )
    {
        primitive.to_string()
    } else {
        identifier.to_string()
    }
}

fn call_inventory(ast: &syn::File) -> CallInventory {
    let mut inventory = CallInventory::default();
    inventory.visit_file(ast);
    inventory
}

fn durable_protocol_scan_files(engine_src: &Path) -> Vec<(String, PathBuf)> {
    let mut files = labeled_scan_files(engine_src, true);
    files.extend(
        sibling_crate_files(engine_src, STORAGE_CRATE)
            .into_iter()
            .filter(|(relative, _)| !PROTOCOL_SCAN_EXCLUDED_FILES.contains(&relative.as_str())),
    );
    files.sort_by(|left, right| left.0.cmp(&right.0));
    files
}

/// The two owners of the public graph API: the handle, and the session that
/// carries the operations consulting a setting (the Session settings RFC).
fn is_omnigraph_type(ty: &Type) -> bool {
    is_named_type(ty, "Omnigraph") || is_named_type(ty, "Session")
}

fn is_named_type(ty: &Type, expected: &str) -> bool {
    matches!(
        ty,
        Type::Path(path)
            if path.path.segments.last().is_some_and(|segment| segment.ident == expected)
    )
}

struct PublicSurfaceCollector<'a> {
    relative: &'a str,
    surfaces: BTreeSet<(String, String)>,
}

impl<'ast> Visit<'ast> for PublicSurfaceCollector<'_> {
    fn visit_item_mod(&mut self, node: &'ast syn::ItemMod) {
        if cfg_requires_test(&node.attrs) {
            return;
        }
        visit::visit_item_mod(self, node);
    }

    fn visit_item_impl(&mut self, node: &'ast syn::ItemImpl) {
        if cfg_requires_test(&node.attrs) {
            return;
        }
        if node.trait_.is_none() && is_omnigraph_type(&node.self_ty) {
            for item in &node.items {
                let syn::ImplItem::Fn(function) = item else {
                    continue;
                };
                if cfg_requires_test(&function.attrs) {
                    continue;
                }
                if matches!(function.vis, Visibility::Public(_)) && function.sig.asyncness.is_some()
                {
                    self.surfaces
                        .insert((self.relative.to_string(), function.sig.ident.to_string()));
                }
            }
        }
        visit::visit_item_impl(self, node);
    }
}

fn public_graph_surfaces(src: &Path) -> BTreeSet<(String, String)> {
    let mut surfaces = BTreeSet::new();
    for (relative, file) in labeled_scan_files(src, false) {
        let contents = std::fs::read_to_string(&file)
            .unwrap_or_else(|error| panic!("failed to read {}: {error}", file.display()));
        let ast = parse_rust_source(&contents, &relative);
        let mut collector = PublicSurfaceCollector {
            relative: &relative,
            surfaces: BTreeSet::new(),
        };
        collector.visit_file(&ast);
        surfaces.extend(collector.surfaces);

        if relative == "loader/mod.rs" {
            for item in &ast.items {
                let Item::Fn(function) = item else {
                    continue;
                };
                if matches!(function.vis, Visibility::Public(_)) && function.sig.asyncness.is_some()
                {
                    surfaces.insert((relative.clone(), function.sig.ident.to_string()));
                }
            }
        }
    }
    surfaces
}

#[test]
fn export_cut_is_hidden_move_only_and_non_forgeable() {
    let path = engine_src_root().join("db/omnigraph/export.rs");
    let contents = std::fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("failed to read {}: {error}", path.display()));
    let ast = parse_rust_source(&contents, "db/omnigraph/export.rs");
    let mut cut_structs = 0;
    let mut capture_methods = 0;
    let mut cut_methods = BTreeSet::new();

    for item in &ast.items {
        match item {
            Item::Struct(item) if item.ident == "ExportCut" => {
                cut_structs += 1;
                assert!(matches!(item.vis, Visibility::Public(_)));
                assert!(has_doc_hidden(&item.attrs));
                assert!(
                    item.fields
                        .iter()
                        .all(|field| matches!(field.vis, Visibility::Inherited)),
                    "every ExportCut field must remain private"
                );
                let mut derives_clone = false;
                for attribute in &item.attrs {
                    if attribute.path().is_ident("derive") {
                        attribute
                            .parse_nested_meta(|meta| {
                                derives_clone |= meta.path.is_ident("Clone");
                                Ok(())
                            })
                            .unwrap_or_else(|error| panic!("failed to parse cut derive: {error}"));
                    }
                }
                assert!(!derives_clone, "ExportCut must remain move-only");
            }
            Item::Impl(item)
                if item.trait_.is_none()
                    && type_final_ident(&item.self_ty)
                        .is_some_and(|ident| ident == "ExportCut") =>
            {
                for member in &item.items {
                    let syn::ImplItem::Fn(function) = member else {
                        continue;
                    };
                    if !matches!(function.vis, Visibility::Public(_)) {
                        continue;
                    }
                    assert!(function.sig.asyncness.is_some());
                    assert!(matches!(
                        function.sig.inputs.first(),
                        Some(syn::FnArg::Receiver(receiver)) if receiver.reference.is_none()
                    ));
                    cut_methods.insert(function.sig.ident.to_string());
                }
            }
            Item::Impl(item) if item.trait_.is_none() && is_omnigraph_type(&item.self_ty) => {
                for member in &item.items {
                    let syn::ImplItem::Fn(function) = member else {
                        continue;
                    };
                    // The two registered cut-capture surfaces: served export
                    // and the served baseline handshake. Both return the one
                    // move-only ExportCut type.
                    if function.sig.ident != "capture_served_export_cut"
                        && function.sig.ident != "capture_served_change_baseline_cut"
                    {
                        continue;
                    }
                    capture_methods += 1;
                    assert!(matches!(function.vis, Visibility::Public(_)));
                    assert!(function.sig.asyncness.is_some());
                    assert!(has_doc_hidden(&function.attrs));
                    assert!(return_type_contains_identifier(
                        &function.sig.output,
                        "ExportCut"
                    ));
                }
            }
            _ => {}
        }
    }

    assert_eq!(cut_structs, 1, "exactly one export-cut type is allowed");
    assert_eq!(
        capture_methods, 2,
        "exactly the two registered export-cut captures are allowed"
    );
    assert_eq!(
        cut_methods,
        BTreeSet::from([
            "into_jsonl".to_string(),
            "write_chunks".to_string(),
            "write_to".to_string(),
        ])
    );
    assert!(!contents.contains("impl Clone for ExportCut"));
}

fn low_level_async_surfaces(src: &Path, owner: &str) -> BTreeSet<(String, String, String)> {
    let mut surfaces = BTreeSet::new();
    for (relative, file) in labeled_scan_files(src, false) {
        let contents = std::fs::read_to_string(&file)
            .unwrap_or_else(|error| panic!("failed to read {}: {error}", file.display()));
        let ast = parse_rust_source(&contents, &relative);
        for item in &ast.items {
            let Item::Impl(implementation) = item else {
                continue;
            };
            if cfg_requires_test(&implementation.attrs)
                || implementation.trait_.is_some()
                || !is_named_type(&implementation.self_ty, owner)
            {
                continue;
            }
            for item in &implementation.items {
                let syn::ImplItem::Fn(function) = item else {
                    continue;
                };
                if cfg_requires_test(&function.attrs)
                    || function.sig.asyncness.is_none()
                    || matches!(function.vis, Visibility::Inherited)
                {
                    continue;
                }
                surfaces.insert((
                    relative.clone(),
                    owner.to_string(),
                    function.sig.ident.to_string(),
                ));
            }
        }
    }
    surfaces
}

fn is_gateway_owner(relative: &str, owner: &str) -> bool {
    GATEWAY_SURFACES
        .iter()
        .any(|surface| surface.file == relative && surface.owner == owner)
}

fn callable_gateway_surfaces(src: &Path) -> BTreeSet<(String, String, String)> {
    let mut surfaces = BTreeSet::new();
    let mut files = labeled_scan_files(src, false);
    files.extend(sibling_crate_files(src, STORAGE_CRATE));
    for (relative, file) in files {
        let contents = std::fs::read_to_string(&file)
            .unwrap_or_else(|error| panic!("failed to read {}: {error}", file.display()));
        let ast = parse_rust_source(&contents, &relative);
        for item in &ast.items {
            match item {
                Item::Fn(function)
                    if FREE_FUNCTION_GATEWAY_FILES.contains(&relative.as_str())
                        && !cfg_requires_test(&function.attrs)
                        && !matches!(function.vis, Visibility::Inherited) =>
                {
                    surfaces.insert((
                        relative.clone(),
                        FREE_FUNCTION_OWNER.to_string(),
                        function.sig.ident.to_string(),
                    ));
                }
                Item::Trait(definition)
                    if !cfg_requires_test(&definition.attrs)
                        && is_gateway_owner(&relative, &definition.ident.to_string()) =>
                {
                    for item in &definition.items {
                        let syn::TraitItem::Fn(function) = item else {
                            continue;
                        };
                        if cfg_requires_test(&function.attrs) {
                            continue;
                        }
                        surfaces.insert((
                            relative.clone(),
                            definition.ident.to_string(),
                            function.sig.ident.to_string(),
                        ));
                    }
                }
                Item::Impl(implementation)
                    if !cfg_requires_test(&implementation.attrs)
                        && implementation.trait_.is_none() =>
                {
                    let Some(owner) = type_final_ident(&implementation.self_ty) else {
                        continue;
                    };
                    if !is_gateway_owner(&relative, &owner.to_string()) {
                        continue;
                    }
                    for item in &implementation.items {
                        let syn::ImplItem::Fn(function) = item else {
                            continue;
                        };
                        if cfg_requires_test(&function.attrs)
                            || matches!(function.vis, Visibility::Inherited)
                        {
                            continue;
                        }
                        surfaces.insert((
                            relative.clone(),
                            owner.to_string(),
                            function.sig.ident.to_string(),
                        ));
                    }
                }
                _ => {}
            }
        }
    }
    surfaces
}

#[test]
fn graph_write_surfaces_are_registered() {
    let src = engine_src_root();
    let mut registered = BTreeMap::new();
    for surface in WRITE_SURFACES {
        let key = (surface.file.to_string(), surface.function.to_string());
        assert!(
            registered.insert(key.clone(), surface.protocol).is_none(),
            "duplicate graph-write surface registration: {}::{}",
            key.0,
            key.1
        );
    }

    let discovered = public_graph_surfaces(&src);

    let registered_keys = registered.keys().cloned().collect::<BTreeSet<_>>();
    let read_only = READ_ONLY_SURFACES
        .iter()
        .map(|(file, function)| (file.to_string(), function.to_string()))
        .collect::<BTreeSet<_>>();
    assert!(
        registered_keys.is_disjoint(&read_only),
        "a public surface cannot be both a graph writer and read-only"
    );
    let classified = registered_keys
        .union(&read_only)
        .cloned()
        .collect::<BTreeSet<_>>();
    let missing = classified
        .difference(&discovered)
        .cloned()
        .collect::<Vec<_>>();
    let unregistered = discovered
        .difference(&classified)
        .cloned()
        .collect::<Vec<_>>();
    assert!(
        missing.is_empty() && unregistered.is_empty(),
        "public graph API registry drifted. Missing definitions: {missing:?}. \
         Unclassified public async functions: {unregistered:?}"
    );
}

/// The public surfaces of maintenance: the graph writers registered under
/// these protocols.
fn is_maintenance_protocol(protocol: WriteProtocol) -> bool {
    protocol == INDICES_V9 || protocol == OPTIMIZE_V9 || protocol == WriteProtocol::PhysicalOnly
}

/// Maintenance has no actor-less public form (invariant 10). Every public
/// optimize, cleanup or index entry point is an `_as` method taking the
/// `actor: Option<&str>` its policy check judges, so neither an embedded nor a
/// direct caller reaches maintenance around the gate; with a policy installed,
/// a `None` actor is refused. `policy_engine_chassis.rs` owns which action and
/// scope each one checks.
#[test]
fn maintenance_entry_points_take_an_actor() {
    let src = engine_src_root();
    let surfaces = WRITE_SURFACES
        .iter()
        .filter(|surface| is_maintenance_protocol(surface.protocol))
        .map(|surface| (surface.file, surface.function))
        .collect::<BTreeSet<_>>();
    assert_eq!(
        surfaces,
        BTreeSet::from([
            ("db/omnigraph.rs", "cleanup_as"),
            ("db/omnigraph.rs", "ensure_indices_as"),
            ("db/omnigraph.rs", "ensure_indices_on_as"),
            ("db/omnigraph.rs", "optimize_as"),
            ("db/omnigraph.rs", "rebuild_full_text_indices_on_as"),
        ]),
        "a maintenance surface was added or removed; give it an actor and a policy case"
    );
    for (file, function) in surfaces {
        assert!(
            function.ends_with("_as"),
            "{file}::{function}: maintenance entry points are `_as` forms"
        );
        let path = guarded_path(&src, file);
        let contents = std::fs::read_to_string(&path)
            .unwrap_or_else(|error| panic!("failed to read {}: {error}", path.display()));
        let ast = parse_rust_source(&contents, file);
        let signatures = function_signatures(&ast, function);
        assert_eq!(
            signatures.len(),
            1,
            "{file}::{function} must resolve to exactly one function"
        );
        let takes_actor = signatures[0].inputs.iter().any(|input| {
            let syn::FnArg::Typed(argument) = input else {
                return false;
            };
            matches!(&*argument.pat, syn::Pat::Ident(name) if name.ident == "actor")
                && type_final_ident(&argument.ty).is_some_and(|ident| ident == "Option")
        });
        assert!(
            takes_actor,
            "{file}::{function} must take `actor: Option<&str>` for its policy check"
        );
    }
}

fn function_signatures(ast: &syn::File, function_name: &str) -> Vec<syn::Signature> {
    struct Finder<'a> {
        function_name: &'a str,
        signatures: Vec<syn::Signature>,
    }

    impl<'ast> Visit<'ast> for Finder<'_> {
        fn visit_item_fn(&mut self, node: &'ast syn::ItemFn) {
            if node.sig.ident == self.function_name {
                self.signatures.push(node.sig.clone());
            }
            visit::visit_item_fn(self, node);
        }

        fn visit_impl_item_fn(&mut self, node: &'ast syn::ImplItemFn) {
            if node.sig.ident == self.function_name {
                self.signatures.push(node.sig.clone());
            }
            visit::visit_impl_item_fn(self, node);
        }
    }

    let mut finder = Finder {
        function_name,
        signatures: Vec::new(),
    };
    finder.visit_file(ast);
    finder.signatures
}

#[test]
fn low_level_coordinator_surfaces_are_registered() {
    let src = engine_src_root();
    let mut registered = BTreeMap::new();
    for (file, owner, function, protocol) in LOW_LEVEL_WRITE_SURFACES {
        let key = (
            (*file).to_string(),
            (*owner).to_string(),
            (*function).to_string(),
        );
        assert!(
            registered.insert(key.clone(), *protocol).is_none(),
            "duplicate low-level writer registration: {}::{}",
            key.1,
            key.2
        );
    }
    let read_only = LOW_LEVEL_READ_ONLY_SURFACES
        .iter()
        .map(|(file, owner, function)| {
            (
                (*file).to_string(),
                (*owner).to_string(),
                (*function).to_string(),
            )
        })
        .collect::<BTreeSet<_>>();
    let registered_keys = registered.keys().cloned().collect::<BTreeSet<_>>();
    assert!(
        registered_keys.is_disjoint(&read_only),
        "a low-level coordinator surface cannot be both a writer and read-only"
    );

    let graph_surfaces = low_level_async_surfaces(&src, "GraphCoordinator");
    let manifest_surfaces = low_level_async_surfaces(&src, "ManifestCoordinator");
    let discovered = graph_surfaces
        .union(&manifest_surfaces)
        .cloned()
        .collect::<BTreeSet<_>>();
    let classified = registered_keys
        .union(&read_only)
        .cloned()
        .collect::<BTreeSet<_>>();
    let missing = classified
        .difference(&discovered)
        .cloned()
        .collect::<Vec<_>>();
    let unregistered = discovered
        .difference(&classified)
        .cloned()
        .collect::<Vec<_>>();
    assert!(
        missing.is_empty() && unregistered.is_empty(),
        "low-level coordinator API registry drifted. Missing definitions: {missing:?}. \
         Unclassified crate-visible async functions: {unregistered:?}"
    );
}

#[test]
fn callable_storage_and_manifest_gateway_surfaces_are_registered() {
    let src = engine_src_root();
    let mut registered = BTreeMap::new();
    for surface in GATEWAY_SURFACES {
        let key = (
            surface.file.to_string(),
            surface.owner.to_string(),
            surface.function.to_string(),
        );
        assert!(
            registered
                .insert(key.clone(), surface.disposition)
                .is_none(),
            "duplicate callable gateway registration: {}::{} ({})",
            key.1,
            key.2,
            surface.disposition.label()
        );
    }

    let discovered = callable_gateway_surfaces(&src);
    let classified = registered.keys().cloned().collect::<BTreeSet<_>>();
    let missing = classified
        .difference(&discovered)
        .cloned()
        .collect::<Vec<_>>();
    let unregistered = discovered
        .difference(&classified)
        .cloned()
        .collect::<Vec<_>>();
    assert!(
        missing.is_empty() && unregistered.is_empty(),
        "callable storage/manifest gateway registry drifted. Missing definitions: {missing:?}. \
         Unclassified callable methods and free functions: {unregistered:?}"
    );
}

/// RFC-023: the raw `stage_append` is test-only behind the sealed storage
/// adapter, and every production graph writer selects the exact-id fenced
/// adapter. The walk is syntactic, so comments and test fixtures cannot weaken it.
#[test]
fn graph_visible_keyed_writes_cannot_reach_unfenced_append() {
    let src = engine_src_root();
    let mut violations = Vec::new();
    for (relative, file) in durable_protocol_scan_files(&src) {
        // This is the one sealed forwarding boundary. TableStore's inherent
        // implementation and its cfg(test) primitive coverage contain no
        // graph-facing call site.
        if relative == "storage_layer.rs" {
            continue;
        }
        let contents = std::fs::read_to_string(&file)
            .unwrap_or_else(|error| panic!("failed to read {}: {error}", file.display()));
        let ast = parse_rust_source(&contents, &relative);
        let inventory = call_inventory(&ast);
        let count = inventory.counts.get("stage_append").copied().unwrap_or(0);
        if count > 0 {
            violations.push(format!("{relative}: stage_append called {count} time(s)"));
        }
    }

    assert!(
        violations.is_empty(),
        "graph-visible writes must use the exact-id fenced adapter; bare append call sites found:\n  {}",
        violations.join("\n  ")
    );
}

/// Removing the proven adapter's own target lookup makes its opaque chunk a
/// correctness capability. Pin the sole production mint to the branch-merge
/// history classifier/physical replay module; primitive tests may construct
/// chunks directly, but no other production caller may admit one.
#[test]
fn proven_insert_capability_has_one_production_mint_site() {
    let src = engine_src_root();
    let mut sites = Vec::new();
    for (relative, file) in labeled_scan_files(&src, true) {
        if relative.contains("/staged_tests.rs") || relative.ends_with("staged_tests.rs") {
            continue;
        }
        let contents = std::fs::read_to_string(&file)
            .unwrap_or_else(|error| panic!("failed to read {}: {error}", file.display()));
        let ast = parse_rust_source(&contents, &relative);
        let count = call_inventory(&ast)
            .counts
            .get("from_verified_history")
            .copied()
            .unwrap_or(0);
        if count > 0 {
            sites.push((relative, count));
        }
    }
    assert_eq!(
        sites,
        vec![("exec/merge.rs".to_string(), 1)],
        "ProvenInsertChunk admission must remain exclusive to verified branch-merge history"
    );

    let merge = std::fs::read_to_string(src.join("exec/merge.rs"))
        .expect("read branch-merge implementation for capability-route guard");
    assert_eq!(
        merge.matches("KeyedChunkStage::ProvenStrictInsert").count(),
        2,
        "the proven staging mode must appear only in its shared-loop match arm and the verified pure-insert publisher; another admission caller would bypass the constructor-site count"
    );
}

/// The CDC candidate-pruning classifier (`changes::candidate_scan`) treats every
/// persisted `Operation::Update` as row-set-preserving, deriving the change feed
/// from a candidate scan without a delete pass. That is sound only because
/// OmniGraph's `merge_insert` never deletes an unmatched-by-source row — Lance
/// defaults the by-source arm to Keep and no engine code sets it otherwise. If a
/// delete-capable by-source merge arm were ever introduced, a persisted
/// `Operation::Update` could remove rows and the feed would silently drop that
/// delete. Lock the floor: the by-source merge arm must be absent from engine
/// source (production or test), so introducing one forces this classifier to be
/// re-gated first.
#[test]
fn no_delete_capable_merge_arm_in_engine_source() {
    let src = engine_src_root();
    let mut offenders: Vec<String> = Vec::new();
    for (relative, file) in labeled_scan_files(&src, false) {
        let contents = std::fs::read_to_string(&file)
            .unwrap_or_else(|error| panic!("failed to read {}: {error}", file.display()));
        if contents.contains("WhenNotMatchedBySource")
            || contents.contains("when_not_matched_by_source")
        {
            offenders.push(relative);
        }
    }
    assert!(
        offenders.is_empty(),
        "a by-source merge arm appeared in engine source, which can make an \
         Operation::Update delete rows. The CDC candidate-pruning classifier \
         (changes::candidate_scan) assumes every Update is non-deleting; re-gate \
         it before introducing this. Found in: {offenders:?}"
    );
}

#[test]
fn graph_visible_write_chokepoints_are_registered() {
    let src = engine_src_root();
    let mut expected = BTreeMap::new();
    let mut labels = BTreeMap::new();
    for callsite in DURABLE_CALLS {
        let key = (callsite.file.to_string(), callsite.primitive.to_string());
        assert!(
            expected.insert(key.clone(), callsite.count).is_none(),
            "duplicate durable-call registration for {} `{}`",
            key.0,
            key.1
        );
        labels.insert(key, callsite.protocol.label());
    }

    let mut observed = BTreeMap::new();
    for (relative, file) in durable_protocol_scan_files(&src) {
        let contents = std::fs::read_to_string(&file)
            .unwrap_or_else(|error| panic!("failed to read {}: {error}", file.display()));
        let ast = parse_rust_source(&contents, &relative);
        let inventory = call_inventory(&ast);
        assert!(
            inventory.macro_hits.is_empty(),
            "{} hides durable primitive identifiers inside macro token streams, \
             which the structural call scanner cannot classify: {:?}",
            relative,
            inventory.macro_hits
        );
        for primitive in DURABLE_PRIMITIVES {
            let inventory_key = primitive_inventory_key(primitive);
            let count = inventory.counts.get(&inventory_key).copied().unwrap_or(0);
            if count > 0 {
                observed.insert((relative.clone(), primitive.to_string()), count);
            }
        }
    }

    let mut violations = Vec::new();
    for (key, count) in &observed {
        match expected.get(key) {
            Some(expected_count) if expected_count == count => {}
            Some(expected_count) => violations.push(format!(
                "{} `{}`: observed {count}, registered {expected_count} ({})",
                key.0,
                key.1,
                labels.get(key).expect("label for registered callsite")
            )),
            None => violations.push(format!(
                "{} `{}`: observed {count}, no registered protocol",
                key.0, key.1
            )),
        }
    }
    for (key, count) in &expected {
        if !observed.contains_key(key) {
            violations.push(format!(
                "{} `{}`: registered {count} ({}) but observed 0",
                key.0,
                key.1,
                labels.get(key).expect("label for registered callsite")
            ));
        }
    }

    assert!(
        violations.is_empty(),
        "graph-write chokepoint registry drifted. Every new durable effect, \
         visibility publish, recovery-authority transition, native ref mutation, \
         or explicit physical/scratch exception must be dispositioned here; a file \
         allow-list is insufficient because a second caller in an approved file is \
         still a new writer:\n  {}",
        violations.join("\n  ")
    );
}

/// The unconditional requests to a reused key: the one class of storage
/// mutation whose late or repeated landing can change what a later reader
/// sees. Fresh keys are unreachable until a publication names them, and a
/// conditional request applies at most once against the key's precondition;
/// a mutable request needs an argument for why its late landing is harmless,
/// or it does not belong on a path that publishes.
const MUTABLE_KEY_PRIMITIVES: &[&str] = &[
    ".write_text(",
    ".write_bytes(",
    ".rename_text(",
    ".replace_metadata(",
    ".force_delete_branch(",
    ".delete_prefix(",
    ".delete(",
];

/// The crates walked for mutable-key requests beside the engine, its split
/// crates and the storage crate: the cluster control plane, the server and
/// the Azure admission wrapper.
const MUTABLE_KEY_EXTRA_CRATES: &[&str] = &[
    "omnigraph-cluster",
    "omnigraph-server",
    "omnigraph-azure-admission",
];

/// `(file, primitive, count, why a late or repeated landing is harmless)`.
const MUTABLE_KEY_REQUESTS: &[(&str, &str, usize, &str)] = &[
    (
        "db/omnigraph.rs",
        ".delete(",
        2,
        "init claim release after the attempt's last schema mutation, and removal of a create-if-absent probe under a fresh ULID name; a late claim delete can only reopen initialization, where the manifest's put-if-absent still admits one initializer",
    ),
    (
        "table_store.rs",
        ".delete(",
        1,
        "removal of a refused overwrite's own uncommitted fragment files, each under a fresh Lance data-file name the same call's writer minted and no manifest references; a late delete can only remove that file, and a file that stays is cleanup's",
    ),
    (
        "db/omnigraph/collector.rs",
        ".delete(",
        1,
        "cleanup removes objects no retained version names; their keys are versioned or ULID-named and never written again",
    ),
    (
        "db/omnigraph/optimize.rs",
        ".write_bytes(",
        1,
        "derived topology artifact stamped with its snapshot identity; a late older copy fails the stamp check and the reader builds in memory",
    ),
    (
        "db/omnigraph/prepared_create.rs",
        ".delete(",
        1,
        "removes this attempt's create claim after its exact payload was re-read and no birth version exists",
    ),
    (
        "db/omnigraph/prepared_create.rs",
        ".delete_prefix(",
        2,
        "reconciles an unpublished graph create: its tables and manifest have no published version, and nothing recreates them under this claim",
    ),
    (
        "omnigraph-catalog/retention.rs",
        ".delete(",
        1,
        "releases one attempt's unique merge-input nonce. A replayed PUT cannot restore eligibility for an ungranted released input",
    ),
    (
        "omnigraph-catalog/unattached.rs",
        ".delete(",
        1,
        "releases an unattached-snapshot tag named by its commit id, never recreated",
    ),
    (
        "omnigraph-catalog/unpublished.rs",
        ".delete(",
        1,
        "releases a proposal tag named by its commit id, never recreated",
    ),
    (
        "omnigraph-cluster/deployment/bootstrap_fault_tests.rs",
        ".delete(",
        1,
        "test module compiled under its parent's cfg(test); forwards deletes under the owner's own lease directory",
    ),
    (
        "omnigraph-cluster/deployment/bootstrap_fault_tests.rs",
        ".delete_prefix(",
        1,
        "test module compiled under its parent's cfg(test); forwards deletes under the owner's own lease directory",
    ),
    (
        "omnigraph-cluster/deployment/bootstrap_fault_tests.rs",
        ".write_bytes(",
        1,
        "test module compiled under its parent's cfg(test); writes fixtures",
    ),
    (
        "omnigraph-cluster/deployment/bootstrap_fault_tests.rs",
        ".write_text(",
        1,
        "test module compiled under its parent's cfg(test); writes fixtures",
    ),
    (
        "omnigraph-cluster/lease.rs",
        ".delete(",
        1,
        "an owner removes its own beat two sequence numbers back; beat keys are created once and never rewritten, and liveness reads the newest",
    ),
    (
        "omnigraph-cluster/state_lock.rs",
        ".delete(",
        2,
        "lock release on local roots, where an unlink completes before it returns and a dead process sends nothing late, and on Azure, whose admission wrapper excludes other owners",
    ),
    (
        "omnigraph-cluster/store.rs",
        ".delete(",
        1,
        "exact-ID operator unlock, run only after the prior owner and its accepted I/O are quiesced and other unlocks are excluded",
    ),
    (
        "omnigraph-cluster/store.rs",
        ".delete_prefix(",
        2,
        "deletes a removed graph's exact managed root after its ledger intent, which is never recreated or adopted; and a released lease's own heartbeats, under a lock id no successor watches",
    ),
    (
        "omnigraph-core/branch_control.rs",
        ".delete(",
        1,
        "unlinks the physical ref of a collected lifetime; native names carry a ULID and are never reused",
    ),
    (
        "omnigraph-core/instrumentation.rs",
        ".delete(",
        1,
        "counting adapter forwards its caller's request; the caller is registered",
    ),
    (
        "omnigraph-core/instrumentation.rs",
        ".delete_prefix(",
        1,
        "counting adapter forwards its caller's request; the caller is registered",
    ),
    (
        "omnigraph-core/instrumentation.rs",
        ".rename_text(",
        1,
        "counting adapter forwards its caller's request; the caller is registered",
    ),
    (
        "omnigraph-core/instrumentation.rs",
        ".write_bytes(",
        1,
        "counting adapter forwards its caller's request; the caller is registered",
    ),
    (
        "omnigraph-core/instrumentation.rs",
        ".write_text(",
        1,
        "counting adapter forwards its caller's request; the caller is registered",
    ),
    (
        "omnigraph-core/lance_clone.rs",
        ".delete(",
        1,
        "commit handler forwards Lance's dataset delete to the configured handler",
    ),
    (
        "omnigraph-storage/lib.rs",
        ".delete(",
        4,
        "the adapter's own primitives over object_store; requests reach them through the scope, which routes mutable keys to one attempt",
    ),
    (
        "omnigraph-storage/scoped.rs",
        ".delete(",
        2,
        "the scope's own delete and rename-source delete; a mutable key's unknown outcome leaves it unsettled",
    ),
    (
        "omnigraph-storage/read_through.rs",
        ".delete(",
        2,
        "the read-through store forwards its caller's delete to the layer and masks the frozen directory's object; it issues no delete of its own, so a late landing is the caller's, argued where that caller is registered. Under DST the layer is memory in this process and nothing lands late; in the durable form the marker that masks the directory's object is written before the forward. The second site is the delete half of the store's own rename, which runs only for a source the base does not hold, so it is the caller's rename-source delete on a clone-root key and lands late exactly as a rename on a plain store does",
    ),
];

/// Every unconditional request to a reused key is registered with why its
/// late landing is harmless, across every crate that writes storage.
#[test]
fn mutable_key_requests_are_registered_issue_1067() {
    let src = engine_src_root();
    let mut files = durable_protocol_scan_files(&src);
    for crate_name in MUTABLE_KEY_EXTRA_CRATES {
        files.extend(sibling_crate_files(&src, crate_name));
    }
    let mut expected = BTreeMap::new();
    for (file, primitive, count, why) in MUTABLE_KEY_REQUESTS {
        assert!(!why.is_empty(), "{file} `{primitive}` needs its argument");
        assert!(
            expected
                .insert((file.to_string(), primitive.to_string()), *count)
                .is_none(),
            "duplicate mutable-key registration for {file} `{primitive}`"
        );
    }
    let mut observed = BTreeMap::new();
    for (relative, file) in files {
        let contents = std::fs::read_to_string(&file)
            .unwrap_or_else(|error| panic!("failed to read {}: {error}", file.display()));
        let ast = parse_rust_source(&contents, &relative);
        let inventory = call_inventory(&ast);
        for primitive in MUTABLE_KEY_PRIMITIVES {
            let count = inventory
                .counts
                .get(&primitive_inventory_key(primitive))
                .copied()
                .unwrap_or(0);
            if count > 0 {
                observed.insert((relative.clone(), primitive.to_string()), count);
            }
        }
    }
    let mut violations = Vec::new();
    for ((file, primitive), count) in &observed {
        match expected.get(&(file.clone(), primitive.clone())) {
            Some(registered) if registered == count => {}
            Some(registered) => violations.push(format!(
                "(\"{file}\", \"{primitive}\", {count}, \"\"), // registered {registered}"
            )),
            None => violations.push(format!("(\"{file}\", \"{primitive}\", {count}, \"\"),")),
        }
    }
    for ((file, primitive), count) in &expected {
        if !observed.contains_key(&(file.clone(), primitive.clone())) {
            violations.push(format!(
                "{file} `{primitive}`: registered {count}, observed 0"
            ));
        }
    }
    assert!(
        violations.is_empty(),
        "an unconditional request to a reused key was added or moved; register it with \
         why its late landing is harmless, or make it conditional or fresh:\n  {}",
        violations.join("\n  ")
    );
}

#[test]
fn structural_call_scanner_counts_method_and_ufcs_not_text() {
    let ast = parse_rust_source(
        r#"
        fn commit_staged_exact() {}
        fn exercise(storage: &Storage) {
            storage.commit_staged_exact();
            TableStorage::commit_staged_exact(storage);
            let _ = "commit_staged_exact()";
            // storage.commit_staged_exact();
        }
        "#,
        "scanner method/UFCS self-test",
    );
    let inventory = call_inventory(&ast);
    assert_eq!(inventory.counts.get("commit_staged_exact"), Some(&2));
}

#[test]
fn structural_call_scanner_distinguishes_raw_dataset_accessor_from_logical_lookup() {
    let ast = parse_rust_source(
        r#"
        fn exercise(raw: &RawOwner, snapshot: &Snapshot) {
            raw.dataset();
            raw.tags();
            RawOwner::dataset(raw);
            snapshot.dataset("node:Person");
            Snapshot::dataset(snapshot, "node:Person");
        }
        "#,
        "scanner dataset arity self-test",
    );
    let inventory = call_inventory(&ast);
    assert_eq!(inventory.counts.get("dataset"), Some(&2));
    assert_eq!(inventory.counts.get("tags"), Some(&1));
}

#[test]
fn structural_call_scanner_skips_test_module_but_keeps_later_production() {
    let ast = parse_rust_source(
        r#"
        #[cfg(test)]
        mod tests {
            fn helper(storage: &Storage, object_store: &ObjectStore, upload: &mut Upload) {
                storage.commit_staged_exact();
                object_store.put_multipart(location);
                upload.put_part(payload);
                upload.complete();
                upload.abort();
            }
        }

        fn production_after_tests(
            storage: &Storage,
            object_store: &ObjectStore,
            upload: &mut Upload,
        ) {
            storage.commit_staged_exact();
            object_store.put_multipart(location);
            upload.put_part(payload);
            upload.complete();
            upload.abort();
        }
        "#,
        "scanner cfg(test) self-test",
    );
    let inventory = call_inventory(&ast);
    assert_eq!(inventory.counts.get("commit_staged_exact"), Some(&1));
    assert_eq!(inventory.counts.get("put_multipart"), Some(&1));
    assert_eq!(inventory.counts.get("put_part"), Some(&1));
    assert_eq!(inventory.counts.get("complete"), Some(&1));
    assert_eq!(inventory.counts.get("abort"), Some(&1));
}

#[test]
fn structural_call_scanner_closes_raw_dataset_and_ufcs_routes() {
    let ast = parse_rust_source(
        r#"
        fn exercise(
            ds: &Dataset,
            scanner: &mut Scanner,
            storage: &Storage,
            audit: &mut RecoveryAudit,
            object_store: &ObjectStore,
            upload: &mut Upload,
        ) {
            ds.append(reader, params);
            ds.list_branches();
            scanner.order_by(ordering);
            Dataset::append(ds, reader, params);
            <Dataset>::merge_insert(ds, params);
            ds.add_columns(transforms, None);
            Dataset::write(reader, uri, params);
            CommitBuilder::new(ds);
            MergeInsertBuilder::try_new(ds, keys);
            TableStore::write_dataset(uri, batch);
            storage.delete(uri);
            StorageAdapter::write_text(storage, uri, contents);
            object_store.put(location, payload);
            object_store.put_opts(location, payload, options);
            object_store.put_multipart(location);
            upload.put_part(payload);
            upload.complete();
            upload.abort();
            object_store.rename(from, to);
            audit.append(RecoveryAuditRecord {});
            let _ = "put_multipart() put_part() complete() abort()";
            // upload.complete();
        }
        "#,
        "scanner raw Dataset/UFCS self-test",
    );
    let inventory = call_inventory(&ast);
    assert_eq!(inventory.counts.get(".raw_dataset_append("), Some(&2));
    assert_eq!(inventory.counts.get("list_branches"), Some(&1));
    assert_eq!(inventory.counts.get("order_by"), Some(&1));
    assert_eq!(inventory.counts.get("merge_insert"), Some(&1));
    assert_eq!(inventory.counts.get("add_columns"), Some(&1));
    assert_eq!(inventory.counts.get("Dataset::write("), Some(&1));
    assert_eq!(inventory.counts.get("CommitBuilder::new("), Some(&1));
    assert_eq!(
        inventory.counts.get("MergeInsertBuilder::try_new("),
        Some(&1)
    );
    assert_eq!(inventory.counts.get("TableStore::write_dataset("), Some(&1));
    assert_eq!(inventory.counts.get("delete"), Some(&1));
    assert_eq!(inventory.counts.get("write_text"), Some(&1));
    assert_eq!(inventory.counts.get("put"), Some(&1));
    assert_eq!(inventory.counts.get("put_opts"), Some(&1));
    assert_eq!(inventory.counts.get("put_multipart"), Some(&1));
    assert_eq!(inventory.counts.get("put_part"), Some(&1));
    assert_eq!(inventory.counts.get("complete"), Some(&1));
    assert_eq!(inventory.counts.get("abort"), Some(&1));
    assert_eq!(inventory.counts.get("rename"), Some(&1));
    assert_eq!(
        inventory.counts.get(".append(RecoveryAuditRecord"),
        Some(&1)
    );
}

#[test]
fn structural_call_scanner_skips_test_functions_and_rejects_hidden_shapes() {
    let ast = parse_rust_source(
        r#"
        use crate::table_store::TableStore as Store;

        #[cfg(test)]
        fn fixture(ds: &Dataset) {
            ds.append(reader, params);
        }

        fn production(ds: &Dataset) {
            ds.append(reader, params);
        }

        macro_rules! expose {
            () => {
                impl Omnigraph {
                    pub async fn transact(&self) {}
                }
            }
        }
        include!("generated.rs");
        "#,
        "scanner hidden-shape self-test",
    );
    let inventory = call_inventory(&ast);
    assert_eq!(inventory.counts.get(".raw_dataset_append("), Some(&1));
    assert!(
        inventory
            .macro_hits
            .iter()
            .any(|hit| hit.contains("TableStore") && hit.contains("Store"))
    );
    assert!(
        inventory
            .macro_hits
            .iter()
            .any(|hit| hit.contains("public graph/coordinator API"))
    );
    assert!(
        inventory
            .macro_hits
            .iter()
            .any(|hit| hit.contains("include!"))
    );
}

#[test]
fn lexical_allow_list_matches_only_exact_source_paths() {
    let src = Path::new("/engine/src");
    assert!(is_allow_listed(
        src,
        Path::new("/engine/src/table_store.rs")
    ));
    assert!(!is_allow_listed(
        src,
        Path::new("/engine/src/nested/table_store.rs")
    ));
    assert!(!is_allow_listed(
        src,
        Path::new("/engine/src/table_store_extra.rs")
    ));
    assert!(ALLOW_LIST_FILES.contains(&"omnigraph-catalog/publisher.rs"));
}

#[test]
fn protocol_scan_exclusions_match_only_exact_test_files() {
    let src = Path::new("/engine/src");
    assert!(is_protocol_scan_excluded(
        src,
        Path::new("/engine/src/table_store/staged_tests.rs")
    ));
    assert!(is_protocol_scan_excluded(
        src,
        Path::new("/engine/src/db/catalog_tests.rs")
    ));
    assert!(!is_protocol_scan_excluded(
        src,
        Path::new("/engine/src/db/catalog_tests_helper.rs")
    ));
    assert!(PROTOCOL_SCAN_EXCLUDED_FILES.contains(&"omnigraph-catalog/tests.rs"));
}

#[test]
fn public_snapshot_and_storage_boundaries_do_not_leak_writable_datasets() {
    let src = engine_src_root();
    let lib_contents = std::fs::read_to_string(src.join("lib.rs")).unwrap();
    let lib = parse_rust_source(&lib_contents, "lib.rs");

    for module_name in ["runtime_cache", "storage_layer", "table_store"] {
        let visibility = lib.items.iter().find_map(|item| match item {
            Item::Mod(module) if module.ident == module_name => Some(&module.vis),
            _ => None,
        });
        assert!(
            matches!(
                visibility,
                Some(Visibility::Restricted(restricted)) if restricted.path.is_ident("crate")
            ),
            "{module_name} exposes raw Dataset/storage capabilities and must remain crate-private"
        );
    }

    let dangerous_storage_types = [
        "TableStore",
        "TableStorage",
        "SnapshotHandle",
        "StagedHandle",
        "ExactCommitOutcome",
        "IndexBuildSpec",
        "StagedTransactionIdentity",
        "StagedWrite",
    ];
    for item in &lib.items {
        match item {
            Item::Use(export) if matches!(export.vis, Visibility::Public(_)) => {
                for dangerous in dangerous_storage_types {
                    assert!(
                        !use_tree_contains_identifier(&export.tree, dangerous),
                        "lib.rs must not publicly re-export crate-private storage type `{dangerous}`"
                    );
                }
                assert!(
                    !(use_tree_contains_glob(&export.tree)
                        && (use_tree_contains_identifier(&export.tree, "table_store")
                            || use_tree_contains_identifier(&export.tree, "storage_layer")
                            || use_tree_contains_identifier(&export.tree, "runtime_cache"))),
                    "lib.rs must not glob-re-export a crate-private raw storage module"
                );
            }
            Item::Type(alias) if matches!(alias.vis, Visibility::Public(_)) => {
                for dangerous in dangerous_storage_types {
                    assert!(
                        !type_contains_identifier(&alias.ty, dangerous),
                        "lib.rs must not expose crate-private storage type `{dangerous}` through public alias `{}`",
                        alias.ident
                    );
                }
            }
            _ => {}
        }
    }

    let facade = "db/snapshot.rs";
    let facade_contents = std::fs::read_to_string(guarded_path(&src, facade)).unwrap();
    let facade_ast = parse_rust_source(&facade_contents, facade);
    for owner in ["Snapshot", "SnapshotDataset", "SnapshotScanner"] {
        let structure = facade_ast.items.iter().find_map(|item| match item {
            Item::Struct(structure) if structure.ident == owner => Some(structure),
            _ => None,
        });
        let structure = structure.unwrap_or_else(|| panic!("missing public {owner}"));
        assert!(matches!(structure.vis, Visibility::Public(_)));
        assert!(
            structure
                .fields
                .iter()
                .all(|field| matches!(field.vis, Visibility::Inherited)),
            "{owner} fields must remain private"
        );
    }

    for item in &facade_ast.items {
        let Item::Impl(implementation) = item else {
            continue;
        };
        if implementation.trait_.is_some()
            || !(is_named_type(&implementation.self_ty, "Snapshot")
                || is_named_type(&implementation.self_ty, "SnapshotDataset")
                || is_named_type(&implementation.self_ty, "SnapshotScanner"))
        {
            continue;
        }
        for item in &implementation.items {
            let syn::ImplItem::Fn(function) = item else {
                continue;
            };
            if !matches!(function.vis, Visibility::Public(_)) {
                continue;
            }
            for forbidden in [
                "Dataset",
                "Scanner",
                "ExecutionPlan",
                "SnapshotReadCaches",
                "CatalogSnapshot",
                "omnigraph_catalog",
                "omnigraph_core",
            ] {
                assert!(
                    !return_type_contains_identifier(&function.sig.output, forbidden),
                    "{owner}::{} must not return raw `{forbidden}` (a split-crate type or \
                     `SnapshotReadCaches` hands out the catalog `Dataset` the facade fences)",
                    function.sig.ident,
                    owner =
                        type_final_ident(&implementation.self_ty).expect("checked Snapshot owner")
                );
            }
        }
    }

    let mut dataset_entry_impls = 0usize;
    for (label, file) in sibling_crate_files(&src, "omnigraph-catalog") {
        let contents = std::fs::read_to_string(&file)
            .unwrap_or_else(|error| panic!("failed to read {}: {error}", file.display()));
        let ast = parse_rust_source(&contents, &label);
        for item in &ast.items {
            let Item::Impl(implementation) = item else {
                continue;
            };
            if implementation.trait_.is_some()
                || !is_named_type(&implementation.self_ty, "DatasetEntry")
            {
                continue;
            }
            dataset_entry_impls += 1;
            for item in &implementation.items {
                let syn::ImplItem::Fn(function) = item else {
                    continue;
                };
                if !matches!(function.vis, Visibility::Public(_)) {
                    continue;
                }
                for forbidden in ["Dataset", "Scanner", "ExecutionPlan"] {
                    assert!(
                        !return_type_contains_identifier(&function.sig.output, forbidden),
                        "{label}: DatasetEntry::{} must not return raw `{forbidden}`",
                        function.sig.ident
                    );
                }
            }
        }
    }
    assert!(
        dataset_entry_impls > 0,
        "no inherent `impl DatasetEntry` found in omnigraph-catalog/src; the return-type \
         check would pass vacuously"
    );

    let blob_contents = std::fs::read_to_string(src.join("blob.rs")).unwrap();
    let blob = parse_rust_source(&blob_contents, "blob.rs");
    let reader = blob.items.iter().find_map(|item| match item {
        Item::Struct(structure) if structure.ident == "BlobReader" => Some(structure),
        _ => None,
    });
    let reader = reader.expect("missing public BlobReader");
    assert!(matches!(reader.vis, Visibility::Public(_)));
    assert!(
        reader
            .fields
            .iter()
            .all(|field| matches!(field.vis, Visibility::Inherited)),
        "BlobReader fields must remain private so callers cannot recover BlobFile or Dataset"
    );
    for item in &blob.items {
        let Item::Impl(implementation) = item else {
            continue;
        };
        for item in &implementation.items {
            let syn::ImplItem::Fn(function) = item else {
                continue;
            };
            if !matches!(function.vis, Visibility::Public(_)) {
                continue;
            }
            for forbidden in ["BlobFile", "Dataset"] {
                assert!(
                    !return_type_contains_identifier(&function.sig.output, forbidden),
                    "public blob facade method {} must not return raw `{forbidden}`",
                    function.sig.ident
                );
            }
        }
    }
    let public_blob_reader_methods = blob
        .items
        .iter()
        .filter_map(|item| match item {
            Item::Impl(implementation)
                if implementation.trait_.is_none()
                    && is_named_type(&implementation.self_ty, "BlobReader") =>
            {
                Some(implementation)
            }
            _ => None,
        })
        .flat_map(|implementation| implementation.items.iter())
        .filter_map(|item| match item {
            syn::ImplItem::Fn(function) if matches!(function.vis, Visibility::Public(_)) => {
                Some(function.sig.ident.to_string())
            }
            _ => None,
        })
        .collect::<BTreeSet<_>>();
    assert_eq!(
        public_blob_reader_methods,
        ["is_empty", "len", "read_range"]
            .into_iter()
            .map(str::to_string)
            .collect::<BTreeSet<_>>(),
        "BlobReader must remain a bounded range-only facade"
    );
}

/// `GraphCoordinator` stays crate-private, and the engine's `pub use` of a split-crate path
/// is exactly `SPLIT_CRATE_REEXPORTS`, naming no writer. Rustc refuses `pub use crate::db::manifest::X` of a
/// glob-imported `pub(crate)` item (E0364), not a path through a glob-imported module.
#[test]
fn graph_manifest_writer_methods_are_not_public_escape_hatches() {
    let src = engine_src_root();
    let coordinator = "db/graph_coordinator.rs";
    let file = guarded_path(&src, coordinator);
    let contents = std::fs::read_to_string(&file)
        .unwrap_or_else(|error| panic!("failed to read {}: {error}", file.display()));
    let coordinator_ast = parse_rust_source(&contents, coordinator);
    let visibility = coordinator_ast.items.iter().find_map(|item| match item {
        Item::Struct(item) if item.ident == "GraphCoordinator" => Some(&item.vis),
        _ => None,
    });
    assert!(
        matches!(
            visibility,
            Some(Visibility::Restricted(restricted)) if restricted.path.is_ident("crate")
        ),
        "{coordinator}::GraphCoordinator must remain crate-private"
    );

    let coordinator_methods = [
        "init_commit_with_session",
        "branch_create",
        "branch_create_at",
        "commit_updates_with_actor",
        "commit_updates_with_actor_with_expected",
        "commit_changes_with_intent_and_expected",
        "claim_writer_epoch",
    ];
    for method in coordinator_methods {
        let visibilities = coordinator_ast
            .items
            .iter()
            .filter_map(|item| match item {
                Item::Impl(item) => Some(item),
                _ => None,
            })
            .flat_map(|implementation| implementation.items.iter())
            .filter_map(|item| match item {
                syn::ImplItem::Fn(function) if function.sig.ident == method => Some(&function.vis),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert!(
            visibilities.len() == 1,
            "{coordinator}::{method} must resolve to exactly one inherent method, found {}",
            visibilities.len()
        );
        assert!(
            matches!(
                visibilities[0],
                Visibility::Restricted(restricted) if restricted.path.is_ident("crate")
            ),
            "{coordinator}::{method} is a graph-writer escape hatch; it must remain crate-private"
        );
    }

    let catalog_lib = "omnigraph-catalog/lib.rs";
    let file = guarded_path(&src, catalog_lib);
    let contents = std::fs::read_to_string(&file)
        .unwrap_or_else(|error| panic!("failed to read {}: {error}", file.display()));
    let catalog_ast = parse_rust_source(&contents, catalog_lib);
    for method in [
        "open",
        "init_commit",
        "commit_changes_with_lineage_and_precondition",
        "create_branch",
        "create_branch_at",
        "delete_branch",
        "delete_branch_through",
        "claim_writer_epoch",
    ] {
        let hidden = catalog_ast
            .items
            .iter()
            .filter_map(|item| match item {
                Item::Impl(item) => Some(item),
                _ => None,
            })
            .flat_map(|implementation| implementation.items.iter())
            .filter_map(|item| match item {
                syn::ImplItem::Fn(function) if function.sig.ident == method => {
                    Some(has_doc_hidden(&function.attrs))
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(
            hidden,
            [true],
            "{catalog_lib}::ManifestCoordinator::{method} is a production writer reachable \
             only by depending on the internal crate; it carries `#[doc(hidden)]`"
        );
    }

    let catalog_writer_methods = [
        "init_commit",
        "commit",
        "commit_with_expected",
        "commit_changes",
        "commit_changes_with_expected",
        "commit_changes_with_lineage",
        "commit_changes_with_lineage_and_precondition",
        "create_branch",
        "create_branch_at",
        "delete_branch",
        "delete_branch_through",
        "claim_writer_epoch",
    ];
    let shim = "db/manifest.rs";
    let file = guarded_path(&src, shim);
    let contents = std::fs::read_to_string(&file)
        .unwrap_or_else(|error| panic!("failed to read {}: {error}", file.display()));
    let shim_ast = parse_rust_source(&contents, shim);
    let crate_catalog_globs = shim_ast
        .items
        .iter()
        .filter(|item| {
            matches!(
                item,
                Item::Use(item)
                    if matches!(&item.vis, Visibility::Restricted(restricted) if restricted.path.is_ident("crate"))
                        && matches!(
                            &item.tree,
                            syn::UseTree::Path(path)
                                if path.ident == "omnigraph_catalog"
                                    && matches!(path.tree.as_ref(), syn::UseTree::Glob(_))
                        )
            )
        })
        .count();
    assert_eq!(
        crate_catalog_globs, 1,
        "{shim} must reach omnigraph_catalog through exactly one `pub(crate) use omnigraph_catalog::*;`"
    );

    let scopes = EngineScopes::parse(&src);
    let violations = split_reexport_violations(&scopes, SPLIT_CRATE_REEXPORTS);
    assert!(
        violations.is_empty(),
        "graph-writer escape hatch: the catalog's writers are `pub` in omnigraph-catalog, so \
         only the engine's re-exports fence them:\n  {}",
        violations.join("\n  ")
    );

    let labels = SPLIT_CRATE_REEXPORTS
        .iter()
        .filter_map(|entry| entry.split_once(": ").map(|(label, _)| label))
        .collect::<BTreeSet<_>>();
    for label in labels {
        let mut public_names = BTreeSet::new();
        for public_use in scopes
            .public_uses
            .iter()
            .filter(|public_use| public_use.label == *label)
        {
            public_names.extend(public_use.path.iter().cloned());
            public_names.extend(public_use.bound.iter().cloned());
        }
        for name in [
            "ManifestCoordinator",
            "GraphNamespacePublisher",
            "ManifestBatchPublisher",
            "PublishOutcome",
        ]
        .into_iter()
        .chain(catalog_writer_methods)
        .chain(coordinator_methods)
        {
            assert!(
                !public_names.contains(name),
                "{label} publicly re-exports `{name}`, a graph-writer escape hatch; \
                 it must stay crate-private at the engine boundary"
            );
        }
    }
}

/// Every plain `pub use` that reaches `omnigraph_core` or `omnigraph_catalog`, as
/// `file: path as written`: a crate or module export would publish its writers too.
const SPLIT_CRATE_REEXPORTS: &[&str] = &[
    "db/commit_graph.rs: omnigraph_catalog::commit_graph::CommitGraph",
    "db/commit_graph.rs: omnigraph_catalog::commit_graph::GraphCommit",
    "db/commit_graph.rs: omnigraph_catalog::commit_graph::GraphCommitKind",
    "db/manifest.rs: omnigraph_catalog::BRANCH_CREATE_POST_REF",
    "db/manifest.rs: omnigraph_catalog::BRANCH_CREATE_POST_ROW",
    "db/manifest.rs: omnigraph_catalog::BRANCH_CREATE_POST_TREE",
    "db/manifest.rs: omnigraph_catalog::BRANCH_DELETE_POST_RETIRED_ROW",
    "db/manifest.rs: omnigraph_catalog::BRANCH_DELETE_POST_TOMBSTONE",
    "db/manifest.rs: omnigraph_catalog::BRANCH_DELETE_PRE_TOMBSTONE",
    "db/manifest.rs: omnigraph_catalog::ClaimPublication",
    "db/manifest.rs: omnigraph_catalog::DatasetEntry",
    "db/manifest.rs: omnigraph_catalog::DatasetUpdate",
    "db/manifest.rs: omnigraph_catalog::INTERNAL_MANIFEST_SCHEMA_VERSION",
    "db/manifest.rs: omnigraph_catalog::MIN_SUPPORTED_INTERNAL_SCHEMA_VERSION",
    "db/manifest.rs: omnigraph_catalog::READ_REFRESH_POST_STATE_PRE_LINEAGE",
    "error.rs: omnigraph_core::error::BranchStartRefusal",
    "error.rs: omnigraph_core::error::CompletionEvidence",
    "error.rs: omnigraph_core::error::FULL_TEXT_REBUILD_COMMAND",
    "error.rs: omnigraph_core::error::INDEX_BUILD_COMMAND",
    "error.rs: omnigraph_core::error::ManifestConflictDetails",
    "error.rs: omnigraph_core::error::ManifestError",
    "error.rs: omnigraph_core::error::ManifestErrorKind",
    "error.rs: omnigraph_core::error::MergeConflict",
    "error.rs: omnigraph_core::error::MergeConflictKind",
    "error.rs: omnigraph_core::error::OmniError",
    "error.rs: omnigraph_core::error::Result",
    "error.rs: omnigraph_core::error::StorageFailure",
    "error.rs: omnigraph_core::error::StorageFailureKind",
    "instrumentation.rs: omnigraph_core::instrumentation::capture_query_io_probes",
    "instrumentation.rs: omnigraph_core::instrumentation::CountingStorageAdapter",
    "instrumentation.rs: omnigraph_core::instrumentation::ExternalPayloadReadHold",
    "instrumentation.rs: omnigraph_core::instrumentation::IndexBuildProbes",
    "instrumentation.rs: omnigraph_core::instrumentation::LogicalCallCounter",
    "instrumentation.rs: omnigraph_core::instrumentation::LogicalCallCounts",
    "instrumentation.rs: omnigraph_core::instrumentation::MergeTimingReading",
    "instrumentation.rs: omnigraph_core::instrumentation::MergeWriteProbes",
    "instrumentation.rs: omnigraph_core::instrumentation::ProbedStores",
    "instrumentation.rs: omnigraph_core::instrumentation::QueryBlockingPauseGuard",
    "instrumentation.rs: omnigraph_core::instrumentation::QueryExecutionMetrics",
    "instrumentation.rs: omnigraph_core::instrumentation::QueryIoProbes",
    "instrumentation.rs: omnigraph_core::instrumentation::QueryLadderReport",
    "instrumentation.rs: omnigraph_core::instrumentation::QueryMemoryProbes",
    "instrumentation.rs: omnigraph_core::instrumentation::RrfGateFallback",
    "instrumentation.rs: omnigraph_core::instrumentation::RrfGatePlan",
    "instrumentation.rs: omnigraph_core::instrumentation::RrfGateVerdict",
    "instrumentation.rs: omnigraph_core::instrumentation::StageWriteProbes",
    "instrumentation.rs: omnigraph_core::instrumentation::StorageReadCounts",
    "instrumentation.rs: omnigraph_core::instrumentation::with_csv_slice_bytes",
    "instrumentation.rs: omnigraph_core::instrumentation::with_external_payload_read_held",
    "instrumentation.rs: omnigraph_core::instrumentation::with_external_payload_read_stalled",
    "instrumentation.rs: omnigraph_core::instrumentation::with_index_build_probes",
    "instrumentation.rs: omnigraph_core::instrumentation::with_merge_write_probes",
    "instrumentation.rs: omnigraph_core::instrumentation::with_overwrite_chunk_rows",
    "instrumentation.rs: omnigraph_core::instrumentation::with_query_io_probes",
    "instrumentation.rs: omnigraph_core::instrumentation::with_query_memory_limit",
    "instrumentation.rs: omnigraph_core::instrumentation::with_query_memory_probes",
    "instrumentation.rs: omnigraph_core::instrumentation::with_rrf_gate_subset_drop",
    "instrumentation.rs: omnigraph_core::instrumentation::with_stage_write_probes",
    "lib.rs: lance_access::object_store_seam",
    "lib.rs: lance_access::store_registry as dst_lance_store_registry",
    "lib.rs: omnigraph_core::dst_clock",
    "lib.rs: omnigraph_core::dst_gate",
    "lib.rs: omnigraph_core::dst_ids",
    "lib.rs: omnigraph_core::fts_compat::ANALYZER_GENERATION as FTS_ANALYZER_GENERATION",
    "catalog_format.rs: omnigraph_catalog::catalog_format::CatalogFormat",
    "catalog_format.rs: omnigraph_catalog::catalog_format::configure_default",
    "graph_log.rs: omnigraph_catalog::graph_log::entries_appended",
    "publisher_seam.rs: omnigraph_catalog::publisher_seam::PUBLISHER",
    "reader_seam.rs: omnigraph_catalog::reader_seam::READER",
    "reader_seam.rs: omnigraph_catalog::reader_seam::ReadForwarder",
    "seams.rs: omnigraph_core::seams::Behavior",
    "seams.rs: omnigraph_core::seams::Counted",
    "seams.rs: omnigraph_core::seams::Decide",
    "seams.rs: omnigraph_core::seams::DecideSeam",
    "seams.rs: omnigraph_core::seams::Decision",
    "seams.rs: omnigraph_core::seams::Effect",
    "seams.rs: omnigraph_core::seams::FireAlways",
    "seams.rs: omnigraph_core::seams::FireOnceAt",
    "seams.rs: omnigraph_core::seams::Global",
    "seams.rs: omnigraph_core::seams::Hold",
    "seams.rs: omnigraph_core::seams::Installed",
    "seams.rs: omnigraph_core::seams::Observe",
    "seams.rs: omnigraph_core::seams::Op",
    "seams.rs: omnigraph_core::seams::PanicAt",
    "seams.rs: omnigraph_core::seams::Seam",
    "seams.rs: omnigraph_core::seams::SeamEntry",
    "seams.rs: omnigraph_core::seams::StoreEffect",
    "seams.rs: omnigraph_core::seams::ThreadLocal",
    "seams.rs: omnigraph_core::seams::decide_seam",
    "seams.rs: omnigraph_core::seams::effects_list",
    "seams.rs: omnigraph_core::seams::store_effects_list",
    "seams.rs: omnigraph_core::seams::store::StoreAction",
    "seams.rs: omnigraph_core::seams::store::Subject",
    "seams.rs: omnigraph_core::seams::store::SUBJECT_MAX_BYTES",
    "storage.rs: omnigraph_core::storage::CapturedStorageBinding",
    "storage.rs: omnigraph_core::storage::DecorateStorage",
    "storage.rs: omnigraph_core::storage::ListDirBounds",
    "storage.rs: omnigraph_core::storage::LocalRoot",
    "storage.rs: omnigraph_core::storage::ObjectStorageAdapter",
    "storage.rs: omnigraph_core::storage::ReadThroughMount",
    "storage.rs: omnigraph_core::storage::STORAGE",
    "storage.rs: omnigraph_core::storage::StorageAdapter",
    "storage.rs: omnigraph_core::storage::StorageDestination",
    "storage.rs: omnigraph_core::storage::StorageError",
    "storage.rs: omnigraph_core::storage::StorageIoScope",
    "storage.rs: omnigraph_core::storage::StorageKind",
    "storage.rs: omnigraph_core::storage::StorageResult",
    "storage.rs: omnigraph_core::storage::join_uri",
    "storage.rs: omnigraph_core::storage::normalize_root_uri",
    "storage.rs: omnigraph_core::storage::redacted_storage_uri",
    "storage.rs: omnigraph_core::storage::storage_for_binding",
    "storage.rs: omnigraph_core::storage::storage_for_binding_scoped",
    "storage.rs: omnigraph_core::storage::storage_for_uri",
    "storage.rs: omnigraph_core::storage::storage_for_uri_scoped",
    "storage.rs: omnigraph_core::storage::storage_kind_for_uri",
    "storage.rs: omnigraph_core::storage::storage_read_through",
    "storage.rs: omnigraph_core::storage::storage_read_through_scoped",
    "table_store.rs: omnigraph_core::dataset_index::IndexCoverage",
];

/// The split-crate `pub use`s in `scopes` that differ from `pinned`, both ways.
fn split_reexport_violations(scopes: &EngineScopes, pinned: &[&str]) -> Vec<String> {
    let pinned = pinned
        .iter()
        .map(|entry| {
            let (label, spelled) = entry
                .split_once(": ")
                .unwrap_or_else(|| panic!("pin `{entry}` is not `file: path`"));
            (label.to_string(), spelled.to_string())
        })
        .collect::<BTreeSet<_>>();
    let mut actual = BTreeSet::new();
    let mut violations = Vec::new();
    for public_use in &scopes.public_uses {
        if !scopes.reaches_split(&public_use.module, &public_use.path, 0) {
            continue;
        }
        let mut spelled = public_use.path.join("::");
        match &public_use.bound {
            None => violations.push(format!(
                "{}: `pub use {spelled}` glob-publishes a split crate; name each re-export",
                public_use.label
            )),
            Some(bound) if public_use.path.last() != Some(bound) => {
                spelled = format!("{spelled} as {bound}");
            }
            Some(_) => {}
        }
        actual.insert((public_use.label.clone(), spelled));
    }
    for (label, spelled) in actual.difference(&pinned) {
        violations.push(format!(
            "{label}: `pub use {spelled}` is not in SPLIT_CRATE_REEXPORTS; re-export it \
             `pub(crate)`, or pin the exact item after review; a crate or module export \
             publishes every writer inside it"
        ));
    }
    for (label, spelled) in pinned.difference(&actual) {
        violations.push(format!(
            "{label}: pinned `pub use {spelled}` no longer exists; drop it from SPLIT_CRATE_REEXPORTS"
        ));
    }
    violations
}

#[test]
fn split_reexport_pin_refuses_crate_and_module_exports() {
    let dir = tempfile::tempdir().unwrap();
    let check = |source: &str, pinned: &[&str]| {
        std::fs::write(dir.path().join("lib.rs"), source).unwrap();
        split_reexport_violations(&EngineScopes::parse(dir.path()), pinned)
    };
    let item = ["lib.rs: omnigraph_catalog::Snapshot"];
    assert!(check("pub use omnigraph_catalog::Snapshot;\n", &item).is_empty());
    for escape in [
        "pub use omnigraph_catalog as catalog;\n",
        "pub use omnigraph_catalog::publisher;\n",
        "pub(crate) use omnigraph_catalog as cat;\npub use cat::publisher;\n",
        "pub use omnigraph_catalog::*;\n",
    ] {
        let source = format!("pub use omnigraph_catalog::Snapshot;\n{escape}");
        assert!(
            !check(&source, &item).is_empty(),
            "the pin accepted `{escape}`"
        );
    }
    assert!(!check("", &item).is_empty(), "a stale pin must fail");
}

const SPLIT_CRATE_ROOTS: &[&str] = &["omnigraph_core", "omnigraph_catalog"];

/// One engine module's names: what it defines, what its `use`s bind (target path
/// as written, whether the binding is plain `pub`), and what it glob-imports.
#[derive(Default)]
struct ModuleScope {
    items: BTreeSet<String>,
    bindings: BTreeMap<String, (Vec<String>, bool)>,
    globs: Vec<Vec<String>>,
}

/// A plain `pub use` (or `pub extern crate`) path, flattened, with its file,
/// its module path below `crate`, and the name it binds.
struct PublicUse {
    label: String,
    module: Vec<String>,
    path: Vec<String>,
    bound: Option<String>,
}

/// Name scopes of every engine module, parsed from `src`; a source resolver for
/// `use` paths only, so macro-generated re-exports stay outside it.
struct EngineScopes {
    modules: BTreeMap<Vec<String>, ModuleScope>,
    public_uses: Vec<PublicUse>,
}

impl EngineScopes {
    fn parse(src: &Path) -> Self {
        let mut scopes = Self {
            modules: BTreeMap::new(),
            public_uses: Vec::new(),
        };
        for path in walk_rust_files(src) {
            let label = relative_to_src(src, &path);
            let contents = std::fs::read_to_string(&path)
                .unwrap_or_else(|error| panic!("failed to read {}: {error}", path.display()));
            let ast = parse_rust_source(&contents, &label);
            let stem = label.strip_suffix(".rs").unwrap_or(&label);
            let stem = stem.strip_suffix("/mod").unwrap_or(stem);
            let module = if stem == "lib" {
                Vec::new()
            } else {
                stem.split('/').map(str::to_string).collect()
            };
            scopes.record_items(&label, &module, &ast.items);
        }
        scopes
    }

    fn record_items(&mut self, label: &str, module: &[String], items: &[Item]) {
        for item in items {
            let (tree, public, leading) = match item {
                Item::Use(item) => (
                    item.tree.clone(),
                    matches!(item.vis, Visibility::Public(_)),
                    item.leading_colon.is_some(),
                ),
                Item::ExternCrate(item) => {
                    let name = syn::UseTree::Name(syn::UseName {
                        ident: item.ident.clone(),
                    });
                    let tree = match &item.rename {
                        Some((_, rename)) => syn::UseTree::Rename(syn::UseRename {
                            ident: item.ident.clone(),
                            as_token: Default::default(),
                            rename: rename.clone(),
                        }),
                        None => name,
                    };
                    (tree, matches!(item.vis, Visibility::Public(_)), true)
                }
                Item::Mod(inline) => {
                    self.scope(module).items.insert(inline.ident.to_string());
                    if let Some((_, content)) = &inline.content {
                        let mut child = module.to_vec();
                        child.push(inline.ident.to_string());
                        self.record_items(label, &child, content);
                    }
                    continue;
                }
                other => {
                    if let Some(ident) = item_ident(other) {
                        self.scope(module).items.insert(ident);
                    }
                    continue;
                }
            };
            let mut flattened = Vec::new();
            flatten_use_tree(&tree, &mut Vec::new(), &mut flattened);
            for (mut path, bound) in flattened {
                if leading {
                    path.insert(0, String::new());
                }
                match &bound {
                    None => self
                        .scope(module)
                        .globs
                        .push(path[..path.len() - 1].to_vec()),
                    Some(name) => {
                        let binding = self
                            .scope(module)
                            .bindings
                            .entry(name.clone())
                            .or_insert((path.clone(), false));
                        binding.1 |= public;
                    }
                }
                if public {
                    self.public_uses.push(PublicUse {
                        label: label.to_string(),
                        module: module.to_vec(),
                        path,
                        bound,
                    });
                }
            }
        }
    }

    fn scope(&mut self, module: &[String]) -> &mut ModuleScope {
        self.modules.entry(module.to_vec()).or_default()
    }

    /// Whether `path`, written in `module`, reaches a split-crate item through a
    /// crate-visible door: a split root, a non-`pub` binding of one, or a split glob.
    fn reaches_split(&self, module: &[String], path: &[String], depth: usize) -> bool {
        if depth > 16 {
            return true;
        }
        let (first, rest) = path.split_first().expect("a use path has a segment");
        let mut current = module.to_vec();
        let segments = match first.as_str() {
            "" => {
                return rest
                    .first()
                    .is_some_and(|root| SPLIT_CRATE_ROOTS.contains(&root.as_str()));
            }
            "crate" => {
                current.clear();
                rest.to_vec()
            }
            "self" => rest.to_vec(),
            "super" => {
                current.pop();
                let mut rest = rest;
                while rest.first().is_some_and(|segment| segment == "super") {
                    current.pop();
                    rest = &rest[1..];
                }
                rest.to_vec()
            }
            root if SPLIT_CRATE_ROOTS.contains(&root)
                && !self.modules.get(module).is_some_and(|scope| {
                    scope.items.contains(root) || scope.bindings.contains_key(root)
                }) =>
            {
                return true;
            }
            _ => path.to_vec(),
        };
        for (index, segment) in segments.iter().enumerate() {
            let Some(scope) = self.modules.get(&current) else {
                return false;
            };
            if segment == "*" {
                return scope
                    .globs
                    .iter()
                    .any(|glob| self.glob_reaches_split(&current, glob, depth))
                    || scope.bindings.iter().any(|(_, (target, public))| {
                        !public && self.reaches_split(&current, target, depth + 1)
                    });
            }
            if let Some((target, public)) = scope.bindings.get(segment) {
                if *public {
                    return false;
                }
                let mut resolved = target.clone();
                resolved.extend(segments[index + 1..].iter().cloned());
                return self.reaches_split(&current, &resolved, depth + 1);
            }
            if scope.items.contains(segment) {
                current.push(segment.clone());
                continue;
            }
            return scope
                .globs
                .iter()
                .any(|glob| self.glob_reaches_split(&current, glob, depth));
        }
        false
    }

    fn glob_reaches_split(&self, module: &[String], glob: &[String], depth: usize) -> bool {
        let mut target = glob.to_vec();
        target.push("*".to_string());
        self.reaches_split(module, &target, depth + 1)
    }
}

fn item_ident(item: &Item) -> Option<String> {
    let ident = match item {
        Item::Const(item) => &item.ident,
        Item::Enum(item) => &item.ident,
        Item::Fn(item) => &item.sig.ident,
        Item::Macro(item) => item.ident.as_ref()?,
        Item::Static(item) => &item.ident,
        Item::Struct(item) => &item.ident,
        Item::Trait(item) => &item.ident,
        Item::TraitAlias(item) => &item.ident,
        Item::Type(item) => &item.ident,
        Item::Union(item) => &item.ident,
        _ => return None,
    };
    Some(ident.to_string())
}

/// Every path a use tree imports as `(path, bound name)`; a glob ends in `*` and
/// binds nothing, and `{self}` binds its parent.
fn flatten_use_tree(
    tree: &syn::UseTree,
    prefix: &mut Vec<String>,
    out: &mut Vec<(Vec<String>, Option<String>)>,
) {
    match tree {
        syn::UseTree::Path(path) => {
            prefix.push(path.ident.to_string());
            flatten_use_tree(&path.tree, prefix, out);
            prefix.pop();
        }
        syn::UseTree::Name(name) if name.ident == "self" => {
            out.push((prefix.clone(), prefix.last().cloned()));
        }
        syn::UseTree::Name(name) => {
            let mut path = prefix.clone();
            path.push(name.ident.to_string());
            out.push((path, Some(name.ident.to_string())));
        }
        syn::UseTree::Rename(rename) => {
            let mut path = prefix.clone();
            if rename.ident != "self" {
                path.push(rename.ident.to_string());
            }
            out.push((path, Some(rename.rename.to_string())));
        }
        syn::UseTree::Glob(_) => {
            let mut path = prefix.clone();
            path.push("*".to_string());
            out.push((path, None));
        }
        syn::UseTree::Group(group) => {
            for item in &group.items {
                flatten_use_tree(item, prefix, out);
            }
        }
    }
}

fn method_call_count(block: &syn::Block, method_name: &str) -> usize {
    struct Counter<'a> {
        method_name: &'a str,
        count: usize,
    }

    impl<'ast> Visit<'ast> for Counter<'_> {
        fn visit_expr_method_call(&mut self, node: &'ast syn::ExprMethodCall) {
            if node.method == self.method_name {
                self.count += 1;
            }
            visit::visit_expr_method_call(self, node);
        }
    }

    let mut counter = Counter {
        method_name,
        count: 0,
    };
    counter.visit_block(block);
    counter.count
}

#[test]
fn native_branch_controls_use_post_gate_captures_not_handle_refreshes() {
    let relative = "db/omnigraph.rs";
    let file = guarded_path(&engine_src_root(), relative);
    let contents = std::fs::read_to_string(&file)
        .unwrap_or_else(|error| panic!("failed to read {}: {error}", file.display()));
    let ast = parse_rust_source(&contents, relative);

    let mut functions = BTreeMap::new();
    for item in &ast.items {
        let Item::Impl(implementation) = item else {
            continue;
        };
        if !is_omnigraph_type(&implementation.self_ty) {
            continue;
        }
        for item in &implementation.items {
            let syn::ImplItem::Fn(function) = item else {
                continue;
            };
            functions.insert(function.sig.ident.to_string(), function);
        }
    }

    for function_name in [
        "branch_create_as",
        "branch_create_from_impl",
        "branch_delete_impl",
    ] {
        let function = functions
            .get(function_name)
            .unwrap_or_else(|| panic!("missing Omnigraph::{function_name}"));
        assert_eq!(
            method_call_count(&function.block, "refresh_coordinator_only"),
            0,
            "Omnigraph::{function_name} must not refresh the handle-local coordinator as native-ref authority"
        );
    }

    for (function_name, capture_method) in [
        ("branch_create_as", "capture_branch_control_source"),
        ("branch_create_from_impl", "capture_branch_control_source"),
        ("branch_delete_impl", "main_control_for_delete"),
    ] {
        let function = functions
            .get(function_name)
            .unwrap_or_else(|| panic!("missing Omnigraph::{function_name}"));
        assert_eq!(
            method_call_count(&function.block, capture_method),
            1,
            "Omnigraph::{function_name} must take exactly one post-gate operation-local control capture"
        );
        let capture_statement = function
            .block
            .stmts
            .iter()
            .position(|statement| {
                let block = syn::Block {
                    brace_token: function.block.brace_token,
                    stmts: vec![statement.clone()],
                };
                method_call_count(&block, capture_method) > 0
            })
            .expect("control capture must occur in a statement");
        let before_capture = syn::Block {
            brace_token: function.block.brace_token,
            stmts: function.block.stmts[..capture_statement].to_vec(),
        };
        assert_eq!(
            method_call_count(&before_capture, "acquire_many"),
            1,
            "Omnigraph::{function_name} must acquire its table gates before capture"
        );
    }

    let capture_helper = functions
        .get("capture_branch_control_source")
        .expect("missing Omnigraph::capture_branch_control_source");
    for required in ["probe_latest_incarnation", "validated_cached_coordinator"] {
        assert_eq!(
            method_call_count(&capture_helper.block, required),
            1,
            "source reuse must freshly verify bound authority and route misses through the verified cache"
        );
    }

    // The helpers and the evictions they are made of, so a direct call fails
    // too. Every eviction is a method call: the `Omnigraph` methods call the
    // `RuntimeCache` ones directly, with no free function between them.
    let cache_evictions = [
        "invalidate_read_caches",
        "invalidate_all",
        "invalidate_graph_index_for",
        "invalidate_edge_tables",
    ];
    for function_name in [
        "branch_create_as",
        "branch_create_from_impl",
        "branch_delete_impl",
    ] {
        let function = functions
            .get(function_name)
            .unwrap_or_else(|| panic!("missing Omnigraph::{function_name}"));
        for eviction in cache_evictions {
            assert_eq!(
                method_call_count(&function.block, eviction),
                0,
                "Omnigraph::{function_name} must keep the read caches (no {eviction}): a branch create or delete changes no cache key"
            );
        }
    }
}

fn function_blocks(ast: &syn::File, function_name: &str) -> Vec<syn::Block> {
    struct Finder<'a> {
        function_name: &'a str,
        blocks: Vec<syn::Block>,
    }

    impl<'ast> Visit<'ast> for Finder<'_> {
        fn visit_item_fn(&mut self, node: &'ast syn::ItemFn) {
            if node.sig.ident == self.function_name {
                self.blocks.push((*node.block).clone());
            }
            visit::visit_item_fn(self, node);
        }

        fn visit_impl_item_fn(&mut self, node: &'ast syn::ImplItemFn) {
            if node.sig.ident == self.function_name {
                self.blocks.push(node.block.clone());
            }
            visit::visit_impl_item_fn(self, node);
        }
    }

    let mut finder = Finder {
        function_name,
        blocks: Vec::new(),
    };
    finder.visit_file(ast);
    finder.blocks
}

/// `omnigraph snapshot` and `GET /snapshot` resolve their target once and read
/// the stamp from that `Snapshot`; `internal_schema_version_of` would resolve
/// the target a second time, so the stamp could describe a newer graph version.
#[test]
fn snapshot_transports_read_the_stamp_from_the_snapshot_they_return() {
    let engine_src = engine_src_root();
    let mut violations = Vec::new();
    for (crate_name, relative, function_name) in [
        ("omnigraph-cli", "client.rs", "snapshot"),
        ("omnigraph-server", "handlers.rs", "server_snapshot"),
    ] {
        let file = sibling_crate_src(&engine_src, crate_name).join(relative);
        let contents = std::fs::read_to_string(&file)
            .unwrap_or_else(|error| panic!("failed to read {}: {error}", file.display()));
        let ast = parse_rust_source(&contents, relative);
        let blocks = function_blocks(&ast, function_name);
        let [block] = blocks.as_slice() else {
            panic!(
                "{crate_name}/{relative} must define exactly one `{function_name}`, found {}",
                blocks.len()
            );
        };
        for (method, expected) in [
            ("snapshot_of", 1),
            ("internal_schema_version_at", 1),
            ("internal_schema_version_of", 0),
        ] {
            let found = method_call_count(block, method);
            if found != expected {
                violations.push(format!(
                    "{crate_name}/{relative} `{function_name}`: {found} `{method}` calls, expected {expected}"
                ));
            }
        }
    }
    assert!(
        violations.is_empty(),
        "a snapshot transport must capture one `Snapshot` and read its stamp from it:\n{}",
        violations.join("\n")
    );
}

/// Lance's raw listing skips missing refs. Complete graph inventories must
/// resolve the listed objects behind the bounded retry boundary.
#[test]
fn lance_branch_enumeration_stays_behind_retry_boundary() {
    let src = engine_src_root();
    let mut sites = Vec::new();
    for (relative, file) in labeled_scan_files(&src, true) {
        let contents = std::fs::read_to_string(&file)
            .unwrap_or_else(|error| panic!("failed to read {}: {error}", file.display()));
        let ast = parse_rust_source(&contents, &relative);
        let count = call_inventory(&ast)
            .counts
            .get("list_branches")
            .copied()
            .unwrap_or(0);
        if count > 0 {
            sites.push((relative, count));
        }
    }
    sites.sort();

    assert!(
        sites.is_empty(),
        "raw Lance branch listing can omit unreadable refs: {sites:?}"
    );

    let branch_control =
        std::fs::read_to_string(guarded_path(&src, "omnigraph-core/branch_control.rs")).expect(
            "read omnigraph-core/branch_control.rs for raw branch-enumeration owner signature",
        );
    let ast = parse_rust_source(&branch_control, "omnigraph-core/branch_control.rs");
    let owner = ast
        .items
        .iter()
        .find_map(|item| match item {
            Item::Fn(function) if function.sig.ident == "list_branch_contents" => Some(function),
            _ => None,
        })
        .expect("omnigraph-core/branch_control.rs must define list_branch_contents");
    assert_eq!(
        owner.sig.inputs.len(),
        1,
        "the raw branch-enumeration owner must accept only its Dataset handle"
    );
    let syn::FnArg::Typed(parameter) = &owner.sig.inputs[0] else {
        panic!("the raw branch-enumeration owner must accept dataset: &Dataset");
    };
    assert!(
        matches!(
            parameter.pat.as_ref(),
            syn::Pat::Ident(identifier) if identifier.ident == "dataset"
        ),
        "the raw branch-enumeration owner parameter must remain named `dataset`"
    );
    assert!(
        matches!(
            parameter.ty.as_ref(),
            Type::Reference(reference) if is_named_type(&reference.elem, "Dataset")
        ),
        "the raw branch-enumeration owner must accept dataset: &Dataset"
    );
    let mut owner_inventory = CallInventory::default();
    owner_inventory.visit_item_fn(owner);
    assert_eq!(
        owner_inventory.counts.get("read_branch_refs"),
        Some(&1),
        "list_branch_contents(dataset: &Dataset) must own the bounded inventory read"
    );
}

/// Every way a dataset gets a base, opens another version or has its bases read, in the
/// production code that can reach Lance. `branch_base` derives where a branch's inherited
/// files are from the opened root (the relocated roots RFC). A bare checkout or a second
/// reader of `base_paths` would use the location the branch was created at, a manifest
/// replaced elsewhere keeps Lance's old store for a base, and the rule is safe only while
/// no other call here can add a base.
#[test]
fn a_dataset_base_follows_the_opened_root_in_one_module_issue_1233() {
    #[rustfmt::skip]
    const SITES: &[(&str, &str, usize)] = &[
        // The names of a dataset's bases: the rule and its accessors.
        ("omnigraph-core/branch_base.rs", "base_paths", 4),
        ("omnigraph-core/branch_base.rs", "manifest =", 1),
        ("omnigraph-core/branch_base.rs", "checkout_version", 1),
        // The one clone: a graph branch.
        ("omnigraph-core/lance_clone.rs", "Operation::Clone", 1),
        // `cleanup` keeps what other tools wrote: it opens their versions of a table and
        // their tagged branches, and reads the bases as they are stored.
        ("db/omnigraph/promotion.rs", "open_dataset_to_retain", 2),
        ("db/omnigraph/collector.rs", "checkout_version", 1),
        ("db/omnigraph/collector.rs", "recorded_bases", 3),
    ];
    let src = engine_src_root();
    let mut found = BTreeMap::new();
    for (relative, file) in labeled_scan_files(&src, true) {
        let contents = std::fs::read_to_string(&file)
            .unwrap_or_else(|error| panic!("failed to read {}: {error}", file.display()));
        let mut sites = BaseSites::default();
        sites.visit_file(&parse_rust_source(&contents, &relative));
        for (what, count) in sites.0 {
            found.insert((relative.clone(), what), count);
        }
    }
    let expected: BTreeMap<_, _> = SITES
        .iter()
        .map(|(file, what, count)| ((file.to_string(), *what), *count))
        .collect();
    assert_eq!(
        found, expected,
        "open and check out graph datasets through `omnigraph_core::branch_base`"
    );
}

#[test]
fn the_base_guard_counts_every_spelling_in_production_code() {
    let count = |code: &str| {
        let mut sites = BaseSites::default();
        sites.visit_file(&parse_rust_source(code, "sample"));
        sites.0
    };
    for (code, what) in [
        ("fn f() { ds.checkout_branch(b); }", "checkout_branch"),
        (
            "fn f() { Dataset::checkout_version(&ds, 1); }",
            "checkout_version",
        ),
        ("fn f() { ds.manifest().base_paths.len(); }", "base_paths"),
        (
            "fn f() { let Manifest { base_paths, .. } = m; }",
            "base_paths",
        ),
        ("fn f() { ds.manifest = m; }", "manifest ="),
        ("fn f() { Arc::make_mut(&mut ds.manifest); }", "manifest ="),
        (
            "fn f() { params.with_initial_bases(b); }",
            "with_initial_bases",
        ),
        (
            "fn f() { WriteParams { target_bases: Some(b) }; }",
            "target_bases",
        ),
        (
            "fn f() { Operation::UpdateBases { new_bases }; }",
            "Operation::UpdateBases",
        ),
    ] {
        assert_eq!(count(code), BTreeMap::from([(what, 1)]), "{code}");
        assert!(count(&format!("#[cfg(test)] {code}")).is_empty(), "{code}");
    }
    assert!(
        count("fn f() { WriteParams { target_bases: None }; self.manifest = None; }").is_empty()
    );
}

/// The calls, fields and literals `a_dataset_base_follows_the_opened_root_in_one_module_issue_1233`
/// registers, by name.
#[derive(Default)]
struct BaseSites(BTreeMap<&'static str, usize>);

impl BaseSites {
    const CALLS: [&'static str; 14] = [
        "checkout_version",
        "checkout_branch",
        "checkout_latest",
        "checkout_tag",
        "add_bases",
        "shallow_clone",
        "deep_clone",
        "target_bases",
        "target_base_names_or_paths",
        "with_initial_bases",
        "with_target_bases",
        "with_target_base_names_or_paths",
        "open_dataset_to_retain",
        "recorded_bases",
    ];
    const FIELDS: [&'static str; 4] = [
        "base_paths",
        "initial_bases",
        "target_bases",
        "target_base_names_or_paths",
    ];

    fn record(&mut self, name: &str, known: &[&'static str]) {
        if let Some(name) = known.iter().find(|known| **known == name) {
            *self.0.entry(name).or_default() += 1;
        }
    }

    /// `None` or `Some(..)`: an optional field of Omnigraph's own, or a base left out.
    fn is_option(expr: &Expr) -> bool {
        match expr {
            Expr::Path(path) => path.path.is_ident("None"),
            Expr::Call(call) => final_path_ident(&call.func).is_some_and(|name| name == "Some"),
            _ => false,
        }
    }

    fn record_manifest_write(&mut self, place: &Expr) {
        if let Expr::Field(field) = place
            && matches!(&field.member, syn::Member::Named(name) if name == "manifest")
        {
            self.record("manifest =", &["manifest ="]);
        }
    }
}

impl<'ast> Visit<'ast> for BaseSites {
    fn visit_item_mod(&mut self, node: &'ast syn::ItemMod) {
        if !cfg_requires_test(&node.attrs) {
            visit::visit_item_mod(self, node);
        }
    }

    fn visit_item_fn(&mut self, node: &'ast syn::ItemFn) {
        if !cfg_requires_test(&node.attrs) {
            visit::visit_item_fn(self, node);
        }
    }

    fn visit_item_impl(&mut self, node: &'ast syn::ItemImpl) {
        if !cfg_requires_test(&node.attrs) {
            visit::visit_item_impl(self, node);
        }
    }

    fn visit_impl_item_fn(&mut self, node: &'ast syn::ImplItemFn) {
        if !cfg_requires_test(&node.attrs) {
            visit::visit_impl_item_fn(self, node);
        }
    }

    fn visit_expr_method_call(&mut self, node: &'ast syn::ExprMethodCall) {
        self.record(&node.method.to_string(), &Self::CALLS);
        visit::visit_expr_method_call(self, node);
    }

    fn visit_expr_call(&mut self, node: &'ast syn::ExprCall) {
        if let Some(name) = final_path_ident(&node.func) {
            self.record(&name, &Self::CALLS);
        }
        visit::visit_expr_call(self, node);
    }

    fn visit_expr_field(&mut self, node: &'ast syn::ExprField) {
        if let syn::Member::Named(name) = &node.member {
            self.record(&name.to_string(), &Self::FIELDS);
        }
        visit::visit_expr_field(self, node);
    }

    fn visit_field_pat(&mut self, node: &'ast syn::FieldPat) {
        if let syn::Member::Named(name) = &node.member {
            self.record(&name.to_string(), &Self::FIELDS);
        }
        visit::visit_field_pat(self, node);
    }

    fn visit_expr_struct(&mut self, node: &'ast syn::ExprStruct) {
        for operation in ["Operation::Clone", "Operation::UpdateBases"] {
            if syn_path_ends_with(&node.path, &operation.split("::").collect::<Vec<_>>()) {
                self.record(operation, &["Operation::Clone", "Operation::UpdateBases"]);
            }
        }
        for field in &node.fields {
            if let syn::Member::Named(name) = &field.member
                && !matches!(&field.expr, Expr::Path(path) if path.path.is_ident("None"))
            {
                self.record(&name.to_string(), &Self::FIELDS);
            }
        }
        visit::visit_expr_struct(self, node);
    }

    fn visit_expr_assign(&mut self, node: &'ast syn::ExprAssign) {
        if !Self::is_option(&node.right) {
            self.record_manifest_write(&node.left);
        }
        visit::visit_expr_assign(self, node);
    }

    fn visit_expr_reference(&mut self, node: &'ast syn::ExprReference) {
        if node.mutability.is_some() {
            self.record_manifest_write(&node.expr);
        }
        visit::visit_expr_reference(self, node);
    }
}

/// A branch's writer epoch has one production writer, the claim: one call
/// records what the process holds, in `put_claim`, and one literal builds
/// the row. A second site of either holds or raises an epoch with no claim.
#[test]
fn branch_claim_is_the_only_writer_of_the_epoch_row_and_the_holder() {
    let src = engine_src_root();
    let publisher = "omnigraph-catalog/publisher.rs";
    let mut holder_writes = Vec::new();
    let mut row_tokens = Vec::new();
    for (relative, file) in labeled_scan_files(&src, true) {
        let contents = std::fs::read_to_string(&file)
            .unwrap_or_else(|error| panic!("failed to read {}: {error}", file.display()));
        let ast = parse_rust_source(&contents, &relative);
        let recorded = call_inventory(&ast)
            .counts
            .get("record_claim")
            .copied()
            .unwrap_or(0);
        if recorded > 0 {
            holder_writes.push((relative.clone(), recorded));
        }
        let tokens = contents.matches("WriterEpochRow {").count();
        if tokens > 0 {
            row_tokens.push((relative, tokens));
        }
    }
    holder_writes.sort();
    row_tokens.sort();
    assert_eq!(
        holder_writes,
        vec![(publisher.to_string(), 1)],
        "the process's holder is set by the landed claim alone"
    );
    assert_eq!(
        row_tokens,
        vec![
            (publisher.to_string(), 1),
            ("omnigraph-catalog/state.rs".to_string(), 2),
        ],
        "the `writer_epoch` row is built by one literal, the claim's; state.rs holds the \
         type's definition and its impl"
    );

    let contents = std::fs::read_to_string(guarded_path(&src, publisher))
        .expect("read omnigraph-catalog/publisher.rs for the claim's owner function");
    let ast = parse_rust_source(&contents, publisher);
    let owners = function_blocks(&ast, "put_claim");
    assert_eq!(owners.len(), 1, "{publisher} defines one `put_claim`");
    assert_eq!(
        method_call_count(&owners[0], "record_claim"),
        1,
        "`put_claim` records the holder, after the put that landed the claim"
    );
}

/// Each manifest put settles the claim captured for that attempt, once per
/// answer of the commit point in `publish_attempts`; a late acknowledgement
/// leaves a later claim alone; a claim's put is the chain commit point's.
#[test]
fn a_held_head_moves_only_where_its_version_is_recorded_or_withdrawn() {
    let src = engine_src_root();
    let publisher = "omnigraph-catalog/publisher.rs";
    let contents = std::fs::read_to_string(guarded_path(&src, publisher))
        .expect("read omnigraph-catalog/publisher.rs for its `__manifest` puts");
    let ast = parse_rust_source(&contents, publisher);
    let calls = call_inventory(&ast).counts;
    let count = |name: &str| calls.get(name).copied().unwrap_or(0);
    assert_eq!(
        (
            count("merge_rows"),
            count("merge_config"),
            count("settle"),
            count("settle_claim_version")
        ),
        (1, 1, 3, 4),
        "{publisher}: every manifest put and held-version settlement needs an owner below; the \
         loop settles once, on the number the commit point's answer names"
    );

    let within = |function: &str, method: &str| {
        let owners = function_blocks(&ast, function);
        assert_eq!(owners.len(), 1, "{publisher} defines one `{function}`");
        method_call_count(&owners[0], method)
    };
    for (function, method, expected) in [
        ("publish_with_precondition", "captured_claim_order", 1),
        ("publish_with_precondition", "publish_attempts", 1),
        ("publish_attempts", "commit", 1),
        ("publish_attempts", "settle", 1),
        ("write_version", "merge_rows", 1),
        ("loaded", "settle", 1),
        ("drop", "settle", 1),
        ("settle", "settle_claim_version", 1),
        ("put_claim", "commit", 1),
        ("put_claim", "settle_claim_version", 1),
        ("put_row", "commit", 1),
        ("write_row", "merge_config", 1),
        ("put_row", "settle_claim_version", 2), // withdrawal and landed return
    ] {
        assert_eq!(
            within(function, method),
            expected,
            "{function} owns {method}"
        );
    }

    let chain = "omnigraph-catalog/chain_commit.rs";
    let contents = std::fs::read_to_string(guarded_path(&src, chain))
        .expect("read omnigraph-catalog/chain_commit.rs for the claim's put");
    let ast = parse_rust_source(&contents, chain);
    let calls = call_inventory(&ast).counts;
    assert_eq!(
        (
            calls.get("merge_rows").copied().unwrap_or(0),
            calls.get("read_back_claim").copied().unwrap_or(0),
        ),
        (1, 1),
        "{chain}: the chain's claim is one `merge_rows` with its read-back, in `commit`"
    );
    let owners = function_blocks(&ast, "commit");
    assert_eq!(owners.len(), 1, "{chain} defines one `commit`");
    assert_eq!(
        method_call_count(&owners[0], "merge_rows"),
        1,
        "`commit` owns the chain's claim put"
    );
}

/// A branch delete retires the registration in one catalog function, between the
/// withdrawal of the version the process holds there and the holder's drop.
#[test]
fn branch_claim_is_dropped_where_its_process_retires_the_branch() {
    let src = engine_src_root();
    let catalog = "omnigraph-catalog/lib.rs";
    let mut sites = Vec::new();
    for (relative, file) in labeled_scan_files(&src, true) {
        let contents = std::fs::read_to_string(&file)
            .unwrap_or_else(|error| panic!("failed to read {}: {error}", file.display()));
        let ast = parse_rust_source(&contents, &relative);
        let retires = call_inventory(&ast)
            .counts
            .get("retired_row")
            .copied()
            .unwrap_or(0);
        if retires > 0 {
            sites.push((relative, retires));
        }
    }
    sites.sort();
    assert_eq!(
        sites,
        vec![(catalog.to_string(), 1)],
        "one catalog function retires a branch registration, \
         another site deletes a branch its process still holds, which a bound handle then \
         reads with no probe"
    );

    let contents = std::fs::read_to_string(guarded_path(&src, catalog))
        .expect("read omnigraph-catalog/lib.rs for the branch retire's owner function");
    let ast = parse_rust_source(&contents, catalog);
    let owners = function_blocks(&ast, "delete_branch_by_row");
    assert_eq!(
        owners.len(),
        1,
        "{catalog} defines one `delete_branch_by_row`"
    );
    let mut retire = CallInventory::default();
    retire.visit_block(&owners[0]);
    let count = |name: &str| retire.counts.get(name).copied().unwrap_or(0);
    assert_eq!(
        (
            count("withdraw_held_version"),
            count("retired_row"),
            count("release_writer_epoch"),
        ),
        (1, 1, 1),
        "the retire runs between the withdrawal of the held version and the holder's drop"
    );
}

/// PreparedScan owns raw ordering; the stream door selects its bounded executor.
/// The plan door supplies no ordering, and ScanTuning cannot add it.
#[test]
fn lance_ordering_stays_behind_bounded_scan_executor() {
    let src = engine_src_root();
    let mut sites = Vec::new();
    for (relative, file) in labeled_scan_files(&src, true) {
        let contents = std::fs::read_to_string(&file)
            .unwrap_or_else(|error| panic!("failed to read {}: {error}", file.display()));
        let ast = parse_rust_source(&contents, &relative);
        let count = call_inventory(&ast)
            .counts
            .get("order_by")
            .copied()
            .unwrap_or(0);
        if count > 0 {
            sites.push((relative, count));
        }
    }
    sites.sort();
    assert_eq!(
        sites,
        vec![("table_store.rs".to_string(), 1)],
        "raw Lance ordering must remain centralized in PreparedScan::configure"
    );

    let table_store = std::fs::read_to_string(src.join("table_store.rs"))
        .expect("read table_store.rs for ordered-scan owner signature");
    let ast = parse_rust_source(&table_store, "table_store.rs");
    let mut owner = None;
    let mut stream_door = None;
    let mut plan_door = None;
    let mut tuning_exposes_order_by = false;
    for item in &ast.items {
        let Item::Impl(implementation) = item else {
            continue;
        };
        if is_named_type(&implementation.self_ty, "PreparedScan") {
            owner = implementation.items.iter().find_map(|item| match item {
                syn::ImplItem::Fn(function) if function.sig.ident == "configure" => Some(function),
                _ => None,
            });
        }
        if is_named_type(&implementation.self_ty, "TableStore") {
            for item in &implementation.items {
                if let syn::ImplItem::Fn(function) = item {
                    match function.sig.ident.to_string().as_str() {
                        "scan_stream_with" => stream_door = Some(function),
                        "scan_plan_with" => plan_door = Some(function),
                        _ => {}
                    }
                }
            }
        }
        if is_named_type(&implementation.self_ty, "ScanTuning") {
            tuning_exposes_order_by = implementation.items.iter().any(|item| {
                matches!(item, syn::ImplItem::Fn(function) if function.sig.ident == "order_by")
            });
        }
    }
    let owner = owner.expect("PreparedScan::configure must own raw Lance ordering");
    assert_eq!(
        method_call_count(&owner.block, "order_by"),
        1,
        "PreparedScan::configure must own the one raw Lance order_by call"
    );
    let mut calls = CallInventory::default();
    calls.visit_block(&stream_door.expect("stream door exists").block);
    assert_eq!(calls.counts.get("execute_bounded_ordered_scan"), Some(&1));

    #[derive(Default)]
    struct UnorderedPlanCalls(usize);
    impl<'ast> Visit<'ast> for UnorderedPlanCalls {
        fn visit_expr_call(&mut self, node: &'ast syn::ExprCall) {
            if final_path_ident(&node.func).as_deref() == Some("configure") {
                self.0 += 1;
                assert!(
                    matches!(node.args.iter().nth(3), Some(syn::Expr::Path(path))
                        if path.path.is_ident("None")),
                    "the plan door must not request Lance ordering"
                );
            }
            visit::visit_expr_call(self, node);
        }
    }
    let mut calls = UnorderedPlanCalls::default();
    calls.visit_block(&plan_door.expect("plan door exists").block);
    assert_eq!(
        calls.0, 1,
        "the plan door must configure exactly one scanner"
    );
    assert!(
        !tuning_exposes_order_by,
        "ScanTuning must not expose order_by after executor routing"
    );
}

/// Keep both managed selections centralized. TableStore batches whole
/// values. ManagedFile checks one batch of lazy handles for large values
/// and for the single-cell facade. No additional Lance call sites.
#[test]
fn lance_batched_blob_read_call_counts_are_pinned() {
    let src = engine_src_root();
    let mut sites = Vec::new();
    for (relative, file) in labeled_scan_files(&src, true) {
        let contents = std::fs::read_to_string(&file)
            .unwrap_or_else(|error| panic!("failed to read {}: {error}", file.display()));
        let ast = parse_rust_source(&contents, &relative);
        let inventory = call_inventory(&ast);
        for method in [
            "managed_blob_payloads",
            "read_blobs",
            "read_blob_ranges",
            "take_blobs",
            "take_blobs_by_indices",
            "take_blobs_by_addresses",
            "with_io_buffer_size_bytes",
        ] {
            let count = inventory.counts.get(method).copied().unwrap_or(0);
            if count > 0 {
                sites.push((method, relative.clone(), count));
            }
        }
    }
    sites.sort();
    assert_eq!(
        sites,
        vec![
            (
                "managed_blob_payloads",
                "db/omnigraph/export.rs".to_string(),
                1
            ),
            ("managed_blob_payloads", "table_store.rs".to_string(), 1),
            ("read_blobs", "table_store.rs".to_string(), 1),
            ("take_blobs", "blob.rs".to_string(), 1),
            ("with_io_buffer_size_bytes", "table_store.rs".to_string(), 1),
        ],
        "bulk payloads use managed_blob_payloads and lazy selections use ManagedFile::select"
    );
}

/// Pins the vector index the engine builds to IVF_FLAT, which scores every
/// row of a partition it searches exactly. A read reports its `nearest`
/// search exhaustive when it searched every partition; a quantized or graph
/// sub-index (PQ, SQ, RQ, HNSW) would make that report false.
#[test]
fn vector_indexes_are_ivf_flat() {
    let src = engine_src_root();
    let mut sites = Vec::new();
    for (relative, file) in labeled_scan_files(&src, true) {
        let contents = std::fs::read_to_string(&file)
            .unwrap_or_else(|error| panic!("failed to read {}: {error}", file.display()));
        let ast = parse_rust_source(&contents, &relative);
        let inventory = call_inventory(&ast);
        for constructor in [
            "ivf_flat",
            "with_ivf_flat_params",
            "ivf_pq",
            "with_ivf_pq_params",
            "with_ivf_sq_params",
            "ivf_rq",
            "ivf_rq_with_rotation",
            "with_ivf_rq_params",
            "ivf_hnsw",
            "with_ivf_hnsw_pq_params",
            "with_ivf_hnsw_sq_params",
        ] {
            let count = inventory.counts.get(constructor).copied().unwrap_or(0);
            if count > 0 {
                sites.push((constructor, relative.clone(), count));
            }
        }
    }
    sites.sort();
    assert_eq!(
        sites,
        vec![("ivf_flat", "table_store.rs".to_string(), 2)],
        "the engine's vector index constructors changed: every vector index \
         is IVF_FLAT, which a read's exhaustive report depends on"
    );
}

#[test]
fn omni_error_has_only_reviewed_global_error_conversions() {
    use syn::{GenericArgument, PathArguments};

    fn type_segments(error_type: &Type) -> Option<Vec<String>> {
        let Type::Path(source) = error_type else {
            return None;
        };
        Some(
            source
                .path
                .segments
                .iter()
                .map(|segment| segment.ident.to_string())
                .collect(),
        )
    }

    let src = engine_src_root();
    let mut violations = Vec::new();
    let mut omni_error_enums = Vec::new();
    for (relative, file) in labeled_scan_files(&src, false) {
        let contents = std::fs::read_to_string(&file)
            .unwrap_or_else(|error| panic!("failed to read {}: {error}", file.display()));
        let ast = parse_rust_source(&contents, &relative);
        for item in ast.items {
            if let Item::Enum(enumeration) = &item
                && enumeration.ident == "OmniError"
            {
                omni_error_enums.push(relative.clone());
                for variant in &enumeration.variants {
                    for field in &variant.fields {
                        if !field
                            .attrs
                            .iter()
                            .any(|attribute| attribute.path().is_ident("from"))
                        {
                            continue;
                        }
                        let segments = type_segments(&field.ty).unwrap_or_default();
                        let reviewed = segments == ["omnigraph_compiler", "error", "CompilerError"]
                            || segments == ["std", "io", "Error"];
                        if !reviewed {
                            violations.push(format!(
                                "{}: OmniError::{} derives From<{}>",
                                relative,
                                variant.ident,
                                segments.join("::")
                            ));
                        }
                    }
                }
            }

            let Item::Impl(implementation) = item else {
                continue;
            };
            let Type::Path(target) = implementation.self_ty.as_ref() else {
                continue;
            };
            if target
                .path
                .segments
                .last()
                .is_none_or(|segment| segment.ident != "OmniError")
            {
                continue;
            }
            let Some((_, trait_path, _)) = implementation.trait_ else {
                continue;
            };
            let Some(from) = trait_path.segments.last() else {
                continue;
            };
            if from.ident != "From" {
                continue;
            }
            let PathArguments::AngleBracketed(arguments) = &from.arguments else {
                continue;
            };
            let Some(GenericArgument::Type(Type::Path(source))) = arguments.args.first() else {
                continue;
            };
            let segments = source
                .path
                .segments
                .iter()
                .map(|segment| segment.ident.to_string())
                .collect::<Vec<_>>();
            // Keep every global conversion explicit. Requiring the exact
            // reviewed spelling also catches an upstream `Error` imported
            // under an alias, which type-name deny-lists miss.
            let reviewed = segments == ["omnigraph_storage", "StorageError"]
                || segments == ["ManifestInitError"]
                || segments == ["SidecarSchemaError"];
            if !reviewed {
                violations.push(format!(
                    "{}: impl From<{}> for OmniError",
                    relative,
                    segments.join("::")
                ));
            }
        }
    }

    assert_eq!(
        omni_error_enums,
        ["omnigraph-core/error.rs"],
        "the conversion review reads the one `OmniError` enum; a missing or moved enum \
         would pass it vacuously"
    );
    assert!(
        violations.is_empty(),
        "new OmniError conversions require a deliberate source-guard review; unreviewed global conversions found:\n  {}",
        violations.join("\n  ")
    );
}

#[test]
fn engine_code_does_not_call_forbidden_lance_apis() {
    let src = engine_src_root();
    let mut violations = Vec::new();

    // The final inline-commit storage escape hatch was retired with staged
    // full-table vector indexing. Pin its absence across the storage trait and
    // Omnigraph accessor so a future change cannot silently reopen it.
    for relative in ["storage_layer.rs", "db/omnigraph.rs"] {
        let file = guarded_path(&src, relative);
        let contents = std::fs::read_to_string(&file)
            .unwrap_or_else(|error| panic!("failed to read {}: {error}", file.display()));
        for forbidden in ["InlineCommitResidual", "storage_inline_residual"] {
            assert!(
                !contents.contains(forbidden),
                "{} must not reintroduce retired inline storage symbol `{forbidden}`",
                file.display()
            );
        }
    }

    let mut sibling_violations = Vec::new();
    for (relative, file) in labeled_scan_files(&src, false) {
        if ALLOW_LIST_FILES.contains(&relative.as_str()) {
            continue;
        }
        let violations = if GUARDED_CRATES
            .iter()
            .any(|crate_name| relative.starts_with(&format!("{crate_name}/")))
        {
            &mut sibling_violations
        } else {
            &mut violations
        };
        let contents = match std::fs::read_to_string(&file) {
            Ok(c) => c,
            Err(_) => continue,
        };
        let lines: Vec<&str> = contents.lines().collect();
        for (idx, line) in lines.iter().enumerate() {
            let trimmed = line.trim_start();
            // Skip comment-only lines — references to forbidden API
            // names in doc-comments, design notes, or residual-marker
            // comments are documentation, not code use. The trait
            // surface (sealed + trait-only) is the actual enforcement;
            // this test only catches code use.
            if trimmed.starts_with("//") || trimmed.starts_with("/*") || trimmed.starts_with("*") {
                continue;
            }
            // Allow lines marked with the sentinel on the SAME line or
            // the immediately preceding line.
            if line.contains(SENTINEL) {
                continue;
            }
            if idx > 0 && lines[idx - 1].contains(SENTINEL) {
                continue;
            }
            for pattern in FORBIDDEN_PATTERNS {
                if line.contains(pattern) {
                    violations.push(format!(
                        "{}:{}: forbidden pattern `{}` — {}",
                        relative,
                        idx + 1,
                        pattern,
                        line.trim()
                    ));
                }
            }
        }
    }

    let mut report = Vec::new();
    if !violations.is_empty() {
        report.push(format!(
            "{} violation(s) in engine code. Engine code MUST route through the \
             `TableStorage` trait (or its inherent counterparts on `TableStore`) instead \
             of calling Lance's inline-commit APIs directly.\n  {}",
            violations.len(),
            violations.join("\n  ")
        ));
    }
    if !sibling_violations.is_empty() {
        report.push(format!(
            "{} violation(s) in {}. The engine's storage layer is unreachable from \
             these crates: open datasets through \
             `omnigraph_core::instrumentation::{{open_dataset, open_pinned_dataset}}` \
             instead of calling Lance directly.\n  {}",
            sibling_violations.len(),
            GUARDED_CRATES.join(" / "),
            sibling_violations.join("\n  ")
        ));
    }
    if !report.is_empty() {
        panic!(
            "Forbidden-API guard found violations. If a use is genuinely justified, add \
             the comment `// forbidden-api-allow: <reason>` on the same line or the line \
             above.\n\n{}",
            report.join("\n\n")
        );
    }
}

/// The blocking primitives: in `db/` or `exec/` a constructor of one is a gate,
/// and gates live in `db/write_queue.rs` where an acquisition crosses the
/// `gate.<name>.*` seams; a non-gate (a cache) carries the sentinel's reason.
const GATE_PRIMITIVES: &[&str] = &["Mutex", "RwLock", "Semaphore", "Notify"];

const GATE_FUNNEL: &str = "db/write_queue.rs";

/// `<primitive>::new(` or `<primitive>::const_new(` in a line of code, with or
/// without a turbofish between the type and the constructor; the spelling hit,
/// `Mutex::new(` or `Mutex::<..>::new(`.
fn gate_constructor_hit(code: &str) -> Option<String> {
    let bytes = code.as_bytes();
    for primitive in GATE_PRIMITIVES {
        let mut from = 0;
        while let Some(pos) = code[from..].find(primitive) {
            let start = from + pos;
            from = start + 1;
            if start > 0 && (bytes[start - 1].is_ascii_alphanumeric() || bytes[start - 1] == b'_') {
                continue;
            }
            let Some(mut rest) = code[start + primitive.len()..].strip_prefix("::") else {
                continue;
            };
            let turbofish = rest.starts_with('<');
            if turbofish {
                let mut depth = 0i32;
                let close = rest.char_indices().find_map(|(j, ch)| match ch {
                    '<' => {
                        depth += 1;
                        None
                    }
                    '>' => {
                        depth -= 1;
                        (depth == 0).then_some(j + 1)
                    }
                    _ => None,
                });
                match close.and_then(|c| rest[c..].strip_prefix("::")) {
                    Some(after) => rest = after,
                    None => continue,
                }
            }
            for constructor in ["new(", "const_new("] {
                if rest.starts_with(constructor) {
                    let path = if turbofish { "::<..>::" } else { "::" };
                    return Some(format!("{primitive}{path}{constructor}"));
                }
            }
        }
    }
    None
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Lex {
    Code,
    Comment,
    Literal,
}

/// One tag per byte of `text`: code, a `//` or nested `/* */` comment, or a
/// string, raw string, byte string or char literal.
fn lex(text: &str) -> Vec<Lex> {
    let bytes = text.as_bytes();
    let mut tags = vec![Lex::Code; bytes.len()];
    let mut i = 0;
    let at = |i: usize| bytes.get(i).copied();
    let ident_before =
        |i: usize| i > 0 && (bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_');
    while i < bytes.len() {
        let start = i;
        let tag = match bytes[i] {
            b'/' if at(i + 1) == Some(b'/') => {
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
                Lex::Comment
            }
            b'/' if at(i + 1) == Some(b'*') => {
                let mut nesting = 1;
                i += 2;
                while i < bytes.len() && nesting > 0 {
                    if bytes[i..].starts_with(b"*/") {
                        nesting -= 1;
                        i += 2;
                    } else if bytes[i..].starts_with(b"/*") {
                        nesting += 1;
                        i += 2;
                    } else {
                        i += 1;
                    }
                }
                Lex::Comment
            }
            b'"' => {
                i += 1;
                while i < bytes.len() && bytes[i] != b'"' {
                    if bytes[i] == b'\\' {
                        i += 1;
                    }
                    i += 1;
                }
                i += 1;
                Lex::Literal
            }
            b'r' | b'b'
                if !ident_before(i) && {
                    let mut j = i + 1;
                    if bytes[i] == b'b' && at(j) == Some(b'r') {
                        j += 1;
                    }
                    if bytes[i] == b'b' && at(j) == Some(b'"') {
                        false
                    } else {
                        while at(j) == Some(b'#') {
                            j += 1;
                        }
                        j > i + usize::from(bytes[i] == b'b') && at(j) == Some(b'"')
                    }
                } =>
            {
                let mut j = i + 1 + usize::from(bytes[i] == b'b');
                let hashes = bytes[j..].iter().take_while(|c| **c == b'#').count();
                j += hashes + 1;
                let close: Vec<u8> = std::iter::once(b'"')
                    .chain(std::iter::repeat_n(b'#', hashes))
                    .collect();
                while j < bytes.len() && !bytes[j..].starts_with(&close) {
                    j += 1;
                }
                i = j + close.len();
                Lex::Literal
            }
            b'\'' => {
                if at(i + 1) == Some(b'\\') {
                    i += 3;
                    while i < bytes.len() && bytes[i] != b'\'' {
                        i += 1;
                    }
                    i += 1;
                } else if at(i + 2) == Some(b'\'') {
                    i += 3;
                } else {
                    i += 1;
                }
                Lex::Literal
            }
            _ => {
                i += 1;
                Lex::Code
            }
        };
        for t in &mut tags[start..i.min(bytes.len())] {
            *t = tag;
        }
    }
    tags
}

/// The brace depth at the end of every line of `text`; braces inside string,
/// raw string and char literals and inside comments do not count.
fn brace_depth_by_line(text: &str) -> Vec<i64> {
    let tags = lex(text);
    let mut depths = Vec::new();
    let mut depth = 0i64;
    for (i, byte) in text.bytes().enumerate() {
        match byte {
            b'\n' => depths.push(depth),
            b'{' if tags[i] == Lex::Code => depth += 1,
            b'}' if tags[i] == Lex::Code => depth -= 1,
            _ => {}
        }
    }
    depths.push(depth);
    depths
}

/// `text` with every comment byte replaced by a space, newlines kept, so a
/// line-by-line scan reads code and literals only (a comment starts and ends
/// on ASCII, so no multi-byte character is cut).
fn code_only(text: &str) -> String {
    let tags = lex(text);
    let bytes: Vec<u8> = text
        .bytes()
        .enumerate()
        .map(|(i, b)| {
            if tags[i] == Lex::Comment && b != b'\n' {
                b' '
            } else {
                b
            }
        })
        .collect();
    String::from_utf8(bytes).expect("comment bytes are replaced whole")
}

/// One flag per line: inside a `#[cfg(test)]` or `#[cfg(all(test, …))]` module
/// of any visibility, attributes between the cfg and the `mod` allowed, from
/// the cfg to the module's closing brace; the gate scan reads production only.
fn in_test_module(contents: &str, lines: &[&str]) -> Vec<bool> {
    let depths = brace_depth_by_line(contents);
    let mut flags = vec![false; lines.len()];
    let mut idx = 0;
    while idx < lines.len() {
        let cfg = lines[idx].trim();
        let module = cfg == "#[cfg(test)]" || cfg.starts_with("#[cfg(all(test,");
        let Some(module_line) = (module)
            .then(|| {
                (idx + 1..lines.len()).find(|&l| {
                    let line = lines[l].trim();
                    !line.is_empty() && !line.starts_with("#[")
                })
            })
            .flatten()
            .filter(|&l| {
                let item = lines[l].trim_start();
                let item = item
                    .strip_prefix("pub")
                    .map(|rest| rest.trim_start_matches(|c: char| c != ' ').trim_start())
                    .unwrap_or(item);
                item.starts_with("mod ") && item.ends_with('{')
            })
        else {
            idx += 1;
            continue;
        };
        let outer = module_line.checked_sub(1).map_or(0, |l| depths[l]);
        let mut end = module_line;
        while end < lines.len() && depths[end] > outer {
            end += 1;
        }
        for flag in &mut flags[idx..=end.min(lines.len() - 1)] {
            *flag = true;
        }
        idx = end + 1;
    }
    flags
}

fn gate_primitive_violations(relative: &str, contents: &str) -> Vec<String> {
    let lines: Vec<&str> = contents.lines().collect();
    let code = code_only(contents);
    let test_lines = in_test_module(contents, &lines);
    let mut violations = Vec::new();
    for (idx, (line, code_line)) in lines.iter().zip(code.lines()).enumerate() {
        if test_lines[idx] {
            continue;
        }
        if line.contains(SENTINEL) || (idx > 0 && lines[idx - 1].contains(SENTINEL)) {
            continue;
        }
        if let Some(pattern) = gate_constructor_hit(code_line) {
            violations.push(format!(
                "{relative}:{}: `{pattern}` — {}",
                idx + 1,
                line.trim()
            ));
        }
    }
    violations
}

#[test]
fn in_process_waits_are_gates_in_write_queue() {
    let src = engine_src_root();
    let violations: Vec<String> = labeled_scan_files(&src, false)
        .into_iter()
        .filter(|(relative, _)| {
            (relative.starts_with("db/") || relative.starts_with("exec/"))
                && relative != GATE_FUNNEL
        })
        .flat_map(|(relative, file)| {
            let contents = std::fs::read_to_string(&file)
                .unwrap_or_else(|error| panic!("failed to read {}: {error}", file.display()));
            gate_primitive_violations(&relative, &contents)
        })
        .collect();
    assert!(
        violations.is_empty(),
        "a blocking primitive outside `{GATE_FUNNEL}` is a gate no instrument sees: \
         declare it there, where its acquisition crosses the `gate.<name>.*` seams, or \
         mark the line `{SENTINEL} <why it is not a gate>` (a cache held across no \
         round trip).\n  {}",
        violations.join("\n  ")
    );
}

/// A qualified durable primitive is found wherever its path is constructed: a
/// call, and a struct literal such as Lance's `Operation::DataOverlay { .. }`.
/// A match pattern on the same path is a read and counts nothing.
#[test]
fn durable_primitive_struct_literals_are_inventoried() {
    let ast: syn::File = syn::parse_str(
        "fn write(groups: Vec<G>) -> Operation {\n    \
             lance::dataset::transaction::Operation::DataOverlay { groups }\n}\n\
         fn read(op: &Operation) -> bool {\n    \
             matches!(op, Operation::DataOverlay { .. } | Operation::Delete { .. })\n}\n\
         fn call() { let _ = compact_files(1); }\n",
    )
    .unwrap();
    let inventory = call_inventory(&ast);
    assert_eq!(
        inventory.counts.get("Operation::DataOverlay"),
        Some(&1),
        "the literal is counted once, the pattern not at all: {:?}",
        inventory.counts
    );
    assert_eq!(
        inventory.counts.get("compact_files"),
        Some(&1),
        "a plain call is recorded by its final identifier"
    );
}

#[test]
fn gate_primitive_scan_reads_production_code_and_honors_the_sentinel() {
    let fixture = "struct S { m: tokio::sync::Mutex<()> }\n\
        fn f() -> S {\n    S { m: tokio::sync::Mutex::new(()) }\n}\n\
        // forbidden-api-allow: a cache, not a gate\n\
        static C: std::sync::RwLock<u8> = std::sync::RwLock::new(0);\n\
        // RwLock::new( in a comment\n\
        #[cfg(test)]\nmod early_tests {\n    const B: &str = \"}\";\n    const C: char = '{';\n\
        const R: &str = r#\"}}\"#; /* } */\n    fn g() { let _ = tokio::sync::Notify::new(); }\n}\n\
        fn h() { let _ = tokio::sync::Semaphore::new(1); }\n\
        /*\n * RwLock::new( on a block comment's inner line\n */\n\
        fn i(slot: &mut std::sync::RwLock<u8>) { *slot = std::sync::RwLock::new(0); }\n\
        fn j() { let _ = tokio::sync::Mutex::<Vec<u8>>::new(Vec::new()); }\n\
        fn k() { let _ = MyMutex::new(); }\n\
        #[cfg(all(test, feature = \"x\"))]\n#[allow(unused)]\npub mod extra {\n    fn g() { let _ = tokio::sync::Notify::new(); }\n}\n\
        #[cfg(test)]\nmod tests {\n    fn g() { let _ = tokio::sync::Notify::new(); }\n}\n";
    let violations = gate_primitive_violations("db/x.rs", fixture);
    assert_eq!(violations.len(), 4, "{violations:?}");
    assert!(
        violations[0].starts_with("db/x.rs:3: `Mutex::new(`"),
        "{violations:?}"
    );
    assert!(
        violations[1].starts_with("db/x.rs:15: `Semaphore::new(`"),
        "{violations:?}"
    );
    assert!(
        violations[2].starts_with("db/x.rs:19: `RwLock::new(`"),
        "a deref assignment is code, not a comment line: {violations:?}"
    );
    assert!(
        violations[3].starts_with("db/x.rs:20: `Mutex::<..>::new(`"),
        "a turbofish constructor is the same constructor: {violations:?}"
    );
    assert_eq!(
        brace_depth_by_line("{ \"}\" '{' '\\'' '\\u{7d}' r##\"}\"##\n// }\n/* { */ }\n"),
        [1, 1, 0, 0]
    );
    assert_eq!(
        brace_depth_by_line("{ \"a continued \\\n string }\"\n}\n"),
        [1, 1, 0, 0],
        "an escaped line end inside a string is still a line"
    );
}

/// `cfg(any(test, feature = "test-util"))` reads as test-only in both source guards,
/// which holds only while no production build enables a split crate's `test-util`.
#[test]
fn split_crate_test_util_is_enabled_only_by_dev_dependencies() {
    let manifests = workspace_manifests();
    let violations = test_util_violations(&manifests);
    assert!(
        violations.is_empty(),
        "a production build enables a split crate's `test-util`, so the \
         `cfg(any(test, feature = \"test-util\"))` code compiles into it; enable it from \
         [dev-dependencies] only:\n  {}",
        violations.join("\n  ")
    );
}

/// Other workspace members must reach the split crates through the engine facade.
#[test]
fn split_crates_are_dependencies_of_the_engine_only() {
    let violations = split_crate_dependents(&workspace_manifests());
    assert!(
        violations.is_empty(),
        "a crate other than the engine depends on omnigraph-core or \
         omnigraph-catalog directly and bypasses the engine facade; depend on `omnigraph` \
         instead:\n  {}",
        violations.join("\n  ")
    );
}

#[test]
fn split_crate_dependents_pin_resolves_renames_and_workspace_aliases() {
    let manifest = |label: &str, text: &str| (label.to_string(), text.to_string());
    let root = manifest(
        "Cargo.toml",
        "[workspace]\nmembers = []\n[workspace.dependencies]\n\
         shared = { package = \"omnigraph-core\", path = \"crates/core\" }\n",
    );
    let allowed = [
        manifest(
            "engine/Cargo.toml",
            "[package]\nname = \"omnigraph-engine\"\n[dependencies]\n\
             omnigraph-core = { path = \"../core\" }\nomnigraph-catalog = { path = \"../catalog\" }\n\
             [dev-dependencies]\nomnigraph-catalog = { path = \"../catalog\", features = [\"test-util\"] }\n",
        ),
        manifest(
            "catalog/Cargo.toml",
            "[package]\nname = \"omnigraph-catalog\"\n[dependencies]\nomnigraph-core = { path = \"../core\" }\n",
        ),
    ];
    let [engine, catalog] = allowed;
    assert!(
        split_crate_dependents(&[root.clone(), engine, catalog]).is_empty(),
        "the engine may depend on both split crates and the catalog on core"
    );
    let offenders = [
        manifest(
            "server/Cargo.toml",
            "[package]\nname = \"server\"\n[dependencies]\nomnigraph-catalog = { path = \"../catalog\" }\n",
        ),
        manifest(
            "cli/Cargo.toml",
            "[package]\nname = \"cli\"\n[dev-dependencies]\nshared = { workspace = true }\n",
        ),
        manifest(
            "dst/Cargo.toml",
            "[package]\nname = \"dst\"\n[target.'cfg(unix)'.dependencies]\n\
             renamed = { package = \"omnigraph-catalog\", path = \"../catalog\" }\n",
        ),
    ];
    assert_eq!(
        split_crate_dependents(&[
            root,
            offenders[0].clone(),
            offenders[1].clone(),
            offenders[2].clone()
        ]),
        [
            "server/Cargo.toml: [dependencies] `omnigraph-catalog` depends on omnigraph-catalog",
            "cli/Cargo.toml: [dev-dependencies] `shared` depends on omnigraph-core",
            "dst/Cargo.toml: [target.cfg(unix).dependencies] `renamed` depends on omnigraph-catalog",
        ],
        "a plain, dev, per-target, renamed or workspace-aliased dependency on a split crate \
         from any other crate is refused"
    );
}

/// Every dependency table entry outside the engine that resolves to a split crate,
/// `package =` renames and `workspace = true` aliases included; the catalog's own
/// dependency on core is the only other permitted edge.
fn split_crate_dependents(manifests: &[(String, String)]) -> Vec<String> {
    let parsed = manifests
        .iter()
        .map(|(label, text)| {
            let value = toml::from_str::<toml::Value>(text)
                .unwrap_or_else(|error| panic!("{label} is not TOML: {error}"));
            (label.as_str(), value)
        })
        .collect::<Vec<_>>();
    let sections = ["dependencies", "build-dependencies", "dev-dependencies"];
    let workspace_packages = parsed
        .iter()
        .filter_map(|(_, manifest)| {
            manifest
                .get("workspace")?
                .get("dependencies")?
                .as_table()
                .cloned()
        })
        .flatten()
        .map(|(key, spec)| {
            let package = spec
                .get("package")
                .and_then(toml::Value::as_str)
                .unwrap_or(&key)
                .to_string();
            (key, package)
        })
        .collect::<BTreeMap<_, _>>();
    let mut violations = Vec::new();
    for (label, manifest) in &parsed {
        let name = manifest
            .get("package")
            .and_then(|package| package.get("name"))
            .and_then(toml::Value::as_str);
        if name == Some("omnigraph-engine") {
            continue;
        }
        let mut tables = Vec::new();
        for section in sections {
            if let Some(table) = manifest.get(section).and_then(toml::Value::as_table) {
                tables.push((section.to_string(), table.clone()));
            }
        }
        for (target, spec) in manifest
            .get("target")
            .and_then(toml::Value::as_table)
            .into_iter()
            .flatten()
        {
            for section in sections {
                if let Some(table) = spec.get(section).and_then(toml::Value::as_table) {
                    tables.push((format!("target.{target}.{section}"), table.clone()));
                }
            }
        }
        for (section, table) in tables {
            for (key, spec) in &table {
                let inherited = spec.get("workspace").and_then(toml::Value::as_bool) == Some(true);
                let package = spec
                    .get("package")
                    .and_then(toml::Value::as_str)
                    .map(str::to_string)
                    .or_else(|| {
                        inherited
                            .then(|| workspace_packages.get(key).cloned())
                            .flatten()
                    })
                    .unwrap_or_else(|| key.to_string());
                let catalog_on_core =
                    package == "omnigraph-core" && name == Some("omnigraph-catalog");
                if SPLIT_CRATE_PACKAGES.contains(&package.as_str()) && !catalog_on_core {
                    violations.push(format!("{label}: [{section}] `{key}` depends on {package}"));
                }
            }
        }
    }
    violations
}

/// The workspace `Cargo.toml` and every member manifest, as `(label, text)`.
fn workspace_manifests() -> Vec<(String, String)> {
    let root = engine_src_root()
        .parent()
        .and_then(Path::parent)
        .and_then(Path::parent)
        .expect("the engine crate lives two levels below the workspace root")
        .to_path_buf();
    let read = |label: &str| {
        let path = root.join(label);
        let text = std::fs::read_to_string(&path)
            .unwrap_or_else(|error| panic!("failed to read {}: {error}", path.display()));
        (label.to_string(), text)
    };
    let workspace = read("Cargo.toml");
    let workspace_manifest = toml::from_str::<toml::Value>(&workspace.1)
        .expect("the workspace Cargo.toml parses as TOML");
    let members = workspace_manifest
        .get("workspace")
        .and_then(|workspace| workspace.get("members"))
        .and_then(toml::Value::as_array)
        .expect("the workspace Cargo.toml lists [workspace] members");
    let mut manifests = vec![workspace];
    for member in members.iter().filter_map(toml::Value::as_str) {
        let directories = match member.strip_suffix("/*") {
            Some(parent) => {
                let mut children = std::fs::read_dir(root.join(parent))
                    .unwrap_or_else(|error| panic!("failed to list {parent}: {error}"))
                    .flatten()
                    .filter(|entry| entry.path().join("Cargo.toml").is_file())
                    .map(|entry| format!("{parent}/{}", entry.file_name().to_string_lossy()))
                    .collect::<Vec<_>>();
                children.sort();
                children
            }
            None => vec![member.to_string()],
        };
        manifests.extend(
            directories
                .iter()
                .map(|directory| read(&format!("{directory}/Cargo.toml"))),
        );
    }
    assert!(
        manifests.len() > 3,
        "the member walk found no manifests: {manifests:?}"
    );
    manifests
}

#[test]
fn test_util_pin_refuses_production_enables() {
    let manifest = |label: &str, text: &str| (label.to_string(), text.to_string());
    let catalog = manifest(
        "catalog/Cargo.toml",
        "[package]\nname = \"omnigraph-catalog\"\n[features]\n\
         test-util = [\"omnigraph-core/test-util\"]\n\
         [dependencies]\nomnigraph-core = { path = \"../core\" }\n\
         [dev-dependencies]\nomnigraph-core = { path = \"../core\", features = [\"test-util\"] }\n",
    );
    assert_eq!(
        test_util_violations(std::slice::from_ref(&catalog)),
        Vec::<String>::new(),
        "a dev-dependency enable and a `test-util` feature forwarding to one are allowed"
    );
    let offender = manifest(
        "engine/Cargo.toml",
        "[package]\nname = \"engine\"\n[features]\n\
         helpers = [\"omnigraph-catalog/test-util\"]\n\
         maybe = [\"renamed?/test-util\"]\n\
         test-util = [\"omnigraph-core/test-util\"]\n\
         [dependencies]\nomnigraph-core = { path = \"../core\", features = [\"test-util\"] }\n\
         renamed = { package = \"omnigraph-catalog\", path = \"../catalog\", optional = true }\n\
         [build-dependencies]\nomnigraph-catalog = { path = \"../catalog\", features = [\"test-util\"] }\n\
         [target.'cfg(unix)'.dependencies]\nomnigraph-core = { path = \"../core\", features = [\"test-util\"] }\n",
    );
    let downstream = manifest(
        "server/Cargo.toml",
        "[package]\nname = \"server\"\n[dependencies]\nengine = { path = \"../engine\", features = [\"test-util\"] }\n",
    );
    assert_eq!(
        test_util_violations(&[catalog, offender, downstream]),
        [
            "engine/Cargo.toml: [dependencies] `omnigraph-core` enables test-util",
            "engine/Cargo.toml: [build-dependencies] `omnigraph-catalog` enables test-util",
            "engine/Cargo.toml: [target.cfg(unix).dependencies] `omnigraph-core` enables test-util",
            "engine/Cargo.toml: [features] `helpers` enables `omnigraph-catalog/test-util`",
            "engine/Cargo.toml: [features] `maybe` enables `renamed?/test-util`",
            "server/Cargo.toml: [dependencies] `engine` enables test-util",
        ],
        "a production dependency table (plain, build, per-target, renamed), a non-`test-util` \
         feature (plain or `?/`) and a crate whose own `test-util` forwards to a split crate \
         are all refused"
    );
}

/// Every production enable of a split crate's `test-util`, and of any crate whose
/// own `test-util` feature forwards to one, across `(label, Cargo.toml text)` pairs.
fn test_util_violations(manifests: &[(String, String)]) -> Vec<String> {
    let parsed = manifests
        .iter()
        .map(|(label, text)| {
            let value = toml::from_str::<toml::Value>(text)
                .unwrap_or_else(|error| panic!("{label} is not TOML: {error}"));
            (label.as_str(), value)
        })
        .collect::<Vec<_>>();
    let dependency_tables = |manifest: &toml::Value| {
        let mut tables = Vec::new();
        for section in ["dependencies", "build-dependencies", "dev-dependencies"] {
            if let Some(table) = manifest.get(section).and_then(toml::Value::as_table) {
                tables.push((
                    section.to_string(),
                    table.clone(),
                    section == "dev-dependencies",
                ));
            }
        }
        if let Some(table) = manifest
            .get("workspace")
            .and_then(|workspace| workspace.get("dependencies"))
            .and_then(toml::Value::as_table)
        {
            tables.push(("workspace.dependencies".to_string(), table.clone(), false));
        }
        for (target, spec) in manifest
            .get("target")
            .and_then(toml::Value::as_table)
            .into_iter()
            .flatten()
        {
            for section in ["dependencies", "build-dependencies", "dev-dependencies"] {
                if let Some(table) = spec.get(section).and_then(toml::Value::as_table) {
                    tables.push((
                        format!("target.{target}.{section}"),
                        table.clone(),
                        section == "dev-dependencies",
                    ));
                }
            }
        }
        tables
    };
    let workspace_packages = parsed
        .iter()
        .filter_map(|(_, manifest)| {
            manifest
                .get("workspace")?
                .get("dependencies")?
                .as_table()
                .cloned()
        })
        .flatten()
        .map(|(key, spec)| {
            let package = spec
                .get("package")
                .and_then(toml::Value::as_str)
                .unwrap_or(&key)
                .to_string();
            (key, package)
        })
        .collect::<BTreeMap<_, _>>();
    let package_of = |key: &str, spec: &toml::Value| {
        let inherited = spec.get("workspace").and_then(toml::Value::as_bool) == Some(true);
        spec.get("package")
            .and_then(toml::Value::as_str)
            .map(str::to_string)
            .or_else(|| {
                inherited
                    .then(|| workspace_packages.get(key).cloned())
                    .flatten()
            })
            .unwrap_or_else(|| key.to_string())
    };
    let reachable = |manifest: &toml::Value, feature: &str| {
        let table = manifest.get("features").and_then(toml::Value::as_table);
        let mut seen = BTreeSet::new();
        let mut pending = vec![feature.to_string()];
        let mut entries = BTreeSet::new();
        while let Some(name) = pending.pop() {
            if !seen.insert(name.clone()) {
                continue;
            }
            for entry in table
                .and_then(|table| table.get(&name))
                .and_then(toml::Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(toml::Value::as_str)
            {
                entries.insert(entry.to_string());
                if !entry.contains('/') && !entry.starts_with("dep:") {
                    pending.push(entry.to_string());
                }
            }
        }
        entries
    };
    let forwarded = |manifest: &toml::Value, entry: &str, crates: &BTreeSet<String>| {
        let Some((dependency, feature)) = entry.split_once('/') else {
            return false;
        };
        let dependency = dependency.trim_end_matches('?');
        feature == "test-util"
            && dependency_tables(manifest).iter().any(|(_, table, _)| {
                table
                    .get(dependency)
                    .is_some_and(|spec| crates.contains(&package_of(dependency, spec)))
            })
    };
    let package_name = |manifest: &toml::Value| {
        manifest
            .get("package")
            .and_then(|package| package.get("name"))
            .and_then(toml::Value::as_str)
            .map(str::to_string)
    };

    let mut crates = SPLIT_CRATE_PACKAGES
        .iter()
        .chain(TEST_UTIL_SEAM_PACKAGES)
        .map(|name| name.to_string())
        .collect::<BTreeSet<_>>();
    loop {
        let before = crates.len();
        for (_, manifest) in &parsed {
            let Some(name) = package_name(manifest) else {
                continue;
            };
            if reachable(manifest, "test-util")
                .iter()
                .any(|entry| forwarded(manifest, entry, &crates))
            {
                crates.insert(name);
            }
        }
        if crates.len() == before {
            break;
        }
    }

    let mut violations = Vec::new();
    for (label, manifest) in &parsed {
        for (section, table, dev) in dependency_tables(manifest) {
            for (key, spec) in &table {
                let enables = spec
                    .get("features")
                    .and_then(toml::Value::as_array)
                    .is_some_and(|features| {
                        features
                            .iter()
                            .any(|feature| feature.as_str() == Some("test-util"))
                    });
                let package = package_of(key, spec);
                if !dev && enables && crates.contains(&package) {
                    violations.push(format!("{label}: [{section}] `{key}` enables test-util"));
                }
            }
        }
        let own_test_util = package_name(manifest).is_some_and(|name| crates.contains(&name));
        let feature_names = manifest
            .get("features")
            .and_then(toml::Value::as_table)
            .into_iter()
            .flat_map(|table| table.keys())
            .filter(|feature| *feature != "test-util");
        for feature in feature_names {
            for entry in reachable(manifest, feature) {
                if (own_test_util && entry == "test-util") || forwarded(manifest, &entry, &crates) {
                    violations.push(format!("{label}: [features] `{feature}` enables `{entry}`"));
                }
            }
        }
    }
    violations
}

#[test]
fn test_util_pin_follows_local_features_and_inherited_aliases() {
    let manifest = |label: &str, text: &str| (label.to_string(), text.to_string());
    let root = manifest(
        "Cargo.toml",
        "[workspace]\nmembers = []\n[workspace.dependencies]\n\
         shared = { package = \"omnigraph-core\", path = \"crates/core\" }\n",
    );
    let core = manifest(
        "core/Cargo.toml",
        "[package]\nname = \"omnigraph-core\"\n[features]\n\
         default = [\"helpers\"]\nhelpers = [\"test-util\"]\ntest-util = []\n",
    );
    let tests_only = manifest(
        "gqt/Cargo.toml",
        "[package]\nname = \"gqt\"\n[dev-dependencies]\n\
         shared = { workspace = true, features = [\"test-util\"] }\n",
    );
    assert_eq!(
        test_util_violations(&[root.clone(), tests_only.clone()]),
        Vec::<String>::new(),
        "an inherited alias enabled from [dev-dependencies] is allowed"
    );
    let server = manifest(
        "server/Cargo.toml",
        "[package]\nname = \"server\"\n[features]\n\
         extra = [\"chain\"]\nchain = [\"shared/test-util\"]\n\
         [dependencies]\nshared = { workspace = true, features = [\"test-util\"] }\n",
    );
    assert_eq!(
        test_util_violations(&[root, core, tests_only, server]),
        [
            "core/Cargo.toml: [features] `default` enables `test-util`",
            "core/Cargo.toml: [features] `helpers` enables `test-util`",
            "server/Cargo.toml: [dependencies] `shared` enables test-util",
            "server/Cargo.toml: [features] `chain` enables `shared/test-util`",
            "server/Cargo.toml: [features] `extra` enables `shared/test-util`",
        ],
        "a default or other local feature reaching `test-util`, a production enable through a \
         `workspace = true` alias, and a forward reached through local features are all refused"
    );
}

const SPLIT_CRATE_PACKAGES: &[&str] = &["omnigraph-core", "omnigraph-catalog"];

/// Crates outside the split whose own `test-util` gates a test seam
/// (`omnigraph-cluster`: `read_serving_snapshot_with_display_root`).
const TEST_UTIL_SEAM_PACKAGES: &[&str] = &["omnigraph-cluster"];

#[test]
fn test_util_pin_covers_the_cluster_seam() {
    let manifest = |label: &str, text: &str| (label.to_string(), text.to_string());
    let cluster = manifest(
        "cluster/Cargo.toml",
        "[package]\nname = \"omnigraph-cluster\"\n[features]\ntest-util = []\n",
    );
    let tests_only = manifest(
        "server/Cargo.toml",
        "[package]\nname = \"omnigraph-server\"\n[dev-dependencies]\n\
         omnigraph-cluster = { path = \"../cluster\", features = [\"test-util\"] }\n",
    );
    assert_eq!(
        test_util_violations(&[cluster.clone(), tests_only]),
        Vec::<String>::new()
    );
    let production = manifest(
        "server/Cargo.toml",
        "[package]\nname = \"omnigraph-server\"\n[features]\n\
         helpers = [\"omnigraph-cluster/test-util\"]\n[dependencies]\n\
         omnigraph-cluster = { path = \"../cluster\", features = [\"test-util\"] }\n",
    );
    assert_eq!(
        test_util_violations(&[cluster, production]),
        [
            "server/Cargo.toml: [dependencies] `omnigraph-cluster` enables test-util",
            "server/Cargo.toml: [features] `helpers` enables `omnigraph-cluster/test-util`",
        ]
    );
}

#[test]
fn test_util_pin_rejects_regular_dependencies_from_test_harnesses() {
    let manifest = |label: &str, text: &str| (label.to_string(), text.to_string());
    let catalog = manifest(
        "catalog/Cargo.toml",
        "[package]\nname = \"omnigraph-catalog\"\n[features]\ntest-util = []\n",
    );
    let engine = manifest(
        "engine/Cargo.toml",
        "[package]\nname = \"omnigraph-engine\"\n[features]\n\
         test-util = [\"omnigraph-catalog/test-util\"]\n\
         [dependencies]\nomnigraph-catalog = { path = \"../catalog\" }\n",
    );
    let gqt = manifest(
        "gqt/Cargo.toml",
        "[package]\nname = \"omnigraph-gqt\"\n[dependencies]\n\
         omnigraph = { package = \"omnigraph-engine\", path = \"../engine\", features = [\"test-util\"] }\n",
    );
    assert_eq!(
        test_util_violations(&[catalog, engine, gqt]),
        ["gqt/Cargo.toml: [dependencies] `omnigraph` enables test-util"],
        "a test harness cannot enable a split crate's test-util via a regular dependency"
    );
}

const FIRST_PUBLISHER: &str = "GraphNamespacePublisher";

/// The functions outside test-gated code that call the first publisher's one
/// constructor: the select place, and the two that hand back a publisher of
/// `main`.
const FIRST_PUBLISHER_CONSTRUCTOR_CALLERS: &[&str] = &[
    "omnigraph-catalog/lib.rs: ManifestCoordinator::default_batch_publisher",
    "omnigraph-catalog/publisher.rs: GraphNamespacePublisher::main_sibling",
    "omnigraph-catalog/publisher.rs: ManifestBatchPublisher::main_publisher",
];

/// The functions outside test-gated code that hold a struct literal of the
/// first publisher.
const FIRST_PUBLISHER_LITERAL_HOLDERS: &[&str] = &[
    "omnigraph-catalog/publisher.rs: GraphNamespacePublisher::bound_to_admission",
    "omnigraph-catalog/publisher.rs: GraphNamespacePublisher::main_sibling",
    "omnigraph-catalog/publisher.rs: GraphNamespacePublisher::new_with_session",
];

/// Where a file builds the first publisher outside test-gated code: who
/// declares a function of the constructor's name, who calls one, and who
/// holds a struct literal of the type, `Self` read inside its `impl` blocks.
#[derive(Default)]
struct FirstPublisherBuilds {
    label: String,
    owner: Option<String>,
    function: Option<String>,
    constructors: BTreeSet<String>,
    constructor_callers: BTreeSet<String>,
    literal_holders: BTreeSet<String>,
}

impl FirstPublisherBuilds {
    fn site(&self) -> String {
        let function = self.function.as_deref().unwrap_or("<no function>");
        match &self.owner {
            Some(owner) => format!("{}: {owner}::{function}", self.label),
            None => format!("{}: {function}", self.label),
        }
    }

    fn in_owner(
        &mut self,
        attributes: &[Attribute],
        owner: Option<String>,
        body: impl FnOnce(&mut Self),
    ) {
        if cfg_requires_test(attributes) {
            return;
        }
        let outer = std::mem::replace(&mut self.owner, owner);
        body(self);
        self.owner = outer;
    }

    fn in_function(
        &mut self,
        attributes: &[Attribute],
        name: &syn::Ident,
        body: impl FnOnce(&mut Self),
    ) {
        if cfg_requires_test(attributes) {
            return;
        }
        let outer = self.function.replace(name.to_string());
        if name == "new_with_session" {
            self.constructors.insert(self.site());
        }
        body(self);
        self.function = outer;
    }
}

impl<'ast> Visit<'ast> for FirstPublisherBuilds {
    fn visit_item_mod(&mut self, node: &'ast syn::ItemMod) {
        if !cfg_requires_test(&node.attrs) {
            visit::visit_item_mod(self, node);
        }
    }

    fn visit_item_impl(&mut self, node: &'ast syn::ItemImpl) {
        let owner = type_final_ident(&node.self_ty).map(ToString::to_string);
        self.in_owner(&node.attrs, owner, |builds| {
            visit::visit_item_impl(builds, node)
        });
    }

    fn visit_item_trait(&mut self, node: &'ast syn::ItemTrait) {
        self.in_owner(&node.attrs, Some(node.ident.to_string()), |builds| {
            visit::visit_item_trait(builds, node)
        });
    }

    fn visit_item_fn(&mut self, node: &'ast syn::ItemFn) {
        self.in_function(&node.attrs, &node.sig.ident, |builds| {
            visit::visit_item_fn(builds, node)
        });
    }

    fn visit_impl_item_fn(&mut self, node: &'ast syn::ImplItemFn) {
        self.in_function(&node.attrs, &node.sig.ident, |builds| {
            visit::visit_impl_item_fn(builds, node)
        });
    }

    fn visit_trait_item_fn(&mut self, node: &'ast syn::TraitItemFn) {
        self.in_function(&node.attrs, &node.sig.ident, |builds| {
            visit::visit_trait_item_fn(builds, node)
        });
    }

    fn visit_expr_path(&mut self, node: &'ast syn::ExprPath) {
        let constructor = node
            .path
            .segments
            .last()
            .is_some_and(|segment| segment.ident == "new_with_session");
        if constructor {
            self.constructor_callers.insert(self.site());
        }
        visit::visit_expr_path(self, node);
    }

    fn visit_expr_struct(&mut self, node: &'ast syn::ExprStruct) {
        let first = node.path.segments.last().is_some_and(|segment| {
            segment.ident == FIRST_PUBLISHER
                || (segment.ident == "Self" && self.owner.as_deref() == Some(FIRST_PUBLISHER))
        });
        if first {
            self.literal_holders.insert(self.site());
        }
        visit::visit_expr_struct(self, node);
    }
}

#[test]
fn the_first_publisher_is_built_in_its_registered_functions_alone() {
    let src = engine_src_root();
    let mut builds = FirstPublisherBuilds::default();
    for (relative, file) in labeled_scan_files(&src, true) {
        if !relative.starts_with("omnigraph-catalog/") {
            continue;
        }
        let contents = std::fs::read_to_string(&file)
            .unwrap_or_else(|error| panic!("failed to read {}: {error}", file.display()));
        builds.label = relative.clone();
        builds.visit_file(&parse_rust_source(&contents, &relative));
    }
    let listed = |sites: &[&str]| {
        sites
            .iter()
            .map(|site| site.to_string())
            .collect::<BTreeSet<_>>()
    };
    assert_eq!(
        builds.constructors,
        listed(&["omnigraph-catalog/publisher.rs: GraphNamespacePublisher::new_with_session"]),
        "the pin reads a call by the constructor's name, so one function of the catalog crate bears it"
    );
    assert_eq!(
        builds.constructor_callers,
        listed(FIRST_PUBLISHER_CONSTRUCTOR_CALLERS),
        "a coordinator gets its publisher at the select place: a new function that calls the \
         first publisher's constructor is a second place that chooses"
    );
    assert_eq!(
        builds.literal_holders,
        listed(FIRST_PUBLISHER_LITERAL_HOLDERS),
        "a struct literal of the first publisher builds one past its constructor"
    );
}

#[test]
fn first_publisher_pin_reads_self_and_skips_test_gated_code() {
    let source = r#"
        struct GraphNamespacePublisher { a: u8 }
        struct Other { a: u8 }
        impl GraphNamespacePublisher {
            fn new_with_session() -> Self { Self { a: 0 } }
            #[cfg(any(test, feature = "test-util"))]
            fn new() -> Self { Self::new_with_session() }
            #[cfg(test)]
            fn new_holding() -> Self { Self { a: 1 } }
            fn sibling(&self) -> Self { Self { ..Self::new_with_session() } }
        }
        impl Other {
            fn make() -> Self { Self { a: 2 } }
            fn first() -> GraphNamespacePublisher { <GraphNamespacePublisher>::new_with_session() }
        }
        trait Publisher {
            fn main() -> GraphNamespacePublisher { GraphNamespacePublisher::new_with_session() }
        }
        fn free() -> GraphNamespacePublisher { GraphNamespacePublisher { a: 3 } }
        #[cfg(test)]
        mod tests {
            fn fake() -> super::GraphNamespacePublisher { super::GraphNamespacePublisher { a: 4 } }
        }
    "#;
    let mut builds = FirstPublisherBuilds {
        label: "fixture.rs".to_string(),
        ..FirstPublisherBuilds::default()
    };
    builds.visit_file(&parse_rust_source(source, "fixture.rs"));
    let found = |sites: &BTreeSet<String>| sites.iter().cloned().collect::<Vec<_>>();
    assert_eq!(
        found(&builds.constructors),
        ["fixture.rs: GraphNamespacePublisher::new_with_session"]
    );
    assert_eq!(
        found(&builds.constructor_callers),
        [
            "fixture.rs: GraphNamespacePublisher::sibling",
            "fixture.rs: Other::first",
            "fixture.rs: Publisher::main",
        ],
        "a call is read by the constructor's name, through `Self` and a qualified path alike"
    );
    assert_eq!(
        found(&builds.literal_holders),
        [
            "fixture.rs: GraphNamespacePublisher::new_with_session",
            "fixture.rs: GraphNamespacePublisher::sibling",
            "fixture.rs: free",
        ],
        "`Self` is the first publisher inside its own `impl` blocks alone"
    );
}

/// The features that install a seam's value or arm one: a build with any of
/// them on is a harness build.
const HARNESS_FEATURES: &[&str] = &["dst", "failpoints", "decide", "install"];

/// The packages that turn a harness feature on through a regular dependency
/// or a default feature, directly or through one another: both unpublished
/// test crates.
const REGULAR_HARNESS_ENABLERS: &[&str] = &["omnigraph-dst", "omnigraph-gqt"];

/// The packages a release archive is built from: the `-p` arguments of the
/// release workflow's `cargo build --release` step.
fn release_packages() -> Vec<String> {
    let workflow = engine_src_root()
        .parent()
        .and_then(Path::parent)
        .and_then(Path::parent)
        .expect("the engine crate lives two levels below the workspace root")
        .join(".github/workflows/build-release-archives.yml");
    let text = std::fs::read_to_string(&workflow)
        .unwrap_or_else(|error| panic!("failed to read {}: {error}", workflow.display()));
    let packages = text
        .lines()
        .filter(|line| line.contains("cargo build --release"))
        .flat_map(|line| {
            let words = line.split_whitespace().collect::<Vec<_>>();
            words
                .windows(2)
                .filter(|pair| pair[0] == "-p")
                .map(|pair| pair[1].to_string())
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert!(
        !packages.is_empty(),
        "{} builds no package with `cargo build --release -p`",
        workflow.display()
    );
    packages
}

/// Every way `(label, Cargo.toml text)` pairs let a harness feature into a
/// regular build: an enabler `REGULAR_HARNESS_ENABLERS` does not name, a named
/// one that enables nothing, and a release package that reaches an enabler.
fn harness_feature_violations(
    manifests: &[(String, String)],
    release_packages: &[String],
) -> Vec<String> {
    let parsed = manifests
        .iter()
        .map(|(label, text)| {
            let value = toml::from_str::<toml::Value>(text)
                .unwrap_or_else(|error| panic!("{label} is not TOML: {error}"));
            (label.as_str(), value)
        })
        .collect::<Vec<_>>();
    let package_name = |manifest: &toml::Value| {
        manifest
            .get("package")
            .and_then(|package| package.get("name"))
            .and_then(toml::Value::as_str)
            .map(str::to_string)
    };
    let members = parsed
        .iter()
        .filter_map(|(_, manifest)| package_name(manifest))
        .collect::<BTreeSet<_>>();
    let workspace_packages = parsed
        .iter()
        .filter_map(|(_, manifest)| {
            manifest
                .get("workspace")?
                .get("dependencies")?
                .as_table()
                .cloned()
        })
        .flatten()
        .map(|(key, spec)| {
            let package = spec
                .get("package")
                .and_then(toml::Value::as_str)
                .unwrap_or(&key)
                .to_string();
            (key, package)
        })
        .collect::<BTreeMap<_, _>>();
    let package_of = |key: &str, spec: &toml::Value| {
        let inherited = spec.get("workspace").and_then(toml::Value::as_bool) == Some(true);
        spec.get("package")
            .and_then(toml::Value::as_str)
            .map(str::to_string)
            .or_else(|| {
                inherited
                    .then(|| workspace_packages.get(key).cloned())
                    .flatten()
            })
            .unwrap_or_else(|| key.to_string())
    };
    let regular_tables = |manifest: &toml::Value| {
        let sections = ["dependencies", "build-dependencies"];
        let mut tables = Vec::new();
        for section in sections {
            if let Some(table) = manifest.get(section).and_then(toml::Value::as_table) {
                tables.push((section.to_string(), table.clone()));
            }
        }
        if let Some(table) = manifest
            .get("workspace")
            .and_then(|workspace| workspace.get("dependencies"))
            .and_then(toml::Value::as_table)
        {
            tables.push(("workspace.dependencies".to_string(), table.clone()));
        }
        for (target, spec) in manifest
            .get("target")
            .and_then(toml::Value::as_table)
            .into_iter()
            .flatten()
        {
            for section in sections {
                if let Some(table) = spec.get(section).and_then(toml::Value::as_table) {
                    tables.push((format!("target.{target}.{section}"), table.clone()));
                }
            }
        }
        tables
    };
    let default_entries = |manifest: &toml::Value| {
        let table = manifest.get("features").and_then(toml::Value::as_table);
        let mut seen = BTreeSet::new();
        let mut pending = vec!["default".to_string()];
        let mut entries = BTreeSet::new();
        while let Some(name) = pending.pop() {
            if !seen.insert(name.clone()) {
                continue;
            }
            for entry in table
                .and_then(|table| table.get(&name))
                .and_then(toml::Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(toml::Value::as_str)
            {
                entries.insert(entry.to_string());
                if !entry.contains('/') && !entry.starts_with("dep:") {
                    pending.push(entry.to_string());
                }
            }
        }
        entries
    };

    let mut violations = Vec::new();
    let mut enables = BTreeMap::<String, Vec<String>>::new();
    let mut regular_dependencies = BTreeMap::<String, BTreeSet<String>>::new();
    for (label, manifest) in &parsed {
        let mut found = Vec::new();
        let mut dependencies = BTreeSet::new();
        for (section, table) in regular_tables(manifest) {
            for (key, spec) in &table {
                let package = package_of(key, spec);
                if !members.contains(&package) {
                    continue;
                }
                dependencies.insert(package);
                for feature in spec
                    .get("features")
                    .and_then(toml::Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(toml::Value::as_str)
                    .filter(|feature| HARNESS_FEATURES.contains(feature))
                {
                    found.push(format!("{label}: [{section}] `{key}` enables `{feature}`"));
                }
            }
        }
        for entry in default_entries(manifest) {
            let feature = entry.rsplit('/').next().unwrap_or(&entry);
            if HARNESS_FEATURES.contains(&feature) {
                found.push(format!("{label}: [features] `default` enables `{entry}`"));
            }
        }
        match package_name(manifest) {
            Some(name) => {
                regular_dependencies.insert(name.clone(), dependencies);
                if !found.is_empty() {
                    enables.insert(name, found);
                }
            }
            None => violations.extend(found),
        }
    }

    let mut enablers = enables.keys().cloned().collect::<BTreeSet<_>>();
    loop {
        let before = enablers.len();
        for (name, dependencies) in &regular_dependencies {
            if dependencies
                .iter()
                .any(|package| enablers.contains(package))
            {
                enablers.insert(name.clone());
            }
        }
        if enablers.len() == before {
            break;
        }
    }
    for name in &enablers {
        if REGULAR_HARNESS_ENABLERS.contains(&name.as_str()) {
            continue;
        }
        match enables.get(name) {
            Some(found) => violations.extend(found.iter().cloned()),
            None => violations.push(format!(
                "`{name}` reaches a harness enabler through its regular dependencies"
            )),
        }
    }
    for name in REGULAR_HARNESS_ENABLERS {
        if !enablers.contains(*name) {
            violations.push(format!(
                "`{name}` is exempt and turns no harness feature on"
            ));
        }
    }
    for package in release_packages {
        if !members.contains(package) {
            violations.push(format!(
                "release package `{package}` is not a workspace member"
            ));
        }
        let mut closure = BTreeSet::new();
        let mut pending = vec![package.clone()];
        while let Some(next) = pending.pop() {
            if closure.insert(next.clone()) {
                pending.extend(
                    regular_dependencies
                        .get(&next)
                        .into_iter()
                        .flatten()
                        .cloned(),
                );
            }
        }
        for enabler in closure.intersection(&enablers) {
            violations.push(format!(
                "release package `{package}` reaches the harness enabler `{enabler}`"
            ));
        }
    }
    violations
}

/// A release archive holds no seam installer: only a build with `dst` on both
/// installs and consults the publisher seam, and no release package's regular
/// dependency closure turns `dst`, `failpoints`, `decide` or `install` on.
#[test]
fn harness_features_stay_out_of_the_release_archives() {
    let violations = harness_feature_violations(&workspace_manifests(), &release_packages());
    assert!(
        violations.is_empty(),
        "a regular dependency or a default feature turns a harness feature on outside the two \
         exempt test crates (`REGULAR_HARNESS_ENABLERS`), or a release package reaches one:\n  {}",
        violations.join("\n  ")
    );
}

#[test]
fn harness_pin_refuses_an_unnamed_enabler_and_a_release_route() {
    let manifest = |label: &str, text: &str| (label.to_string(), text.to_string());
    let engine = manifest(
        "engine/Cargo.toml",
        "[package]\nname = \"omnigraph-engine\"\n[features]\ndst = []\nfailpoints = []\n",
    );
    let dst = manifest(
        "dst/Cargo.toml",
        "[package]\nname = \"omnigraph-dst\"\n[features]\ndefault = [\"failpoints\"]\n\
         failpoints = [\"omnigraph-engine/failpoints\"]\n[dependencies]\n\
         omnigraph-engine = { path = \"../engine\", features = [\"dst\"] }\n",
    );
    let gqt = manifest(
        "gqt/Cargo.toml",
        "[package]\nname = \"omnigraph-gqt\"\n[dependencies]\n\
         omnigraph-dst = { path = \"../dst\" }\n",
    );
    let server = manifest(
        "server/Cargo.toml",
        "[package]\nname = \"omnigraph-server\"\n[dependencies]\n\
         omnigraph-engine = { path = \"../engine\" }\n[dev-dependencies]\n\
         omnigraph-gqt = { path = \"../gqt\" }\n\
         omnigraph = { package = \"omnigraph-engine\", path = \"../engine\", features = [\"failpoints\"] }\n",
    );
    let release = ["omnigraph-server".to_string(), "omnigraph-cli".to_string()];
    assert_eq!(
        harness_feature_violations(
            &[engine.clone(), dst.clone(), gqt.clone(), server],
            &release[..1]
        ),
        Vec::<String>::new(),
        "the two test crates enable, and a release package may reach them from \
         [dev-dependencies]"
    );
    assert_eq!(
        harness_feature_violations(&[engine.clone(), dst.clone()], &[]),
        ["`omnigraph-gqt` is exempt and turns no harness feature on"],
        "an exemption that enables nothing is stale"
    );
    let leaking_server = manifest(
        "server/Cargo.toml",
        "[package]\nname = \"omnigraph-server\"\n[features]\ndefault = [\"chaos\"]\n\
         chaos = [\"omnigraph-engine/failpoints\"]\n[dependencies]\n\
         omnigraph-engine = { path = \"../engine\" }\n",
    );
    let cli = manifest(
        "cli/Cargo.toml",
        "[package]\nname = \"omnigraph-cli\"\n[dependencies]\n\
         omnigraph-gqt = { path = \"../gqt\" }\n",
    );
    let bench = manifest(
        "bench/Cargo.toml",
        "[package]\nname = \"bench\"\n[build-dependencies]\n\
         omnigraph-engine = { path = \"../engine\", features = [\"dst\"] }\n",
    );
    assert_eq!(
        harness_feature_violations(&[engine, dst, gqt, leaking_server, cli, bench], &release),
        [
            "bench/Cargo.toml: [build-dependencies] `omnigraph-engine` enables `dst`",
            "`omnigraph-cli` reaches a harness enabler through its regular dependencies",
            "server/Cargo.toml: [features] `default` enables `omnigraph-engine/failpoints`",
            "release package `omnigraph-server` reaches the harness enabler `omnigraph-server`",
            "release package `omnigraph-cli` reaches the harness enabler `omnigraph-cli`",
            "release package `omnigraph-cli` reaches the harness enabler `omnigraph-dst`",
            "release package `omnigraph-cli` reaches the harness enabler `omnigraph-gqt`",
        ],
        "an enabler outside the exemptions is refused by its entry, and a release package that \
         reaches any enabler is refused, the exempt ones included"
    );
}

/// A module of the catalog crate that every other walked file reaches through
/// `sites` alone: each names it that many times, in a `mod` item, a `use`
/// tree, a path or a macro's tokens, and no other file names it.
struct ModuleSites {
    module: &'static str,
    home: &'static str,
    sites: &'static [(&'static str, usize)],
}

/// The modules a second catalog implementation is built in or reached through:
/// the publisher seam, the format's module, the graph log (never named by a
/// file of the first publisher) and the reader seam; the engine re-exports them.
const SECOND_MODULES: &[ModuleSites] = &[
    ModuleSites {
        module: "catalog_format",
        home: "omnigraph-catalog/catalog_format.rs",
        sites: &[
            ("catalog_format.rs", 1),
            ("lib.rs", 1),
            ("omnigraph-catalog/graph.rs", 2),
            ("omnigraph-catalog/graph_log/publisher.rs", 16),
            ("omnigraph-catalog/lib.rs", 2),
            ("omnigraph-catalog/reader_seam.rs", 2),
            ("omnigraph-catalog/state.rs", 2),
        ],
    },
    ModuleSites {
        module: "publisher_seam",
        home: "omnigraph-catalog/publisher_seam.rs",
        sites: &[
            ("lib.rs", 1),
            ("omnigraph-catalog/lib.rs", 2),
            ("publisher_seam.rs", 1),
        ],
    },
    ModuleSites {
        module: "graph_log",
        home: "omnigraph-catalog/graph_log.rs",
        sites: &[
            ("graph_log.rs", 1),
            ("lib.rs", 1),
            ("omnigraph-catalog/graph.rs", 1),
            ("omnigraph-catalog/lib.rs", 2),
            ("omnigraph-catalog/reader_seam.rs", 1),
        ],
    },
    ModuleSites {
        module: "reader_seam",
        home: "omnigraph-catalog/reader_seam.rs",
        sites: &[
            ("lib.rs", 1),
            ("omnigraph-catalog/branch_detail.rs", 3),
            ("omnigraph-catalog/cleanup_release.rs", 1),
            ("omnigraph-catalog/commit_graph.rs", 1),
            ("omnigraph-catalog/graph.rs", 2),
            ("omnigraph-catalog/graph_log/reader.rs", 1),
            ("omnigraph-catalog/lib.rs", 20),
            ("omnigraph-catalog/retention.rs", 4),
            ("omnigraph-catalog/schema_publication.rs", 2),
            ("omnigraph-catalog/state.rs", 3),
            ("omnigraph-catalog/tests.rs", 1),
            ("omnigraph-catalog/unattached.rs", 2),
            ("omnigraph-catalog/unpublished.rs", 3),
            ("reader_seam.rs", 1),
        ],
    },
];

/// Every second implementation of the publisher trait, by file and type: none,
/// since the graph log commits through the first writer's `CommitPoint`; the
/// registry stays for the next implementation and for a harness forwarder.
const SECOND_PUBLISHER_IMPLS: &[(&str, &str)] = &[];

/// Every implementation of the commit point the first writer's loop commits
/// through, by file and type: the chain's own and the graph log's.
const COMMIT_POINT_IMPLS: &[(&str, &str)] = &[
    ("omnigraph-catalog/chain_commit.rs", "ChainCommit"),
    ("omnigraph-catalog/graph_log/publisher.rs", "GraphLogCommit"),
];

/// Every second implementation of the reader trait, by file and type.
const SECOND_READER_IMPLS: &[(&str, &str)] = &[
    ("omnigraph-catalog/graph_log/reader.rs", "LogReader"),
    ("omnigraph-catalog/reader_seam.rs", "ForwardingReader"),
];

/// The row readers. Outside tests only the files of `ROW_READER_MENTIONS` name
/// one; every other file reads a served version's rows through the reader
/// seam's chooser.
const ROW_READERS: &[&str] = &[
    "read_manifest_rows",
    "read_manifest_rows_and_batch",
    "read_manifest_rows_projected",
    "read_manifest_rows_with_contract",
    "read_manifest_rows_with_contract_and_batch",
    "read_schema_contract_row",
    "read_cold_registry",
];
const FIRST_READER_FILE: &str = "omnigraph-catalog/state.rs";

/// How often each file that names a row reader does, tests aside: the first
/// writer's three, whose reads are steps of a publication, the log's store,
/// which reads the version a pointer names, and the first reader's.
const ROW_READER_MENTIONS: &[(&str, usize)] = &[
    ("omnigraph-catalog/chain_commit.rs", 2),
    ("omnigraph-catalog/commit.rs", 1),
    ("omnigraph-catalog/graph_log/log.rs", 1),
    ("omnigraph-catalog/publisher.rs", 5),
    (FIRST_READER_FILE, 13),
];

/// The scans under the row readers, private to the first reader's file, with
/// Lance's own `scan`, and how often that file names one: each definition and
/// each reader or scan built on one.
const SCANS_UNDER_THE_ROW_READERS: &[&str] = &[
    "scan_manifest_rows",
    "scan_rows_and_batches",
    "hot_scanner",
    "scan",
];
const SCAN_MENTIONS_IN_THE_FIRST_READER: usize = 12;

/// How often `ast` names each of `names` outside test-only items. A macro's
/// arguments are read as expressions when they parse as a list of them and as
/// words otherwise, so a name inside a macro is never missed.
fn mentions(ast: &syn::File, names: &[&str]) -> BTreeMap<String, usize> {
    struct Mentions<'n> {
        names: &'n [&'n str],
        found: BTreeMap<String, usize>,
    }
    impl Mentions<'_> {
        fn record(&mut self, word: &str) {
            if self.names.contains(&word) {
                *self.found.entry(word.to_string()).or_default() += 1;
            }
        }
    }
    impl<'ast> Visit<'ast> for Mentions<'_> {
        fn visit_ident(&mut self, identifier: &'ast syn::Ident) {
            self.record(&identifier.to_string());
        }

        fn visit_item_mod(&mut self, node: &'ast syn::ItemMod) {
            if !cfg_requires_test(&node.attrs) {
                visit::visit_item_mod(self, node);
            }
        }

        fn visit_item_fn(&mut self, node: &'ast syn::ItemFn) {
            if !cfg_requires_test(&node.attrs) {
                visit::visit_item_fn(self, node);
            }
        }

        fn visit_item_impl(&mut self, node: &'ast syn::ItemImpl) {
            if !cfg_requires_test(&node.attrs) {
                visit::visit_item_impl(self, node);
            }
        }

        fn visit_impl_item_fn(&mut self, node: &'ast syn::ImplItemFn) {
            if !cfg_requires_test(&node.attrs) {
                visit::visit_impl_item_fn(self, node);
            }
        }

        fn visit_item_use(&mut self, node: &'ast syn::ItemUse) {
            if !cfg_requires_test(&node.attrs) {
                visit::visit_item_use(self, node);
            }
        }

        fn visit_item_macro(&mut self, node: &'ast syn::ItemMacro) {
            if !cfg_requires_test(&node.attrs) {
                visit::visit_item_macro(self, node);
            }
        }

        fn visit_macro(&mut self, node: &'ast syn::Macro) {
            match Punctuated::<Expr, Token![,]>::parse_terminated.parse2(node.tokens.clone()) {
                Ok(arguments) => arguments
                    .iter()
                    .for_each(|argument| self.visit_expr(argument)),
                Err(_) => node
                    .tokens
                    .to_string()
                    .split(|c: char| !(c.is_alphanumeric() || c == '_'))
                    .for_each(|word| self.record(word)),
            }
        }
    }
    let mut walk = Mentions {
        names,
        found: BTreeMap::new(),
    };
    walk.visit_file(ast);
    walk.found
}

#[test]
fn a_catalog_read_outside_the_first_reader_passes_the_reader_seam() {
    let src = engine_src_root();
    let mut readers = BTreeMap::new();
    let mut scans = BTreeMap::new();
    for (relative, file) in labeled_scan_files(&src, true) {
        let contents = std::fs::read_to_string(&file)
            .unwrap_or_else(|error| panic!("failed to read {}: {error}", file.display()));
        let ast = parse_rust_source(&contents, &relative);
        if relative == FIRST_READER_FILE {
            scans = mentions(&ast, SCANS_UNDER_THE_ROW_READERS);
        }
        let named = mentions(&ast, ROW_READERS);
        if !named.is_empty() {
            readers.insert(relative, named);
        }
    }
    let per_file = readers
        .iter()
        .map(|(file, named)| (file.as_str(), named.values().sum::<usize>()))
        .collect::<BTreeMap<_, _>>();
    assert_eq!(
        per_file,
        ROW_READER_MENTIONS
            .iter()
            .copied()
            .collect::<BTreeMap<_, _>>(),
        "a read of catalog rows goes through `reader_seam::reader`: outside tests only the \
         first reader's file, the first writer's three and the log's store name a row reader, \
         each as often as registered; found by file and reader:\n{readers:#?}"
    );
    assert_eq!(
        scans.values().sum::<usize>(),
        SCAN_MENTIONS_IN_THE_FIRST_READER,
        "the first reader's file names a scan where it defines one and where a row reader or a \
         scan is built on one; a helper of that file that reads rows asks \
         `reader_seam::chain`:\n{scans:#?}"
    );
}

#[test]
fn the_reader_rule_counts_a_name_in_code_and_not_in_text_or_tests() {
    let source = r#"
        use crate::state::read_manifest_rows;
        fn as_a_value() {
            let read = read_manifest_rows;
            let _ = futures::join!(read_cold_registry(a, b));
        }
        fn as_text() {
            let _ = "read_manifest_rows(";
            /* read_manifest_rows( */
        }
        #[cfg(test)]
        mod tests {
            fn on_a_fixture() {
                read_manifest_rows();
            }
        }
    "#;
    assert_eq!(
        mentions(&parse_rust_source(source, "fixture"), ROW_READERS),
        BTreeMap::from([
            ("read_cold_registry".to_string(), 1),
            ("read_manifest_rows".to_string(), 2),
        ])
    );
}

/// The first publisher's files: `publisher.rs`, `commit.rs`, the chain's
/// commit point and the modules only those use.
const FIRST_PUBLISHER_FILES: &[&str] = &[
    "omnigraph-catalog/chain_commit.rs",
    "omnigraph-catalog/commit.rs",
    "omnigraph-catalog/publisher.rs",
];

/// How often `ast` spells the identifier `expected`. A macro's tokens are
/// read as text, so a word of a string literal inside one counts.
fn identifier_count(ast: &syn::File, expected: &str) -> usize {
    struct Count<'a> {
        expected: &'a str,
        found: usize,
    }
    impl<'ast> Visit<'ast> for Count<'_> {
        fn visit_ident(&mut self, identifier: &'ast syn::Ident) {
            if identifier == self.expected {
                self.found += 1;
            }
        }

        fn visit_macro(&mut self, node: &'ast syn::Macro) {
            self.found += node
                .tokens
                .to_string()
                .split(|c: char| !(c.is_alphanumeric() || c == '_'))
                .filter(|word| *word == self.expected)
                .count();
            visit::visit_macro(self, node);
        }
    }
    let mut count = Count { expected, found: 0 };
    count.visit_file(ast);
    count.found
}

#[test]
fn a_second_module_is_named_at_its_registered_sites_alone() {
    let src = engine_src_root();
    for registered in SECOND_MODULES {
        let mut observed = BTreeMap::new();
        for (relative, file) in labeled_scan_files(&src, false) {
            if relative == registered.home {
                continue;
            }
            let contents = std::fs::read_to_string(&file)
                .unwrap_or_else(|error| panic!("failed to read {}: {error}", file.display()));
            let named =
                identifier_count(&parse_rust_source(&contents, &relative), registered.module);
            if named > 0 {
                observed.insert(relative, named);
            }
        }
        let sites = registered
            .sites
            .iter()
            .map(|(file, count)| (file.to_string(), *count))
            .collect::<BTreeMap<_, _>>();
        assert_eq!(
            observed, sites,
            "`{}` lives in {} and is named at its registered sites alone",
            registered.module, registered.home
        );
        let first = registered
            .sites
            .iter()
            .map(|(file, _)| *file)
            .chain([registered.home])
            .filter(|file| FIRST_PUBLISHER_FILES.contains(file))
            .collect::<Vec<_>>();
        assert!(
            first.is_empty(),
            "no file of the first publisher holds or names `{}`: {first:?}",
            registered.module
        );
    }
}

/// Every `impl` block of `items`, those of inline modules included.
fn impl_blocks(items: &[Item]) -> Vec<&syn::ItemImpl> {
    items
        .iter()
        .flat_map(|item| match item {
            Item::Impl(implementation) => vec![implementation],
            Item::Mod(module) => module
                .content
                .as_ref()
                .map(|(_, content)| impl_blocks(content))
                .unwrap_or_default(),
            _ => Vec::new(),
        })
        .collect()
}

#[test]
fn a_second_publisher_names_every_method_of_the_publisher_trait() {
    every_method_named(
        "omnigraph-catalog/publisher.rs",
        "ManifestBatchPublisher",
        SECOND_PUBLISHER_IMPLS,
    );
}

#[test]
fn a_second_reader_names_every_method_of_the_reader_trait() {
    every_method_named(
        "omnigraph-catalog/reader_seam.rs",
        "ManifestRowsReader",
        SECOND_READER_IMPLS,
    );
}

/// The handles the catalog hands the engine for a graph's manifest: structs
/// of the catalog crate, whose every file is read for what they hand out.
const MANIFEST_HANDLE_TYPES: &[&str] = &["CapturedManifestProbe", "PinnedGraphManifest"];
const MANIFEST_HANDLE_CRATE: &str = "omnigraph-catalog/";

/// Whether `node`, visited by `visit`, names the identifier `expected`.
fn names_identifier(expected: &str, visit: impl FnOnce(&mut dyn FnMut(&syn::Ident))) -> bool {
    let mut found = false;
    visit(&mut |identifier| {
        if identifier == expected {
            found = true;
        }
    });
    found
}

/// A visitor that hands every identifier it meets to its closure.
struct Identifiers<'a>(&'a mut dyn FnMut(&syn::Ident));

impl<'ast> Visit<'ast> for Identifiers<'_> {
    fn visit_ident(&mut self, identifier: &'ast syn::Ident) {
        (self.0)(identifier);
    }
}

fn type_names(ty: &Type, expected: &str) -> bool {
    names_identifier(expected, |on_ident| Identifiers(on_ident).visit_type(ty))
}

fn signature_names(signature: &syn::Signature, expected: &str) -> bool {
    names_identifier(expected, |on_ident| {
        Identifiers(on_ident).visit_signature(signature)
    })
}

fn path_names(path: &syn::Path, expected: &str) -> bool {
    names_identifier(expected, |on_ident| Identifiers(on_ident).visit_path(path))
}

/// Whether a trait impl carries `expected` where a caller reaches it through
/// the trait: the trait's path, the type, an associated type, a signature.
fn trait_impl_surface_names(implementation: &syn::ItemImpl, expected: &str) -> bool {
    implementation
        .trait_
        .as_ref()
        .is_some_and(|(_, path, _)| path_names(path, expected))
        || type_names(&implementation.self_ty, expected)
        || implementation.items.iter().any(|item| match item {
            syn::ImplItem::Type(associated) => type_names(&associated.ty, expected),
            syn::ImplItem::Fn(function) => signature_names(&function.sig, expected),
            _ => false,
        })
}

/// What `files` call `Dataset`: the name, every `use … as` rename of a name
/// already in the set and every type alias whose target names one.
fn dataset_names(files: &[(String, syn::File)]) -> BTreeSet<String> {
    struct Aliases<'n> {
        known: &'n BTreeSet<String>,
        found: BTreeSet<String>,
    }
    impl<'ast> Visit<'ast> for Aliases<'_> {
        fn visit_use_rename(&mut self, node: &'ast syn::UseRename) {
            if self.known.contains(&node.ident.to_string()) {
                self.found.insert(node.rename.to_string());
            }
        }

        fn visit_item_type(&mut self, node: &'ast syn::ItemType) {
            if self.known.iter().any(|name| type_names(&node.ty, name)) {
                self.found.insert(node.ident.to_string());
            }
        }
    }
    let mut names = BTreeSet::from(["Dataset".to_string()]);
    loop {
        let mut aliases = Aliases {
            known: &names,
            found: BTreeSet::new(),
        };
        for (_, ast) in files {
            aliases.visit_file(ast);
        }
        let found = aliases.found;
        if found.is_subset(&names) {
            return names;
        }
        names.extend(found);
    }
}

#[test]
fn a_rename_or_an_alias_of_the_dataset_is_one_of_its_names() {
    let source = "use lance::Dataset as Anchor; type Opened = Arc<Anchor>; type Count = u64;";
    let files = [("fixture".to_string(), parse_rust_source(source, "fixture"))];
    assert_eq!(
        dataset_names(&files),
        BTreeSet::from(["Anchor", "Dataset", "Opened"].map(String::from))
    );
}

/// A manifest handle's public surface names no `Dataset`, by that name or an
/// alias of it: the engine reads a number and a branch from it and asks the
/// catalog for the rest, so a format with no `__manifest` serves the same handle.
#[test]
fn a_manifest_handle_hands_the_engine_no_dataset() {
    let src = engine_src_root();
    let mut defined = BTreeSet::new();
    let mut leaks = Vec::new();
    let files = labeled_scan_files(&src, false)
        .into_iter()
        .map(|(file, source)| {
            let contents = std::fs::read_to_string(&source)
                .unwrap_or_else(|error| panic!("failed to read {file}: {error}"));
            let ast = parse_rust_source(&contents, &file);
            (file, ast)
        })
        .collect::<Vec<_>>();
    let dataset = dataset_names(&files);
    let handed_out = |names: &dyn Fn(&str) -> bool| dataset.iter().find(|name| names(name));
    for (file, ast) in &files {
        if !file.starts_with(MANIFEST_HANDLE_CRATE) {
            continue;
        }
        for item in &ast.items {
            let Item::Struct(definition) = item else {
                continue;
            };
            let owner = definition.ident.to_string();
            if !MANIFEST_HANDLE_TYPES.contains(&owner.as_str()) {
                continue;
            }
            defined.insert(owner.clone());
            for field in &definition.fields {
                if matches!(field.vis, Visibility::Public(_))
                    && let Some(named) = handed_out(&|name| type_names(&field.ty, name))
                {
                    let field = field
                        .ident
                        .as_ref()
                        .map_or_else(String::new, ToString::to_string);
                    leaks.push(format!(
                        "{file}: public field `{field}` of {owner} names `{named}`"
                    ));
                }
            }
        }
        for implementation in impl_blocks(&ast.items) {
            if let Some((_, path, _)) = &implementation.trait_ {
                let handle = MANIFEST_HANDLE_TYPES.iter().find(|handle| {
                    type_names(&implementation.self_ty, handle) || path_names(path, handle)
                });
                if let Some(handle) = handle
                    && let Some(named) =
                        handed_out(&|name| trait_impl_surface_names(implementation, name))
                {
                    leaks.push(format!("{file}: a trait impl on {handle} names `{named}`"));
                }
                continue;
            }
            let Some(owner) = type_final_ident(&implementation.self_ty) else {
                continue;
            };
            if !MANIFEST_HANDLE_TYPES.contains(&owner.to_string().as_str()) {
                continue;
            }
            for item in &implementation.items {
                if let syn::ImplItem::Fn(function) = item
                    && matches!(function.vis, Visibility::Public(_))
                    && let Some(named) = handed_out(&|name| signature_names(&function.sig, name))
                {
                    leaks.push(format!(
                        "{file}: `{owner}::{}` names `{named}`",
                        function.sig.ident
                    ));
                }
            }
        }
    }
    assert_eq!(
        defined,
        MANIFEST_HANDLE_TYPES
            .iter()
            .map(ToString::to_string)
            .collect::<BTreeSet<_>>(),
        "every manifest handle is a top-level struct of the catalog crate"
    );
    assert!(
        leaks.is_empty(),
        "a manifest handle's public surface carries the catalog's dataset, under one of the names \
         {dataset:?}; the engine takes a number and a branch and asks the catalog for the \
         rows:\n{}",
        leaks.join("\n")
    );
}

#[test]
fn every_commit_point_names_every_method_of_the_commit_point_trait() {
    let src = engine_src_root();
    let mut found = BTreeSet::new();
    for (relative, file) in labeled_scan_files(&src, false) {
        let contents = std::fs::read_to_string(&file)
            .unwrap_or_else(|error| panic!("failed to read {}: {error}", file.display()));
        let ast = parse_rust_source(&contents, &relative);
        for implementation in impl_blocks(&ast.items) {
            if implementation
                .trait_
                .as_ref()
                .is_some_and(|(_, path, _)| syn_path_ends_with(path, &["CommitPoint"]))
                && let Some(owner) = type_final_ident(&implementation.self_ty)
            {
                found.insert((relative.clone(), owner.to_string()));
            }
        }
    }
    let registered = COMMIT_POINT_IMPLS
        .iter()
        .map(|(file, owner)| (file.to_string(), owner.to_string()))
        .collect::<BTreeSet<_>>();
    assert_eq!(
        found, registered,
        "every implementation of `CommitPoint` is registered in `COMMIT_POINT_IMPLS`"
    );
    every_method_named(
        "omnigraph-catalog/publisher.rs",
        "CommitPoint",
        COMMIT_POINT_IMPLS,
    );
}

/// Every `impl <trait> for <type>` in `impls` names every method the trait
/// declared in `trait_file` declares, each under the trait's own `cfg`.
fn every_method_named(trait_file: &str, trait_name: &str, impls: &[(&str, &str)]) {
    let src = engine_src_root();
    let parsed = |label: &str| {
        let file = guarded_path(&src, label);
        let contents = std::fs::read_to_string(&file)
            .unwrap_or_else(|error| panic!("failed to read {}: {error}", file.display()));
        parse_rust_source(&contents, label)
    };
    let declared = parsed(trait_file)
        .items
        .iter()
        .find_map(|item| match item {
            Item::Trait(definition) if definition.ident == trait_name => Some(
                definition
                    .items
                    .iter()
                    .filter_map(|item| match item {
                        syn::TraitItem::Fn(function) => Some((
                            function.sig.ident.to_string(),
                            cfg_requires_test(&function.attrs),
                        )),
                        _ => None,
                    })
                    .collect::<BTreeSet<_>>(),
            ),
            _ => None,
        })
        .unwrap_or_else(|| panic!("{trait_file} declares the trait {trait_name}"));
    for (file, owner) in impls {
        let source = parsed(file);
        let named = impl_blocks(&source.items)
            .into_iter()
            .find(|implementation| {
                implementation
                    .trait_
                    .as_ref()
                    .is_some_and(|(_, path, _)| syn_path_ends_with(path, &[trait_name]))
                    && type_final_ident(&implementation.self_ty).is_some_and(|name| name == owner)
            })
            .unwrap_or_else(|| panic!("{file} implements {trait_name} for {owner}"))
            .items
            .iter()
            .filter_map(|item| match item {
                syn::ImplItem::Fn(function) => Some((
                    function.sig.ident.to_string(),
                    cfg_requires_test(&function.attrs),
                )),
                _ => None,
            })
            .collect::<BTreeSet<_>>();
        assert_eq!(
            named, declared,
            "a method of {trait_name} that `{owner}` leaves out runs its default body, which answers for no second implementation"
        );
    }
}

#[test]
fn a_physical_plan_has_one_executor_issue_1263() {
    let src = engine_src_root();
    let mut walks = BTreeSet::new();
    let mut decomposed = BTreeMap::new();
    for (relative, file) in labeled_scan_files(&src, false) {
        let contents = std::fs::read_to_string(&file)
            .unwrap_or_else(|error| panic!("failed to read {}: {error}", file.display()));
        let ast = parse_rust_source(&contents, &relative);
        for implementation in impl_blocks(&ast.items) {
            if implementation
                .trait_
                .as_ref()
                .is_some_and(|(_, path, _)| syn_path_ends_with(path, &["Lower"]))
                && let Some(owner) = type_final_ident(&implementation.self_ty)
            {
                walks.insert((relative.clone(), owner.to_string()));
            }
        }
        if let Some(calls) = call_inventory(&ast).counts.get("pipelines") {
            decomposed.insert(relative, *calls);
        }
    }
    assert_eq!(
        walks,
        BTreeSet::from([("engine/lower.rs".to_string(), "Walk".to_string())]),
        "`Walk` is the one `impl Lower` of the engine: a physical node has one operator, and a \
         second walk is a second executor"
    );
    assert_eq!(
        decomposed,
        BTreeMap::new(),
        "the engine runs a plan through `PhysicalPlan::lower` and never builds from \
         `PhysicalPlan::pipelines()`, the decomposition explain prints: an executor built on it \
         is a second implementation of every node it runs"
    );
}
