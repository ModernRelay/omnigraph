//! Cluster control records and the engine tokens used by deployment recovery.

// These retired ledgers get specific refusal diagnostics. Neither is readable.
pub const LEDGER_WITHOUT_ROOT_INCARNATIONS: u32 = 3;
pub const LEDGER_WITH_ROOT_LOCATIONS: u32 = 4;

formats! {
    // A v1 plan can report blocked changes. CLI status requires deployment inspection.
    // The 0.9.0 journey tests refusal at graph access. Conversion of v1 and
    // historical v2 receipts requires stopped writers. The stamped ledger
    // records each graph root by name where v4 stored its location.
    ledger("cluster.ledger", "omnigraph-cluster", Cluster("__cluster/state.json"), Json("version"), Rewritten) {
        V1 = 1 =>
            ["Rust status_config_dir", "plan comparison", "plan read authorization", "observe metadata", "upgrade preflight", "convert"],
            [],
            [Predecessor("release-0.9.0", "current_v10_refuses_and_rebuilds_genuine_v09_graph_end_to_end"), Synthetic("legacy_state_reports_original_revision_but_refuses_deployment_planning"), Gap("original conversion input")];
        V2 = 2 =>
            ["Rust status_config_dir", "plan comparison", "plan read authorization", "observe metadata", "CLI status", "deployment inspection", "deployment preflight", "live observation", "upgrade preflight", "convert"],
            ["convert"],
            [Synthetic("offline_deployment_upgrade_preserves_data_history_and_applied_facts"), Gap("original v2 receipts")];
        STAMPED = 5 =>
            ["Rust status_config_dir", "plan comparison", "plan read authorization", "observe metadata", "CLI status", "deployment inspection", "deployment preflight", "live observation", "upgrade preflight", "graph access", "serve", "admission stamp", "update"],
            ["bootstrap", "admission stamp", "update"],
            [Synthetic("durable_store_pins_ledger_encoding_validation_and_size_boundaries"), Gap("writer specimen")];
    }

    // Only a serving owner on S3 writes a lease. Its successor can take
    // over a silent lease. An S3 release leaves the marker at the same key.
    lock("cluster.lock", "omnigraph-cluster", Cluster("__cluster/lock.json"), Json("version"), Rewritten) {
        HELD = 1 => ["inspect", "acquire", "release", "unlock", "bootstrap handoff"], ["acquire", "bootstrap"], [Synthetic("lock_wire_is_strict_and_versioned"), Gap("original writer")];
        RELEASED = 2 => ["inspect", "acquire", "release", "unlock", "bootstrap handoff"], ["release"], [Synthetic("lock_wire_is_strict_and_versioned"), Gap("original writer")];
        LEASED = 3 => ["inspect", "acquire", "release", "unlock", "bootstrap handoff", "takeover"], ["acquire", "takeover", "bootstrap handoff"], [Synthetic("lock_wire_is_strict_and_versioned"), Gap("writer specimen")];
    }

    operations("cluster.operations", "omnigraph-cluster", Cluster("__cluster/operations.json"), Json("version"), Rewritten) {
        V1 = 1 => ["admission stamp", "operation"], ["admission stamp", "operation"], [Synthetic("a_record_with_the_retired_writer_yield_timing_still_decodes"), Gap("original timing record")];
    }

    deployment_bundle("cluster.deployment_bundle", "omnigraph-cluster", Cluster("__cluster/resources/deployment/<digest>.json"), Json("version"), Immutable) {
        V2 = 2 => ["deploy", "recover"], ["capture"], [Gap("writer specimen including config_semantics")];
    }

    deployment_authorization("cluster.deployment_authorization", "omnigraph-cluster", Nested("cluster.ledger.outstanding.authorization"), Json("version"), Rewritten) {
        V2 = 2 => ["validate ledger"], ["deploy"], [Gap("writer specimen")];
    }

    plan_authorization("cluster.plan_authorization", "omnigraph-cluster", Artifact("PlanAuthorization"), Json("version"), Immutable) {
        V1: u8 = 1 => ["apply plan"], ["authorize plan"], [Gap("writer specimen")];
    }

    bootstrap_receipt("cluster.bootstrap_receipt", "omnigraph-cluster", Artifact("BootstrapServingReceipt"), Json("version"), Immutable) {
        V1 = 1 => ["claim bootstrap"], ["bootstrap"], [Gap("writer specimen")];
    }

    recovery_sidecar("cluster.recovery_sidecar", "omnigraph-cluster", Cluster("__cluster/recoveries/<id>.json"), Json("schema_version"), Rewritten) {
        V1 = 1 => ["quarantine"], [], [Synthetic("serving_snapshot_quarantines_one_graph_with_pending_recovery"), Gap("original writer")];
    }

    // Standalone init tests existence only. Claim matching requires an
    // independently validated creation token, including its genesis stamp.
    init_claim("graph.init_claim", "omnigraph-engine", Graph("__init_claim.json"), Json("version"), Rewritten) {
        STANDALONE = 1 => [], ["standalone init"], [Gap("writer specimen")];
        LEGACY_PREPARED = 2 => ["match claim"], [], [Synthetic("one_prepared_token_has_one_init_claim_owner_issue_1067"), Gap("original claim with a supported token")];
        PREPARED = 3 => ["match claim"], ["prepared creation"], [Gap("writer specimen with attempt id")];
    }

    prepared_create("graph.prepared_create", "omnigraph-engine", Nested("cluster.ledger.outstanding.graphs.*.create"), Json("version"), Rewritten) {
        V1 = 1 => ["validate", "apply", "reconcile"], ["prepare"], [Gap("writer specimen")];
    }

    prepared_schema_apply("graph.prepared_schema_apply", "omnigraph-engine", Nested("cluster.ledger.outstanding.graphs.*.intent"), Json("version"), Rewritten) {
        V2 = 2 => ["validate", "apply", "reconcile", "settle"], ["prepare"], [Gap("writer specimen")];
    }

    prepared_schema_settlement("graph.prepared_schema_settlement", "omnigraph-engine", Nested("cluster.ledger.outstanding.graphs.*.settlement"), Json("version"), Rewritten) {
        V2 = 2 => ["inspect", "settle"], ["prepare"], [Gap("writer specimen")];
    }
}
