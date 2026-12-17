//! Cluster control records and the engine tokens used by deployment recovery.

formats! {
    ledger("cluster.ledger", "omnigraph-cluster", Cluster("__cluster/state.json"), Json("version"), Rewritten) {
        STAMPED = 5 =>
            ["Rust status_config_dir", "plan comparison", "plan read authorization", "observe metadata", "CLI status", "deployment inspection", "deployment preflight", "live observation", "graph access", "serve", "admission stamp", "update"],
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
        V1 = 1 => ["admission stamp", "operation"], ["admission stamp", "operation"], [Synthetic("a_record_with_the_retired_writer_yield_timing_is_refused"), Gap("writer specimen")];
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

    // Standalone init tests existence only. Claim matching requires an
    // independently validated creation token, including its genesis stamp.
    init_claim("graph.init_claim", "omnigraph-engine", Graph("__init_claim.json"), Json("version"), Rewritten) {
        STANDALONE = 1 => [], ["standalone init"], [Gap("writer specimen")];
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
