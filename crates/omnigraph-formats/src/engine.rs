//! Graph schemas and derived data, issued continuations and saved plans.

pub const TRAVERSAL_MAGIC: &[u8; 8] = b"OGCSRIDX";

formats! {
    schema_ir("graph.schema_ir", "omnigraph-compiler", Nested("schema contract IR or _schema.ir.json"), Json("ir_version"), Immutable) {
        V2 = 2 => ["validate"], ["accept without features"], [Gap("writer specimen")];
        V4 = 4 => ["validate"], [], [Synthetic("merged_edge_key_number_is_accepted_on_load_and_never_emitted"), Gap("original keyed schema")];
        V5 = 5 => ["validate"], ["accept with features"], [Gap("writer specimen")];
    }
    schema_identity("graph.schema_identity", "omnigraph-engine", Nested("schema contract identity"), Custom("schema_identity_version"), Immutable) {
        V2 = 2 => ["validate"], ["accept"], [Gap("writer specimen")];
    }
    schema_state("graph.schema_state", "omnigraph-engine", Graph("__schema_state.json"), Json("format_version"), Immutable) {
        V2 = 2 => ["convert"], [], [Predecessor("release-0.11.0", "genuine_v0_11_0_storage_upgrade_preserves_history")];
    }
    traversal_index("graph.traversal_index", "omnigraph-engine", Graph("__graph_index/csr-current.bin"), MagicU32(super::TRAVERSAL_MAGIC), Derived) {
        V3 = 3 => ["load"], ["optimize"], [Gap("writer specimen")];
    }
    token("changes.token", "omnigraph-engine", Artifact("checksummed continuation"), Json("version"), Immutable) {
        V1: u8 = 1 =>
            ["commit-page", "diff-page", "commit-list-page", "feed-cursor", "feed-page"],
            ["commit-page", "diff-page", "commit-list-page", "feed-cursor", "feed-page"],
            [Synthetic("tokens_round_trip"), Gap("specimens of all five kinds")];
    }

    bound("plan.bound", "omnigraph-planner", Artifact("saved bound plan"), Json("bound_plan_version"), Immutable) {
        V11 = 11 => ["load"], ["save"], [Gap("writer specimen")];
    }
    replay("plan.replay", "omnigraph-planner", Artifact("replay envelope"), Json("replay_version"), Immutable) {
        V1 = 1 => ["replay"], ["save"], [Synthetic("versions_are_checked_before_the_body"), Gap("writer specimen")];
    }
    rules("plan.rules", "omnigraph-planner", Nested("plan.replay"), Json("rules_version"), Immutable) {
        V2 = 2 => ["replay"], ["save"], [Synthetic("versions_are_checked_before_the_body"), Gap("writer specimen")];
    }
    semantics("plan.semantics", "omnigraph-planner", Nested("plan.replay"), Json("semantics_version"), Immutable) {
        V4 = 4 => ["replay"], ["save"], [Synthetic("versions_are_checked_before_the_body"), Gap("writer specimen")];
    }
}
