//! Catalog stamps, history objects and Omnigraph metadata carried by Lance.

// Refusal diagnostics only. The release-0.7.2, release-0.8.1 and stamp-5
// predecessors exercise the rebuild path for stamps 3, 4 and 5.
pub const REBUILD_STAMP_2: u32 = 2;
pub const REBUILD_STAMP_3: u32 = 3;
pub const REBUILD_STAMP_4: u32 = 4;
pub const REBUILD_STAMP_5: u32 = 5;

pub const STAMP_KEY: &str = "omnigraph:internal_schema_version";
pub const UPGRADE_PENDING_KEY: &str = "omnigraph:storage_upgrade_pending";
pub const UPGRADE_RECEIPT_KEY: &str = "omnigraph:storage_upgrade_receipt";
pub const CANDIDATE_PROPERTY: &str = "omnigraph.unpublished_graph_commit";
pub const RETIRED_BRANCH_KEY: &str = "omnigraph.retired_manifest_branch";
pub const MERGE_INPUT_PREFIX: &str = "__omnigraph_merge_input_v1_";
pub const INSERT_ABSENCE_PROPERTY: &str = "omnigraph.insert_absence";
pub const INSERT_ABSENCE_VALUE: &str = "v1";
pub const NO_BY_SOURCE_DELETE_PROPERTY: &str = "omnigraph.no_by_source_delete";
pub const NO_BY_SOURCE_DELETE_VALUE: &str = "v1";
pub const BRANCH_ENTRY_VERSION: &str = "1";
pub const SCHEMA_MAGIC: &[u8; 8] = b"OGSC0001";
pub const ID_SHARD_MAGIC: &[u8; 8] = b"OGLI0001";
pub const WRITER_SHARD_MAGIC: &[u8; 8] = b"OGLW0001";
pub const DIRECTORY_MAGIC: &[u8; 8] = b"OGLD0001";

// Some version numbers are part of an exact wire spelling. Read the number
// here so the binary codec can keep comparing the original bytes verbatim.
const fn decimal_version(bytes: &[u8]) -> u32 {
    let Ok(text) = str::from_utf8(bytes) else {
        panic!("invalid version bytes")
    };
    match u32::from_str_radix(text, 10) {
        Ok(number) => number,
        Err(_) => panic!("invalid decimal version"),
    }
}

const fn magic_version(magic: &[u8; 8]) -> u32 {
    decimal_version(magic.split_at(4).1)
}

// The legacy reader also checks the stored row shape and caps both retained
// and retired versions at the source root's live stamp. Only an absent key
// on its first two dataset versions can denote an unstamped bootstrap.
formats! {
    manifest("graph.catalog", "omnigraph-catalog", Graph("__manifest/"), Metadata(super::STAMP_KEY), Immutable) {
        V1 = 1 => ["unstamped bootstrap"], [], [Synthetic("legacy_source_admits_a_version_by_its_stamp_and_its_stored_shape"), Gap("original writer")];
        V6 = 6 => ["retained version"], [], [Predecessor("release-0.10.0", "genuine_v0_10_0_to_stamp_8_storage_upgrade_preserves_history")];
        V7 = 7 => ["retained version"], [], [Synthetic("a_stamp_9_root_reached_from_6_by_the_released_upgrade_converts_its_retained_versions"), Gap("retained stamp 7 capture")];
        // The 0.11.0 upgrader writes stamp 8 over a graph created by 0.10.0.
        V8 = 8 => ["convert", "retained version", "retired head"], [], [Predecessor("release-0.11.0", "genuine_v0_10_0_to_stamp_8_storage_upgrade_preserves_history")];
        V9 = 9 => ["convert", "retained version", "retired head"], [], [Predecessor("release-0.11.0", "genuine_v0_11_0_storage_upgrade_preserves_history")];
        V10 = 10 => ["retained version", "retired head"], [], [Gap("original writer")];
        V11 = 11 => ["retained version", "retired head"], [], [Gap("original writer")];
        V12 = 12 => ["retained version", "retired head"], [], [Synthetic("legacy_versions_below_13_read_in_their_own_shape"), Gap("original writer")];
        V13 = 13 => ["convert", "retained version", "retired head"], [], [Predecessor("stamp-13", "genuine_v13_storage_upgrade_preserves_history")];
        V14 = 14 => ["open", "publish", "stamp upgrade"], [], [Synthetic("a_v14_graph_is_stamped_current_per_live_ref"), Gap("original writer")];
        V15 = 15 => ["open", "publish", "stamp upgrade"], [], [Synthetic("a_v15_graph_is_stamped_current_per_live_ref"), Gap("original writer")];
        V16 = 16 => ["open", "publish", "stamp upgrade"], ["publish"], [Predecessor("lance-11", "genuine_lance11_storage_upgrade_round_trip")];
        V17 = 17 => ["open", "publish", "stamp upgrade"], ["publish"], [Synthetic("v18_a_branch_forked_from_a_pre_upgrade_version_of_main_is_deleted"), Gap("original writer")];
        V18 = 18 => ["open", "publish", "stamp upgrade"], ["publish"], [Synthetic("a_v18_graph_is_stamped_current_per_live_branch"), Gap("original writer")];
        V19 = 19 => ["open", "publish", "stamp upgrade", "resume conversion"], ["publish", "stamp upgrade", "convert"], [Gap("original writer")];
        V20 = 20 => ["open", "publish", "upgrade check"], ["publish", "create"], [Gap("writer specimen")];
    }

    upgrade_intent("graph.upgrade_intent", "omnigraph-catalog", Nested(super::UPGRADE_PENDING_KEY), Json("protocol"), Immutable) {
        V1 = 1 => ["retained fence"], [], [Synthetic("a_stamp_9_root_reached_from_6_by_the_released_upgrade_converts_its_retained_versions"), Gap("original fence")];
        V2 = 2 => ["retained fence"], [], [Synthetic("a_stamp_9_root_reached_from_6_by_the_released_upgrade_converts_its_retained_versions"), Gap("original fence")];
        V3 = 3 => ["retained fence"], [], [Gap("original fence")];
        V4 = 4 => ["retained fence"], [], [Gap("original fence")];
        V5 = 5 => ["retained fence"], [], [Synthetic("legacy_census_reads_through_the_fence_and_conversion_of_an_earlier_route"), Gap("original fence")];
        V6 = 6 => ["resume conversion"], ["convert"], [Gap("writer specimen")];
    }

    upgrade_receipt("graph.upgrade_receipt", "omnigraph-catalog", Nested(super::UPGRADE_RECEIPT_KEY), Json("protocol"), Immutable) {
        V1 = super::upgrade_intent::V1 => ["recognize earlier receipt"], [], [Gap("original receipt")];
        V2 = super::upgrade_intent::V2 => ["recognize earlier receipt"], [], [Gap("original receipt")];
        V3 = super::upgrade_intent::V3 => ["recognize earlier receipt"], [], [Gap("original receipt")];
        V4 = super::upgrade_intent::V4 => ["recognize earlier receipt"], [], [Gap("original receipt")];
        V5 = super::upgrade_intent::V5 => ["recognize earlier receipt"], [], [Gap("original receipt")];
        V6 = super::upgrade_intent::V6 => ["resume conversion"], ["convert"], [Gap("writer specimen")];
    }

    legacy_layout("graph.legacy_layout", "omnigraph-catalog", Nested("graph.upgrade_intent.legacy.layout"), Json("version"), Immutable) {
        V1 = 1 => ["resume conversion"], ["convert"], [Gap("writer specimen")];
    }

    legacy_directory("graph.legacy_directory", "omnigraph-catalog", Graph("__history/legacy/locator/directory.oglx"), MagicU32(super::DIRECTORY_MAGIC), Immutable) {
        V1 = super::legacy_layout::V1 => ["history", "resume conversion"], ["convert"], [Synthetic("legacy_locator_codecs_round_trip_and_refuse_other_bytes"), Gap("writer specimen")];
    }

    legacy_id_shard("graph.legacy_id_shard", "omnigraph-catalog", Graph("__history/legacy/locator/ids/<n>.oglx"), Magic(super::ID_SHARD_MAGIC), Immutable) {
        V1 = super::magic_version(super::ID_SHARD_MAGIC) => ["history", "resume conversion"], ["convert"], [Synthetic("legacy_locator_codecs_round_trip_and_refuse_other_bytes"), Gap("writer specimen")];
    }

    legacy_writer_shard("graph.legacy_writer_shard", "omnigraph-catalog", Graph("__history/legacy/locator/writers/<n>.oglx"), Magic(super::WRITER_SHARD_MAGIC), Immutable) {
        V1 = super::magic_version(super::WRITER_SHARD_MAGIC) => ["history", "resume conversion"], ["convert"], [Synthetic("legacy_locator_codecs_round_trip_and_refuse_other_bytes"), Gap("writer specimen")];
    }

    schema_archive("graph.schema_archive", "omnigraph-catalog", Graph("__history/schemas/<sha256>.schema"), Magic(super::SCHEMA_MAGIC), Immutable) {
        V1 = super::magic_version(super::SCHEMA_MAGIC) => ["history", "resume conversion"], ["archive", "convert"], [Gap("writer specimen")];
    }

    candidate_property("graph.candidate_property", "omnigraph-catalog", Nested(super::CANDIDATE_PROPERTY), Json("version"), Immutable) {
        V1 = 1 => ["proposal"], ["proposal"], [Synthetic("candidate_property_dispatches_on_the_stored_version"), Gap("writer specimen")];
        V2 = 2 => ["unattached branch"], ["unattached branch"], [Synthetic("candidate_property_dispatches_on_the_stored_version"), Gap("writer specimen")];
    }

    branch_entry("graph.branch_entry", "omnigraph-catalog", Nested("__manifest config omnigraph.branch.* and omnigraph.tombstone"), Custom("first pipe-delimited field, except retired marker -"), Immutable) {
        V1 = super::decimal_version(super::BRANCH_ENTRY_VERSION.as_bytes()) => ["branch lookup"], ["create", "retire", "stamp upgrade"], [Gap("writer specimen")];
    }

    retired_branch("graph.retired_branch", "omnigraph-core", Nested(super::RETIRED_BRANCH_KEY), Json("version"), Rewritten) {
        V1 = 1 => ["branch lookup", "convert"], ["retire"], [Synthetic("live_branch_lookup_preserves_authority_while_ignoring_unrelated_refs"), Gap("writer specimen")];
    }

    merge_input_tag("graph.merge_input_tag", "omnigraph-core", Graph("__manifest/_refs/tags/<name>.json"), Prefix(super::MERGE_INPUT_PREFIX), Rewritten) {
        V1 = 1 => ["retention"], ["merge"], [Synthetic("compact_merge_input_heads_preserve_legacy_tags_and_fit_local_filenames"), Gap("writer specimen")];
    }

    insert_absence("graph.insert_absence", "omnigraph-engine", Nested(super::INSERT_ABSENCE_PROPERTY), Custom("transaction property vN"), Immutable) {
        V1 = super::decimal_version(super::INSERT_ABSENCE_VALUE.as_bytes().split_at(1).1) =>
            ["verify insert"], ["insert", "upsert"],
            [Synthetic("certificate_requires_exact_versioned_property_and_complete_insert_shape"), Gap("writer specimen")];
    }

    no_by_source_delete("graph.no_by_source_delete", "omnigraph-engine", Nested(super::NO_BY_SOURCE_DELETE_PROPERTY), Custom("transaction property vN"), Immutable) {
        V1 = super::decimal_version(super::NO_BY_SOURCE_DELETE_VALUE.as_bytes().split_at(1).1) =>
            ["verify update"], ["keyed merge"], [Synthetic("keyed_upsert_stamps_no_by_source_delete_marker_and_persists_it"), Gap("writer specimen")];
    }

    fts_compat("graph.fts_compat", "omnigraph-core", Graph("_indices/<uuid>/omnigraph_fts_compat.json"), Json("format_version"), Derived) {
        V1 = 1 => ["verify"], ["build"], [Synthetic("certificate_requires_exact_uuid_generation_artifact_and_known_format"), Gap("writer specimen")];
    }
}
