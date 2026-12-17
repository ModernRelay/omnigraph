//! Catalog stamps, history objects and Omnigraph metadata carried by Lance.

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

formats! {
    manifest("graph.catalog", "omnigraph-catalog", Graph("__manifest/"), Metadata(super::STAMP_KEY), Immutable) {
        V20 = 20 => ["open", "publish"], ["publish", "create"], [Synthetic("test_init_stamps_internal_schema_version"), Gap("writer specimen")];
    }

    schema_archive("graph.schema_archive", "omnigraph-catalog", Graph("__history/schemas/<sha256>.schema"), Magic(super::SCHEMA_MAGIC), Immutable) {
        V1 = super::magic_version(super::SCHEMA_MAGIC) => ["history"], ["archive"], [Gap("writer specimen")];
    }

    candidate_property("graph.candidate_property", "omnigraph-catalog", Nested(super::CANDIDATE_PROPERTY), Json("version"), Immutable) {
        V1 = 1 => ["proposal"], ["proposal"], [Synthetic("candidate_property_dispatches_on_the_stored_version"), Gap("writer specimen")];
        V2 = 2 => ["unattached branch"], ["unattached branch"], [Synthetic("candidate_property_dispatches_on_the_stored_version"), Gap("writer specimen")];
    }

    branch_entry("graph.branch_entry", "omnigraph-catalog", Nested("__manifest config omnigraph.branch.* and omnigraph.tombstone"), Custom("first pipe-delimited field, except retired marker -"), Immutable) {
        V1 = super::decimal_version(super::BRANCH_ENTRY_VERSION.as_bytes()) => ["branch lookup"], ["create", "retire"], [Gap("writer specimen")];
    }

    merge_input_tag("graph.merge_input_tag", "omnigraph-core", Graph("__manifest/_refs/tags/<name>.json"), Prefix(super::MERGE_INPUT_PREFIX), Rewritten) {
        V1 = 1 => ["retention"], ["merge"], [Synthetic("compact_merge_input_heads_require_canonical_tags_and_fit_local_filenames"), Gap("writer specimen")];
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
