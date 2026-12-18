//! The full crash-window catalog for the hunt
//! (`dst_hunt_crash_window_sweep`): 56 of the engine's decision seams
//! (`omnigraph::seams::catalog`) at the pinned engine version. A seam added
//! to the engine enters here as never-reached until its workload exists.
//!
//! Kept honest by `catalog_names_are_engine_seams` below: every entry must
//! be a name the engine catalog declares, so a typo'd or renamed-away window
//! fails the suite instead of compiling and silently never firing.

pub const CRASH_WINDOWS: [&str; 56] = [
    "blob_read.post_capture",
    "branch_control.pre_gates",
    "branch_delete.post_table_gates",
    "branch_merge.adopt_after_append_pre_upsert",
    "branch_merge.adopt_after_upsert_pre_delete",
    "branch_merge.adopt_between_insert_chunks",
    "branch_merge.between_delete_chunks",
    "branch_merge.post_authority_capture",
    "branch_merge.post_candidate_validation",
    "branch_merge.post_table_effect",
    "branch_merge.post_phase_b_pre_manifest_commit",
    "branch_merge.rewrite_after_delete_pre_confirm",
    "branch_merge.rewrite_after_merge_pre_delete",
    "classify.fresh_read",
    "cleanup.pre_gates",
    "cleanup.reconcile_fork",
    "cleanup.resolve_branch_snapshot",
    "cleanup.table_gc",
    "ensure_indices.post_phase_b_pre_manifest_commit",
    "ensure_indices.post_stage_pre_commit_btree",
    "ensure_indices.post_table_effect",
    "fork.before_classify",
    "graph_publish.after_manifest_commit",
    "graph_publish.before_commit_append",
    "init.after_coordinator_init",
    "init.post_manifest_create",
    "load.between_table_stages",
    "load.post_branch_create_pre_stage",
    "mutation.delete_node_pre_primary_delete",
    "mutation.post_finalize_pre_publisher",
    "mutation.post_no_effect_pre_gate",
    "mutation.post_stage_pre_effect_gate",
    "mutation.post_table_commit",
    "open.before_schema_contract_read",
    "optimize.before_compact",
    "optimize.post_table_effect",
    "optimize.post_authority_capture_pre_gates",
    "optimize.post_phase_b_pre_manifest_commit",
    "publish.load_state",
    "read.refresh_post_state_pre_lineage",
    "schema_apply.after_manifest_commit",
    "schema_apply.post_lock_pre_effect",
    "schema_apply.post_table_commit",
    "schema_reload.before_contract_read",
    "storage.local_create_if_absent_probe",
    // Append new windows so index-derived census seeds for existing windows
    // remain stable.
    "branch_merge.rewrite_after_insert_pre_update",
    "cleanup.sweep_pre_manifest_delete",
    "cleanup.sweep_between_manifests",
    "cleanup.sweep_pre_file_delete",
    "cleanup.sweep_pre_dead_manifest_delete",
    "branch_create.post_ref",
    "branch_create.post_row",
    "branch_create.post_tree",
    "branch_delete.pre_tombstone",
    "branch_delete.post_tombstone",
    "branch_delete.post_retired_row",
];

/// Index-derived seeds identify individual probe runs. Leave the old slots
/// 2, 3 and 51 vacant after removing the three ref-based branch windows.
pub fn census_seed_offset(index: usize) -> u64 {
    match index {
        0..2 => index as u64,
        2..49 => index as u64 + 2,
        _ => index as u64 + 3,
    }
}

#[cfg(test)]
mod tests {
    use super::CRASH_WINDOWS;

    /// Every window the reach census expects dark is a catalog window, so a
    /// renamed or removed window cannot linger in that list.
    #[test]
    fn expected_dark_windows_are_catalog_windows() {
        let stale: Vec<&str> = crate::harness::REACH_EXPECTED_DARK
            .iter()
            .map(|(window, _)| *window)
            .filter(|window| !CRASH_WINDOWS.contains(window))
            .collect();
        assert!(
            stale.is_empty(),
            "REACH_EXPECTED_DARK names windows the catalog does not hold: {stale:?}"
        );
    }

    /// The catalog's names-guard (module doc): every entry must be a seam
    /// the engine catalog declares.
    #[test]
    fn catalog_names_are_engine_seams() {
        let engine_names: std::collections::BTreeSet<&str> = omnigraph::seams::catalog::ALL
            .iter()
            .map(|seam| seam.name())
            .collect();
        let missing: Vec<&&str> = CRASH_WINDOWS
            .iter()
            .filter(|w| !engine_names.contains(**w))
            .collect();
        assert!(
            missing.is_empty(),
            "catalog windows the engine does not define (typo or renamed \
             away — such a window silently never fires): {missing:?}"
        );
    }
}
