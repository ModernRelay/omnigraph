use super::Scan;

#[test]
fn production_scope_comes_from_cfg_and_module_paths() {
    let mut scan = Scan::default();
    scan.source(
        "src/lib.rs",
        r#"
        #[cfg(all(unix, test))] mod test_support;
        #[cfg(test)] #[path="sample.rs"] mod example;
        #[cfg(any(test, feature = "policy"))] mod policy_tests;
    "#,
    );
    scan.source("src/test_support.rs", "const MAGIC: u32 = 1;");
    scan.source("src/test_support/fixture.rs", "const MAGIC: u32 = 1;");
    scan.source("src/sample.rs", "const MAGIC: u32 = 1;");
    scan.source("src/policy_tests.rs", "const POLICY_VERSION: u32 = 1;");
    assert_eq!(
        scan.check(toml::Table::new()),
        ["unclassified: src/policy_tests.rs POLICY_VERSION"]
    );
}

#[test]
fn nested_ledger_versions_cannot_drift_back_to_literals() {
    let mut scan = Scan::default();
    scan.source(
        "ledger.rs",
        r#"
        #[derive(Serialize)] struct PreparedGraphCreate { version: u32 }
        #[derive(serde::Deserialize)] struct DeploymentAuthorization { version: u32 }
        fn create() { PreparedGraphCreate { version: 1 } }
        fn local() {
            let version: u32 = 1;
            PreparedGraphCreate { version }
        }
        fn admit() { pending.authorization.version != 2 }
        fn named() { pending.authorization.version == deployment_authorization::V2 }
    "#,
    );
    let errors = scan.check(
        r#"
        [owned]
        "graph.prepared_create" = "ledger.rs PreparedGraphCreate.version"
        "cluster.deployment_authorization" = "ledger.rs DeploymentAuthorization.version"
    "#
        .parse()
        .unwrap(),
    );
    assert_eq!(
        errors,
        [
            "unclassified: ledger.rs admit::pending.authorization.version!=2",
            "unclassified: ledger.rs create::PreparedGraphCreate.version:1",
            "unclassified: ledger.rs local::version=1",
        ]
    );
}

#[test]
fn serialized_names_are_checked_across_files_and_in_patterns() {
    let mut scan = Scan::default();
    scan.source(
        "reader.rs",
        r#"
        fn read() {
            state.rev = 1;
            state.rev = if legacy { V2 } else { 3 };
            2u32 <= state.rev;
            if let 3 = state.rev {}
            if let Message { rev: 4, .. } = state {}
            match (state.rev, ok) { (5 | 6, true) => (), _ => () }
            matches!(state.rev, 7..=9);
            matches!(state.rev, V2 | V3);
            matches!(state, Message { rev: V2, .. });
            assert!(matches!(state.rev, Some(8)), "incorrect");
            assert_eq!(state.rev, Some(9));
            debug_assert!(state.rev != Some(10));
        }
    "#,
    );
    scan.source(
        "types.rs",
        r#"
        const NEW_STAMP: u32 = 1;
        const MERGE_INPUT_PREFIX: &str = "test";
        const RECORD_V15: &str = "v15";
        const NEW_MAGIC: &[u8] = b"XY";
        #[derive(serde::Serialize)]
        struct Message {
            #[serde(rename = "format_version")] rev: u32,
            #[serde(skip)] scratch_version: u32,
        }
        #[derive(Deserialize)]
        enum Other {
            One { #[serde(rename(deserialize = "version"))] n: u32 },
            Two { #[serde(alias = "old_version")] old: u32, protocol: u32 },
        }
        struct Local { version: u32 }
        #[cfg(test)] mod tests { const VERSION: u32 = 1; }
        #[tokio::test] async fn fixture() { state.version = 1; }
    "#,
    );
    assert_eq!(
        scan.check(toml::Table::new()),
        [
            "unclassified: reader.rs read::2u32<=state.rev",
            "unclassified: reader.rs read::Message.rev:4",
            "unclassified: reader.rs read::assert_eq!(state.rev,Some(9))",
            "unclassified: reader.rs read::state.rev!=Some(10)",
            "unclassified: reader.rs read::state.rev=1",
            "unclassified: reader.rs read::state.rev=>3",
            "unclassified: reader.rs read::state.rev=>5",
            "unclassified: reader.rs read::state.rev=>6",
            "unclassified: reader.rs read::state.rev=>7..=9",
            "unclassified: reader.rs read::state.rev=>Some(8)",
            "unclassified: reader.rs read::state.rev=iflegacy{V2}else{3}",
            "unclassified: types.rs MERGE_INPUT_PREFIX",
            "unclassified: types.rs Message.rev",
            "unclassified: types.rs NEW_MAGIC",
            "unclassified: types.rs NEW_STAMP",
            "unclassified: types.rs Other.One.n",
            "unclassified: types.rs Other.Two.old",
            "unclassified: types.rs Other.Two.protocol",
            "unclassified: types.rs RECORD_V15",
        ]
    );
}

#[test]
fn inventory_refuses_stale_exemptions_unknown_ids_and_literal_aliases() {
    let mut scan = Scan::default();
    scan.source(
        "codec.rs",
        r#"
        const OLD_VERSION: u32 = 1;
        const CURRENT_VERSION: u32 = formats::catalog::V20;
        const API_PROTOCOL: u32 = 3;
    "#,
    );
    let errors = scan.check(
        r#"
        [owned]
        "graph.catalog" = "codec.rs OLD_VERSION CURRENT_VERSION"
        "no.such.format" = "codec.rs CURRENT_VERSION"
        [excluded]
        "external API" = "codec.rs API_PROTOCOL REMOVED_VERSION"
    "#
        .parse()
        .unwrap(),
    );
    assert!(errors.iter().any(|e| e == "literal: codec.rs OLD_VERSION"));
    assert!(errors.iter().any(|e| e == "unknown format no.such.format"));
    assert!(
        errors
            .iter()
            .any(|e| e == "stale or duplicated: codec.rs CURRENT_VERSION")
    );
    assert!(
        errors
            .iter()
            .any(|e| e == "stale or duplicated: codec.rs REMOVED_VERSION")
    );
    assert_eq!(errors.len(), 4);
}
