use std::path::Path;

use super::*;

const COMPLETE: &str = include_str!("../../../omnigraph-config/fixtures/complete.yaml");

fn decode(text: &str) -> Result<OperatorConfig, ConfigError> {
    parse_strict(text, Path::new("/operator"))
}

fn reject(text: &str) {
    assert!(decode(text).is_err(), "unexpectedly accepted:\n{text}");
}

fn server(endpoint: &str, profile: &str) -> String {
    format!(
        "version: 1\ntargets:\n  server:\n    kind: server\n    endpoint: {endpoint:?}\n    auth: {profile}\n"
    )
}

#[test]
fn client_credentials_are_explicit_managed_only_and_never_inline() {
    let profile = r#"{provider: oauth_client_credentials, token_endpoint: https://auth.example/oauth2/token, client_id: client_one, client_secret: {file: secrets/client}}"#;
    let text = format!(
        "version: 1\nprofiles:\n  machine:\n    api: https://api.example\n    organization_id: org_one\n    auth: {profile}\n"
    );
    let config = decode(&text).unwrap();
    let AuthProfile::OauthClientCredentials {
        client_secret: ClientSecretSource::File { file },
        scope,
        ..
    } = &config.profiles["machine"].auth
    else {
        panic!("wrong provider")
    };
    assert_eq!(file, Path::new("/operator/secrets/client"));
    assert!(scope.is_none());
    reject(&server("https://api.example", profile));
    for replacement in [
        "{store: {}}",
        "{literal: secret}",
        "{env: 1INVALID}",
        "{file: client, env: CLIENT_SECRET}",
    ] {
        reject(&text.replace("{file: secrets/client}", replacement));
    }
    reject(&text.replace(
        "https://auth.example/oauth2/token",
        "http://auth.example/token",
    ));
    reject(&text.replace(
        "client_id: client_one",
        "client_id: client_one, client_secret_basic: true",
    ));
}

#[test]
fn managed_id_boundaries_match_execution_issue_1115() {
    let max_len = omnigraph_config::MANAGED_ID_MAX_LEN;
    for (field, original) in [
        ("organization_id", "org_issued-123"),
        ("cluster_id", "123-issued-id"),
        ("cluster_incarnation", "456-issued-incarnation"),
    ] {
        for (value, accepted) in [
            ("A".to_owned(), true),
            ("0_-aZ".to_owned(), true),
            ("_".to_owned(), true),
            ("-".to_owned(), true),
            ("a".repeat(max_len), true),
            ("a".repeat(max_len + 1), false),
            (String::new(), false),
            ("org:issued/123".to_owned(), false),
            ("a.b".to_owned(), false),
            ("a/b".to_owned(), false),
            ("a\\b".to_owned(), false),
            ("a b".to_owned(), false),
            ("a\n".to_owned(), false),
            ("é".to_owned(), false),
        ] {
            let text = COMPLETE.replace(
                &format!("{field}: {original}"),
                &format!("{field}: {}", serde_json::to_string(&value).unwrap()),
            );
            let result = decode(&text);
            assert_eq!(result.is_ok(), accepted, "{field}={value:?}: {result:?}");
            assert_eq!(
                omnigraph_config::is_managed_id(&value),
                accepted,
                "{field}={value:?}"
            );
            if let Err(error) = result {
                assert!(error.to_string().contains(field), "{error}");
            }
        }
    }
}

#[test]
fn graph_id_boundaries_and_catalogue_scope_match_execution_issue_1115() {
    for value in [
        "a".to_owned(),
        "1graph".to_owned(),
        "-graph".to_owned(),
        "-".to_owned(),
        "Graphs".to_owned(),
        "a".repeat(64),
        "a".repeat(65),
        String::new(),
        "exact/graph:id".to_owned(),
        "graph_bad".to_owned(),
        "../graph".to_owned(),
        "a.b".to_owned(),
        "a\\b".to_owned(),
        "a b".to_owned(),
        "a\n".to_owned(),
        "é".to_owned(),
        "policies".to_owned(),
        "healthz".to_owned(),
        "openapi".to_owned(),
        "graphs".to_owned(),
        "og_catalog".to_owned(),
    ] {
        let real_graph = omnigraph_server::GraphId::try_from(value.as_str()).is_ok();
        let served_graph = real_graph || value == "og_catalog";
        assert_eq!(
            crate::helpers::require_graph_segment(&value).is_ok(),
            served_graph,
            "{value:?}"
        );
        let encoded = serde_json::to_string(&value).unwrap();
        for (original, replacement, accepted) in [
            (
                "default_graph: 123-exact-graph",
                format!("default_graph: {encoded}"),
                served_graph,
            ),
            (
                "endpoint: https://server.example/prefix",
                format!("endpoint: https://server.example/prefix\n    default_graph: {encoded}"),
                served_graph,
            ),
            (
                "default_graph: stored-graph",
                format!("default_graph: {encoded}"),
                real_graph,
            ),
            (
                "graph: alias-graph",
                format!("graph: {encoded}"),
                served_graph,
            ),
            (
                "graph: pinned-graph",
                format!("graph: {encoded}"),
                real_graph,
            ),
        ] {
            let result = decode(&COMPLETE.replace(original, &replacement));
            assert_eq!(result.is_ok(), accepted, "{original}={value:?}: {result:?}");
            if let Err(error) = result {
                assert!(error.to_string().contains("graph"), "{error}");
            }
        }
        let server_alias = COMPLETE
            .replace("target: cluster\n    graph:", "target: server\n    graph:")
            .replace("graph: alias-graph", &format!("graph: {encoded}"));
        assert_eq!(decode(&server_alias).is_ok(), served_graph, "{value:?}");
    }
}

/// The reader names the catalogue scope a served graph may be; it is the
/// scope the compiler serves the catalogue as.
#[test]
fn the_catalogue_scope_a_file_names_is_the_one_served() {
    assert_eq!(
        omnigraph_config::CATALOGUE_SCOPE,
        omnigraph_compiler::CATALOGUE_SCOPE
    );
}
