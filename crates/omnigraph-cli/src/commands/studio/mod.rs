//! `omnigraph studio`: open Omnigraph Studio on a graph of a configured
//! target.
//!
//! The command reads the target from the operator file, builds one
//! `omnigraph-studio://graph` link that names the graph by its address,
//! hands it to the platform and exits; it owns nothing at runtime and sends
//! no request. A server's graph is addressed by the server's endpoint, a
//! managed cluster's by the control plane, organization, cluster and
//! incarnation the target pins, so the link opens the same graph on any
//! computer whose Studio can reach it. A link carries no secret, never names
//! a path or an executable, and opening one runs no write.

mod args;
mod desktop;
mod open;

pub(crate) use args::StudioArgs;
pub(crate) use open::{Platform, SystemRunner};

use std::io::Write;

use color_eyre::Result;
use omnigraph_config::Destination;
use serde::Serialize;

use self::open::{INSTALL_URL, Opening, Runner, SCHEME};
use crate::app::Completion;
use crate::operator::InvocationConfig;
use crate::targets::{ResolvedTarget, STUDIO_PROTOCOL, TargetProvenance, refusal};

/// The exit of this command's refusals, the one `finish` gives a target
/// refusal on a command without a classified outcome.
const REFUSED: i32 = 2;

/// The target the link opens, as the invocation resolved it.
pub(crate) struct StudioScope<'a> {
    pub(crate) operator: &'a InvocationConfig,
    pub(crate) target: &'a ResolvedTarget,
    pub(crate) graph: Option<&'a str>,
}

/// One validated link and the facts it was built from: `studio --json`.
#[derive(Debug, Serialize)]
struct StudioLink {
    protocol: u32,
    target: String,
    graph: String,
    link: String,
}

pub(crate) fn run(
    args: StudioArgs,
    scope: StudioScope<'_>,
    platform: Platform,
    runner: &mut dyn Runner,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> Result<Completion> {
    let link = prepare(&scope)?;
    let opening = open::open(&platform, &link.link, runner);
    deliver(&link, args.json, opening, stdout, stderr)
}

fn prepare(scope: &StudioScope<'_>) -> Result<StudioLink> {
    let name = match &scope.target.provenance {
        TargetProvenance::Explicit { name } | TargetProvenance::Default { name } => name,
        TargetProvenance::Inline { .. } => {
            return Err(refusal(
                "target_invalid",
                "a Studio link names a registered target; register this one with `omnigraph target add`",
            ));
        }
    };
    let config = scope
        .operator
        .get(&mut std::io::sink())?
        .schema
        .as_ref()
        .filter(|config| config.targets.contains_key(name))
        .ok_or_else(|| {
            refusal(
                "target_unknown",
                format!("unknown target '{name}'; register it with `omnigraph target add {name}`"),
            )
        })?;
    let graph = scope
        .graph
        .or(config.targets[name].default_graph())
        .ok_or_else(|| {
            refusal(
                "graph_required",
                format!(
                    "target '{name}' has no default_graph; pass --graph ID to name the graph \
                     Studio opens"
                ),
            )
        })?;
    crate::helpers::require_graph_segment(graph)
        .map_err(|error| refusal("target_incompatible", error.to_string()))?;
    let destination = config.destination(name);
    let address: Vec<(&str, &str)> = match &destination {
        Some(Destination::Server { endpoint }) => vec![("server", endpoint)],
        Some(Destination::Cluster(cluster)) => {
            if cluster.endpoint.is_none() {
                return Err(refusal(
                    "target_incompatible",
                    format!(
                        "target '{name}' is control-only: it has no endpoint for its graphs; \
                         run `omnigraph target refresh {name}` once the cluster serves data"
                    ),
                ));
            }
            vec![
                ("api", &cluster.api),
                ("organization", &cluster.organization_id),
                ("cluster", &cluster.cluster_id),
                ("incarnation", &cluster.cluster_incarnation),
            ]
        }
        // Applicability refused every other kind before resolution ended.
        Some(Destination::Direct { .. }) | None => {
            return Err(refusal(
                "target_kind_unsupported",
                "studio opens a graph of a server or managed target",
            ));
        }
    };
    let link = link(&address, graph);
    if link.len() > omnigraph_config::STUDIO_LINK_MAX {
        return Err(refusal(
            "target_incompatible",
            format!(
                "target '{name}' makes a Studio link of {} bytes, and Studio reads links of at \
                 most {} bytes; give the target a shorter endpoint",
                link.len(),
                omnigraph_config::STUDIO_LINK_MAX
            ),
        ));
    }
    Ok(StudioLink {
        protocol: STUDIO_PROTOCOL,
        target: name.clone(),
        graph: graph.to_owned(),
        link,
    })
}

/// `omnigraph-studio://graph?<address>&graph=ID`, where the address names a
/// server (`server=URL`) or a managed cluster by its control plane
/// (`api=URL&organization=ORG&cluster=ID&incarnation=ID`), its URLs in the
/// canonical form `omnigraph_config::canonical_url` gives.
fn link(address: &[(&str, &str)], graph: &str) -> String {
    let parameters: Vec<String> = address
        .iter()
        .chain([&("graph", graph)])
        .map(|(name, value)| format!("{name}={}", query_value(value)))
        .collect();
    format!("{SCHEME}://graph?{}", parameters.join("&"))
}

/// Every byte outside RFC 3986's unreserved set is percent-encoded, so no
/// value can add a parameter or end the query.
fn query_value(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            encoded.push(byte as char);
        } else {
            encoded.push_str(&format!("%{byte:02X}"));
        }
    }
    encoded
}

fn deliver(
    link: &StudioLink,
    json: bool,
    opening: Opening,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> Result<Completion> {
    let reason = match opening {
        Opening::Opened => {
            if json {
                crate::output::write_json(link, stdout)?;
            } else {
                writeln!(stdout, "{}", link.link)?;
                writeln!(
                    stderr,
                    "opened Omnigraph Studio on graph '{}' of target '{}'",
                    link.graph, link.target
                )?;
            }
            return Ok(Completion::success());
        }
        Opening::Unavailable(reason) => reason,
    };
    let error = format!(
        "studio_unavailable: Omnigraph Studio did not open: {reason}; install it from \
         {INSTALL_URL}, then open the link"
    );
    if json {
        crate::output::write_json(
            &serde_json::json!({
                "error": error,
                "code": "studio_unavailable",
                "link": link.link,
                "install": INSTALL_URL,
            }),
            stdout,
        )?;
    } else {
        writeln!(stdout, "{}", link.link)?;
        writeln!(stderr, "{error}")?;
    }
    stdout.flush()?;
    stderr.flush()?;
    Ok(Completion::exit(REFUSED))
}

#[cfg(test)]
mod tests {
    use super::open::tests::{Recorded, exited};
    use super::*;
    use crate::targets::TargetBinding;

    #[test]
    fn a_link_names_a_graph_by_its_server_or_its_control_plane_and_cluster() {
        assert_eq!(
            link(
                &[("server", "https://graph.example.com/prefix")],
                "knowledge"
            ),
            "omnigraph-studio://graph?server=https%3A%2F%2Fgraph.example.com%2Fprefix&graph=knowledge"
        );
        assert_eq!(
            link(
                &[
                    ("api", "https://control.acme.example:8443/v1"),
                    ("organization", "org_A1"),
                    ("cluster", "cl-1"),
                    ("incarnation", "inc_2"),
                ],
                "notes"
            ),
            "omnigraph-studio://graph?api=https%3A%2F%2Fcontrol.acme.example%3A8443%2Fv1\
             &organization=org_A1&cluster=cl-1&incarnation=inc_2&graph=notes"
        );
        // A value cannot add a parameter or change the link's path.
        assert_eq!(query_value("a&b=c/d e?#:"), "a%26b%3Dc%2Fd%20e%3F%23%3A");
    }

    /// An operator home holding `targets` and one profile, `work`, and a
    /// target resolved from it.
    fn resolved(
        targets: &str,
        name: &str,
    ) -> (tempfile::TempDir, InvocationConfig, ResolvedTarget) {
        let home = tempfile::tempdir().unwrap();
        std::fs::write(
            home.path().join("config.yaml"),
            format!(
                "version: 1\nprofiles:\n  work:\n    api: HTTPS://Control.Acme.Example:443/v1/\n    \
                 organization_id: org_1\n    auth: {{provider: omnigraph}}\ntargets:\n{targets}"
            ),
        )
        .unwrap();
        let input = InvocationConfig::at(Some(home.path().to_owned()), None);
        let binding = input
            .get(&mut std::io::sink())
            .unwrap()
            .binding(name)
            .unwrap();
        let target = ResolvedTarget::new(binding, TargetProvenance::Explicit { name: name.into() });
        (home, input, target)
    }

    const STAGING: &str = "  staging:\n    kind: server\n    endpoint: https://graph.example.com\n    \
                           auth: {provider: token, source: {env: OG_STAGING_TOKEN}}\n    \
                           default_graph: knowledge\n";
    const STAGING_LINK: &str =
        "omnigraph-studio://graph?server=https%3A%2F%2Fgraph.example.com&graph=knowledge";
    const PROD: &str = "  prod:\n    kind: managed\n    profile: work\n    cluster_id: cl-1\n    \
                        cluster_incarnation: inc-1\n    endpoint: https://data.example\n";

    fn run_with(
        scope: StudioScope<'_>,
        json: bool,
        platform: Platform,
        runner: &mut Recorded,
    ) -> (Result<Completion>, String, String) {
        let (mut stdout, mut stderr) = (Vec::new(), Vec::new());
        let result = run(
            StudioArgs { json },
            scope,
            platform,
            runner,
            &mut stdout,
            &mut stderr,
        );
        (
            result,
            String::from_utf8(stdout).unwrap(),
            String::from_utf8(stderr).unwrap(),
        )
    }

    #[test]
    fn studio_opens_one_link_to_the_graph_the_target_names() {
        let (_home, input, target) = resolved(STAGING, "staging");
        let mut runner = Recorded::answering(vec![("open", exited(true, ""))]);
        let scope = StudioScope {
            operator: &input,
            target: &target,
            graph: Some("notes"),
        };
        let (result, stdout, _) = run_with(scope, true, Platform::MacOs, &mut runner);
        assert_eq!(result.unwrap(), Completion::success());
        let expected =
            "omnigraph-studio://graph?server=https%3A%2F%2Fgraph.example.com&graph=notes";
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&stdout).unwrap(),
            serde_json::json!({
                "protocol": 2,
                "target": "staging",
                "graph": "notes",
                "link": expected,
            })
        );
        // The opener receives the link and nothing else this command chose.
        assert_eq!(
            runner.calls,
            [vec![
                "open".to_owned(),
                "-b".into(),
                "com.modernrelay.omnigraph-studio".into(),
                expected.to_owned()
            ]]
        );

        // Without --graph, the target's default_graph.
        let mut runner = Recorded::answering(vec![("open", exited(true, ""))]);
        let scope = StudioScope {
            operator: &input,
            target: &target,
            graph: None,
        };
        let (result, stdout, stderr) = run_with(scope, false, Platform::MacOs, &mut runner);
        assert_eq!(result.unwrap(), Completion::success());
        assert_eq!(stdout, format!("{STAGING_LINK}\n"));
        assert!(stderr.contains("opened Omnigraph Studio"), "{stderr}");

        // A managed target is addressed by its control plane and cluster,
        // never its endpoint, with the profile's api in canonical form.
        let (_home, input, target) = resolved(PROD, "prod");
        let mut runner = Recorded::answering(vec![("open", exited(true, ""))]);
        let scope = StudioScope {
            operator: &input,
            target: &target,
            graph: Some("knowledge"),
        };
        let (result, stdout, _) = run_with(scope, false, Platform::MacOs, &mut runner);
        assert_eq!(result.unwrap(), Completion::success());
        assert_eq!(
            stdout,
            "omnigraph-studio://graph?api=https%3A%2F%2Fcontrol.acme.example%2Fv1\
             &organization=org_1&cluster=cl-1&incarnation=inc-1&graph=knowledge\n"
        );
    }

    #[test]
    fn without_a_handler_it_prints_the_link_and_refuses_studio_unavailable() {
        let (_home, input, target) = resolved(STAGING, "staging");
        for json in [true, false] {
            let mut runner = Recorded::answering(vec![("xdg-mime", exited(true, ""))]);
            let scope = StudioScope {
                operator: &input,
                target: &target,
                graph: None,
            };
            let (result, stdout, stderr) = run_with(
                scope,
                json,
                Platform::Freedesktop {
                    data_dirs: Vec::new(),
                },
                &mut runner,
            );
            assert_eq!(result.unwrap(), Completion::exit(REFUSED));
            // Only the handler was asked; nothing was opened.
            assert_eq!(runner.calls.len(), 1);
            assert_eq!(runner.calls[0][0], "xdg-mime");
            if json {
                let body: serde_json::Value = serde_json::from_str(&stdout).unwrap();
                assert_eq!(body["code"], "studio_unavailable");
                assert_eq!(body["install"], INSTALL_URL);
                assert_eq!(body["link"], STAGING_LINK);
                assert!(stderr.is_empty(), "{stderr}");
            } else {
                assert_eq!(stdout, format!("{STAGING_LINK}\n"));
                assert!(stderr.starts_with("studio_unavailable: "), "{stderr}");
                assert!(stderr.contains(INSTALL_URL), "{stderr}");
            }
        }
    }

    #[test]
    fn a_graph_studio_cannot_address_refuses_before_the_platform_is_asked() {
        let targets = format!(
            "{STAGING}{PROD}  bare:\n    kind: server\n    endpoint: https://bare.example\n    \
             auth: {{provider: anonymous}}\n  control:\n    kind: managed\n    profile: work\n    \
             cluster_id: cl-2\n    cluster_incarnation: inc-2\n    default_graph: knowledge\n"
        );
        let (_home, input, server) = resolved(&targets, "staging");
        let named = |name: &str| {
            let binding = input
                .get(&mut std::io::sink())
                .unwrap()
                .binding(name)
                .unwrap();
            ResolvedTarget::new(binding, TargetProvenance::Explicit { name: name.into() })
        };
        let inline = ResolvedTarget::new(
            server.binding.clone(),
            TargetProvenance::Inline {
                address: "./graph.omni".into(),
            },
        );
        let direct = ResolvedTarget::new(
            TargetBinding::DirectGraph {
                uri: "file:///srv/g.omni".into(),
                provider: crate::targets::StorageProvider::Local,
            },
            TargetProvenance::Explicit { name: "g".into() },
        );
        let (bare, prod, control) = (named("bare"), named("prod"), named("control"));
        for (target, graph, code, says) in [
            (&inline, None, "target_invalid", "registered target"),
            (&direct, None, "target_unknown", "unknown target 'g'"),
            (
                &server,
                Some("../etc"),
                "target_incompatible",
                "one path segment",
            ),
            (&bare, None, "graph_required", "pass --graph"),
            (&prod, None, "graph_required", "pass --graph"),
            (&control, None, "target_incompatible", "control-only"),
        ] {
            let mut runner = Recorded::default();
            let scope = StudioScope {
                operator: &input,
                target,
                graph,
            };
            let (result, stdout, _) = run_with(scope, true, Platform::MacOs, &mut runner);
            let error = result.unwrap_err();
            let error = error.downcast_ref::<crate::targets::TargetError>().unwrap();
            assert_eq!(error.code, code);
            assert!(error.to_string().contains(says), "{error}");
            assert!(stdout.is_empty());
            assert!(runner.calls.is_empty(), "{code}: {:?}", runner.calls);
        }
    }
}
