//! The declaration: every fact a server states about what it speaks, in one
//! table. `GET /healthz`, `omnigraph version --json`, the contract header, the
//! header enum in `openapi.json` and the docs all derive from it.
//!
//! A server declares; a client decides; CI proves
//! ([the RFC](../../../docs/rfcs/2026-12-02-declared-client-contract.md)).
//! Declaration is descriptive: the server still admits a request statelessly,
//! by exact membership in [`HTTP_ACCEPTS`].

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

/// The HTTP contract this build speaks: the release minor that first served
/// this wire shape. The literal lives in [`crate::HTTP_API_CONTRACT`], where
/// release tooling and the docs check already read it; this is the table's
/// name for it. It moves only for a shape break that CI classifies, or
/// once as the declared baseline reset of 0.18; never for behaviour (a
/// [`Capability`]), GQ language, or storage.
pub const HTTP_CONTRACT: &str = crate::HTTP_API_CONTRACT;

/// The contracts a protected request may name. Today one element, so
/// admission is exact; widening it is a server change that every client
/// already reads as set membership.
pub const HTTP_ACCEPTS: &[&str] = &[HTTP_CONTRACT];

// The singleton is the only supported case: `accepts == [served]`. Widening it
// needs, per added contract, one implemented request/response codec, explicit
// response stamping on success and refusal, and a real-server matrix test (the
// RFC's Admission section). Until then the build refuses to compile a wider set.
const _: () = {
    assert!(HTTP_ACCEPTS.len() == 1);
    assert!(is_contract_bytes(HTTP_CONTRACT.as_bytes()));
};

/// The GQ language this build compiles, or `None` for GQ 2.
pub const GQ_LANGUAGE: Option<&str> = None;

/// The surface a change or capability belongs to. The same names tag
/// changelog fragments (`<!-- compat: surface=... -->`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Surface {
    Http,
    Cli,
    Gq,
    Pg,
    ClusterYaml,
    Policy,
    StorageFormat,
}

impl Surface {
    pub const ALL: [Surface; 7] = [
        Self::Http,
        Self::Cli,
        Self::Gq,
        Self::Pg,
        Self::ClusterYaml,
        Self::Policy,
        Self::StorageFormat,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::Cli => "cli",
            Self::Gq => "gq",
            Self::Pg => "pg",
            Self::ClusterYaml => "cluster_yaml",
            Self::Policy => "policy",
            Self::StorageFormat => "storage_format",
        }
    }
}

/// Whether a registered capability is declared by this build.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    /// The build declares it: the promise in `summary` holds.
    Active,
    /// The rule no longer holds. The row stays, so the name is never given a
    /// different promise; it may return only with the identical promise.
    Retired,
}

/// Which binary declares a capability: the one that holds the promise.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Holder {
    /// The server: `GET /healthz`.
    Server,
    /// The CLI: `omnigraph version --json`.
    Cli,
    /// Both embed the engine that holds it.
    Both,
}

/// A registered, client-visible rule. Presence in a declaration means the rule
/// holds; absence promises nothing. A name's promise (`summary`) and `surface`
/// never change: an incompatible change retires the name and registers
/// another, and a client that required the retired name refuses.
///
/// Names state an observable decision a consumer makes, including its
/// condition, never a release or a pull request. They are dotted lowercase
/// (`[a-z][a-z0-9_]*(.[a-z][a-z0-9_]*)+`, the grammar
/// `scripts/check-compat-fragments.py` enforces too) and sorted in
/// [`CAPABILITIES`]. A capability describes the binary, never its
/// configuration. Rows are never deleted: a deleted row would free its name.
#[derive(Debug, Clone, Copy)]
pub struct Capability {
    pub name: &'static str,
    pub surface: Surface,
    pub holder: Holder,
    pub status: Status,
    /// The immutable promise.
    pub summary: &'static str,
    /// The conformance test that proves the promise, `path/to/file.rs::fn_name`.
    /// An active capability without one cannot be declared.
    pub test: &'static str,
}

/// The capability registry, sorted by name (a test enforces it). The
/// declaration lists the [`Status::Active`] rows. CI diffs this table between
/// the base and the head of a pull request, requires changelog fragments to
/// account for the difference, and rejects a changed promise or a deleted row.
pub const CAPABILITIES: &[Capability] = &[
    Capability {
        name: "cli.direct_write.requires_actor_under_policy",
        surface: Surface::Cli,
        holder: Holder::Cli,
        status: Status::Active,
        test: "crates/omnigraph-cli/tests/integration/cli_data.rs::direct_writes_to_a_cluster_graph_obey_its_applied_policy_issue_1414",
        summary: "When the target graph has an applied policy, a direct write to a cluster graph needs `--as ACTOR`; without it the command is refused as `forbidden` before any effect.",
    },
    Capability {
        name: "http.if_actor_header",
        surface: Surface::Http,
        holder: Holder::Server,
        status: Status::Active,
        test: "crates/omnigraph-cli/tests/integration/cli_data.rs::as_on_a_served_write_asserts_the_actor",
        summary: "The server enforces `Omnigraph-If-Actor`: a request whose credential resolves to another actor is refused with `actor_mismatch` before graph lookup.",
    },
    Capability {
        name: "schema.unique.scalars_only",
        surface: Surface::Pg,
        holder: Holder::Both,
        status: Status::Active,
        test: "crates/omnigraph-compiler/src/schema/parser_tests.rs::test_reject_body_unique_containing_blob_list_or_vector_property_issue_1305",
        summary: "Schema admission refuses a body-level `@unique` on a list or vector property.",
    },
];

/// The inclusive range of internal-schema (storage-format) stamps a server
/// serves, and the stamp it writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct InternalSchemaDeclaration {
    /// The stamp of a graph this binary creates, the highest it writes.
    pub writes: u32,
    /// The inclusive range of stamps normal open serves, lowest first.
    pub serves: [u32; 2],
}

/// What a build declares. One struct, serialized by `/healthz` (flattened into
/// its body) and by `omnigraph version --json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct Declaration {
    /// The HTTP contract this build speaks and stamps on every response.
    pub http_contract: String,
    /// The contracts a protected request may name; a client checks that its
    /// own contract is a member.
    pub http_accepts: Vec<String>,
    /// The GQ language this build compiles; absent means GQ 2.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gq_language: Option<String>,
    /// The storage-format stamps this build writes and serves.
    pub internal_schema: InternalSchemaDeclaration,
    /// Sorted names of the client-visible rules this build holds.
    pub capabilities: Vec<String>,
}

impl Declaration {
    /// The declaration of the server: its Active rows held by the server.
    pub fn server() -> Self {
        Self::of(|holder| holder != Holder::Cli)
    }

    /// The declaration of the CLI: its Active rows held by the CLI.
    pub fn cli() -> Self {
        Self::of(|holder| holder != Holder::Server)
    }

    fn of(declares: impl Fn(Holder) -> bool) -> Self {
        Self {
            http_contract: HTTP_CONTRACT.to_string(),
            http_accepts: HTTP_ACCEPTS.iter().map(|value| value.to_string()).collect(),
            gq_language: GQ_LANGUAGE.map(str::to_string),
            internal_schema: InternalSchemaDeclaration {
                writes: crate::build::INTERNAL_SCHEMA_WRITES,
                serves: crate::build::INTERNAL_SCHEMA_SERVES,
            },
            capabilities: CAPABILITIES
                .iter()
                .filter(|capability| {
                    capability.status == Status::Active && declares(capability.holder)
                })
                .map(|capability| capability.name.to_string())
                .collect(),
        }
    }
}

/// How a client's contract relates to a server's, by numeric order of
/// `(major, minor)`: the side to upgrade.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum Direction {
    /// The client speaks a newer contract than the server: upgrade the server.
    ClientNewer,
    /// The client speaks an older contract than the server: upgrade the client.
    ClientOlder,
    /// An identifier did not parse, so no order exists.
    Unknown,
}

/// The one grammar of a contract identifier: `<major>.<minor>`, each a
/// decimal without sign, spaces or leading zeros (`0` alone is fine). Admission
/// compares bytes; this keeps `+0.18` and `00.18` from parsing to the same
/// order as `0.18`.
const fn is_contract_bytes(value: &[u8]) -> bool {
    let mut dots = 0;
    let mut digits = 0;
    let mut leading_zero = false;
    let mut index = 0;
    while index < value.len() {
        let byte = value[index];
        if byte == b'.' {
            if digits == 0 || dots == 1 {
                return false;
            }
            dots += 1;
            digits = 0;
            leading_zero = false;
        } else if byte.is_ascii_digit() {
            if leading_zero {
                return false;
            }
            leading_zero = digits == 0 && byte == b'0';
            digits += 1;
        } else {
            return false;
        }
        index += 1;
    }
    dots == 1 && digits > 0
}

fn parse_contract(value: &str) -> Option<(u64, u64)> {
    if !is_contract_bytes(value.as_bytes()) {
        return None;
    }
    let (major, minor) = value.split_once('.')?;
    Some((major.parse().ok()?, minor.parse().ok()?))
}

/// Whether `value` has the form of a contract identifier, `<major>.<minor>`.
pub fn is_contract_identifier(value: &str) -> bool {
    parse_contract(value).is_some()
}

impl Direction {
    /// The side to upgrade when no contract of the client is in the server's
    /// accepted set. Defined only when the two sets are wholly ordered: every
    /// client contract below every accepted one (`ClientOlder`), or every client
    /// contract above (`ClientNewer`). Interleaved or disjoint-but-mixed sets,
    /// and any identifier that does not parse, give `Unknown`: there is no
    /// single older side, and the advice comes from the accepted contracts.
    pub fn between_sets(
        client_speaks: &[impl AsRef<str>],
        server_accepts: &[impl AsRef<str>],
    ) -> Self {
        let parse = |values: &[_]| -> Option<Vec<(u64, u64)>> {
            let parsed: Option<Vec<_>> = values.iter().map(|v: &&str| parse_contract(v)).collect();
            parsed.filter(|parsed| !parsed.is_empty())
        };
        let client: Vec<&str> = client_speaks.iter().map(AsRef::as_ref).collect();
        let server: Vec<&str> = server_accepts.iter().map(AsRef::as_ref).collect();
        let (Some(client), Some(server)) = (parse(&client), parse(&server)) else {
            return Self::Unknown;
        };
        let (client_max, client_min) = (client.iter().max(), client.iter().min());
        let (server_max, server_min) = (server.iter().max(), server.iter().min());
        match (client_max, client_min, server_max, server_min) {
            (Some(cmax), _, _, Some(smin)) if cmax < smin => Self::ClientOlder,
            (_, Some(cmin), Some(smax), _) if cmin > smax => Self::ClientNewer,
            _ => Self::Unknown,
        }
    }

    /// The direction of one client contract against one server contract.
    pub fn between(client: &str, server: &str) -> Self {
        Self::between_sets(&[client], &[server])
    }
}

/// Whether a client that speaks `speaks` may use a server that accepts
/// `accepts`: the highest contract in both, if any. The one rule every client
/// applies.
pub fn negotiated<'a>(speaks: &[&'a str], accepts: &[impl AsRef<str>]) -> Option<&'a str> {
    speaks
        .iter()
        .copied()
        .filter(|value| accepts.iter().any(|accepted| accepted.as_ref() == *value))
        .max_by_key(|value| parse_contract(value))
}

/// The names in `required` the server's declared `capabilities` lack.
pub fn missing_capabilities<'a>(
    required: &[&'a str],
    capabilities: &[impl AsRef<str>],
) -> Vec<&'a str> {
    required
        .iter()
        .copied()
        .filter(|name| !capabilities.iter().any(|have| have.as_ref() == *name))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capabilities_are_sorted_unique_dotted_lowercase() {
        for pair in CAPABILITIES.windows(2) {
            assert!(
                pair[0].name < pair[1].name,
                "{} before {}",
                pair[0].name,
                pair[1].name
            );
        }
        for capability in CAPABILITIES {
            assert!(
                capability.name.contains('.')
                    && capability.name.split('.').all(|part| part
                        .chars()
                        .next()
                        .is_some_and(|c| c.is_ascii_lowercase())
                        && part
                            .chars()
                            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')),
                "{} is not a dotted lowercase name",
                capability.name
            );
            assert!(!capability.summary.is_empty());
        }
    }

    #[test]
    fn capability_registry_obeys_its_own_rules() {
        for capability in CAPABILITIES {
            assert!(
                !capability.test.is_empty(),
                "{} names no conformance test",
                capability.name
            );
            let (file, function) = capability.test.split_once("::").expect("path::fn");
            let source = std::fs::read_to_string(
                std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("../..")
                    .join(file),
            )
            .unwrap_or_else(|error| panic!("{}: {file}: {error}", capability.name));
            assert!(
                source.contains(&format!("fn {function}(")),
                "{}: {file} has no fn {function}",
                capability.name
            );
        }
        // Every active row is declared by at least one binary.
        let declared: std::collections::BTreeSet<String> = Declaration::server()
            .capabilities
            .into_iter()
            .chain(Declaration::cli().capabilities)
            .collect();
        let active: std::collections::BTreeSet<String> = CAPABILITIES
            .iter()
            .filter(|capability| capability.status == Status::Active)
            .map(|capability| capability.name.to_string())
            .collect();
        assert_eq!(declared, active);
    }

    #[test]
    fn the_contract_is_in_its_own_accepted_set() {
        assert!(HTTP_ACCEPTS.contains(&HTTP_CONTRACT));
        assert!(parse_contract(HTTP_CONTRACT).is_some());
    }

    #[test]
    fn declaration_serializes_the_documented_keys() {
        let value = serde_json::to_value(Declaration::server()).unwrap();
        let object = value.as_object().unwrap();
        for key in [
            "http_contract",
            "http_accepts",
            "internal_schema",
            "capabilities",
        ] {
            assert!(object.contains_key(key), "{key}");
        }
        assert!(!object.contains_key("gq_language"), "absent means GQ 2");
    }

    #[test]
    fn direction_orders_numerically() {
        assert_eq!(Direction::between("0.18", "0.14"), Direction::ClientNewer);
        assert_eq!(Direction::between("0.9", "0.18"), Direction::ClientOlder);
        assert_eq!(Direction::between("0.18", "0.18"), Direction::Unknown);
        assert_eq!(Direction::between("x", "0.18"), Direction::Unknown);
        // Disjoint but interleaved sets have no single older side.
        assert_eq!(
            Direction::between_sets(&["0.18", "0.20"], &["0.19"]),
            Direction::Unknown
        );
        assert_eq!(
            Direction::between_sets(&["0.18", "0.19"], &["0.20", "0.21"]),
            Direction::ClientOlder
        );
        assert_eq!(
            Direction::between_sets(&["0.20"], &["0.17", "0.18"]),
            Direction::ClientNewer
        );
    }

    #[test]
    fn identifiers_have_one_spelling() {
        for good in ["0.18", "0.0", "1.10", "10.2"] {
            assert!(is_contract_identifier(good), "{good}");
        }
        for bad in [
            "+0.18",
            "00.18",
            "0.018",
            "0.18.1",
            "0.",
            ".18",
            "0.18 ",
            "0.18, 0.18",
            "",
            "x.y",
        ] {
            assert!(!is_contract_identifier(bad), "{bad:?}");
        }
    }

    #[test]
    fn negotiation_is_set_membership() {
        assert_eq!(negotiated(&["0.18"], &["0.18"]), Some("0.18"));
        assert_eq!(negotiated(&["0.18"], &["0.14"]), None);
        assert_eq!(
            negotiated(&["0.17", "0.18"], &["0.17", "0.18", "0.19"]),
            Some("0.18")
        );
        assert_eq!(missing_capabilities(&["a.b", "c.d"], &["a.b"]), vec!["c.d"]);
    }
}
