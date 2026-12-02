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

/// A named, client-visible rule the binary holds. Presence means the rule
/// holds; absence promises nothing. A name's meaning never changes: an
/// incompatible change removes the name and adds another, and removal is the
/// signal a client that required it refuses on.
///
/// Names state the rule, never a release or a pull request; they are dotted
/// lowercase and sorted in [`CAPABILITIES`]. A capability describes the
/// binary, never its configuration.
#[derive(Debug, Clone, Copy)]
pub struct Capability {
    pub name: &'static str,
    pub surface: Surface,
    pub summary: &'static str,
}

/// Every capability this build declares, sorted by name (a test enforces it).
/// CI diffs this table between the base and the head of a pull request and
/// requires each `!` changelog fragment to account for the difference.
pub const CAPABILITIES: &[Capability] = &[
    Capability {
        name: "cli.direct_write.requires_actor",
        surface: Surface::Cli,
        summary: "A direct write to a cluster graph under an installed policy needs `--as ACTOR`; without it the command is refused as `forbidden` before any effect.",
    },
    Capability {
        name: "http.if_actor_header",
        surface: Surface::Http,
        summary: "The server enforces `Omnigraph-If-Actor`: a request whose credential resolves to another actor is refused with `actor_mismatch` before graph lookup.",
    },
    Capability {
        name: "schema.unique.scalars_only",
        surface: Surface::Pg,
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
    /// The declaration of this build.
    pub fn current() -> Self {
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

fn parse_contract(value: &str) -> Option<(u64, u64)> {
    let (major, minor) = value.split_once('.')?;
    Some((major.parse().ok()?, minor.parse().ok()?))
}

/// Whether `value` has the form of a contract identifier, `<major>.<minor>`.
pub fn is_contract_identifier(value: &str) -> bool {
    parse_contract(value).is_some()
}

impl Direction {
    /// The direction of `client` against `server`, both contract identifiers.
    pub fn between(client: &str, server: &str) -> Self {
        match (parse_contract(client), parse_contract(server)) {
            (Some(client), Some(server)) if client > server => Self::ClientNewer,
            (Some(client), Some(server)) if client < server => Self::ClientOlder,
            _ => Self::Unknown,
        }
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
                    && capability.name.split('.').all(|part| !part.is_empty()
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
    fn the_contract_is_in_its_own_accepted_set() {
        assert!(HTTP_ACCEPTS.contains(&HTTP_CONTRACT));
        assert!(parse_contract(HTTP_CONTRACT).is_some());
    }

    #[test]
    fn declaration_serializes_the_documented_keys() {
        let value = serde_json::to_value(Declaration::current()).unwrap();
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
