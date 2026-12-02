//! The declaration: every fact a server states about what it speaks, in one
//! table. `GET /healthz` (the discovery document), `omnigraph version --json`,
//! the `Omnigraph-Api` envelope range in `openapi.json`, the stamp on every
//! response and the docs all derive from it.
//!
//! A server declares; a client decides; CI proves
//! ([the RFC](../../../docs/rfcs/2026-12-02-declared-client-contract.md)).
//! Declaration is descriptive; admission is exact, stateless and by range.
//!
//! Two primitives that never overlap:
//!
//! - the **envelope version**, a small integer covering only what every
//!   request depends on (headers, authentication, error shape, framing),
//!   decoupled from release numbers; and
//! - **capabilities**, named promises a client can choose to depend on.
//!
//! Everything behavioural is a capability. Any other behaviour change stays
//! compatible or bumps the envelope.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use utoipa::ToSchema;

/// The lowest envelope version this build admits.
pub const API_MIN: u32 = 1;

/// The highest envelope version this build admits; the one it answers in when
/// a request names none.
pub const API_MAX: u32 = 1;

/// Envelope versions inside the range that are announced for removal. A
/// version stays listed here for at least two released minors and 60 days
/// before `API_MIN` rises past it.
pub const API_DEPRECATED: &[u32] = &[];

/// The GQ language versions this build compiles, lowest first.
pub const GQ_LANGUAGES: &[&str] = &["2"];

const _: () = {
    assert!(API_MIN >= 1 && API_MIN <= API_MAX);
    let mut index = 0;
    while index < API_DEPRECATED.len() {
        assert!(API_DEPRECATED[index] >= API_MIN && API_DEPRECATED[index] <= API_MAX);
        index += 1;
    }
    assert!(!GQ_LANGUAGES.is_empty());
};

/// The decimal text of `value`, the one spelling admission accepts.
pub fn version_text(value: u32) -> String {
    value.to_string()
}

/// The envelope version a header value names, or `None` when it is not the
/// canonical spelling: ASCII digits, no sign, no spaces, no leading zero.
/// Admission compares nothing else, so `+1` and `01` are not `1`.
pub fn parse_version(value: &[u8]) -> Option<u32> {
    let canonical = !value.is_empty()
        && value.iter().all(u8::is_ascii_digit)
        && (value.len() == 1 || value[0] != b'0');
    if !canonical {
        return None;
    }
    std::str::from_utf8(value).ok()?.parse().ok()
}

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

/// The envelope versions a build admits. A server accepts any version in
/// `min..=max` and answers in the one the client asked for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ApiRange {
    /// The lowest version admitted.
    pub min: u32,
    /// The highest version admitted.
    pub max: u32,
    /// Versions in the range that are announced for removal.
    #[serde(default)]
    pub deprecated: Vec<u32>,
}

impl ApiRange {
    /// The range of this build.
    pub fn current() -> Self {
        Self {
            min: API_MIN,
            max: API_MAX,
            deprecated: API_DEPRECATED.to_vec(),
        }
    }

    /// Whether `version` is admitted.
    pub fn admits(&self, version: u32) -> bool {
        (self.min..=self.max).contains(&version)
    }
}

/// The discovery document: what a build declares. One struct, served by
/// `GET /healthz` (its fields spelled out in `HealthOutput`, one flat schema)
/// and by `omnigraph version --json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct Declaration {
    /// The envelope versions this build admits.
    pub api: ApiRange,
    /// The GQ language versions this build compiles, lowest first.
    pub gq_languages: Vec<String>,
    /// The storage-format stamps this build writes and serves.
    pub internal_schema: InternalSchemaDeclaration,
    /// Sorted names of the client-visible promises this build holds.
    pub capabilities: Vec<String>,
    /// The digest every response carries in `omnigraph-capabilities`, so a
    /// client can tell after the fact that the build that answered holds the
    /// capability set it discovered.
    pub capabilities_digest: String,
}

/// The first 16 hex characters of the SHA-256 of the sorted capability names
/// joined by newlines.
pub fn capabilities_digest(names: &[impl AsRef<str>]) -> String {
    let mut sorted: Vec<&str> = names.iter().map(AsRef::as_ref).collect();
    sorted.sort_unstable();
    let digest = Sha256::digest(sorted.join("\n").as_bytes());
    digest[..8]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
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
        let capabilities: Vec<String> = CAPABILITIES
            .iter()
            .filter(|capability| capability.status == Status::Active && declares(capability.holder))
            .map(|capability| capability.name.to_string())
            .collect();
        Self {
            api: ApiRange::current(),
            gq_languages: GQ_LANGUAGES.iter().map(|value| value.to_string()).collect(),
            internal_schema: InternalSchemaDeclaration {
                writes: crate::build::INTERNAL_SCHEMA_WRITES,
                serves: crate::build::INTERNAL_SCHEMA_SERVES,
            },
            capabilities_digest: capabilities_digest(&capabilities),
            capabilities,
        }
    }
}

/// How a client's envelope versions relate to a server's range: the side to
/// upgrade.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum Direction {
    /// Every version the client speaks is above the server's range: upgrade the
    /// server.
    ClientNewer,
    /// Every version the client speaks is below the server's range: upgrade the
    /// client.
    ClientOlder,
    /// The sets interleave or one is unknown: there is no single older side.
    Unknown,
}

impl Direction {
    /// The side to upgrade when no version the client speaks is in `server`'s
    /// range. Defined only when the two are wholly ordered.
    pub fn between(client_speaks: &[u32], server: &ApiRange) -> Self {
        match (client_speaks.iter().max(), client_speaks.iter().min()) {
            (Some(&highest), _) if highest < server.min => Self::ClientOlder,
            (_, Some(&lowest)) if lowest > server.max => Self::ClientNewer,
            _ => Self::Unknown,
        }
    }
}

/// The highest version a client that speaks `speaks` may use against `server`:
/// the highest in both. The one rule every client applies.
pub fn negotiated(speaks: &[u32], server: &ApiRange) -> Option<u32> {
    speaks
        .iter()
        .copied()
        .filter(|version| server.admits(*version))
        .max()
}

/// The names in `required` that `capabilities` lacks.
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
    fn the_declaration_serializes_the_documented_keys() {
        let value = serde_json::to_value(Declaration::server()).unwrap();
        let object = value.as_object().unwrap();
        for key in [
            "api",
            "gq_languages",
            "internal_schema",
            "capabilities",
            "capabilities_digest",
        ] {
            assert!(object.contains_key(key), "{key}");
        }
        assert_eq!(value["api"]["min"], API_MIN);
        assert_eq!(value["api"]["max"], API_MAX);
    }

    #[test]
    fn versions_have_one_spelling() {
        assert_eq!(parse_version(b"1"), Some(1));
        assert_eq!(parse_version(b"10"), Some(10));
        for bad in [
            &b"+1"[..],
            b"01",
            b"0.18",
            b"1 ",
            b" 1",
            b"1,1",
            b"",
            b"x",
            b"-1",
            b"4294967296",
        ] {
            assert_eq!(parse_version(bad), None, "{bad:?}");
        }
        assert_eq!(
            version_text(API_MAX).as_bytes(),
            crate::API_VERSION.as_bytes()
        );
    }

    #[test]
    fn admission_is_membership_in_the_range() {
        let range = ApiRange {
            min: 2,
            max: 4,
            deprecated: vec![2],
        };
        assert!(!range.admits(1));
        assert!(range.admits(2) && range.admits(4));
        assert!(!range.admits(5));
        assert_eq!(negotiated(&[1, 3, 9], &range), Some(3));
        assert_eq!(negotiated(&[1], &range), None);
    }

    #[test]
    fn direction_exists_only_for_wholly_ordered_sets() {
        let server = ApiRange {
            min: 3,
            max: 4,
            deprecated: vec![],
        };
        assert_eq!(Direction::between(&[1, 2], &server), Direction::ClientOlder);
        assert_eq!(Direction::between(&[5, 6], &server), Direction::ClientNewer);
        assert_eq!(Direction::between(&[2, 5], &server), Direction::Unknown);
        assert_eq!(Direction::between(&[], &server), Direction::Unknown);
    }

    #[test]
    fn the_digest_is_stable_and_order_independent() {
        assert_eq!(
            capabilities_digest(&["b.x", "a.y"]),
            capabilities_digest(&["a.y", "b.x"])
        );
        assert_ne!(capabilities_digest(&["a.y"]), capabilities_digest(&["a.z"]));
        assert_eq!(capabilities_digest(&["a.y"]).len(), 16);
        assert_eq!(missing_capabilities(&["a.b", "c.d"], &["a.b"]), vec!["c.d"]);
    }
}
