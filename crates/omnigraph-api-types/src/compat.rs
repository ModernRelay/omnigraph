//! What a build understands, in one table, and the rule every peer applies.
//!
//! The request carries everything it relies on, and the replica that executes
//! it refuses what it does not understand before any effects. Discovery
//! (`GET /healthz`) lists the same table for interfaces that grey out features;
//! it is a convenience, not a safety mechanism
//! ([the RFC](../../../docs/rfcs/2026-12-02-declared-client-contract.md)).
//!
//! Five rules:
//!
//! 1. Servers only add. Clients ignore unknown response fields and treat
//!    unknown enum values as `Unknown`. Servers reject unknown request fields
//!    and parameters.
//! 2. One integer per surface a peer chooses across, admitted as a range: the
//!    API envelope, the GQ language, the storage format, the CLI JSON
//!    protocols. The client sends the version it was built for; the server
//!    answers in it or refuses with its range.
//! 3. Anything else a request relies on is a name in `Omnigraph-Require`. The
//!    server refuses an unknown name with 400 before graph work.
//! 4. A behaviour change is opt-in by name, or the integer moves. No third kind.
//! 5. Proof is real binaries against each other (the release manifest and the
//!    cross-version matrix).

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

/// The lowest envelope version this build admits. Envelope `0` is the legacy
/// `Omnigraph-Http-Api: 0.14` header shape, served for the deprecation window.
pub const API_MIN: u32 = 0;

/// The highest envelope version this build admits; the one a request that names
/// none, and a discovery probe, is answered in.
pub const API_MAX: u32 = 1;

/// Envelope versions inside the range that are announced for removal. A version
/// stays listed for at least two released minors and 60 days before `API_MIN`
/// rises past it.
pub const API_DEPRECATED: &[u32] = &[0];

/// The lowest envelope version a client spells in `Omnigraph-Api`: version `0`
/// is the legacy header and is never written in the new one.
#[allow(clippy::absurd_extreme_comparisons)]
pub const API_HEADER_MIN: u32 = if API_MIN > 1 { API_MIN } else { 1 };

/// The GQ language a query that names none is written in, for ever: text from
/// before the header existed is GQ 2. Admitted only while the range holds it.
pub const GQ_UNNAMED: u32 = 2;

/// The lowest GQ language version this build compiles.
pub const GQ_MIN: u32 = 2;

/// The highest GQ language version this build compiles.
pub const GQ_MAX: u32 = 2;

/// The legacy header value that names envelope `0`.
pub const LEGACY_API_VALUE: &str = "0.14";

// `API_MIN` is 0 while envelope 0 is served and rises after the deprecation
// window, so these bounds are meaningful even where one is trivially true today.
#[allow(clippy::absurd_extreme_comparisons)]
const _: () = {
    assert!(API_MIN <= API_MAX);
    assert!(GQ_MIN <= GQ_MAX);
    let mut index = 0;
    while index < API_DEPRECATED.len() {
        assert!(API_DEPRECATED[index] >= API_MIN && API_DEPRECATED[index] <= API_MAX);
        index += 1;
    }
};

/// A name a request may carry in `Omnigraph-Require`: a behaviour the build
/// understands that changes nothing in the request's shape. The table is just
/// the names; a name is never reused for another behaviour, and removing one is
/// an envelope bump.
#[derive(Debug, Clone, Copy)]
pub struct Requirement {
    pub name: &'static str,
    /// One line for an interface that greys out features.
    pub summary: &'static str,
}

/// Every requirement this build understands, sorted by name (a test enforces it).
pub const REQUIREMENTS: &[Requirement] = &[
    Requirement {
        name: "schema.unique.scalars_only",
        summary: "Schema admission refuses a body-level `@unique` on a list or vector property.",
    },
    Requirement {
        name: "writes.card_minimum_on_every_write",
        summary: "A `@card` minimum is enforced for every written source node.",
    },
];

/// Whether `name` is a well-formed requirement name: dotted lowercase,
/// `[a-z][a-z0-9_]*(.[a-z][a-z0-9_]*)+`.
pub fn is_requirement_name(name: &str) -> bool {
    name.contains('.')
        && name.split('.').all(|part| {
            part.chars().next().is_some_and(|c| c.is_ascii_lowercase())
                && part
                    .chars()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
        })
}

/// The names of [`REQUIREMENTS`].
pub fn requirement_names() -> Vec<String> {
    REQUIREMENTS
        .iter()
        .map(|row| row.name.to_string())
        .collect()
}

/// An inclusive range of one integer surface (the GQ language).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct VersionRange {
    pub min: u32,
    pub max: u32,
}

impl VersionRange {
    pub fn admits(&self, version: u32) -> bool {
        (self.min..=self.max).contains(&version)
    }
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

/// The inclusive range of internal-schema (storage-format) stamps a server
/// serves, and the stamp it writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct InternalSchemaDeclaration {
    /// The stamp of a graph this binary creates, the highest it writes.
    pub writes: u32,
    /// The inclusive range of stamps normal open serves, lowest first.
    pub serves: [u32; 2],
}

/// What a build understands, as `GET /healthz` lists it and `omnigraph version
/// --json` reports it. A convenience for interfaces that grey out features;
/// a request never depends on having read it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct Declaration {
    /// The envelope versions this build admits.
    pub api: ApiRange,
    /// The GQ language versions this build compiles.
    pub gq: VersionRange,
    /// The storage-format stamps this build writes and serves.
    pub internal_schema: InternalSchemaDeclaration,
    /// Sorted names of the requirements this build understands.
    pub requirements: Vec<String>,
}

impl Declaration {
    /// The declaration of the server.
    pub fn server() -> Self {
        Self {
            api: ApiRange::current(),
            gq: VersionRange {
                min: GQ_MIN,
                max: GQ_MAX,
            },
            internal_schema: InternalSchemaDeclaration {
                writes: crate::build::INTERNAL_SCHEMA_WRITES,
                serves: crate::build::INTERNAL_SCHEMA_SERVES,
            },
            requirements: requirement_names(),
        }
    }

    /// The declaration of the CLI: the one envelope version it is built to
    /// send, and no requirement of its own.
    pub fn cli() -> Self {
        Self {
            api: ApiRange {
                min: API_MAX,
                max: API_MAX,
                deprecated: Vec::new(),
            },
            requirements: Vec::new(),
            ..Self::server()
        }
    }
}

/// The decimal text of `version`, the one spelling admission accepts.
pub fn version_text(version: u32) -> String {
    version.to_string()
}

/// The envelope version a header value names, or `None` when it is not the
/// canonical spelling: ASCII digits, no sign, no spaces, no leading zero.
pub fn parse_version(value: &[u8]) -> Option<u32> {
    let canonical = !value.is_empty()
        && value.iter().all(u8::is_ascii_digit)
        && (value.len() == 1 || value[0] != b'0');
    if !canonical {
        return None;
    }
    std::str::from_utf8(value).ok()?.parse().ok()
}

/// The envelope version a request names, if it names exactly one admitted one.
///
/// `omnigraph-api` carries an integer of `1` or more; the legacy
/// `omnigraph-http-api` header carries `0.14`, which is envelope `0`. Exactly
/// one of the two, exactly once: both, neither, a repeat, or a value that is not
/// canonical is refused. The received value is never echoed.
pub fn admit_envelope(api: &[&[u8]], legacy: &[&[u8]], range: &ApiRange) -> Option<u32> {
    let version = match (api, legacy) {
        ([value], []) => parse_version(value).filter(|version| *version >= 1)?,
        ([], [value]) if *value == LEGACY_API_VALUE.as_bytes() => 0,
        _ => return None,
    };
    range.admits(version).then_some(version)
}

/// The GQ language version a request names. None means [`GQ_UNNAMED`] (GQ 2)
/// for ever, so it is refused once the range no longer admits 2. More than one
/// header, or a value outside the range, is refused.
pub fn admit_gq(values: &[&[u8]], range: &VersionRange) -> Option<u32> {
    match values {
        [] => range.admits(GQ_UNNAMED).then_some(GQ_UNNAMED),
        [value] => parse_version(value).filter(|version| range.admits(*version)),
        _ => None,
    }
}

/// The names in an `Omnigraph-Require` header, or `None` when the header is
/// malformed (repeated, an empty or ill-formed name). Names are comma
/// separated; spaces around a name are ignored.
pub fn parse_requirements(values: &[&[u8]]) -> Option<Vec<String>> {
    match values {
        [] => Some(Vec::new()),
        [value] => std::str::from_utf8(value)
            .ok()?
            .split(',')
            .map(|name| {
                let name = name.trim();
                is_requirement_name(name).then(|| name.to_string())
            })
            .collect(),
        _ => None,
    }
}

/// The requested names this build does not understand.
pub fn unknown_requirements(requested: &[String]) -> Vec<String> {
    requested
        .iter()
        .filter(|name| !REQUIREMENTS.iter().any(|row| row.name == name.as_str()))
        .cloned()
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_table_is_sorted_unique_and_well_named() {
        for pair in REQUIREMENTS.windows(2) {
            assert!(
                pair[0].name < pair[1].name,
                "{} before {}",
                pair[0].name,
                pair[1].name
            );
        }
        for row in REQUIREMENTS {
            assert!(is_requirement_name(row.name), "{}", row.name);
            assert!(!row.summary.is_empty());
        }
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
    }

    #[test]
    fn the_envelope_is_one_integer_or_the_legacy_header() {
        let range = ApiRange {
            min: 0,
            max: 2,
            deprecated: vec![0],
        };
        assert_eq!(admit_envelope(&[b"1"], &[], &range), Some(1));
        assert_eq!(admit_envelope(&[b"2"], &[], &range), Some(2));
        assert_eq!(admit_envelope(&[], &[b"0.14"], &range), Some(0));
        // Both, neither, repeated, outside the range, not canonical, wrong legacy value.
        for (api, legacy) in [
            (vec![&b"1"[..]], vec![&b"0.14"[..]]),
            (vec![], vec![]),
            (vec![&b"1"[..], &b"1"[..]], vec![]),
            (vec![&b"3"[..]], vec![]),
            (vec![&b"0"[..]], vec![]),
            (vec![&b"01"[..]], vec![]),
            (vec![], vec![&b"0.13"[..]]),
            (vec![], vec![&b"0.14"[..], &b"0.14"[..]]),
        ] {
            assert_eq!(
                admit_envelope(&api, &legacy, &range),
                None,
                "{api:?} {legacy:?}"
            );
        }
        // After the window, envelope 0 is no longer admitted.
        let retired = ApiRange {
            min: 1,
            max: 2,
            deprecated: vec![],
        };
        assert_eq!(admit_envelope(&[], &[b"0.14"], &retired), None);
    }

    #[test]
    fn a_gq_language_is_an_integer_in_the_range() {
        let range = VersionRange { min: 2, max: 3 };
        assert_eq!(admit_gq(&[], &range), Some(2));
        // Unnamed text is GQ 2 for ever: refused once 2 is no longer admitted.
        assert_eq!(admit_gq(&[], &VersionRange { min: 3, max: 4 }), None);
        assert_eq!(admit_gq(&[b"3"], &range), Some(3));
        assert_eq!(admit_gq(&[b"4"], &range), None);
        assert_eq!(admit_gq(&[b"2", b"2"], &range), None);
        assert_eq!(admit_gq(&[b"x"], &range), None);
    }

    #[test]
    fn requirements_are_names_and_unknown_ones_are_found() {
        assert_eq!(parse_requirements(&[]), Some(vec![]));
        assert_eq!(
            parse_requirements(&[b"a.b, c.d"]),
            Some(vec!["a.b".to_string(), "c.d".to_string()])
        );
        for bad in [&b""[..], b"a.b,", b"A.b", b"ab", b"a.b;c.d", b"1.x"] {
            assert_eq!(parse_requirements(&[bad]), None, "{bad:?}");
        }
        assert_eq!(parse_requirements(&[b"a.b", b"c.d"]), None);
        let unknown = unknown_requirements(&[
            "writes.card_minimum_on_every_write".to_string(),
            "no.such_thing".to_string(),
        ]);
        assert_eq!(unknown, vec!["no.such_thing".to_string()]);
    }

    #[test]
    fn the_declaration_serializes_the_documented_keys() {
        let value = serde_json::to_value(Declaration::server()).unwrap();
        for key in ["api", "gq", "internal_schema", "requirements"] {
            assert!(value.get(key).is_some(), "{key}");
        }
        assert_eq!(value["api"]["min"], API_MIN);
        assert_eq!(value["api"]["max"], API_MAX);
        assert_eq!(
            value["api"]["deprecated"],
            serde_json::json!(API_DEPRECATED)
        );
        assert_eq!(Declaration::cli().api.min, API_MAX);
    }
}
