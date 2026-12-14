//! The graph id rules.
//!
//! [`graph_id_violation`] is the server's rule, the one predicate the server's
//! `GraphId` applies: 1–64 ASCII letters, digits or hyphens
//! (`^[a-zA-Z0-9-]{1,64}$`), and not a reserved name. `omnigraph-config` owns
//! it, so the operator file and Studio admit the graph ids the server does.
//!
//! [`declared_graph_id_violation`] is the rule for a graph `cluster.yaml`
//! declares: the server's rule and a letter first, so an id that validates is
//! one the server serves and one deployment addresses and recorded state
//! accept.
//!
//! The engine reserves every filename starting with `_` at the graph root
//! (`_schema.pg`, `__manifest/`, `__recovery/`, ...), so an id contains no
//! underscore at all. Path traversal (`..`, `/`) and dot-containing names
//! (`openapi.json`) are unrepresentable. The reserved names are the route
//! prefixes and top-level endpoint names the character rule alone would admit.

pub use omnigraph_config::{GRAPH_ID_MAX_LEN, graph_id_violation};

/// Why `value` cannot be declared as a graph in `cluster.yaml`, or `None` when
/// it can: the server's rule ([`graph_id_violation`]) and a letter first.
///
/// Deployment addresses and recorded state check graph ids with the wider
/// resource-name grammar (`config::validate_id`: a letter or `_` first, then
/// letters, digits, `_` or `-`). That stays wider on purpose: a graph an older
/// binary applied under an id this rule refuses must still be removable by
/// taking it out of `cluster.yaml`. Every id this rule admits is inside that
/// grammar.
pub(crate) fn declared_graph_id_violation(value: &str) -> Option<String> {
    graph_id_violation(value).or_else(|| {
        (!value.starts_with(|ch: char| ch.is_ascii_alphabetic()))
            .then(|| format!("graph_id '{value}' must start with an ASCII letter"))
    })
}

/// Logical graph ID in a managed root's leaf. The ledger identifies which
/// incarnation is current; parsing a well-formed name grants no authority.
pub(crate) fn managed_graph_id(leaf: &str) -> Option<&str> {
    let (graph, incarnation) = leaf.strip_suffix(".omni")?.rsplit_once('.')?;
    let id = incarnation.parse::<ulid::Ulid>().ok()?;
    (id.to_string() == incarnation && declared_graph_id_violation(graph).is_none()).then_some(graph)
}
