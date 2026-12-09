//! The identifiers an operator file and a Studio link name, and the rules
//! that admit them. This crate owns each rule; the server, the cluster
//! configuration, the CLI and Studio apply it from here.

/// Maximum length of a graph id.
pub const GRAPH_ID_MAX_LEN: usize = 64;

/// Route names a graph id may not take, though the character rule admits
/// them.
const RESERVED_GRAPH_IDS: [&str; 4] = ["policies", "healthz", "openapi", "graphs"];

/// The graph a server serves its catalogue as. A served graph is a graph id
/// or this scope; the scope is no graph of a direct root.
pub const CATALOGUE_SCOPE: &str = "og_catalog";

/// Why `value` is not a graph id a server serves, or `None` when it is one:
/// 1–64 ASCII letters, digits or hyphens (`^[a-zA-Z0-9-]{1,64}$`), and not a
/// reserved route name.
///
/// The engine reserves every filename starting with `_` at the graph root
/// (`_schema.pg`, `__manifest/`, `__recovery/`, ...), so an id contains no
/// underscore at all. Path traversal (`..`, `/`) and dot-containing names
/// (`openapi.json`) are unrepresentable.
pub fn graph_id_violation(value: &str) -> Option<String> {
    if value.is_empty() {
        return Some("graph_id must not be empty".to_string());
    }
    if value.len() > GRAPH_ID_MAX_LEN {
        return Some(format!(
            "graph_id '{value}' is {} chars; max {GRAPH_ID_MAX_LEN}",
            value.len()
        ));
    }
    if !value
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
    {
        return Some(format!(
            "graph_id '{value}' must match ^[a-zA-Z0-9-]{{1,64}}$ — \
             no underscores (engine reserves them), no path separators, no unicode"
        ));
    }
    if RESERVED_GRAPH_IDS.contains(&value) {
        return Some(format!(
            "graph_id '{value}' is reserved (would collide with engine-managed names or \
             future cluster routes)"
        ));
    }
    None
}

/// Why `value` is not a graph a served target (a server or a managed
/// cluster) addresses, or `None` when it is one: a graph id, or the
/// [`CATALOGUE_SCOPE`].
pub fn served_graph_violation(value: &str) -> Option<String> {
    if value == CATALOGUE_SCOPE {
        return None;
    }
    graph_id_violation(value)
        .map(|violation| format!("a graph name is one path segment; {violation}"))
}

/// Maximum length of an id a control plane gives: an organization's, a
/// cluster's or a cluster incarnation's.
pub const MANAGED_ID_MAX_LEN: usize = 128;

/// Whether `value` is an id a control plane gives (an organization's, a
/// cluster's or a cluster incarnation's): 1–[`MANAGED_ID_MAX_LEN`] ASCII
/// letters, digits, underscores or hyphens.
pub fn is_managed_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MANAGED_ID_MAX_LEN
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}
