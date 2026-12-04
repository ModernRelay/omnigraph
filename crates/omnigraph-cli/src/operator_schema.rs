//! The operator file, read through `omnigraph-config`, plus the checks whose
//! rules this CLI owns: graph ids, by the server's rule, and OAuth client
//! credentials, by the credential layer's.
//!
//! [`parse`] reads as every command does: fields this CLI does not know are
//! ignored. [`parse_strict`] refuses them, for `config validate` and for an
//! edit, which rewrites the file from these types and would drop them.

use std::path::Path;

pub(crate) use omnigraph_config::*;

#[cfg(test)]
mod tests;

/// Read an operator file, ignoring fields this CLI does not know.
pub(crate) fn parse(text: &str, base_dir: &Path) -> Result<OperatorConfig, ConfigError> {
    let config = omnigraph_config::read(text, base_dir)
        .map_err(explained)?
        .config;
    check(&config)?;
    Ok(config)
}

/// Read an operator file, refusing a field this CLI does not know.
pub(crate) fn parse_strict(text: &str, base_dir: &Path) -> Result<OperatorConfig, ConfigError> {
    let config = omnigraph_config::read(text, base_dir)
        .and_then(omnigraph_config::Reading::strict)
        .map_err(explained)?;
    check(&config)?;
    Ok(config)
}

/// [`parse_strict`] of the operator file at `path`, refused as an invalid
/// operator configuration: what `config validate` and every edit read.
pub(crate) fn parse_file_strict(text: &str, path: &Path) -> color_eyre::Result<OperatorConfig> {
    let base_dir = path.parent().unwrap_or(Path::new("."));
    parse_strict(text, base_dir).map_err(|error| {
        crate::targets::refusal(
            "target_config_invalid",
            format!("operator config '{}': {error}", path.display()),
        )
    })
}

/// The reader's refusals, said as this program's.
fn explained(error: ConfigError) -> ConfigError {
    let version = omnigraph_config::VERSION;
    match error {
        ConfigError::UnsupportedVersion { found } => ConfigError::Invalid(format!(
            "the operator file is version {found}, and this omnigraph reads version {version}; \
             use an omnigraph that reads version {found}"
        )),
        ConfigError::UnknownFields(paths) => ConfigError::Invalid(format!(
            "{}: not fields of operator file version {version} as this omnigraph knows it; \
             it ignores them when it reads the file, but refuses to validate or edit a file \
             that has them, since an edit would drop them. Update omnigraph, or remove them",
            paths.join(", ")
        )),
        error => error,
    }
}

fn invalid(path: &str, message: impl std::fmt::Display) -> ConfigError {
    ConfigError::Invalid(format!("{path}: {message}"))
}

fn check(config: &OperatorConfig) -> Result<(), ConfigError> {
    for (key, profile) in &config.profiles {
        if let AuthProfile::OauthClientCredentials {
            token_endpoint,
            client_id,
            scope,
            ..
        } = &profile.auth
        {
            crate::credential_sources::validate_client_credentials(
                token_endpoint,
                client_id,
                scope.as_deref(),
            )
            .map_err(|_| {
                invalid(
                    &format!("profiles.{key}.auth"),
                    "invalid client-credentials endpoint, client ID or scope",
                )
            })?;
        }
    }
    for (key, target) in &config.targets {
        if let Some(graph) = target.default_graph() {
            let served = !matches!(target, Target::Direct { .. });
            graph_id(graph, served, &format!("targets.{key}.default_graph"))?;
        }
    }
    for (key, alias) in &config.aliases {
        if let Some(graph) = &alias.graph {
            let served = !matches!(
                config.targets.get(&alias.target),
                Some(Target::Direct { .. })
            );
            graph_id(graph, served, &format!("aliases.{key}.graph"))?;
        }
    }
    Ok(())
}

/// A served graph may also be the system scope `og_catalog`; a graph of a
/// direct root may not.
fn graph_id(value: &str, served: bool, path: &str) -> Result<(), ConfigError> {
    let result = if served {
        crate::helpers::require_graph_segment(value)
    } else {
        omnigraph_server::GraphId::try_from(value).map(|_| ())
    };
    result.map_err(|error| invalid(path, error))
}
