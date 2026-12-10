//! The operator file, read through `omnigraph-config`, which owns every rule
//! of the file, so this CLI and Studio refuse the same files.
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
    omnigraph_config::read(text, base_dir)
        .map(|reading| reading.config)
        .map_err(explained)
}

/// Read an operator file, refusing a field this CLI does not know.
pub(crate) fn parse_strict(text: &str, base_dir: &Path) -> Result<OperatorConfig, ConfigError> {
    omnigraph_config::read(text, base_dir)
        .and_then(omnigraph_config::Reading::strict)
        .map_err(explained)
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
