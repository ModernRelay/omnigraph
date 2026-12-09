//! Cookbooks: complete example graphs, each a folder of the cookbooks
//! repository holding a cluster source, a seed and the copy the website shows
//! for it. That repository is their one source. The CLI reads it at the one
//! commit it pins ([`archive::COMMIT`]), and reads a local folder as it is.
//!
//! `cookbook list` lists the cookbooks at the pinned commit; `init --cookbook`
//! makes a working local graph from one ([`init`]).

mod archive;
mod init;
mod layout;
mod output;

use std::io::Write;
use std::path::{Path, PathBuf};

use clap::Subcommand;
use omnigraph_api_types::{DispositionAction, DispositionEffects, DispositionOutput};
use serde::Serialize;

pub(crate) use init::run_init;
use layout::Cookbook;

use crate::app::Completion;

#[derive(Debug, Subcommand)]
pub(crate) enum CookbookCommand {
    /// List the cookbooks at the commit of the cookbooks repository this CLI
    /// pins, from each one's `site.json`; fetches that commit over HTTPS.
    List {
        #[arg(long)]
        json: bool,
    },
}

pub(crate) async fn run(
    command: CookbookCommand,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> color_eyre::Result<Completion> {
    let CookbookCommand::List { json } = command;
    match pinned().await.and_then(|pinned| pinned.all()) {
        Ok(cookbooks) => {
            output::write_list(&cookbooks, json, stdout)?;
            Ok(Completion::success())
        }
        Err(failure) => failure.emit(json, stdout, stderr),
    }
}

/// Where a cookbook was read from.
#[derive(Debug, Clone, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum Origin {
    /// A folder of the repository at the commit this CLI pins.
    Pinned {
        repository: &'static str,
        commit: &'static str,
    },
    /// A local folder, read as it is.
    Folder { path: String },
}

impl Origin {
    const PINNED: Self = Self::Pinned {
        repository: archive::REPOSITORY,
        commit: archive::COMMIT,
    };
}

/// The cookbooks repository at the pinned commit, unpacked into a directory
/// that is removed when this is dropped.
struct Pinned {
    unpacked: tempfile::TempDir,
}

async fn pinned() -> Result<Pinned, Failure> {
    let archive = archive::fetch(&archive::archive_url()).await?;
    let unpacked = tempfile::Builder::new()
        .prefix("omnigraph-cookbooks-")
        .tempdir()
        .map_err(|error| {
            Failure::refused(
                "init_write_failed",
                format!("could not make a directory to unpack the cookbooks into: {error}"),
            )
        })?;
    archive::unpack(&archive, unpacked.path())?;
    Ok(Pinned { unpacked })
}

impl Pinned {
    /// The names of the repository's cookbooks: its top-level folders that
    /// hold a `cluster.yaml`, sorted.
    fn names(&self) -> Result<Vec<String>, Failure> {
        let entries = std::fs::read_dir(self.unpacked.path()).map_err(|error| {
            Failure::refused(
                "cookbook_invalid",
                format!("could not read the unpacked cookbooks: {error}"),
            )
        })?;
        let mut names: Vec<String> = entries
            .filter_map(Result::ok)
            .filter(|entry| entry.path().join(layout::CLUSTER_FILE).is_file())
            .filter_map(|entry| entry.file_name().into_string().ok())
            .collect();
        names.sort();
        Ok(names)
    }

    /// The cookbook named `name`, or `cookbook_unknown` with every name there
    /// is.
    fn get(&self, name: &str) -> Result<Cookbook, Failure> {
        let names = self.names()?;
        if !names.iter().any(|known| known == name) {
            return Err(Failure::refused(
                "cookbook_unknown",
                format!(
                    "no cookbook is named '{name}' in {} at {}; the cookbooks are: {}",
                    archive::REPOSITORY,
                    archive::COMMIT,
                    names.join(", ")
                ),
            )
            .with_cookbooks(names));
        }
        Cookbook::read(&self.unpacked.path().join(name))
    }

    /// Every cookbook, in the order their `site.json` gives, then by name.
    /// One that does not hold the layout refuses the listing: a listed
    /// cookbook is one `init --cookbook` accepts.
    fn all(&self) -> Result<Vec<Cookbook>, Failure> {
        let mut cookbooks = self
            .names()?
            .iter()
            .map(|name| Cookbook::read(&self.unpacked.path().join(name)))
            .collect::<Result<Vec<_>, _>>()?;
        cookbooks.sort_by(|left, right| {
            (left.site.order.is_none(), left.site.order, &left.name).cmp(&(
                right.site.order.is_none(),
                right.site.order,
                &right.name,
            ))
        });
        Ok(cookbooks)
    }
}

/// How `--cookbook` names a cookbook: a value with a path separator, or `.`
/// or `..`, is a local folder; any other value names a cookbook at the
/// pinned commit, as a bare target name selects a registered target.
enum Selection<'a> {
    Name(&'a str),
    Folder(&'a Path),
}

impl<'a> Selection<'a> {
    fn of(value: &'a str) -> Self {
        if value == "." || value == ".." || value.contains('/') || value.contains('\\') {
            Self::Folder(Path::new(value))
        } else {
            Self::Name(value)
        }
    }
}

/// The cookbook `value` selects, where it was read from, and the unpacked
/// repository it was read in, which must outlive the cookbook's files.
async fn select(value: &str) -> Result<(Cookbook, Origin, Option<Pinned>), Failure> {
    match Selection::of(value) {
        Selection::Name(name) => {
            let pinned = pinned().await?;
            Ok((pinned.get(name)?, Origin::PINNED, Some(pinned)))
        }
        Selection::Folder(path) => {
            let folder = std::fs::canonicalize(path).map_err(|error| {
                Failure::refused(
                    "cookbook_unknown",
                    format!("cookbook folder {} cannot be read: {error}", path.display()),
                )
            })?;
            let origin = Origin::Folder {
                path: folder.display().to_string(),
            };
            Ok((Cookbook::read(&folder)?, origin, None))
        }
    }
}

/// Why a cookbook command failed, what it left behind and what to do next:
/// the error shape data commands use, with the directory to delete when it
/// left one.
#[derive(Debug, Serialize)]
pub(crate) struct Failure(Box<FailureBody>);

/// The body of a [`Failure`], boxed so a `Result` carrying one stays small.
#[derive(Debug, Serialize)]
pub(crate) struct FailureBody {
    #[serde(rename = "error")]
    pub(crate) message: String,
    pub(crate) code: String,
    disposition: DispositionOutput,
    /// The directory a failed `init` created and left, to delete before
    /// running it again.
    #[serde(skip_serializing_if = "Option::is_none")]
    directory: Option<PathBuf>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    diagnostics: Vec<omnigraph_cluster::Diagnostic>,
    /// Every cookbook name at the pinned commit, when the one asked for is
    /// not among them.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    cookbooks: Vec<String>,
}

impl std::ops::Deref for Failure {
    type Target = FailureBody;

    fn deref(&self) -> &FailureBody {
        &self.0
    }
}

impl Failure {
    /// Refused before any effect; fix the request.
    pub(crate) fn refused(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::with(code, message, DispositionAction::Fix)
    }

    /// Refused before any effect; the same request can succeed later.
    pub(crate) fn retry(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::with(code, message, DispositionAction::Retry)
    }

    fn with(
        code: impl Into<String>,
        message: impl Into<String>,
        action: DispositionAction,
    ) -> Self {
        Self(Box::new(FailureBody {
            message: message.into(),
            code: code.into(),
            disposition: DispositionOutput {
                effects: DispositionEffects::None,
                action,
            },
            directory: None,
            diagnostics: Vec::new(),
            cookbooks: Vec::new(),
        }))
    }

    /// A step failed after `init` wrote `directory`: part of the work is
    /// there, and the directory is to be deleted before running it again.
    pub(crate) fn after_writing(mut self, directory: &Path) -> Self {
        self.0.disposition = DispositionOutput {
            effects: DispositionEffects::Partial,
            action: DispositionAction::Fix,
        };
        self.0.directory = Some(directory.to_path_buf());
        self
    }

    pub(crate) fn with_diagnostics(
        mut self,
        diagnostics: Vec<omnigraph_cluster::Diagnostic>,
    ) -> Self {
        self.0.diagnostics = diagnostics;
        self
    }

    fn with_cookbooks(mut self, cookbooks: Vec<String>) -> Self {
        self.0.cookbooks = cookbooks;
        self
    }

    /// Report the failure, on stdout as JSON or on stderr as text, and exit
    /// as a data command does: 1 when it took no effect, 2 when it left
    /// part of its work behind.
    pub(crate) fn emit(
        self,
        json: bool,
        stdout: &mut dyn Write,
        stderr: &mut dyn Write,
    ) -> color_eyre::Result<Completion> {
        if json {
            crate::output::write_json(&self, stdout)?;
            stdout.flush()?;
        } else {
            output::write_failure(&self, stderr)?;
            stderr.flush()?;
        }
        Ok(Completion::exit(match self.0.disposition.effects {
            DispositionEffects::None => 1,
            DispositionEffects::Partial | DispositionEffects::Unknown => {
                crate::EXIT_OUTCOME_UNKNOWN
            }
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_value_with_a_separator_selects_a_folder() {
        for folder in [".", "..", "./tiny", "cookbooks/tiny", "/abs/tiny"] {
            assert!(
                matches!(Selection::of(folder), Selection::Folder(_)),
                "{folder}"
            );
        }
        for name in ["tiny", "second-brain"] {
            assert!(matches!(Selection::of(name), Selection::Name(_)), "{name}");
        }
    }

    /// A name not at the pinned commit refuses before any effect and lists
    /// every name there is.
    #[test]
    fn an_unknown_name_lists_the_cookbooks_there_are() {
        let unpacked = tempfile::tempdir().unwrap();
        layout::tests::write_cookbook(&unpacked.path().join("tiny"));
        std::fs::create_dir(unpacked.path().join("scripts")).unwrap();
        let pinned = Pinned { unpacked };
        assert_eq!(pinned.names().unwrap(), ["tiny"]);
        let failure = pinned.get("nope").unwrap_err();
        assert_eq!(failure.code, "cookbook_unknown");
        assert_eq!(failure.cookbooks, ["tiny"]);
        assert_eq!(failure.disposition.effects, DispositionEffects::None);
        assert!(
            failure.message.contains(archive::COMMIT),
            "{}",
            failure.message
        );
        assert_eq!(pinned.get("tiny").unwrap().graph, "tiny");
    }
}
