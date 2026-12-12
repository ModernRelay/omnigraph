//! `omnigraph init --cookbook <NAME|PATH> [DIR]`: a working local graph
//! from a cookbook in one command.
//!
//! Everything that can refuse without writing runs first: the cookbook is
//! read and its layout checked, the directory's files are assembled in a
//! staging directory beside `DIR` and validated as the cluster source they
//! will be, and the seed is read. A refusal up to there leaves nothing
//! (`effects: none`). The staged files then become `DIR`, and one direct
//! deployment applies the source and loads the seed under its one admission,
//! which it releases once both have settled. A failure from that point on
//! leaves `DIR` behind (`effects: partial`), to be deleted before running
//! again. `DIR` must be absent or empty, so the seed is never loaded twice.

use std::io::Write;
use std::path::{Path, PathBuf};

use serde::Serialize;

use super::layout::{CLUSTER_FILE, Cookbook, Question, SEED_FILE};
use super::{Failure, Origin, output};
use crate::app::Completion;

/// What `init` writes beside the cookbook's files: a note on where
/// `cluster.yaml` came from, and the cluster's own storage kept out of Git.
const GITIGNORE: &str = "# The cluster's storage, written by omnigraph: the graph and its ledger.\n__cluster/\ngraphs/\n";

/// Where the server `init` suggests listens. Loopback only: the server runs
/// without authentication, since the cluster has no policy.
pub(super) const SERVE_ADDRESS: &str = "127.0.0.1:8080";

#[derive(Debug, Serialize)]
pub(super) struct InitReport {
    pub(super) cookbook: String,
    pub(super) origin: Origin,
    pub(super) directory: String,
    pub(super) graph: String,
    pub(super) deployment_id: String,
    pub(super) load: omnigraph_api_types::LoadReportOutput,
    pub(super) next: Next,
}

/// What to run next, each as a command for a POSIX shell.
#[derive(Debug, Serialize)]
pub(super) struct Next {
    /// The cookbook's featured questions, each answered by a stored read.
    pub(super) questions: Vec<NextQuestion>,
    /// Serve the graph on this computer.
    pub(super) serve: String,
    /// With the server running, register it and open it in Omnigraph Studio.
    pub(super) studio: Vec<String>,
}

#[derive(Debug, Serialize)]
pub(super) struct NextQuestion {
    pub(super) question: String,
    pub(super) query: String,
    /// The file that declares `query`, inside the new directory.
    pub(super) file: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) params: Option<serde_json::Map<String, serde_json::Value>>,
    pub(super) command: String,
}

pub(crate) async fn run_init(
    cookbook: &str,
    directory: Option<&str>,
    json: bool,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> color_eyre::Result<Completion> {
    match init(cookbook, directory).await {
        Ok(report) => {
            if json {
                crate::output::write_json(&report, stdout)?;
            } else {
                output::write_init(&report, stdout)?;
            }
            Ok(Completion::success())
        }
        Err(failure) => failure.emit(json, stdout, stderr),
    }
}

async fn init(value: &str, directory: Option<&str>) -> Result<InitReport, Failure> {
    let cwd = std::env::current_dir().map_err(|error| {
        Failure::refused(
            "init_write_failed",
            format!("no current directory: {error}"),
        )
    })?;
    // Checked before the cookbook is fetched, and again before the move.
    if let Some(directory) = directory {
        require_empty(&cwd.join(directory))?;
    }
    let (cookbook, origin, _unpacked) = super::select(value).await?;
    let destination = cwd.join(directory.unwrap_or(&cookbook.name));
    require_empty(&destination)?;
    let staged = stage(&cookbook, &origin, &destination)?;
    let seed = read_seed(staged.path())?;
    require_empty(&destination)?;
    let directory = settle_into(staged, &destination)?;
    let written = |failure: Failure| failure.after_writing(&directory);

    let root = format!("file://{}", directory.display());
    let binding = omnigraph::storage::CapturedStorageBinding::capture(
        &root,
        &omnigraph::storage::StorageDestination::Local,
    )
    .map_err(|error| written(Failure::refused("storage_root_invalid", error.to_string())))?;
    let caller = omnigraph_cluster::DeploymentCaller::storage_owner(None);
    let mut deployment_id = None;
    let mut step = Step::Apply;
    let mut load = None;
    let graph = cookbook.graph.as_str();
    let applied = omnigraph_cluster::apply_deployment_then_with_binding(
        &directory,
        &binding,
        None,
        &caller,
        |id, _, _| deployment_id = Some(id.to_owned()),
        async |admission| {
            step = Step::Load;
            let db = admission.open_graph(graph).await?;
            let (defaults, sources) = omnigraph::settings::from_env().map_err(|error| {
                omnigraph_cluster::Diagnostic::error(
                    "invalid_settings",
                    "environment",
                    error.to_string(),
                )
            })?;
            let db = std::sync::Arc::new(db).session(defaults, sources);
            let mode = omnigraph::loader::LoadMode::Append;
            let outcome = db
                .load_graph_batch_with_options_as(
                    "main",
                    None,
                    &seed,
                    mode,
                    None,
                    omnigraph::loader::LoadOptions::default(),
                )
                .await
                .map_err(|error| {
                    let output = omnigraph_server::engine_error_output(error);
                    omnigraph_cluster::Diagnostic::error(
                        output.code.map_or("load_failed", |code| code.as_str()),
                        SEED_FILE,
                        output.error,
                    )
                })?;
            load = Some(omnigraph_api_types::load_report(
                None,
                &outcome,
                &db.catalog(),
                mode,
                None,
            ));
            step = Step::Release;
            Ok(())
        },
    )
    .await;
    let failed = |diagnostic: omnigraph_cluster::Diagnostic| {
        written(Failure::refused(
            diagnostic.code.clone(),
            format!("{} failed: {}", step.describe(), diagnostic.message),
        ))
    };
    match applied {
        Ok(omnigraph_cluster::DeploymentLookup::Complete { result }) if result.converged => {}
        Ok(other) => {
            return Err(written(Failure::refused(
                "deployment_not_converged",
                format!(
                    "applying {CLUSTER_FILE} did not converge: {}",
                    serde_json::to_string(&other).unwrap_or_default()
                ),
            )));
        }
        Err(diagnostic) => return Err(failed(diagnostic)),
    }
    let (Some(deployment_id), Some(load)) = (deployment_id, load) else {
        unreachable!("a converged deployment reported its id and ran the load");
    };
    Ok(InitReport {
        next: next(&cookbook, &directory),
        cookbook: cookbook.name,
        origin,
        directory: directory.display().to_string(),
        graph: cookbook.graph,
        deployment_id,
        load,
    })
}

/// The step a deployment error came from.
#[derive(Clone, Copy)]
enum Step {
    Apply,
    Load,
    Release,
}

impl Step {
    fn describe(self) -> &'static str {
        match self {
            Self::Apply => "applying cluster.yaml",
            Self::Load => "loading seed.jsonl",
            Self::Release => "releasing the cluster's admission lock",
        }
    }
}

/// Refuse a destination that exists and is anything but an empty directory.
fn require_empty(destination: &Path) -> Result<(), Failure> {
    let not_empty = |what: &str| {
        Failure::refused(
            "init_destination_not_empty",
            format!(
                "{} {what}; init writes a new graph into an absent or empty directory, so a \
                 cookbook's seed is never loaded twice",
                destination.display()
            ),
        )
    };
    match std::fs::symlink_metadata(destination) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(Failure::refused(
            "init_write_failed",
            format!("cannot inspect {}: {error}", destination.display()),
        )),
        Ok(meta) if !meta.is_dir() => Err(not_empty("is not a directory")),
        Ok(_) => match std::fs::read_dir(destination).map(|mut entries| entries.next()) {
            Ok(None) => Ok(()),
            Ok(Some(_)) => Err(not_empty("is not empty")),
            Err(error) => Err(Failure::refused(
                "init_write_failed",
                format!("cannot read {}: {error}", destination.display()),
            )),
        },
    }
}

/// The directory `init` writes, assembled beside `destination` and validated
/// as the cluster source it will be: the cookbook's files, its
/// `cluster.yaml` without policies, and `.gitignore`.
fn stage(
    cookbook: &Cookbook,
    origin: &Origin,
    destination: &Path,
) -> Result<tempfile::TempDir, Failure> {
    let unwritable = |error: std::io::Error| {
        Failure::refused(
            "init_write_failed",
            format!("could not assemble {}: {error}", destination.display()),
        )
    };
    let parent = destination
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let staged = tempfile::Builder::new()
        .prefix(".omnigraph-init-")
        .tempdir_in(parent)
        .map_err(unwritable)?;
    for file in &cookbook.files {
        let to = staged.path().join(file);
        if let Some(parent) = to.parent() {
            std::fs::create_dir_all(parent).map_err(unwritable)?;
        }
        std::fs::copy(cookbook.folder.join(file), &to).map_err(unwritable)?;
    }
    let from = match origin {
        Origin::Pinned { repository, commit } => format!("{repository} at {commit}"),
        Origin::Folder { path } => path.clone(),
    };
    let config = format!(
        "# Written by `omnigraph init --cookbook` from cookbook '{}' ({from}),\n\
         # without its policy bindings, for one person on one computer.\n{}",
        cookbook.name, cookbook.config
    );
    std::fs::write(staged.path().join(CLUSTER_FILE), config).map_err(unwritable)?;
    std::fs::write(staged.path().join(".gitignore"), GITIGNORE).map_err(unwritable)?;
    let validated = omnigraph_cluster::validate_config_dir(staged.path());
    if !validated.ok {
        let errors = validated
            .diagnostics
            .into_iter()
            .filter(|diagnostic| {
                diagnostic.severity == omnigraph_cluster::DiagnosticSeverity::Error
            })
            .collect();
        return Err(Failure::refused(
            "cookbook_invalid",
            format!(
                "cookbook '{}' declares a cluster that does not validate",
                cookbook.name
            ),
        )
        .with_diagnostics(errors));
    }
    Ok(staged)
}

/// The staged seed, within the load source limit a `load` applies.
fn read_seed(staged: &Path) -> Result<String, Failure> {
    let invalid = |why: String| Failure::refused("cookbook_invalid", why);
    let limit = omnigraph::settings::from_env()
        .map_err(|error| invalid(error.to_string()))?
        .0
        .load_source_max_bytes();
    omnigraph::loader::read_load_source_file(&staged.join(SEED_FILE).to_string_lossy(), limit)
        .map_err(|error| invalid(format!("{SEED_FILE} cannot be loaded: {error}")))
}

/// Move the staged files into `destination`, which is absent or empty, and
/// return its absolute path. From here on `init` has written something. What
/// stays in the staging directory is removed when it drops.
fn settle_into(staged: tempfile::TempDir, destination: &Path) -> Result<PathBuf, Failure> {
    let moved = if std::fs::symlink_metadata(destination).is_err() {
        std::fs::rename(staged.path(), destination)
    } else {
        std::fs::read_dir(staged.path()).and_then(|entries| {
            for entry in entries {
                let entry = entry?;
                std::fs::rename(entry.path(), destination.join(entry.file_name()))?;
            }
            Ok(())
        })
    };
    moved
        .and_then(|()| std::fs::canonicalize(destination))
        .map_err(|error| {
            let failure = Failure::refused(
                "init_write_failed",
                format!("could not write {}: {error}", destination.display()),
            );
            match require_empty(destination) {
                Ok(()) => failure,
                Err(_) => failure.after_writing(destination),
            }
        })
}

fn next(cookbook: &Cookbook, directory: &Path) -> Next {
    let root = directory.display().to_string();
    let target = format!(
        "--target {} --graph {}",
        quote(&root),
        quote(&cookbook.graph)
    );
    let questions = cookbook
        .site
        .questions
        .iter()
        .map(|Question { q, query, params }| {
            let file = directory.join(&cookbook.reads[query]).display().to_string();
            let params_flag = params
                .as_ref()
                .map(|params| {
                    format!(
                        " --params {}",
                        quote(&serde_json::Value::Object(params.clone()).to_string())
                    )
                })
                .unwrap_or_default();
            NextQuestion {
                command: format!(
                    "omnigraph query {} --query {}{params_flag} {target}",
                    quote(query),
                    quote(&file)
                ),
                question: q.clone(),
                query: query.clone(),
                file,
                params: params.clone(),
            }
        })
        .collect();
    let endpoint = serde_json::json!({
        "kind": "server",
        "endpoint": format!("http://{SERVE_ADDRESS}"),
        "auth": {"provider": "anonymous"},
    });
    Next {
        questions,
        serve: format!(
            "omnigraph-server --cluster {} --bind {SERVE_ADDRESS} --unauthenticated",
            quote(&root)
        ),
        studio: vec![
            format!(
                "echo {} | omnigraph target add {}",
                quote(&endpoint.to_string()),
                quote(&cookbook.name)
            ),
            format!(
                "omnigraph studio --target {} --graph {}",
                quote(&cookbook.name),
                quote(&cookbook.graph)
            ),
        ],
    }
}

/// `value` as one word of a POSIX shell command.
fn quote(value: &str) -> String {
    let plain = !value.is_empty()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_./:@%+=,".contains(&byte));
    if plain {
        value.to_owned()
    } else {
        format!("'{}'", value.replace('\'', r"'\''"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quote_leaves_plain_words_and_single_quotes_the_rest() {
        assert_eq!(quote("/tmp/second-brain"), "/tmp/second-brain");
        assert_eq!(quote("a b"), "'a b'");
        assert_eq!(quote(r#"{"slug":"x"}"#), r#"'{"slug":"x"}'"#);
        assert_eq!(quote("it's"), r"'it'\''s'");
        assert_eq!(quote(""), "''");
    }

    #[test]
    fn a_destination_is_absent_or_an_empty_directory() {
        let root = tempfile::tempdir().unwrap();
        require_empty(&root.path().join("absent")).unwrap();
        require_empty(root.path()).unwrap();
        std::fs::write(root.path().join("file"), "x").unwrap();
        for destination in [root.path().to_path_buf(), root.path().join("file")] {
            let failure = require_empty(&destination).unwrap_err();
            assert_eq!(failure.code, "init_destination_not_empty");
        }
    }
}
