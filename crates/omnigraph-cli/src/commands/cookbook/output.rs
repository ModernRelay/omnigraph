//! Text and JSON renderings of the cookbook commands.

use std::io::Write;

use omnigraph_api_types::DispositionEffects;
use serde::Serialize;

use super::Failure;
use super::archive::{COMMIT, REPOSITORY};
use super::init::{InitReport, SERVE_ADDRESS};
use super::layout::Cookbook;

/// `cookbook list --json`.
#[derive(Serialize)]
struct Listing<'a> {
    repository: &'static str,
    commit: &'static str,
    cookbooks: Vec<Listed<'a>>,
}

#[derive(Serialize)]
struct Listed<'a> {
    /// What `init --cookbook` takes: the cookbook's folder.
    name: &'a str,
    /// The cookbook's own name, from `site.json`.
    title: &'a str,
    graph: &'a str,
    category: &'a str,
    blurb: &'a str,
    /// Its featured questions.
    questions: Vec<&'a str>,
}

pub(super) fn write_list(
    cookbooks: &[Cookbook],
    json: bool,
    stdout: &mut dyn Write,
) -> color_eyre::Result<()> {
    let listing = Listing {
        repository: REPOSITORY,
        commit: COMMIT,
        cookbooks: cookbooks
            .iter()
            .map(|cookbook| Listed {
                name: &cookbook.name,
                title: &cookbook.site.name,
                graph: &cookbook.graph,
                category: &cookbook.site.category,
                blurb: &cookbook.site.blurb,
                questions: cookbook
                    .site
                    .questions
                    .iter()
                    .map(|question| question.q.as_str())
                    .collect(),
            })
            .collect(),
    };
    if json {
        return crate::output::write_json(&listing, stdout);
    }
    writeln!(
        stdout,
        "{} cookbooks in {REPOSITORY} at {}:",
        listing.cookbooks.len(),
        &COMMIT[..12]
    )?;
    for listed in &listing.cookbooks {
        writeln!(stdout)?;
        writeln!(
            stdout,
            "{}  ({}; graph {})",
            listed.name, listed.category, listed.graph
        )?;
        writeln!(stdout, "  {}: {}", listed.title, listed.blurb)?;
        if let Some(question) = listed.questions.first() {
            writeln!(stdout, "  Answers: {question}")?;
        }
    }
    writeln!(stdout)?;
    writeln!(
        stdout,
        "Make a local graph from one: omnigraph init --cookbook <NAME>"
    )?;
    Ok(())
}

pub(super) fn write_init(report: &InitReport, stdout: &mut dyn Write) -> color_eyre::Result<()> {
    let from = match &report.origin {
        super::Origin::Pinned { repository, commit } => {
            format!("{repository} at {}", &commit[..12])
        }
        super::Origin::Folder { path } => path.clone(),
    };
    writeln!(
        stdout,
        "Created {} from cookbook {} ({from}).",
        report.directory, report.cookbook
    )?;
    let commit = report
        .load
        .commit
        .as_ref()
        .map(|commit| commit.graph_commit_id.as_str())
        .unwrap_or("none");
    writeln!(
        stdout,
        "Graph {} holds the seed: {} entities, commit {commit}.",
        report.graph, report.load.total_entities
    )?;
    if !report.next.questions.is_empty() {
        writeln!(stdout)?;
        writeln!(stdout, "Ask it the cookbook's questions:")?;
        for question in &report.next.questions {
            writeln!(stdout, "  # {}", question.question)?;
            writeln!(stdout, "  {}", question.command)?;
        }
    }
    writeln!(stdout)?;
    writeln!(
        stdout,
        "Serve it on {SERVE_ADDRESS}, without sign-in, for this computer only:"
    )?;
    writeln!(stdout, "  {}", report.next.serve)?;
    writeln!(stdout)?;
    writeln!(
        stdout,
        "With the server running, open it in Omnigraph Studio:"
    )?;
    for command in &report.next.studio {
        writeln!(stdout, "  {command}")?;
    }
    Ok(())
}

pub(super) fn write_failure(failure: &Failure, stderr: &mut dyn Write) -> color_eyre::Result<()> {
    writeln!(stderr, "error[{}]: {}", failure.code, failure.message)?;
    for diagnostic in &failure.diagnostics {
        writeln!(
            stderr,
            "  {} {}: {}",
            diagnostic.code, diagnostic.path, diagnostic.message
        )?;
    }
    match (failure.disposition.effects, &failure.directory) {
        (DispositionEffects::None, _) => writeln!(stderr, "  effects: none")?,
        (_, Some(directory)) => writeln!(
            stderr,
            "  effects: partial; delete {} before running init again",
            directory.display()
        )?,
        (_, None) => writeln!(stderr, "  effects: partial")?,
    }
    Ok(())
}
