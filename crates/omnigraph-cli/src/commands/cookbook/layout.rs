//! The layout a cookbook folder holds, checked when it is read: what
//! `init --cookbook` needs, and nothing more.
//!
//! - `cluster.yaml` declares exactly one graph, whose schema and query paths
//!   are relative and inside the folder, and which binds no
//!   `embedding_provider`;
//! - `seed.jsonl` is beside it, loaded once into the empty graph;
//! - `site.json` names the cookbook (`name`, `category`, `blurb`), and each of
//!   its featured `questions` names a read query the folder declares.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use super::Failure;

pub(crate) const CLUSTER_FILE: &str = omnigraph_cluster::CLUSTER_CONFIG_FILE;
pub(crate) const SEED_FILE: &str = "seed.jsonl";
/// The seed's description, copied with the seed where the folder has one.
const SEED_NOTES_FILE: &str = "seed.md";
const SITE_FILE: &str = "site.json";
const MAX_SITE_BYTES: u64 = 256 * 1024;

/// What `site.json` says about a cookbook; its other fields belong to the
/// website.
#[derive(Debug, Clone, Deserialize)]
pub(crate) struct Site {
    pub(crate) name: String,
    pub(crate) category: String,
    pub(crate) blurb: String,
    /// The cookbook's place in a listing; unordered ones follow.
    #[serde(default)]
    pub(crate) order: Option<u64>,
    #[serde(default)]
    pub(crate) questions: Vec<Question>,
}

/// A featured question: a stored read query and the parameters it is asked
/// with.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct Question {
    pub(crate) q: String,
    pub(crate) query: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) params: Option<serde_json::Map<String, serde_json::Value>>,
}

/// A cookbook folder that holds the layout.
#[derive(Debug)]
pub(crate) struct Cookbook {
    /// The folder's name, which names the cookbook.
    pub(crate) name: String,
    pub(crate) folder: PathBuf,
    /// The id of the one graph `cluster.yaml` declares.
    pub(crate) graph: String,
    pub(crate) site: Site,
    /// The folder's files `init` copies, relative to it: the schema, the
    /// query files and the seed files.
    pub(crate) files: Vec<PathBuf>,
    /// The file, relative to the folder, that declares each read query.
    pub(crate) reads: BTreeMap<String, PathBuf>,
    /// `cluster.yaml` without its policy bindings.
    pub(crate) config: String,
}

impl Cookbook {
    pub(crate) fn read(folder: &Path) -> Result<Self, Failure> {
        let name = folder
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| {
                Failure::refused(
                    "cookbook_invalid",
                    format!("{} does not name a cookbook folder", folder.display()),
                )
            })?
            .to_owned();
        let invalid =
            |why: String| Failure::refused("cookbook_invalid", format!("cookbook '{name}' {why}"));
        if !folder.join(CLUSTER_FILE).is_file() {
            return Err(invalid(format!("has no {CLUSTER_FILE}")));
        }
        let source = omnigraph_cluster::DeclaredSource::read(folder).map_err(|diagnostics| {
            invalid(format!("has a {CLUSTER_FILE} that cannot be read"))
                .with_diagnostics(diagnostics)
        })?;
        let mut graphs = source.graphs().iter();
        let (graph, declared) = match (graphs.next(), graphs.next()) {
            (Some(only), None) => only,
            _ => {
                return Err(invalid(format!(
                    "declares {} graphs in {CLUSTER_FILE}; a cookbook declares exactly one",
                    source.graphs().len()
                )));
            }
        };
        if let Some(provider) = &declared.embedding_provider {
            return Err(invalid(format!(
                "binds graph '{graph}' to embedding provider '{provider}'; a cookbook binds none, \
                 so it needs no provider credential"
            )));
        }
        let mut files = Vec::new();
        for path in std::iter::once(&declared.schema).chain(&declared.queries) {
            if path.is_absolute() {
                return Err(invalid(format!(
                    "declares '{}' by an absolute path; a cookbook's paths are inside its folder",
                    path.display()
                )));
            }
            files.push(inside(path));
        }
        if !folder.join(SEED_FILE).is_file() {
            return Err(invalid(format!("has no {SEED_FILE} beside {CLUSTER_FILE}")));
        }
        files.push(PathBuf::from(SEED_FILE));
        if folder.join(SEED_NOTES_FILE).is_file() {
            files.push(PathBuf::from(SEED_NOTES_FILE));
        }
        let site = read_site(&folder.join(SITE_FILE)).map_err(invalid)?;
        let mut reads = BTreeMap::new();
        for file in &declared.queries {
            let text = std::fs::read_to_string(folder.join(file))
                .map_err(|error| invalid(format!("cannot read '{}': {error}", file.display())))?;
            let declarations = omnigraph_compiler::query::parser::parse_query(&text)
                .map_err(|error| error.to_string())
                .and_then(|parsed| parsed.into_declarations())
                .map_err(|error| {
                    invalid(format!(
                        "has '{}', which does not parse: {error}",
                        file.display()
                    ))
                })?;
            for declaration in declarations {
                if declaration.mutations.is_empty() {
                    reads.insert(declaration.name, inside(file));
                }
            }
        }
        if let Some(question) = site
            .questions
            .iter()
            .find(|question| !reads.contains_key(&question.query))
        {
            return Err(invalid(format!(
                "features the question {:?}, whose query '{}' is not a read query it declares",
                question.q, question.query
            )));
        }
        let config = source.yaml_without_policies().map_err(|diagnostic| {
            invalid(format!("has a {CLUSTER_FILE} that cannot be rewritten"))
                .with_diagnostics(vec![diagnostic])
        })?;
        Ok(Self {
            name,
            folder: folder.to_path_buf(),
            graph: graph.clone(),
            site,
            files,
            reads,
            config,
        })
    }
}

/// A relative path as the folder holds it, without `.` segments.
fn inside(path: &Path) -> PathBuf {
    path.components()
        .filter(|component| !matches!(component, std::path::Component::CurDir))
        .collect()
}

fn read_site(path: &Path) -> Result<Site, String> {
    use std::io::Read;
    let mut bytes = Vec::new();
    std::fs::File::open(path)
        .and_then(|file| file.take(MAX_SITE_BYTES + 1).read_to_end(&mut bytes))
        .map_err(|error| format!("has no readable {SITE_FILE}: {error}"))?;
    if bytes.len() as u64 > MAX_SITE_BYTES {
        return Err(format!("has a {SITE_FILE} over {MAX_SITE_BYTES} bytes"));
    }
    let site: Site = serde_json::from_slice(&bytes)
        .map_err(|error| format!("has a {SITE_FILE} that does not parse: {error}"))?;
    for (field, value) in [
        ("name", &site.name),
        ("category", &site.category),
        ("blurb", &site.blurb),
    ] {
        if value.trim().is_empty() {
            return Err(format!("has a {SITE_FILE} whose `{field}` is empty"));
        }
    }
    Ok(site)
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;

    /// A folder holding the layout, with a policy binding the rewrite drops.
    pub(crate) fn write_cookbook(folder: &Path) {
        std::fs::create_dir_all(folder.join("queries")).unwrap();
        std::fs::create_dir_all(folder.join("policies")).unwrap();
        std::fs::write(
            folder.join(CLUSTER_FILE),
            "version: 1\nmetadata:\n  name: tiny\nstate:\n  backend: cluster\n  lock: true\n\
             graphs:\n  tiny:\n    schema: schema.pg\n    queries: queries/\n\
             policies:\n  graph-access:\n    file: policies/graph.policy.yaml\n    applies_to: [tiny]\n",
        )
        .unwrap();
        std::fs::write(
            folder.join("schema.pg"),
            "node Person {\n  slug: String @key\n  name: String\n}\n",
        )
        .unwrap();
        std::fs::write(
            folder.join("queries/people.gq"),
            "query people() {\n  match { $p: Person }\n  return { $p.slug, $p.name }\n}\n\
             query add_person($slug: String, $name: String) {\n  insert Person { slug: $slug, name: $name }\n}\n",
        )
        .unwrap();
        std::fs::write(folder.join("policies/graph.policy.yaml"), "version: 1\n").unwrap();
        std::fs::write(
            folder.join(SEED_FILE),
            "{\"type\":\"Person\",\"data\":{\"slug\":\"ada\",\"name\":\"Ada\"}}\n",
        )
        .unwrap();
        std::fs::write(
            folder.join(SITE_FILE),
            r#"{"order": 1, "name": "Tiny", "category": "Personal", "blurb": "One person.",
                "questions": [{"q": "Who is here?", "query": "people"}], "search": {}}"#,
        )
        .unwrap();
    }

    fn refusal(folder: &Path) -> Failure {
        Cookbook::read(folder).unwrap_err()
    }

    #[test]
    fn a_folder_holding_the_layout_reads_without_its_policies() {
        let root = tempfile::tempdir().unwrap();
        let folder = root.path().join("tiny");
        write_cookbook(&folder);
        let cookbook = Cookbook::read(&folder).unwrap();
        assert_eq!(cookbook.name, "tiny");
        assert_eq!(cookbook.graph, "tiny");
        assert_eq!(cookbook.site.name, "Tiny");
        assert_eq!(
            cookbook.files,
            ["schema.pg", "queries/people.gq", "seed.jsonl"].map(PathBuf::from)
        );
        assert_eq!(
            cookbook.reads,
            BTreeMap::from([("people".to_owned(), PathBuf::from("queries/people.gq"))])
        );
        assert!(!cookbook.config.contains("policies"), "{}", cookbook.config);
        assert!(cookbook.config.contains("schema.pg"), "{}", cookbook.config);
    }

    #[test]
    fn each_rule_of_the_layout_refuses_by_name() {
        type Break = fn(&Path);
        let cases: [(&str, Break, &str); 7] = [
            (
                "two graphs",
                |folder| {
                    let config = std::fs::read_to_string(folder.join(CLUSTER_FILE)).unwrap();
                    let config =
                        config.replace("policies:", "  other:\n    schema: schema.pg\npolicies:");
                    std::fs::write(folder.join(CLUSTER_FILE), config).unwrap();
                },
                "declares 2 graphs",
            ),
            (
                "an embedding provider",
                |folder| {
                    let config = std::fs::read_to_string(folder.join(CLUSTER_FILE)).unwrap();
                    let config = config.replace(
                        "    queries: queries/\n",
                        "    queries: queries/\n    embedding_provider: default\n",
                    );
                    std::fs::write(folder.join(CLUSTER_FILE), config).unwrap();
                },
                "embedding provider 'default'",
            ),
            (
                "an absolute schema path",
                |folder| {
                    let config = std::fs::read_to_string(folder.join(CLUSTER_FILE)).unwrap();
                    let absolute = folder.join("schema.pg");
                    let config = config.replace(
                        "schema: schema.pg",
                        &format!("schema: {}", absolute.display()),
                    );
                    std::fs::write(folder.join(CLUSTER_FILE), config).unwrap();
                },
                "absolute path",
            ),
            (
                "a path leaving the folder",
                |folder| {
                    let config = std::fs::read_to_string(folder.join(CLUSTER_FILE)).unwrap();
                    let config = config.replace("schema: schema.pg", "schema: ../schema.pg");
                    std::fs::write(folder.join(CLUSTER_FILE), config).unwrap();
                },
                "cannot be read",
            ),
            (
                "no seed",
                |folder| std::fs::remove_file(folder.join(SEED_FILE)).unwrap(),
                "has no seed.jsonl",
            ),
            (
                "a site without a blurb",
                |folder| {
                    std::fs::write(
                        folder.join(SITE_FILE),
                        r#"{"name": "Tiny", "category": "Personal", "blurb": " "}"#,
                    )
                    .unwrap();
                },
                "`blurb` is empty",
            ),
            (
                "a question asking a mutation",
                |folder| {
                    std::fs::write(
                        folder.join(SITE_FILE),
                        r#"{"name": "Tiny", "category": "Personal", "blurb": "One.",
                        "questions": [{"q": "Add?", "query": "add_person"}]}"#,
                    )
                    .unwrap();
                },
                "'add_person' is not a read query",
            ),
        ];
        for (case, break_layout, expected) in cases {
            let root = tempfile::tempdir().unwrap();
            let folder = root.path().join("tiny");
            write_cookbook(&folder);
            break_layout(&folder);
            let failure = refusal(&folder);
            assert_eq!(failure.code, "cookbook_invalid", "{case}");
            assert!(
                failure.message.contains(expected),
                "{case}: {}",
                failure.message
            );
        }
    }
}
