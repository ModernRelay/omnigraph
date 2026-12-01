//! Every query and schema text the repository documents or ships outside
//! the GQT corpus parses: the fenced `gq` blocks of the user and developer guides,
//! the agent skill and the README, the inline examples of the MCP tools'
//! descriptions, and the `.gq` files of the guides and the engine's fixtures; a `.gq` file with a `.pg` beside it also type-checks. The
//! GQ 3 RFC and its before-and-after corpus read as their labels say
//! (GQ 2 text refused, later stages refused, the rest compiled). The
//! GQT runner holds the corpus's own sections; these texts have no runner, so
//! a stale example would otherwise reach a reader.

use std::path::{Path, PathBuf};

use omnigraph_compiler::catalog::{Catalog, build_catalog};
use omnigraph_compiler::query::check::check_source;
use omnigraph_compiler::query::parser::parse_query_diagnostic;
use omnigraph_compiler::schema::parser::parse_schema;

/// One query text: where it is, the schema beside it, and the text.
struct Text {
    origin: String,
    schema: Option<String>,
    source: String,
}

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// Every file with extension `ext` under `dir`, sorted, build output aside.
fn files(dir: &Path, ext: &str) -> Vec<PathBuf> {
    fn walk(dir: &Path, ext: &str, out: &mut Vec<PathBuf>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                let skipped = path
                    .file_name()
                    .is_some_and(|n| n == "target" || n == ".git");
                if !skipped {
                    walk(&path, ext, out);
                }
            } else if path.extension().is_some_and(|e| e == ext) {
                out.push(path);
            }
        }
    }
    let mut out = Vec::new();
    walk(dir, ext, &mut out);
    out.sort();
    out
}

fn relative(path: &Path) -> String {
    path.strip_prefix(root())
        .unwrap_or(path)
        .display()
        .to_string()
}

/// Every documented query text: each `.gq` file under `docs/` and the
/// engine's fixtures, with the `.pg` of the same stem when there is one, and
/// every fenced `gq` block of the guides, the skill and the README, which
/// name types from several schemas and are parsed only; a block fenced
/// `gq fragment` is part of a source (a `match` clause, a write body) and is
/// not read. The RFCs and release notes hold texts of other times, apart
/// from the GQ 3 design texts, which `DESIGN_TEXTS` reads by label.
fn corpus() -> Vec<Text> {
    let mut out = Vec::new();
    for dir in ["docs", "crates/omnigraph/tests/fixtures"] {
        for file in files(&root().join(dir), "gq") {
            // The engine catalogue's declarations, a schema listed for
            // reference, not query text.
            if file.ends_with("docs/user/queries/catalogue.gq") {
                continue;
            }
            out.push(Text {
                origin: relative(&file),
                schema: std::fs::read_to_string(file.with_extension("pg")).ok(),
                source: std::fs::read_to_string(&file).unwrap(),
            });
        }
    }
    let mut pages = files(&root().join("docs"), "md");
    pages.extend(files(&root().join("skills/omnigraph"), "md"));
    pages.push(root().join("README.md"));
    for file in pages {
        let origin = relative(&file);
        if origin.starts_with("docs/rfcs") || origin.starts_with("docs/releases") {
            continue;
        }
        let text = std::fs::read_to_string(&file).unwrap();
        let mut blocks: Vec<(String, String)> = Vec::new();
        let mut block: Option<(String, String)> = None;
        for line in text.lines() {
            let fence = line.trim_start().strip_prefix("```");
            match (block.as_mut(), fence) {
                (None, Some(info)) => {
                    block = Some((info.trim().to_string(), String::new()));
                }
                (Some(_), Some(_)) => blocks.push(block.take().unwrap()),
                (Some((_, body)), None) => {
                    body.push_str(line);
                    body.push('\n');
                }
                (None, None) => {}
            }
        }
        for (n, (info, source)) in blocks.iter().enumerate() {
            if info == "gq" {
                out.push(Text {
                    origin: format!("{origin}#{n}"),
                    schema: None,
                    source: source.clone(),
                });
            }
        }
    }
    // The inline query examples of the MCP tools' descriptions, which an
    // agent copies as written: every backticked span that opens with
    // `query `.
    for file in files(&root().join("crates/omnigraph-mcp/src"), "rs") {
        let origin = relative(&file);
        let text = std::fs::read_to_string(&file).unwrap();
        for (n, span) in text.split('`').skip(1).step_by(2).enumerate() {
            if span.starts_with("query ") && span.contains('{') {
                out.push(Text {
                    origin: format!("{origin}#{n}"),
                    schema: None,
                    source: span.to_string(),
                });
            }
        }
    }
    out
}

fn catalog(text: &Text) -> Option<Catalog> {
    build_catalog(&parse_schema(text.schema.as_deref()?).ok()?).ok()
}

#[test]
fn every_documented_query_text_parses() {
    let corpus = corpus();
    assert!(corpus.len() > 40, "corpus shrank: {}", corpus.len());
    let refused: Vec<String> = corpus
        .iter()
        .filter_map(|text| {
            parse_query_diagnostic(&text.source)
                .err()
                .map(|e| format!("{}: {e}", text.origin))
        })
        .collect();
    assert!(refused.is_empty(), "{}", refused.join("\n"));
}

/// A text with a schema beside it type-checks against that schema, every
/// declaration of it.
#[test]
fn every_documented_query_text_with_a_schema_type_checks() {
    let mut checked = 0;
    let mut refused = Vec::new();
    for text in corpus() {
        let Some(cat) = catalog(&text) else { continue };
        let Ok(decls) = check_source(&cat, &text.source) else {
            continue;
        };
        for (name, outcome) in decls {
            checked += 1;
            if let Err(e) = outcome {
                refused.push(format!("{} `{name}`: {e}", text.origin));
            }
        }
    }
    assert!(checked > 10, "{checked}");
    assert!(refused.is_empty(), "{}", refused.join("\n"));
}

/// Where a schema reaches in a design document: the first `pg` block of
/// the file reaches every block of it, or each `pg` block reaches the blocks
/// after it up to the next `## ` heading.
#[derive(Clone, Copy)]
enum SchemaScope {
    File,
    Section,
}

/// The design documents whose fenced `gq` blocks are GQ 3 text, with the
/// reach of their schemas.
const DESIGN_TEXTS: &[(&str, SchemaScope)] = &[
    ("docs/rfcs/2026-11-07-gq-3.md", SchemaScope::Section),
    (
        "docs/rfcs/assets/2026-11-07-gq-3-before-and-after.md",
        SchemaScope::File,
    ),
];

/// What a design block's first line says it is.
#[derive(Debug, PartialEq)]
enum Edition {
    /// GQ 2 text (`// edition 2`, `// GQ 2`), which GQ 3 refuses.
    Previous,
    /// Text of a later stage (`// … stage Rec`, `// … later stages`),
    /// which this release refuses.
    Later,
    /// Text this release compiles.
    Current,
}

fn edition(source: &str) -> Edition {
    let first = source.lines().next().unwrap_or("");
    let Some(label) = first.trim().strip_prefix("//") else {
        return Edition::Current;
    };
    if label.contains("edition 2") || label.contains("GQ 2") {
        Edition::Previous
    } else if label.contains("stage") {
        Edition::Later
    } else {
        Edition::Current
    }
}

/// Every fenced `gq` block of the GQ 3 RFC and its before-and-after
/// corpus, with the schema in reach. The RFC is the language's own account
/// and the corpus its worked examples, so a block this release reads
/// otherwise than its label says is a stale example: a block labelled
/// GQ 2 is refused; a block labelled with a later stage is refused when a
/// schema is in reach (without one, an unknown name would refuse it for
/// another reason); every other block parses, and type-checks when a schema
/// is in reach.
#[test]
fn every_gq_3_design_text_reads_as_its_label_says() {
    let mut checked = 0;
    let mut wrong = Vec::new();
    for &(file, scope) in DESIGN_TEXTS {
        let text = std::fs::read_to_string(root().join(file)).unwrap();
        let mut schema: Option<String> = None;
        let mut block: Option<(String, usize, String)> = None;
        for (n, line) in text.lines().enumerate() {
            if line.starts_with("## ") && matches!(scope, SchemaScope::Section) {
                schema = None;
            }
            let fence = line.trim_start().strip_prefix("```");
            match (block.as_mut(), fence) {
                (None, Some(info)) => block = Some((info.trim().to_string(), n + 1, String::new())),
                (Some(_), Some(_)) => {
                    let (info, at, source) = block.take().unwrap();
                    if info == "pg" && (schema.is_none() || matches!(scope, SchemaScope::Section)) {
                        schema = Some(source);
                        continue;
                    }
                    if info != "gq" {
                        continue;
                    }
                    checked += 1;
                    let catalog = schema
                        .as_deref()
                        .and_then(|s| build_catalog(&parse_schema(s).ok()?).ok());
                    let refusal = match parse_query_diagnostic(&source) {
                        Err(e) => Some(format!("{e}")),
                        Ok(_) => {
                            catalog
                                .as_ref()
                                .and_then(|cat| match check_source(cat, &source) {
                                    Err(d) => Some(format!("{}: {}", d.code, d.message)),
                                    Ok(decls) => decls.into_iter().find_map(|(name, r)| {
                                        r.err()
                                            .map(|d| format!("`{name}`: {}: {}", d.code, d.message))
                                    }),
                                })
                        }
                    };
                    let label = edition(&source);
                    match (&label, refusal) {
                        (Edition::Current, Some(refusal)) => {
                            wrong.push(format!("{file}:{at}: refused: {refusal}"));
                        }
                        (Edition::Previous, None) => {
                            wrong.push(format!("{file}:{at}: labelled GQ 2 but compiles"));
                        }
                        (Edition::Later, None) if catalog.is_some() => {
                            wrong.push(format!("{file}:{at}: labelled a later stage but compiles"));
                        }
                        _ => {}
                    }
                }
                (Some((_, _, body)), None) => {
                    body.push_str(line);
                    body.push('\n');
                }
                (None, None) => {}
            }
        }
    }
    assert!(checked > 60, "design texts shrank: {checked}");
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Every fenced `pg` block of the guides, the skill and the README parses as
/// a schema: a reader copies it into a `.pg` file as written. A block fenced
/// `pg fragment` is part of a schema (a property line) and is not read.
#[test]
fn every_documented_schema_text_parses() {
    let mut pages = files(&root().join("docs"), "md");
    pages.extend(files(&root().join("skills/omnigraph"), "md"));
    pages.push(root().join("README.md"));
    let mut checked = 0;
    let mut refused = Vec::new();
    for file in pages {
        let origin = relative(&file);
        if origin.starts_with("docs/rfcs") || origin.starts_with("docs/releases") {
            continue;
        }
        let text = std::fs::read_to_string(&file).unwrap();
        let mut block: Option<(String, usize, String)> = None;
        for (n, line) in text.lines().enumerate() {
            let fence = line.trim_start().strip_prefix("```");
            match (block.as_mut(), fence) {
                (None, Some(info)) => block = Some((info.trim().to_string(), n + 1, String::new())),
                (Some(_), Some(_)) => {
                    let (info, at, source) = block.take().unwrap();
                    if info == "pg" {
                        checked += 1;
                        if let Err(e) = parse_schema(&source) {
                            refused.push(format!("{origin}:{at}: {e}"));
                        }
                    }
                }
                (Some((_, _, body)), None) => {
                    body.push_str(line);
                    body.push('\n');
                }
                (None, None) => {}
            }
        }
    }
    assert!(checked > 20, "schema texts shrank: {checked}");
    assert!(refused.is_empty(), "{}", refused.join("\n"));
}
