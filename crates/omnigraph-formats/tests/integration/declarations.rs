//! Stored JSON shapes. The version scan identifies the roots. Follow those
//! roots through fields and type aliases, recording a shared declaration once
//! with every format affected by a change. No sample needs to populate a
//! particular optional field or select a particular variant for this to fail.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;
use std::fs;
use std::path::Path;

use omnigraph_formats::{Locator, all};
use quote::ToTokens;
use syn::punctuated::Punctuated;
use syn::visit::{self, Visit};
use syn::{Attribute, Fields, Item, Meta, Token, Type, TypePath};
use walkdir::WalkDir;

const WORKSPACE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../..");
const SNAPSHOT: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/integration/declarations/inventory.txt"
);

// The syntax walk intentionally doesn't guess about these. In addition to
// typed JSON roots, some metadata and binary formats embed JSON documents.
const EMBEDDED: &[(&str, &str, &str)] = &[
    // Accepted wraps the versioned pending request and its service identity.
    (
        "cli.lifecycle",
        "omnigraph-cli/src/managed/lifecycle/pending.rs",
        "Accepted",
    ),
    // The observations map stores Values emitted by graph_observation_json.
    (
        "cluster.ledger",
        "omnigraph-cluster/src/config.rs",
        "GraphObservationJson",
    ),
    // SchemaContractRow.ir is itself JSON, stored byte-exact in both places.
    (
        "graph.catalog",
        "omnigraph-compiler/src/catalog/schema_ir.rs",
        "SchemaIR",
    ),
    (
        "graph.schema_archive",
        "omnigraph-compiler/src/catalog/schema_ir.rs",
        "SchemaIR",
    ),
    (
        "graph.catalog",
        "omnigraph-catalog/src/cleanup_release.rs",
        "ReleaseHead ReleasePreparation ReleaseDecision",
    ),
    (
        "graph.catalog",
        "omnigraph-catalog/src/state.rs",
        "WriterEpochRow SchemaContractHead GraphLineageRow",
    ),
    (
        "graph.catalog",
        "omnigraph-core/src/metadata.rs",
        "TableVersionMetadata",
    ),
    (
        "graph.schema_archive",
        "omnigraph-catalog/src/state.rs",
        "SchemaContractHead",
    ),
    (
        "graph.traversal_index",
        "omnigraph/src/graph_index/persist.rs",
        "Header TableStamp",
    ),
];

type Roots = BTreeMap<String, BTreeSet<String>>;

fn roots() -> Roots {
    let source = include_str!("source_scan/inventory.toml")
        .parse::<toml::Table>()
        .unwrap();
    let mut roots = Roots::new();
    for row in all() {
        if !matches!(row.locator, Locator::Json(_)) && row.id != "graph.schema_identity" {
            continue;
        }
        let owners = source["owned"][row.id].as_str().unwrap();
        let set = roots.entry(row.id.to_owned()).or_default();
        for line in owners.trim().lines() {
            let mut words = line.split_whitespace();
            let file = words.next().unwrap();
            for (name, _) in words.filter_map(|symbol| symbol.split_once('.')) {
                set.insert(format!("{file}#{name}"));
            }
        }
        assert!(
            !set.is_empty(),
            "{} needs a declaration root or a codec binding",
            row.id
        );
    }
    for &(id, file, names) in EMBEDDED {
        assert!(all().any(|row| row.id == id), "stale JSON binding {id}");
        for name in names.split_whitespace() {
            roots
                .entry(id.to_owned())
                .or_default()
                .insert(format!("crates/{file}#{name}"));
        }
    }
    roots
}

#[derive(Default)]
struct Shape {
    body: String,
    references: BTreeSet<String>,
}

impl Shape {
    fn attributes(&mut self, attrs: &[Attribute]) {
        for attr in attrs {
            let kind = attr.path();
            if kind.is_ident("serde") || kind.is_ident("cfg_attr") || kind.is_ident("cfg") {
                let args = attr
                    .parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)
                    .unwrap();
                let text = args
                    .iter()
                    .map(|arg| arg.to_token_stream().to_string())
                    .collect::<Vec<_>>()
                    .join(", ");
                write!(self.body, "#[{}({text})] ", kind.to_token_stream()).unwrap();
            }
        }
    }

    fn ty(&mut self, ty: &Type) {
        self.body.push_str(
            &ty.to_token_stream()
                .to_string()
                .replace(" :: ", "::")
                .replace(" < ", "<")
                .replace(" >", ">")
                .replace(" ,", ",")
                .replace("& ", "&"),
        );
    }

    fn fields(&mut self, owner: &syn::Ident, fields: &Fields, indent: &str) {
        let (open, close) = match fields {
            Fields::Named(_) => (" {", "}"),
            Fields::Unnamed(_) => ("(", ")"),
            Fields::Unit => return,
        };
        self.body.push_str(open);
        for field in fields {
            write!(self.body, "\n{indent}  ").unwrap();
            self.attributes(&field.attrs);
            if let Some(name) = &field.ident {
                write!(self.body, "{name}: ").unwrap();
            }
            let serde = field
                .attrs
                .iter()
                .filter(|a| a.path().is_ident("serde"))
                .flat_map(|a| {
                    a.parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)
                        .unwrap()
                })
                .collect::<Vec<_>>();
            let skip = serde.iter().any(|m| m.path().is_ident("skip"));
            let custom = serde.iter().any(|m| {
                ["with", "serialize_with", "deserialize_with"]
                    .iter()
                    .any(|name| m.path().is_ident(name))
            });
            self.ty(&field.ty);
            if custom {
                if owner == "LineageIntent"
                    && field.ident.as_ref().is_some_and(|id| id == "merged_parent")
                {
                    self.body.push_str(" -> Option<String> (only null decodes)");
                } else {
                    self.references
                        .insert(format!("custom serializer on {owner}"));
                }
            } else if !skip {
                self.visit_type(&field.ty);
            }
            self.body.push(',');
        }
        write!(self.body, "\n{indent}{close}").unwrap();
    }

    fn structure(item: &syn::ItemStruct) -> Self {
        let mut shape = Self::default();
        shape.attributes(&item.attrs);
        write!(shape.body, "struct {}", item.ident).unwrap();
        shape.fields(&item.ident, &item.fields, "");
        if item.ident == "CapturedDeployment" {
            // Recovery parses this *String* and checks its canonical re-encoding.
            assert!(
                item.fields.iter().any(|f| f
                    .ident
                    .as_ref()
                    .is_some_and(|i| i == "config_semantics")
                    && matches!(&f.ty, Type::Path(p) if p.path.is_ident("String"))),
                "check the CapturedDeployment.config_semantics JSON binding"
            );
            shape
                .body
                .push_str("\n  config_semantics -> RawClusterConfig");
            shape.references.insert("RawClusterConfig".into());
        }
        shape
    }

    fn enumeration(item: &syn::ItemEnum) -> Self {
        let mut shape = Self::default();
        shape.attributes(&item.attrs);
        writeln!(shape.body, "enum {} {{", item.ident).unwrap();
        for variant in &item.variants {
            shape.body.push_str("  ");
            shape.attributes(&variant.attrs);
            shape.body.push_str(&variant.ident.to_string());
            shape.fields(&item.ident, &variant.fields, "  ");
            if let Some((_, value)) = &variant.discriminant {
                write!(shape.body, " = {}", value.to_token_stream()).unwrap();
            }
            shape.body.push_str(",\n");
        }
        shape.body.push('}');
        shape
    }
}

impl<'ast> Visit<'ast> for Shape {
    fn visit_type_path(&mut self, ty: &'ast TypePath) {
        self.references
            .insert(ty.path.segments.last().unwrap().ident.to_string());
        // Includes paths inside maps, tuple members, generic arguments etc.
        visit::visit_type_path(self, ty);
    }
}

#[derive(Default)]
struct Index {
    shapes: BTreeMap<String, Shape>,
    sites: BTreeMap<String, BTreeSet<String>>,
    duplicates: BTreeSet<String>,
}

impl Index {
    fn scan() -> Self {
        let mut index = Self::default();
        // Bind opaque serializers explicitly. None of these declarations
        // can be recovered from the field's Rust type alone.
        for (name, description) in [
            (
                "BranchIdentifier",
                "lance::dataset::refs::BranchIdentifier { version_mapping: Vec<(u64, String)> }",
            ),
            (
                "Value",
                "serde_json::Value (opaque JSON, including preserved external request bodies)",
            ),
            (
                "WideInteger",
                "decimal i128 text (omnigraph-planner/src/mirror.rs)",
            ),
        ] {
            index.insert(
                "codec",
                name,
                Shape {
                    body: description.to_owned(),
                    ..Shape::default()
                },
            );
        }
        let owners = all().map(|row| row.owner).collect::<BTreeSet<_>>();
        for owner in owners {
            let dir = if owner == "omnigraph-engine" {
                "omnigraph"
            } else {
                owner
            };
            let workspace = Path::new(WORKSPACE);
            for entry in WalkDir::new(workspace.join("crates").join(dir).join("src")) {
                let entry = entry.unwrap();
                let path = entry.path();
                if !path.extension().is_some_and(|ext| ext == "rs") {
                    continue;
                }
                let file = path
                    .strip_prefix(workspace)
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .replace('\\', "/");
                let tree = syn::parse_file(&fs::read_to_string(path).unwrap())
                    .unwrap_or_else(|e| panic!("{file}: {e}"));
                for item in &tree.items {
                    index.record(&file, item);
                }
            }
        }
        index
    }

    fn record(&mut self, file: &str, item: &Item) {
        let (name, shape) = match item {
            Item::Macro(m) if m.mac.path.is_ident("identity_newtype") => {
                let name = m
                    .mac
                    .parse_body_with(|input: syn::parse::ParseStream<'_>| {
                        let name: syn::Ident = input.parse()?;
                        input.parse::<Token![,]>()?;
                        input.parse::<syn::LitStr>()?;
                        Ok(name)
                    })
                    .unwrap();
                self.insert(
                    file,
                    &name.to_string(),
                    Shape {
                        body: format!(
                            "#[serde(transparent)] struct {name}(NonZeroU64) via identity_newtype!"
                        ),
                        ..Shape::default()
                    },
                );
                return;
            }
            Item::Struct(s) => (&s.ident, Shape::structure(s)),
            Item::Enum(e) => (&e.ident, Shape::enumeration(e)),
            Item::Type(t) => {
                let mut shape = Shape::default();
                write!(shape.body, "type {} = ", t.ident).unwrap();
                shape.ty(&t.ty);
                shape.visit_type(&t.ty);
                (&t.ident, shape)
            }
            // Function-local reader probes are also registered in the source scan.
            Item::Fn(f) => return self.locals(file, &f.block),
            Item::Impl(block) => {
                for item in &block.items {
                    if let syn::ImplItem::Fn(f) = item {
                        self.locals(file, &f.block);
                    }
                }
                return;
            }
            _ => return,
        };
        self.insert(file, &name.to_string(), shape);
    }

    fn locals(&mut self, file: &str, block: &syn::Block) {
        for stmt in &block.stmts {
            if let syn::Stmt::Item(item) = stmt {
                self.record(file, item);
            }
        }
    }

    fn insert(&mut self, file: &str, name: &str, shape: Shape) {
        let site = format!("{file}#{name}");
        self.sites
            .entry(name.to_string())
            .or_default()
            .insert(site.clone());
        if self.shapes.insert(site.clone(), shape).is_some() {
            self.duplicates.insert(site);
        }
    }

    fn resolve(&self, parent: &str, reference: &str) -> Result<Option<String>, String> {
        let name = match reference {
            // The names of containers are pinned in the declaring field.
            "bool" | "char" | "u8" | "u16" | "u32" | "u64" | "u128" | "usize" | "i8" | "i16"
            | "i32" | "i64" | "i128" | "isize" | "f32" | "f64" | "Self" | "str" | "String"
            | "Vec" | "Option" | "Box" | "BTreeMap" | "BTreeSet" | "HashMap" | "PathBuf" => {
                return Ok(None);
            }
            "WideInteger" => return Ok(Some("codec#WideInteger".into())),
            "Operation"
                if parent == "crates/omnigraph-cli/src/managed/organization/custody.rs#Record" =>
            {
                return Ok(Some(
                    "crates/omnigraph-cli/src/managed/organization.rs#Operation".into(),
                ));
            }
            "Identity"
                if parent == "crates/omnigraph-cli/src/managed/lifecycle/pending.rs#Accepted" =>
            {
                return Ok(Some(
                    "crates/omnigraph-cli/src/managed/lifecycle.rs#Identity".into(),
                ));
            }
            "Annotation"
                if parent.starts_with("crates/omnigraph-compiler/src/catalog/schema_ir.rs#") =>
            {
                return Ok(Some(
                    "crates/omnigraph-compiler/src/schema/ast.rs#Annotation".into(),
                ));
            }
            "FuseArm" if parent == "crates/omnigraph-planner/src/mirror.rs#NodeMirror" => {
                return Ok(Some(
                    "crates/omnigraph-planner/src/physical.rs#FuseArm".into(),
                ));
            }
            "AccessPath" if parent == "crates/omnigraph-planner/src/mirror.rs#NodeMirror" => {
                return Ok(Some(
                    "crates/omnigraph-planner/src/cost.rs#AccessPath".into(),
                ));
            }
            // BoundPlan has a custom serializer which writes the envelope.
            "BoundPlan" => "BoundPlanEnvelope",
            name => name,
        };
        let sites = self
            .sites
            .get(name)
            .ok_or_else(|| format!("{parent}: no binding for {name}"))?;
        if sites.len() == 1 {
            return Ok(sites.first().cloned());
        }
        let (file, _) = parent.split_once('#').unwrap();
        let local = format!("{file}#{name}");
        if sites.contains(&local) {
            return Ok(Some(local));
        }
        Err(format!(
            "{parent}: ambiguous reference {name}, bind one of {sites:?}"
        ))
    }

    fn inventory(&self, roots: &Roots) -> BTreeMap<String, String> {
        let mut affected = BTreeMap::<String, BTreeSet<String>>::new();
        let mut errors = BTreeSet::new();
        for (id, roots) in roots {
            let mut pending = roots.iter().cloned().collect::<Vec<_>>();
            while let Some(site) = pending.pop() {
                if !affected.entry(site.clone()).or_default().insert(id.clone()) {
                    continue;
                }
                if self.duplicates.contains(&site) {
                    errors.insert(format!("{id}: ambiguous declaration {site}"));
                    continue;
                }
                let Some(shape) = self.shapes.get(&site) else {
                    errors.insert(format!("{id}: missing declaration {site}"));
                    continue;
                };
                for ty in &shape.references {
                    match self.resolve(&site, ty) {
                        Ok(Some(next)) => pending.push(next),
                        Ok(None) => {}
                        Err(err) => {
                            errors.insert(format!("{id}: {err}"));
                        }
                    }
                }
            }
        }
        assert!(
            errors.is_empty(),
            "Unresolved stored declarations:\n{}",
            errors.into_iter().collect::<Vec<_>>().join("\n")
        );
        affected
            .into_iter()
            .map(|(site, ids)| {
                let names = ids.into_iter().collect::<Vec<_>>().join(", ");
                let body = &self.shapes[&site].body;
                (site.clone(), format!("{site} [{names}]\n{body}"))
            })
            .collect()
    }
}

fn differences(before: &str, after: &str) -> Vec<String> {
    // Include removed declarations as well as additions. A shared type's
    // header names its affected formats on both sides of the change.
    fn sections(text: &str) -> BTreeMap<&str, &str> {
        text.trim()
            .split("\n\n")
            .map(|section| (section.split_whitespace().next().unwrap(), section))
            .collect()
    }
    let old = sections(before);
    let new = sections(after);
    old.keys()
        .chain(new.keys())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .filter(|name| old.get(*name) != new.get(*name))
        .map(|name| {
            format!(
                "before\n{}\nafter\n{}",
                old.get(name).unwrap_or(&"<absent>"),
                new.get(name).unwrap_or(&"<absent>")
            )
        })
        .collect()
}

#[test]
fn stored_declarations_match_inventory() {
    let actual = Index::scan()
        .inventory(&roots())
        .into_values()
        .collect::<Vec<_>>()
        .join("\n\n")
        + "\n";
    if std::env::var("OMNIGRAPH_UPDATE_DECLARATIONS").as_deref() == Ok("1") {
        fs::write(SNAPSHOT, &actual).unwrap();
    }
    let expected = fs::read_to_string(SNAPSHOT).unwrap().replace("\r\n", "\n");
    assert!(
        actual == expected,
        "Stored declarations changed. Review affected versions and compatibility before regenerating with OMNIGRAPH_UPDATE_DECLARATIONS=1.\n{}",
        differences(&expected, &actual).join("\n\n")
    );
}

#[path = "declarations/tests.rs"]
mod tests;
