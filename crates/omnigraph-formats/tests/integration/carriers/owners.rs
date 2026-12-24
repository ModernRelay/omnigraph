//! Check owner code separately: a registry-only pin cannot see an owner
//! silently moving its file, changing a wire width or renaming a field.

use std::fs;
use std::path::Path;

use omnigraph_formats::{Format, Location, Locator, all};
use quote::ToTokens;
use syn::punctuated::Punctuated;
use syn::visit::Visit;
use syn::{Expr, Item, Lit, Meta, Token};

fn source(path: &str) -> syn::File {
    let file = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(path);
    syn::parse_file(&fs::read_to_string(file).unwrap()).unwrap()
}

#[test]
fn stored_keys_agree_with_their_owners() {
    for (id, path, name) in [
        (
            "cluster.lock",
            "omnigraph-cluster/src/lib.rs",
            "CLUSTER_LOCK_FILE",
        ),
        (
            "cluster.lock",
            "omnigraph-cluster/src/state_lock.rs",
            "CLUSTER_LOCK_FILE",
        ),
        (
            "cluster.ledger",
            "omnigraph-cluster/src/lib.rs",
            "CLUSTER_STATE_FILE",
        ),
        (
            "cluster.operations",
            "omnigraph-cluster/src/operations.rs",
            "CLUSTER_OPERATIONS_FILE",
        ),
        (
            "graph.init_claim",
            "omnigraph/src/db/omnigraph.rs",
            "INIT_CLAIM_FILENAME",
        ),
        ("cli.skill", "omnigraph-cli/src/skill.rs", "RECORD"),
    ] {
        let key = source(&format!("crates/{path}"))
            .items
            .into_iter()
            .find_map(|item| {
                if let Item::Const(c) = item
                    && c.ident == name
                    && let Expr::Lit(lit) = *c.expr
                    && let Lit::Str(value) = lit.lit
                {
                    return Some(value.value());
                }
                None
            })
            .unwrap_or_else(|| panic!("{id}: missing key {path} {name}"));
        let row = all().find(|row| row.id == id).unwrap();
        let (Location::Cluster(location)
        | Location::Graph(location)
        | Location::Artifact(location)) = row.location
        else {
            panic!("{id}: wrong root")
        };
        assert_eq!(location, key, "{id} must use {path} {name}");
    }
}

struct Field<'a> {
    name: &'a str,
    member: &'a str,
    found: Option<(bool, String, String)>,
}

impl<'ast> Visit<'ast> for Field<'_> {
    fn visit_item_struct(&mut self, item: &'ast syn::ItemStruct) {
        if item.ident != self.name {
            return;
        }
        let writer = item
            .attrs
            .iter()
            .filter(|a| a.path().is_ident("derive"))
            .flat_map(|a| {
                a.parse_args_with(Punctuated::<syn::Path, Token![,]>::parse_terminated)
                    .unwrap()
            })
            .any(|path| path.segments.last().unwrap().ident == "Serialize");
        for field in &item.fields {
            if !field.ident.as_ref().is_some_and(|i| i == self.member) {
                continue;
            }
            let mut wire = self.member.to_owned();
            for meta in field
                .attrs
                .iter()
                .filter(|a| a.path().is_ident("serde"))
                .flat_map(|a| {
                    a.parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)
                        .unwrap()
                })
            {
                if meta.path().is_ident("rename") {
                    let Meta::NameValue(pair) = meta else {
                        panic!("bind both Serde names on {}.{}", self.name, self.member)
                    };
                    let Expr::Lit(lit) = pair.value else {
                        panic!("expected literal serde rename")
                    };
                    let Lit::Str(name) = lit.lit else {
                        panic!("expected string rename")
                    };
                    wire = name.value();
                }
            }
            self.found = Some((writer, wire, field.ty.to_token_stream().to_string()));
        }
    }
}

pub(super) fn check_fields(row: &Format, width: &str) {
    let expected = match row.locator {
        Locator::Json(field) => field,
        Locator::Custom(_) if row.id == "graph.schema_identity" => "schema_identity_version",
        _ => panic!("{}: unexpected field contract", row.id),
    };
    let inventory = include_str!("../source_scan/inventory.toml")
        .parse::<toml::Table>()
        .unwrap();
    let mut seen = Vec::new();
    for line in inventory["owned"][row.id].as_str().unwrap().trim().lines() {
        let mut words = line.split_whitespace();
        let file = words.next().unwrap();
        let tree = source(file);
        for (name, member) in words.filter_map(|symbol| symbol.split_once('.')) {
            let mut field = Field {
                name,
                member,
                found: None,
            };
            field.visit_file(&tree);
            let (writer, wire, ty) = field
                .found
                .unwrap_or_else(|| panic!("{}: missing {name}.{member}", row.id));
            assert_eq!(
                wire, expected,
                "{} {name}.{member}: changed locator",
                row.id
            );
            seen.push((writer, name.to_owned(), ty));
        }
    }
    // A reader probe may intentionally widen the version to report future
    // inputs. Pin writer widths, or the reader for a read-only shape.
    assert!(!seen.is_empty(), "{}: no stored field", row.id);
    let writable = seen.iter().any(|(writer, ..)| *writer);
    for (writer, name, ty) in seen {
        if writer || !writable {
            assert_eq!(ty, width, "{} {name}: changed wire width", row.id);
        }
    }
}
