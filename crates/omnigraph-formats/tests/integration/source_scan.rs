//! Source guard for the internal format registry RFC. Check all features,
//! including code outside the current build. We check version-shaped uses
//! even on unknown receivers. Custom codecs and macros other than matches!
//! and assertions still need owner tests.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use quote::{ToTokens, quote};
use syn::punctuated::Punctuated;
use syn::visit::{self, Visit};
use syn::{Attribute, BinOp, Expr, Fields, Lit, Meta, Pat, Token};
use walkdir::WalkDir;

#[test]
fn production_formats_have_owners_and_use_named_versions() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap();
    let workspace = fs::read_to_string(root.join("Cargo.toml"))
        .unwrap()
        .parse::<toml::Table>()
        .unwrap();
    let mut scan = Scan::default();
    for member in workspace["workspace"]["members"].as_array().unwrap() {
        let member = member.as_str().unwrap();
        match member {
            "crates/omnigraph-formats" // The authority itself.
            | "crates/omnigraph-reference-engine" // Frozen GQT oracle.
            | "crates/omnigraph-bench" | "crates/omnigraph-dst" | "crates/omnigraph-gqt"
            | "crates/omnigraph-gqt-core" | "crates/omnigraph-gqt-served"
            | "tools/omnigraph-vocabulary-guard" => continue,
            _ => {}
        }
        // Visit declaring modules before their files. Test modules need
        // not be called tests.rs, and production modules can have any name.
        let mut files: Vec<_> = WalkDir::new(root.join(member).join("src"))
            .into_iter()
            .map(|entry| entry.unwrap().into_path())
            .filter(|path| path.extension().is_some_and(|ext| ext == "rs"))
            .collect();
        files.sort_by_key(|path| (path.components().count(), !module_root(path), path.clone()));
        for path in files {
            let file = path
                .strip_prefix(root)
                .unwrap()
                .to_str()
                .unwrap()
                .replace('\\', "/");
            scan.source(&file, &fs::read_to_string(path).unwrap());
        }
    }
    let inventory = include_str!("source_scan/inventory.toml")
        .parse::<toml::Table>()
        .unwrap();
    for format in omnigraph_formats::all() {
        assert!(
            inventory["owned"].get(format.id).is_some(),
            "missing owner entry for {}",
            format.id
        );
    }
    let problems = scan.check(inventory);
    assert!(
        problems.is_empty(),
        "Classify new declarations in source_scan/inventory.toml, remove stale entries and use registry constants:\n{}",
        problems.join("\n")
    );
}

fn module_root(file: &Path) -> bool {
    matches!(
        file.file_name().unwrap().to_str().unwrap(),
        "lib.rs" | "main.rs" | "mod.rs"
    )
}

fn module_path(file: &Path, module: &syn::ItemMod) -> PathBuf {
    let parent = file.parent().unwrap();
    for attr in &module.attrs {
        if attr.path().is_ident("path")
            && let Meta::NameValue(value) = &attr.meta
            && let Expr::Lit(path) = &value.value
            && let Lit::Str(path) = &path.lit
        {
            return parent.join(path.value()).with_extension("");
        }
    }
    let dir = if module_root(file) {
        parent.to_owned()
    } else {
        file.with_extension("")
    };
    dir.join(module.ident.to_string())
}

fn version_name(name: &str) -> bool {
    matches!(
        name,
        "version" | "protocol" | "stamp" | "source_format" | "target_format" | "format"
    ) || name.ends_with("_version")
}

fn requires_test(meta: &Meta) -> bool {
    match meta {
        Meta::List(list) if list.path.is_ident("all") => meta_list(list).iter().any(requires_test),
        Meta::List(list) if list.path.is_ident("any") => meta_list(list).iter().all(requires_test),
        _ => meta.path().is_ident("test"),
    }
}

fn test_only(attrs: &[Attribute]) -> bool {
    attrs.iter().any(|attr| {
        attr.path()
            .segments
            .last()
            .is_some_and(|seg| seg.ident == "test")
            || (attr.path().is_ident("cfg")
                && attr
                    .parse_args::<Meta>()
                    .is_ok_and(|meta| requires_test(&meta)))
    })
}

fn meta_list(list: &syn::MetaList) -> Punctuated<Meta, Token![,]> {
    list.parse_args_with(Punctuated::parse_terminated).unwrap()
}

fn serialized(attrs: &[Attribute]) -> bool {
    attrs.iter().any(|attr| {
        attr.path().is_ident("serde")
            || (attr.path().is_ident("derive")
                && meta_list(attr.meta.require_list().unwrap())
                    .iter()
                    .any(|meta| {
                        let id = &meta.path().segments.last().unwrap().ident;
                        id == "Serialize" || id == "Deserialize"
                    }))
    })
}

fn wire_version(meta: &Meta) -> bool {
    match meta {
        Meta::List(list) if list.path.is_ident("rename") => {
            meta_list(list).iter().any(wire_version)
        }
        Meta::NameValue(pair) => {
            ["rename", "alias", "serialize", "deserialize"]
                .iter()
                .any(|key| pair.path.is_ident(key))
                && matches!(&pair.value, Expr::Lit(value) if matches!(&value.lit, Lit::Str(s) if version_name(&s.value())))
        }
        _ => false,
    }
}

#[derive(Default)]
struct Scan {
    test_modules: BTreeSet<PathBuf>,
    file: String,
    function: String,
    declarations: BTreeSet<String>,
    bare_constants: BTreeSet<String>,
    // Account for renamed fields even when their reader precedes their
    // declaration or lives in another crate.
    field_names: BTreeSet<String>,
    literals: Vec<(String, String)>,
}

impl Scan {
    fn source(&mut self, file: &str, source: &str) {
        if Path::new(file)
            .with_extension("")
            .ancestors()
            .any(|p| self.test_modules.contains(p))
        {
            return;
        }
        self.file = file.to_owned();
        let tree = syn::parse_file(source).unwrap_or_else(|err| panic!("{file}: {err}"));
        for item in &tree.items {
            if let syn::Item::Mod(module) = item
                && module.content.is_none()
                && test_only(&module.attrs)
            {
                self.test_modules
                    .insert(module_path(Path::new(file), module));
            }
        }
        if !test_only(&tree.attrs) {
            self.visit_file(&tree);
        }
    }

    fn declaration(&mut self, symbol: String) {
        let site = format!("{} {symbol}", self.file);
        assert!(
            self.declarations.insert(site.clone()),
            "ambiguous declaration {site}"
        );
    }

    fn constant(&mut self, name: &syn::Ident, expr: Option<&Expr>) {
        let name = name.to_string();
        if ["VERSION", "PROTOCOL", "FORMAT", "MAGIC"]
            .iter()
            .any(|word| name.contains(word))
            || name.ends_with("_STAMP")
            || name.ends_with("_STAMPS")
            || name == "MERGE_INPUT_PREFIX"
            || name.rsplit_once("_V").is_some_and(|(_, suffix)| {
                !suffix.is_empty() && suffix.bytes().all(|b| b.is_ascii_digit())
            })
        {
            if expr.is_some_and(literal) {
                self.bare_constants.insert(format!("{} {name}", self.file));
            }
            self.declaration(name);
        }
    }

    fn fields(&mut self, owner: &str, fields: &Fields) {
        for field in fields {
            let Some(ident) = &field.ident else { continue };
            let name = ident.to_string();
            let serde = field
                .attrs
                .iter()
                .filter(|attr| attr.path().is_ident("serde"))
                .flat_map(|attr| meta_list(attr.meta.require_list().unwrap()))
                .collect::<Vec<_>>();
            if !test_only(&field.attrs)
                && !serde.iter().any(|meta| meta.path().is_ident("skip"))
                && (version_name(&name) || serde.iter().any(wire_version))
            {
                self.declaration(format!("{owner}.{name}"));
                self.field_names.insert(name);
            }
        }
    }

    fn usage(&mut self, name: &impl ToTokens, detail: impl ToTokens) {
        let detail = detail.to_token_stream().to_string().replace(' ', "");
        self.literals.push((
            name.to_token_stream().to_string(),
            format!("{} {}::{detail}", self.file, self.function),
        ));
    }

    fn compare(&mut self, expr: &Expr, detail: impl ToTokens) {
        match unwrap(expr) {
            Expr::Field(field) => self.usage(&field.member, detail),
            Expr::Path(path) if path.path.get_ident().is_some() => self.usage(path, detail),
            _ => {}
        }
    }

    fn pattern(&mut self, expr: &Expr, pat: &Pat) {
        match (unwrap(expr), pat) {
            (_, Pat::Or(or)) => {
                for case in &or.cases {
                    self.pattern(expr, case);
                }
            }
            (_, Pat::Paren(p)) => self.pattern(expr, &p.pat),
            (_, Pat::Reference(p)) => self.pattern(expr, &p.pat),
            (Expr::Tuple(tuple), Pat::Tuple(pattern)) => {
                for (expr, pat) in tuple.elems.iter().zip(&pattern.elems) {
                    self.pattern(expr, pat);
                }
            }
            _ if literal_pattern(pat) => self.compare(expr, quote!(#expr => #pat)),
            _ => {}
        }
    }

    fn check(self, inventory: toml::Table) -> Vec<String> {
        let mut seen = self.declarations;
        for (name, site) in self.literals {
            if version_name(&name) || self.field_names.contains(&name) {
                seen.insert(site);
            }
        }
        let mut problems = Vec::new();
        for (kind, groups) in inventory {
            assert!(matches!(kind.as_str(), "owned" | "excluded"));
            for (label, sites) in groups.as_table().unwrap() {
                assert!(!label.trim().is_empty(), "missing reason");
                if kind == "owned" && !omnigraph_formats::all().any(|format| format.id == label) {
                    problems.push(format!("unknown format {label}"));
                }
                let sites = sites.as_str().unwrap().trim();
                assert!(!sites.is_empty(), "missing declarations for {label}");
                for line in sites.lines() {
                    let mut words = line.split_whitespace();
                    let file = words.next().unwrap();
                    assert!(words.clone().next().is_some(), "no symbols in {line}");
                    for name in words {
                        let site = format!("{file} {name}");
                        if !seen.remove(&site) {
                            problems.push(format!("stale or duplicated: {site}"));
                        } else if kind == "owned"
                            && (name.contains("::") || self.bare_constants.contains(&site))
                        {
                            problems.push(format!("literal: {site}"));
                        }
                    }
                }
            }
        }
        problems.extend(seen.into_iter().map(|site| format!("unclassified: {site}")));
        problems
    }
}

fn unwrap(expr: &Expr) -> &Expr {
    match expr {
        Expr::Paren(p) => unwrap(&p.expr),
        Expr::Cast(c) => unwrap(&c.expr),
        Expr::Unary(u) => unwrap(&u.expr),
        Expr::Reference(r) => unwrap(&r.expr),
        _ => expr,
    }
}

fn literal(expr: &Expr) -> bool {
    literal_value(expr).is_some()
}

// Report just the offending value even when it is a branch of a larger
// expression. The rest of a function should be free to change.
fn literal_value(expr: &Expr) -> Option<&Lit> {
    fn tail(block: &syn::Block) -> Option<&Lit> {
        match block.stmts.last()? {
            syn::Stmt::Expr(expr, None) => literal_value(expr),
            _ => None,
        }
    }

    match unwrap(expr) {
        Expr::Lit(l) => Some(&l.lit),
        Expr::Block(b) => tail(&b.block),
        Expr::If(i) => tail(&i.then_branch).or_else(|| literal_value(&i.else_branch.as_ref()?.1)),
        Expr::Match(m) => m.arms.iter().find_map(|arm| literal_value(&arm.body)),
        Expr::Call(call) if matches!(&*call.func, Expr::Path(p) if p.path.is_ident("Some")) => {
            call.args.iter().find_map(literal_value)
        }
        Expr::Array(array) => array.elems.iter().find_map(literal_value),
        Expr::Tuple(tuple) => tuple.elems.iter().find_map(literal_value),
        _ => None,
    }
}

fn literal_pattern(pat: &Pat) -> bool {
    match pat {
        Pat::Lit(_) => true,
        Pat::Range(r) => {
            r.start.as_deref().is_some_and(literal) || r.end.as_deref().is_some_and(literal)
        }
        Pat::Or(or) => or.cases.iter().any(literal_pattern),
        Pat::Paren(p) => literal_pattern(&p.pat),
        Pat::Reference(p) => literal_pattern(&p.pat),
        Pat::TupleStruct(p) => p.elems.iter().any(literal_pattern),
        _ => false,
    }
}

impl<'ast> Visit<'ast> for Scan {
    fn visit_item(&mut self, item: &'ast syn::Item) {
        let attrs = match item {
            syn::Item::Mod(i) => &i.attrs,
            syn::Item::Fn(i) => &i.attrs,
            syn::Item::Const(i) => &i.attrs,
            syn::Item::Struct(i) => &i.attrs,
            syn::Item::Enum(i) => &i.attrs,
            syn::Item::Impl(i) => &i.attrs,
            syn::Item::Trait(i) => &i.attrs,
            _ => return visit::visit_item(self, item),
        };
        if test_only(attrs) {
            return;
        }
        match item {
            syn::Item::Const(i) => self.constant(&i.ident, Some(&i.expr)),
            syn::Item::Struct(i) if serialized(attrs) => {
                self.fields(&i.ident.to_string(), &i.fields)
            }
            syn::Item::Enum(i) if serialized(attrs) => {
                for variant in &i.variants {
                    self.fields(&format!("{}.{}", i.ident, variant.ident), &variant.fields);
                }
            }
            _ => {}
        }
        let outer = self.function.clone();
        if let syn::Item::Fn(i) = item {
            self.function = i.sig.ident.to_string();
        }
        visit::visit_item(self, item);
        self.function = outer;
    }

    fn visit_impl_item(&mut self, item: &'ast syn::ImplItem) {
        let outer = self.function.clone();
        match item {
            syn::ImplItem::Const(i) if !test_only(&i.attrs) => {
                self.constant(&i.ident, Some(&i.expr))
            }
            syn::ImplItem::Fn(i) if test_only(&i.attrs) => return,
            syn::ImplItem::Fn(i) => self.function = i.sig.ident.to_string(),
            _ => {}
        }
        visit::visit_impl_item(self, item);
        self.function = outer;
    }

    fn visit_trait_item_const(&mut self, item: &'ast syn::TraitItemConst) {
        if !test_only(&item.attrs) {
            self.constant(&item.ident, item.default.as_ref().map(|(_, expr)| expr));
        }
    }

    fn visit_local(&mut self, local: &'ast syn::Local) {
        // A shorthand initializer can put the literal on a preceding let.
        let binding = match &local.pat {
            Pat::Type(typed) => &*typed.pat,
            pat => pat,
        };
        if let Pat::Ident(binding) = binding
            && let Some(init) = &local.init
            && let Some(value @ (Lit::Int(_) | Lit::Str(_))) = literal_value(&init.expr)
        {
            let name = &binding.ident;
            self.usage(name, quote!(#name = #value));
        }
        visit::visit_local(self, local);
    }

    fn visit_expr(&mut self, expr: &'ast Expr) {
        match expr {
            Expr::Struct(s) => {
                for f in &s.fields {
                    if let Some(value) = literal_value(&f.expr) {
                        let path = &s.path;
                        let field = &f.member;
                        self.usage(field, quote!(#path.#field:#value));
                    }
                }
            }
            Expr::Assign(a) if literal(&a.right) => self.compare(&a.left, a),
            Expr::Binary(b)
                if matches!(
                    b.op,
                    BinOp::Eq(_)
                        | BinOp::Ne(_)
                        | BinOp::Le(_)
                        | BinOp::Lt(_)
                        | BinOp::Ge(_)
                        | BinOp::Gt(_)
                ) =>
            {
                if literal(&b.right) {
                    self.compare(&b.left, b);
                }
                if literal(&b.left) {
                    self.compare(&b.right, b);
                }
            }
            Expr::Match(m) => {
                for arm in &m.arms {
                    self.pattern(&m.expr, &arm.pat);
                }
            }
            Expr::Let(l) => self.pattern(&l.expr, &l.pat),
            _ => {}
        }
        visit::visit_expr(self, expr);
    }

    fn visit_pat_struct(&mut self, pat: &'ast syn::PatStruct) {
        for field in &pat.fields {
            if literal_pattern(&field.pat) {
                let path = &pat.path;
                self.usage(&field.member, quote!(#path.#field));
            }
        }
        visit::visit_pat_struct(self, pat);
    }

    fn visit_macro(&mut self, mac: &'ast syn::Macro) {
        let name = mac.path.segments.last().unwrap().ident.to_string();
        if name == "matches" {
            mac.parse_body_with(|input: syn::parse::ParseStream<'_>| {
                let expr = input.parse::<Expr>()?;
                self.visit_expr(&expr);
                input.parse::<Token![,]>()?;
                let pat = Pat::parse_multi_with_leading_vert(input)?;
                self.pattern(&expr, &pat);
                self.visit_pat(&pat);
                if input.parse::<Option<Token![if]>>()?.is_some() {
                    self.visit_expr(&input.parse::<Expr>()?);
                }
                input.parse::<Option<Token![,]>>()
            })
            .unwrap();
        } else {
            let name = name.strip_prefix("debug_").unwrap_or(&name);
            if matches!(name, "assert" | "assert_eq" | "assert_ne") {
                let args = mac
                    .parse_body_with(Punctuated::<Expr, Token![,]>::parse_terminated)
                    .unwrap();
                self.visit_expr(&args[0]);
                if name != "assert" {
                    self.visit_expr(&args[1]);
                    if literal(&args[1]) {
                        self.compare(&args[0], mac);
                    }
                    if literal(&args[0]) {
                        self.compare(&args[1], mac);
                    }
                }
            }
        }
    }
}

mod fixtures;
