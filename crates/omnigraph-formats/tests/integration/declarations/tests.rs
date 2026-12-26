use super::*;

#[test]
fn an_omitted_optional_commit_field_changes_the_ledger() {
    // Use the real ledger, including the cross-crate path through the
    // schema settlement receipt. No registration of GraphCommit as a root.
    let mut index = Index::scan();
    let mut roots = roots();
    roots.retain(|id, _| id == "cluster.ledger" || id == "cluster.deployment_bundle");
    let before = index.inventory(&roots);
    for (file, name, expected_format) in [
        (
            "crates/omnigraph-catalog/src/commit_graph.rs",
            "GraphCommit",
            "cluster.ledger",
        ),
        (
            "crates/omnigraph-cluster/src/types.rs",
            "RawClusterConfig",
            "cluster.deployment_bundle",
        ),
    ] {
        let source = fs::read_to_string(Path::new(WORKSPACE).join(file)).unwrap();
        let mut item = syn::parse_file(&source)
            .unwrap()
            .items
            .into_iter()
            .find_map(|item| match item {
                Item::Struct(s) if s.ident == name => Some(s),
                _ => None,
            })
            .unwrap();
        let Fields::Named(fields) = &mut item.fields else {
            panic!("{name} must have named fields")
        };
        fields.named.push(syn::parse_quote! {
            #[serde(default, skip_serializing_if = "Option::is_none")]
            omitted: Option<String>
        });
        let site = format!("{file}#{name}");
        let original = index
            .shapes
            .insert(site.clone(), Shape::structure(&item))
            .unwrap();
        let after = index.inventory(&roots);
        let diff = differences(&before[&site], &after[&site]);
        assert_eq!(diff.len(), 1);
        assert!(diff[0].contains(expected_format) && diff[0].contains("omitted: Option<String>"));
        index.shapes.insert(site, original);
    }
}

#[test]
fn init_claim_writer_keys_match_both_shapes() {
    // These two writers build a JSON object directly. Only the prepared
    // reader has a Rust declaration, and neither writer derives Serialize.
    #[derive(Default)]
    struct Claims(Vec<Vec<String>>);

    impl<'ast> Visit<'ast> for Claims {
        fn visit_item_fn(&mut self, item: &'ast syn::ItemFn) {
            if item.sig.ident == "acquire_init_claim" {
                self.visit_block(&item.block);
            }
        }

        fn visit_impl_item_fn(&mut self, item: &'ast syn::ImplItemFn) {
            if item.sig.ident == "claim_payload" {
                self.visit_block(&item.block);
            }
        }

        fn visit_macro(&mut self, mac: &'ast syn::Macro) {
            if mac.path.segments.last().unwrap().ident == "json" {
                let keys = mac
                    .parse_body_with(|input: syn::parse::ParseStream<'_>| {
                        let object;
                        syn::braced!(object in input);
                        let mut keys = Vec::new();
                        while !object.is_empty() {
                            keys.push(object.parse::<syn::LitStr>()?.value());
                            object.parse::<Token![:]>()?;
                            object.parse::<syn::Expr>()?;
                            if !object.is_empty() {
                                object.parse::<Token![,]>()?;
                            }
                        }
                        Ok(keys)
                    })
                    .unwrap();
                self.0.push(keys);
            }
        }
    }

    let mut claims = Claims::default();
    for file in ["omnigraph.rs", "omnigraph/prepared_create.rs"] {
        let path = Path::new(WORKSPACE)
            .join("crates/omnigraph/src/db")
            .join(file);
        let source = fs::read_to_string(path).unwrap();
        claims.visit_file(&syn::parse_file(&source).unwrap());
    }
    assert_eq!(
        claims.0,
        [
            vec!["version", "attempt_id"],
            vec![
                "version",
                "prepared_digest",
                "graph_commit_id",
                "root",
                "attempt_id"
            ]
        ],
        "graph.init_claim writer shape changed"
    );
}

#[test]
fn aliases_and_tagged_variants_reach_shared_declarations() {
    let mut index = Index::default();
    index.record(
        "outer.rs",
        &syn::parse_quote! {
            #[serde(tag = "state", rename_all = "snake_case")]
            enum Event {
                #[serde(rename = "active")]
                Current { entries: Vec<Option<Id>> },
                Dropped(#[serde(skip)] LocalCache),
            }
        },
    );
    index.record("nested.rs", &syn::parse_quote! { type Id = Key; });
    index.record("nested.rs", &syn::parse_quote! { struct Key(u64); });
    let roots = Roots::from([
        (
            "log".to_owned(),
            BTreeSet::from(["outer.rs#Event".to_owned()]),
        ),
        (
            "index".to_owned(),
            BTreeSet::from(["nested.rs#Key".to_owned()]),
        ),
    ]);
    let result = index.inventory(&roots);
    assert_eq!(result["nested.rs#Id"], "nested.rs#Id [log]\ntype Id = Key");
    assert!(result["nested.rs#Key"].starts_with("nested.rs#Key [index, log]"));
    let event = &result["outer.rs#Event"];
    assert!(event.contains(r#"#[serde(tag = "state", rename_all = "snake_case")]"#));
    assert!(event.contains(r#"#[serde(rename = "active")] Current"#));
    assert!(event.contains("entries: Vec<Option<Id>>"));
    assert!(event.contains("#[serde(skip)] LocalCache"));
    assert!(index.resolve("outer.rs#Event", "Unknown").is_err());
    index.record("other.rs", &syn::parse_quote! { struct Id(u32); });
    assert!(index.resolve("outer.rs#Event", "Id").is_err());
}
