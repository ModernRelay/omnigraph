use super::*;

#[test]
fn test_parse_basic_schema() {
    let input = r#"
node Person {
name: String
age: I32?
}

node Company {
name: String
}

edge Knows: Person -> Person {
since: Date?
}

edge WorksAt: Person -> Company {
title: String?
}
"#;
    let schema = parse_schema(input).unwrap();
    assert_eq!(schema.declarations.len(), 4);

    match &schema.declarations[0] {
        SchemaDecl::Node(n) => {
            assert_eq!(n.name, "Person");
            assert!(n.annotations.is_empty());
            assert!(n.implements.is_empty());
            assert_eq!(n.properties.len(), 2);
            assert_eq!(n.properties[0].name, "name");
            assert!(!n.properties[0].prop_type.nullable);
            assert_eq!(n.properties[1].name, "age");
            assert!(n.properties[1].prop_type.nullable);
        }
        _ => panic!("expected Node"),
    }

    match &schema.declarations[2] {
        SchemaDecl::Edge(e) => {
            assert_eq!(e.name, "Knows");
            assert_eq!(e.from_type, "Person");
            assert_eq!(e.to_type, "Person");
            assert!(e.annotations.is_empty());
            assert_eq!(e.properties.len(), 1);
            assert!(e.cardinality.is_default());
        }
        _ => panic!("expected Edge"),
    }
}

#[test]
fn test_parse_interface_basic() {
    let input = r#"
interface Named {
name: String
}
node Person implements Named {
age: I32?
}
"#;
    let schema = parse_schema(input).unwrap();
    match &schema.declarations[0] {
        SchemaDecl::Interface(i) => {
            assert_eq!(i.name, "Named");
            assert_eq!(i.properties.len(), 1);
            assert_eq!(i.properties[0].name, "name");
        }
        _ => panic!("expected Interface"),
    }
    match &schema.declarations[1] {
        SchemaDecl::Node(n) => {
            assert_eq!(n.name, "Person");
            assert_eq!(n.implements, vec!["Named"]);
            // "name" injected from interface + "age" declared locally
            assert_eq!(n.properties.len(), 2);
        }
        _ => panic!("expected Node"),
    }
}

#[test]
fn test_parse_implements_multiple() {
    let input = r#"
interface Slugged {
slug: String @key
}
interface Described {
title: String
description: String?
}
node Signal implements Slugged, Described {
strength: F64
}
"#;
    let schema = parse_schema(input).unwrap();
    match &schema.declarations[2] {
        SchemaDecl::Node(n) => {
            assert_eq!(n.name, "Signal");
            assert_eq!(n.implements, vec!["Slugged", "Described"]);
            // slug + title + description + strength
            assert_eq!(n.properties.len(), 4);
            // @key from Slugged should be desugared into constraints
            assert!(
                n.constraints
                    .iter()
                    .any(|c| matches!(c, Constraint::Key(v) if v == &["slug"]))
            );
        }
        _ => panic!("expected Node"),
    }
}

#[test]
fn test_reject_implements_unknown_interface() {
    let input = r#"
node Person implements Unknown {
name: String
}
"#;
    let err = parse_schema(input).unwrap_err();
    assert!(err.to_string().contains("unknown interface"));
}

#[test]
fn test_reject_interface_property_type_conflict() {
    let input = r#"
interface Named {
name: I32
}
node Person implements Named {
name: String
}
"#;
    let err = parse_schema(input).unwrap_err();
    assert!(err.to_string().contains("type") || err.to_string().contains("interface"));
}

#[test]
fn test_parse_annotation() {
    let input = r#"
node Person {
name: String @unique
id: U64 @key
handle: String @index
}
"#;
    let schema = parse_schema(input).unwrap();
    match &schema.declarations[0] {
        SchemaDecl::Node(n) => {
            assert_eq!(n.properties[0].annotations.len(), 1);
            assert_eq!(n.properties[0].annotations[0].name, "unique");
            assert_eq!(n.properties[1].annotations[0].name, "key");
            assert_eq!(n.properties[2].annotations[0].name, "index");
            // Annotations are desugared into constraints
            assert!(
                n.constraints
                    .iter()
                    .any(|c| matches!(c, Constraint::Unique(_)))
            );
            assert!(
                n.constraints
                    .iter()
                    .any(|c| matches!(c, Constraint::Key(_)))
            );
            assert!(
                n.constraints
                    .iter()
                    .any(|c| matches!(c, Constraint::Index(_)))
            );
        }
        _ => panic!("expected Node"),
    }
}

#[test]
fn test_property_level_key_desugars_to_constraint() {
    let input = r#"
node Person {
name: String @key
}
"#;
    let schema = parse_schema(input).unwrap();
    match &schema.declarations[0] {
        SchemaDecl::Node(n) => {
            assert!(
                n.constraints
                    .iter()
                    .any(|c| matches!(c, Constraint::Key(v) if v == &["name"]))
            );
        }
        _ => panic!("expected Node"),
    }
}

#[test]
fn test_parse_body_constraint_key() {
    let input = r#"
node Person {
name: String
@key(name)
}
"#;
    let schema = parse_schema(input).unwrap();
    match &schema.declarations[0] {
        SchemaDecl::Node(n) => {
            assert!(
                n.constraints
                    .iter()
                    .any(|c| matches!(c, Constraint::Key(v) if v == &["name"]))
            );
        }
        _ => panic!("expected Node"),
    }
}

#[test]
fn test_parse_body_constraint_unique_composite() {
    let input = r#"
node Person {
first: String
last: String
@unique(first, last)
}
"#;
    let schema = parse_schema(input).unwrap();
    match &schema.declarations[0] {
        SchemaDecl::Node(n) => {
            assert!(
                n.constraints
                    .iter()
                    .any(|c| matches!(c, Constraint::Unique(v) if v == &["first", "last"]))
            );
        }
        _ => panic!("expected Node"),
    }
}

#[test]
fn test_reject_body_unique_containing_blob_list_or_vector_property_issue_1305() {
    for (case, input, property) in [
        (
            "node-single",
            r#"
node Document {
payload: Blob
@unique(payload)
}
"#,
            "Document.payload",
        ),
        (
            "node-composite",
            r#"
node Document {
name: String
payload: Blob?
@unique(name, payload)
}
"#,
            "Document.payload",
        ),
        (
            "edge-single",
            r#"
node Document { name: String }
edge Attaches: Document -> Document {
payload: Blob
@unique(payload)
}
"#,
            "Attaches.payload",
        ),
        (
            "edge-composite",
            r#"
node Document { name: String }
edge Attaches: Document -> Document {
payload: Blob?
@unique(@src, payload)
}
"#,
            "Attaches.payload",
        ),
    ] {
        let error = parse_schema_diagnostic(input).expect_err(case);
        assert_eq!(
            error.to_string(),
            format!("parse error: @unique is not supported on blob property {property}"),
            "{case}"
        );
    }

    // Issue 1305: the body form must refuse list and vector members as the
    // property-level shorthand does; the write path cannot enforce them.
    for (case, input, refusal) in [
        (
            "node-list",
            r#"
node U {
slug: String @key
tags: [String]?
@unique(tags)
}
"#,
            "list property U.tags",
        ),
        (
            "node-list-composite",
            r#"
node U {
slug: String @key
counts: [I64]?
@unique(slug, counts)
}
"#,
            "list property U.counts",
        ),
        (
            "node-vector",
            r#"
node U {
slug: String @key
embedding: Vector(2)?
@unique(embedding)
}
"#,
            "vector property U.embedding",
        ),
        (
            "edge-list-composite",
            r#"
node U { slug: String @key }
edge Tags: U -> U {
tags: [String]?
@unique(@src, tags)
}
"#,
            "list property Tags.tags",
        ),
        (
            "edge-vector",
            r#"
node U { slug: String @key }
edge Near: U -> U {
embedding: Vector(2)
@unique(embedding)
}
"#,
            "vector property Near.embedding",
        ),
    ] {
        let error = parse_schema_diagnostic(input).expect_err(case);
        assert_eq!(
            error.to_string(),
            format!("parse error: @unique is not supported on {refusal}"),
            "{case}"
        );
    }
}

#[test]
fn test_persisted_contract_parser_allows_only_historical_body_unique_issue_1305() {
    let historical_node = r#"
node Document {
payload: Blob?
@unique(payload)
}
"#;
    let historical_edge = r#"
node Document { name: String }
edge Attaches: Document -> Document {
payload: Blob?
@unique(src, payload)
}
"#;
    // Issue 1305: body-level `@unique` on a list or vector was admitted until
    // admission refused it; graphs that already hold one must still open.
    let historical_list = r#"
node U {
slug: String @key
tags: [String]?
@unique(tags)
}
"#;
    let historical_vector = r#"
node U { slug: String @key }
edge Near: U -> U {
embedding: Vector(2)?
@unique(@src, embedding)
}
"#;
    for historical in [
        historical_node,
        historical_edge,
        historical_list,
        historical_vector,
    ] {
        assert!(parse_schema(historical).is_err());
        assert!(parse_persisted_schema_contract(historical).is_ok());
    }

    // Property-level Blob annotations were never admitted by the old parser;
    // the compatibility path must not widen that boundary.
    let never_admitted = r#"
node Document {
payload: Blob? @unique
}
"#;
    let error = parse_persisted_schema_contract(never_admitted).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("@unique is not supported on blob property Document.payload")
    );
}

#[test]
fn test_existing_blob_key_index_and_embed_refusals_remain_pinned() {
    let cases = [
        (
            "node body key",
            r#"
node Document {
payload: Blob
@key(payload)
}
"#,
            "@key is not supported on blob property Document.payload",
        ),
        (
            "node body index",
            r#"
node Document {
payload: Blob
@index(payload)
}
"#,
            "@index is not supported on blob property Document.payload",
        ),
        (
            "edge body index",
            r#"
node Document { name: String }
edge Attaches: Document -> Document {
payload: Blob
@index(payload)
}
"#,
            "@index is not supported on blob property Attaches.payload",
        ),
        (
            "Blob embed target",
            r#"
node Document {
title: String
payload: Blob @embed(title)
}
"#,
            "@embed is not supported on blob property Document.payload",
        ),
        (
            "Blob embed source",
            r#"
node Document {
payload: Blob
embedding: Vector(3) @embed(payload)
}
"#,
            "@embed source property Document.payload must be String",
        ),
    ];

    for (case, input, expected) in cases {
        let error = parse_schema_diagnostic(input).expect_err(case);
        assert_eq!(
            error.to_string(),
            format!("parse error: {expected}"),
            "{case}"
        );
    }
}

#[test]
fn test_parse_body_constraint_index_composite() {
    let input = r#"
node Event {
category: String
date: Date
@index(category, date)
}
"#;
    let schema = parse_schema(input).unwrap();
    match &schema.declarations[0] {
        SchemaDecl::Node(n) => {
            assert!(
                n.constraints
                    .iter()
                    .any(|c| matches!(c, Constraint::Index(v) if v == &["category", "date"]))
            );
        }
        _ => panic!("expected Node"),
    }
}

#[test]
fn test_parse_body_constraint_range() {
    let input = r#"
node Person {
age: I32?
@range(age, 0..200)
}
"#;
    let schema = parse_schema(input).unwrap();
    match &schema.declarations[0] {
        SchemaDecl::Node(n) => {
            assert!(
                n.constraints
                    .iter()
                    .any(|c| matches!(c, Constraint::Range { property, .. } if property == "age"))
            );
        }
        _ => panic!("expected Node"),
    }
}

#[test]
fn test_parse_range_float_bounds() {
    use ConstraintBound::Float;

    for (bounds, min, max) in [
        ("0.0..100.0", Some(Float(0.0)), Some(Float(100.0))),
        ("..100.0", None, Some(Float(100.0))),
        ("0.0..", Some(Float(0.0)), None),
        (
            "..9223372036854775808.0",
            None,
            Some(Float(9_223_372_036_854_775_808.0)),
        ),
    ] {
        let input =
            format!("node Measurement {{ temperature: F64? @range(temperature, {bounds}) }}");
        let schema = parse_schema(&input).unwrap();
        let SchemaDecl::Node(node) = &schema.declarations[0] else {
            panic!("expected Node");
        };
        assert_eq!(
            node.constraints,
            vec![Constraint::Range {
                property: "temperature".into(),
                min,
                max,
            }],
            "{bounds}",
        );
    }

    // Persisted Float bounds remain Float even above the integer bound limit.
    let persisted = r#"{"Float":9223372036854775808.0}"#;
    let bound: ConstraintBound = serde_json::from_str(persisted).unwrap();
    assert_eq!(bound, Float(9_223_372_036_854_775_808.0));
}

#[test]
fn test_parse_range_negative_float_bounds() {
    let input = r#"
node Measurement {
name: String @key
temperature: F64?
@range(temperature, -40.0..60.0)
}
"#;
    let schema = parse_schema(input).unwrap();
    match &schema.declarations[0] {
        SchemaDecl::Node(n) => {
            assert!(n.constraints.iter().any(|c| matches!(
                c,
                Constraint::Range { property, min, max }
                if property == "temperature"
                    && matches!(min, Some(ConstraintBound::Float(f)) if *f == -40.0)
                    && matches!(max, Some(ConstraintBound::Float(f)) if *f == 60.0)
            )));
        }
        _ => panic!("expected Node"),
    }
}

#[test]
fn test_parse_range_negative_integer_bounds() {
    use ConstraintBound::Integer;

    for (bounds, min, max) in [
        ("-1000..1000", Some(Integer(-1000)), Some(Integer(1000))),
        ("..10", None, Some(Integer(10))),
        ("10..", Some(Integer(10)), None),
        ("..-10", None, Some(Integer(-10))),
        (
            "-9223372036854775808..9223372036854775807",
            Some(Integer(i64::MIN)),
            Some(Integer(i64::MAX)),
        ),
        ("..-9223372036854775808", None, Some(Integer(i64::MIN))),
        ("9223372036854775807..", Some(Integer(i64::MAX)), None),
    ] {
        let input = format!("node Account {{ balance: I64? @range(balance, {bounds}) }}");
        let schema = parse_schema(&input).unwrap();
        let SchemaDecl::Node(node) = &schema.declarations[0] else {
            panic!("expected Node");
        };
        assert_eq!(
            node.constraints,
            vec![Constraint::Range {
                property: "balance".into(),
                min,
                max,
            }],
            "{bounds}",
        );
    }
}

#[test]
fn test_parse_range_rejects_integer_bounds_outside_i64() {
    for value in [
        "9223372036854775808",
        "18446744073709551615",
        "-9223372036854775809",
        "9999999999999999999999999999999999999999",
    ] {
        for bounds in [
            format!("{value}.."),
            format!("..{value}"),
            format!("0..{value}"),
        ] {
            let input = format!("node Account {{ balance: U64? @range(balance, {bounds}) }}");
            let err = parse_schema(&input).expect_err(&bounds).to_string();
            assert!(err.contains("integer range bound"), "{bounds}: {err}");
            assert!(err.contains("outside I64"), "{bounds}: {err}");
            assert!(err.contains(value), "{bounds}: {err}");
            let persisted = parse_persisted_schema_contract(&input).unwrap();
            let SchemaDecl::Node(node) = &persisted.declarations[0] else {
                unreachable!();
            };
            assert!(
                node.constraints.iter().any(|constraint| matches!(
                    constraint,
                    Constraint::Range {
                        min: Some(ConstraintBound::Float(_)),
                        ..
                    } | Constraint::Range {
                        max: Some(ConstraintBound::Float(_)),
                        ..
                    }
                )),
                "persisted overflow must remain Float: {bounds}"
            );
        }
    }
}

#[test]
fn test_parse_body_constraint_check() {
    let input = r#"
node Order {
code: String
@check(code, "[A-Z]{3}-[0-9]+")
}
"#;
    let schema = parse_schema(input).unwrap();
    match &schema.declarations[0] {
        SchemaDecl::Node(n) => {
            assert!(n.constraints.iter().any(|c| matches!(c, Constraint::Check { property, pattern } if property == "code" && pattern == "[A-Z]{3}-[0-9]+")));
        }
        _ => panic!("expected Node"),
    }
}

#[test]
fn test_reject_range_on_string() {
    let input = r#"
node Person {
name: String
@range(name, 0..100)
}
"#;
    let err = parse_schema(input).unwrap_err();
    assert!(err.to_string().contains("numeric"));
}

#[test]
fn test_reject_check_on_integer() {
    let input = r#"
node Person {
age: I32
@check(age, "[0-9]+")
}
"#;
    let err = parse_schema(input).unwrap_err();
    assert!(err.to_string().contains("String"));
}

#[test]
fn test_parse_edge_cardinality() {
    let input = r#"
node Person { name: String }
node Company { name: String }
edge WorksAt: Person -> Company @card(0..1)
"#;
    let schema = parse_schema(input).unwrap();
    match &schema.declarations[2] {
        SchemaDecl::Edge(e) => {
            assert_eq!(e.cardinality.min, 0);
            assert_eq!(e.cardinality.max, Some(1));
        }
        _ => panic!("expected Edge"),
    }
}

#[test]
fn test_parse_edge_cardinality_unbounded() {
    let input = r#"
node Person { name: String }
node Paper { title: String }
edge Authored: Person -> Paper @card(1..)
"#;
    let schema = parse_schema(input).unwrap();
    match &schema.declarations[2] {
        SchemaDecl::Edge(e) => {
            assert_eq!(e.cardinality.min, 1);
            assert_eq!(e.cardinality.max, None);
        }
        _ => panic!("expected Edge"),
    }
}

#[test]
fn test_parse_edge_default_cardinality() {
    let input = r#"
node Person { name: String }
edge Knows: Person -> Person
"#;
    let schema = parse_schema(input).unwrap();
    match &schema.declarations[1] {
        SchemaDecl::Edge(e) => {
            assert!(e.cardinality.is_default());
        }
        _ => panic!("expected Edge"),
    }
}

#[test]
fn test_parse_edge_unique_src_dst() {
    for constraint in [
        "@key(@id)",
        "@unique(@id)",
        "@index(@id)",
        "@range(@id, 0..1)",
        "@check(@id, \"x\")",
    ] {
        let error = parse_schema(&format!("node N {{ n: String {constraint} }}")).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("cannot reference '@id'; the identity is already the row key"),
            "{error}"
        );
    }
    for (constraint, expected) in [
        (
            "@unique(__src, @dst)",
            "storage column '__src'; the system field is '@src'",
        ),
        (
            "@key(__src, @dst)",
            "storage column '__src'; the system field is '@src'",
        ),
        (
            "@index(@src, __dst)",
            "storage column '__dst'; the system field is '@dst'",
        ),
    ] {
        let source = format!("node N {{ n: String }} edge E: N -> N {{ {constraint} }}");
        let error = parse_schema(&source).unwrap_err();
        assert!(error.to_string().contains(expected), "{error}");
    }
    parse_schema_for_vintage(
        "node N { __src: String @unique(__src) }",
        SYSTEM_COLUMNS_LEGACY,
    )
    .unwrap();
    let input = r#"
node Person { name: String }
edge Knows: Person -> Person {
@unique(@src, @dst)
}
"#;
    let schema = parse_schema(input).unwrap();
    match &schema.declarations[1] {
        SchemaDecl::Edge(e) => {
            assert!(
                e.constraints
                    .iter()
                    .any(|c| matches!(c, Constraint::Unique(v) if v == &["@src", "@dst"]))
            );
        }
        _ => panic!("expected Edge"),
    }
}

#[test]
fn test_parse_edge_property_index() {
    let input = r#"
node Person { name: String }
node Company { name: String }
edge WorksAt: Person -> Company {
since: Date? @index
}
"#;
    let schema = parse_schema(input).unwrap();
    match &schema.declarations[2] {
        SchemaDecl::Edge(e) => {
            // @index on since is desugared to Constraint::Index
            assert!(
                e.constraints
                    .iter()
                    .any(|c| matches!(c, Constraint::Index(v) if v == &["since"]))
            );
        }
        _ => panic!("expected Edge"),
    }
}

#[test]
fn test_parse_embed_annotation_identifier_arg() {
    let input = r#"
node Doc {
title: String
embedding: Vector(3) @embed(title)
}
"#;
    let schema = parse_schema(input).unwrap();
    match &schema.declarations[0] {
        SchemaDecl::Node(n) => {
            assert_eq!(n.properties[1].annotations.len(), 1);
            assert_eq!(n.properties[1].annotations[0].name, "embed");
            assert_eq!(
                n.properties[1].annotations[0].value.as_deref(),
                Some("title")
            );
        }
        _ => panic!("expected Node"),
    }
}

#[test]
fn test_parse_embed_annotation_with_model_kwarg() {
    let input = r#"
node Doc {
title: String
embedding: Vector(3) @embed(title, model:"openai/text-embedding-3-large")
}
"#;
    let schema = parse_schema(input).unwrap();
    match &schema.declarations[0] {
        SchemaDecl::Node(n) => {
            let ann = &n.properties[1].annotations[0];
            assert_eq!(ann.name, "embed");
            assert_eq!(ann.value.as_deref(), Some("title"));
            assert_eq!(
                ann.kwargs.get("model").map(String::as_str),
                Some("openai/text-embedding-3-large")
            );
        }
        _ => panic!("expected Node"),
    }
}

#[test]
fn test_parse_embed_annotation_without_model_has_empty_kwargs() {
    let input = r#"
node Doc {
title: String
embedding: Vector(3) @embed(title)
}
"#;
    let schema = parse_schema(input).unwrap();
    match &schema.declarations[0] {
        SchemaDecl::Node(n) => {
            let ann = &n.properties[1].annotations[0];
            assert!(ann.kwargs.is_empty());
            // Empty kwargs must NOT serialize, so existing schemas' IR JSON (and
            // thus the schema hash) stay byte-identical after this field is added.
            let json = serde_json::to_string(ann).unwrap();
            assert!(!json.contains("kwargs"), "unexpected kwargs in {json}");
        }
        _ => panic!("expected Node"),
    }
}

#[test]
fn test_parse_embed_annotation_rejects_unknown_kwarg() {
    let input = r#"
node Doc {
title: String
embedding: Vector(3) @embed(title, provider:"openai")
}
"#;
    let err = parse_schema(input).unwrap_err();
    assert!(
        err.to_string().contains("only 'model' is supported"),
        "got: {err}"
    );
}

#[test]
fn test_parse_edge_no_body() {
    let input = "edge WorksAt: Person -> Company\n";
    let schema = parse_schema(input).unwrap();
    match &schema.declarations[0] {
        SchemaDecl::Edge(e) => {
            assert_eq!(e.name, "WorksAt");
            assert!(e.annotations.is_empty());
            assert!(e.properties.is_empty());
        }
        _ => panic!("expected Edge"),
    }
}

#[test]
fn test_parse_type_rename_annotation() {
    let input = r#"
node Account @rename_from(User) {
full_name: String @rename_from(name)
}

edge ConnectedTo: Account -> Account @rename_from(Knows)
"#;
    let schema = parse_schema(input).unwrap();
    match &schema.declarations[0] {
        SchemaDecl::Node(n) => {
            assert_eq!(n.name, "Account");
            assert_eq!(n.annotations.len(), 1);
            assert_eq!(n.annotations[0].name, "rename_from");
            assert_eq!(n.annotations[0].value.as_deref(), Some("User"));
            assert_eq!(n.properties[0].annotations[0].name, "rename_from");
            assert_eq!(
                n.properties[0].annotations[0].value.as_deref(),
                Some("name")
            );
        }
        _ => panic!("expected Node"),
    }
    match &schema.declarations[1] {
        SchemaDecl::Edge(e) => {
            assert_eq!(e.name, "ConnectedTo");
            assert_eq!(e.annotations.len(), 1);
            assert_eq!(e.annotations[0].name, "rename_from");
            assert_eq!(e.annotations[0].value.as_deref(), Some("Knows"));
        }
        _ => panic!("expected Edge"),
    }
}

#[test]
fn test_reject_malformed_rename_annotations_on_types_and_properties() {
    for input in [
        "node Account @rename_from {}",
        "node Account @rename_from(\"\") {}",
        "node Account @rename_from(User, Member) {}",
        "node Account @rename_from(User, typo:\"ignored\") {}",
        "node Account @rename_from(User) @rename_from(Member) {}",
        "node Account { name: String @rename_from }",
        "node Account { name: String @rename_from(\"\") }",
        "node Account { name: String @rename_from(old, typo:\"ignored\") }",
        "node Account { name: String @rename_from(old) @rename_from(legacy) }",
        "node Account {} edge Connected: Account -> Account @rename_from",
        "node Account {} edge Connected: Account -> Account @rename_from(\"\")",
        "node Account {} edge Connected: Account -> Account @rename_from(Old, typo:\"ignored\")",
        "node Account {} edge Connected: Account -> Account @rename_from(Old) @rename_from(Legacy)",
    ] {
        let error = parse_schema(input).unwrap_err();
        assert!(
            error.to_string().contains("rename_from"),
            "expected a rename-specific error for {input:?}, got: {error}"
        );
    }
}

#[test]
fn test_reject_multiple_node_keys() {
    let input = r#"
node Person {
id: U64 @key
ext_id: String @key
}
"#;
    let err = parse_schema(input).unwrap_err();
    assert!(err.to_string().contains("multiple @key"));
}

#[test]
fn test_reject_unique_with_value() {
    // @unique("x") is now a parse error — the grammar parses it as a body_constraint
    // which expects ident args, not string literals as the sole argument
    let input = r#"
node Person {
email: String @unique("x")
}
"#;
    assert!(parse_schema(input).is_err());
}

#[test]
fn test_reject_index_with_value() {
    // @index("x") is now a parse error — same reason as above
    let input = r#"
node Person {
email: String @index("x")
}
"#;
    assert!(parse_schema(input).is_err());
}

#[test]
fn test_reject_unique_on_node_annotation() {
    let input = r#"
node Person @unique {
email: String
}
"#;
    let err = parse_schema(input).unwrap_err();
    assert!(
        err.to_string()
            .contains("only supported on node properties")
    );
}

#[test]
fn test_reject_index_on_node_annotation() {
    let input = r#"
node Person @index {
email: String
}
"#;
    let err = parse_schema(input).unwrap_err();
    assert!(
        err.to_string()
            .contains("only supported on node properties")
    );
}

#[test]
fn test_allow_unique_on_edge_property() {
    let input = r#"
node Person { name: String }
edge Knows: Person -> Person {
weight: I32 @unique
}
"#;
    // Should now succeed (edge property @unique is allowed)
    let schema = parse_schema(input).unwrap();
    match &schema.declarations[1] {
        SchemaDecl::Edge(e) => {
            assert!(
                e.constraints
                    .iter()
                    .any(|c| matches!(c, Constraint::Unique(v) if v == &["weight"]))
            );
        }
        _ => panic!("expected Edge"),
    }
}

#[test]
fn test_allow_index_on_edge_property() {
    let input = r#"
node Person { name: String }
edge Knows: Person -> Person {
weight: I32 @index
}
"#;
    // Should now succeed (edge property @index is allowed)
    let schema = parse_schema(input).unwrap();
    match &schema.declarations[1] {
        SchemaDecl::Edge(e) => {
            assert!(
                e.constraints
                    .iter()
                    .any(|c| matches!(c, Constraint::Index(v) if v == &["weight"]))
            );
        }
        _ => panic!("expected Edge"),
    }
}

#[test]
fn test_reject_embed_without_source_property() {
    let input = r#"
node Doc {
title: String
embedding: Vector(3) @embed
}
"#;
    let err = parse_schema(input).unwrap_err();
    assert!(err.to_string().contains("requires a source property name"));
}

#[test]
fn test_reject_embed_on_non_vector_property() {
    let input = r#"
node Doc {
title: String @embed(title)
}
"#;
    let err = parse_schema(input).unwrap_err();
    assert!(
        err.to_string()
            .contains("only supported on vector properties")
    );
}

#[test]
fn test_reject_embed_unknown_source_property() {
    let input = r#"
node Doc {
title: String
embedding: Vector(3) @embed(body)
}
"#;
    let err = parse_schema(input).unwrap_err();
    assert!(
        err.to_string()
            .contains("references unknown source property")
    );
}

#[test]
fn test_reject_embed_source_not_string() {
    let input = r#"
node Doc {
body: I32
embedding: Vector(3) @embed(body)
}
"#;
    let err = parse_schema(input).unwrap_err();
    assert!(err.to_string().contains("must be String"));
}

#[test]
fn test_reject_embed_on_edge_property() {
    let input = r#"
node Doc { title: String }
edge Linked: Doc -> Doc {
embedding: Vector(3) @embed(title)
}
"#;
    let err = parse_schema(input).unwrap_err();
    assert!(err.to_string().contains("edge properties"));
}

#[test]
fn test_parse_enum_and_list_types() {
    let input = r#"
node Ticket {
status: enum(open, closed, blocked)
tags: [String]
}
"#;
    let schema = parse_schema(input).unwrap();
    match &schema.declarations[0] {
        SchemaDecl::Node(n) => {
            let status = &n.properties[0].prop_type;
            assert!(status.is_enum());
            assert!(!status.list);
            assert_eq!(
                status.enum_values.as_ref().unwrap(),
                &vec![
                    "blocked".to_string(),
                    "closed".to_string(),
                    "open".to_string()
                ]
            );

            let tags = &n.properties[1].prop_type;
            assert!(tags.list);
            assert!(!tags.is_enum());
            assert_eq!(tags.scalar, ScalarType::String);
        }
        _ => panic!("expected Node"),
    }
}

#[test]
fn test_reject_duplicate_enum_values() {
    let input = r#"
node Ticket {
status: enum(open, closed, open)
}
"#;
    let err = parse_schema(input).unwrap_err();
    assert!(err.to_string().contains("duplicate values"));
}

#[test]
fn test_parse_description_and_instruction_annotations() {
    let input = r#"
node Task @description("Tracked work item") @instruction("Prefer querying by slug") {
slug: String @key @description("Stable external identifier")
}
edge DependsOn: Task -> Task @description("Hard dependency") @instruction("Use only for blockers")
"#;
    let schema = parse_schema(input).unwrap();
    match &schema.declarations[0] {
        SchemaDecl::Node(node) => {
            assert_eq!(
                node.annotations
                    .iter()
                    .find(|ann| ann.name == "description")
                    .and_then(|ann| ann.value.as_deref()),
                Some("Tracked work item")
            );
            assert_eq!(
                node.annotations
                    .iter()
                    .find(|ann| ann.name == "instruction")
                    .and_then(|ann| ann.value.as_deref()),
                Some("Prefer querying by slug")
            );
            assert_eq!(
                node.properties[0]
                    .annotations
                    .iter()
                    .find(|ann| ann.name == "description")
                    .and_then(|ann| ann.value.as_deref()),
                Some("Stable external identifier")
            );
        }
        _ => panic!("expected node"),
    }
    match &schema.declarations[1] {
        SchemaDecl::Edge(edge) => {
            assert_eq!(
                edge.annotations
                    .iter()
                    .find(|ann| ann.name == "description")
                    .and_then(|ann| ann.value.as_deref()),
                Some("Hard dependency")
            );
            assert_eq!(
                edge.annotations
                    .iter()
                    .find(|ann| ann.name == "instruction")
                    .and_then(|ann| ann.value.as_deref()),
                Some("Use only for blockers")
            );
        }
        _ => panic!("expected edge"),
    }
}

#[test]
fn test_parse_annotation_decodes_escapes() {
    let input = r#"
node Task @description("Tracked\n\"work\"\\item") {
slug: String @key @description("Stable\tidentifier")
}
"#;
    let schema = parse_schema(input).unwrap();
    match &schema.declarations[0] {
        SchemaDecl::Node(node) => {
            assert_eq!(
                node.annotations[0].value.as_deref(),
                Some("Tracked\n\"work\"\\item")
            );
            assert_eq!(
                node.properties[0].annotations[1].value.as_deref(),
                Some("Stable\tidentifier")
            );
        }
        _ => panic!("expected node"),
    }
}

#[test]
fn test_parse_annotation_rejects_unknown_escape() {
    let input = r#"
node Task @description("Tracked\q") {
slug: String @key
}
"#;
    let err = parse_schema(input).unwrap_err();
    assert!(err.to_string().contains("unsupported escape sequence"));
}

#[test]
fn test_reject_duplicate_description_annotations() {
    let input = r#"
node Task @description("a") @description("b") {
slug: String @key
}
"#;
    let err = parse_schema(input).unwrap_err();
    assert!(
        err.to_string()
            .contains("declares @description multiple times")
    );
}

#[test]
fn test_reject_instruction_on_property() {
    let input = r#"
node Task {
slug: String @instruction("bad")
}
"#;
    let err = parse_schema(input).unwrap_err();
    assert!(
        err.to_string()
            .contains("@instruction is only supported on node and edge types")
    );
}

#[test]
fn test_reject_key_on_list_property() {
    let input = r#"
node Ticket {
tags: [String] @key
}
"#;
    let err = parse_schema(input).unwrap_err();
    assert!(err.to_string().contains("list property"));
}

#[test]
fn test_parse_vector_type() {
    let input = r#"
node Doc {
embedding: Vector(3)
}
"#;
    let schema = parse_schema(input).unwrap();
    match &schema.declarations[0] {
        SchemaDecl::Node(n) => match n.properties[0].prop_type.scalar {
            ScalarType::Vector(dim) => assert_eq!(dim, 3),
            other => panic!("expected vector type, got {:?}", other),
        },
        _ => panic!("expected node"),
    }
}

/// `Vector(n, distance: l2 | "cosine" | "dot")` declares the distance
/// `distance` and `nearest` read; an omitted or written `l2` is recorded
/// absent, so it means what `Vector(n)` means.
#[test]
fn vector_type_declares_its_distance() {
    use crate::schema::vector::VectorDistance;
    let input = r#"
interface Embedded {
    embedding: Vector(4, distance: cosine)?
}
node Doc implements Embedded {
    slug: String @key
    plain: Vector(4)
    l2: Vector(4, distance: l2)
    dot: Vector(4, distance: dot) @index
}
edge Similar: Doc -> Doc {
    signal: Vector(2, distance: cosine)
}
"#;
    let schema = parse_schema(input).unwrap();
    let node = schema
        .declarations
        .iter()
        .find_map(|decl| match decl {
            SchemaDecl::Node(node) => Some(node),
            _ => None,
        })
        .unwrap();
    let distance = |name: &str| {
        node.properties
            .iter()
            .find(|property| property.name == name)
            .unwrap()
            .distance
    };
    assert_eq!(distance("plain"), None);
    assert_eq!(distance("l2"), None);
    assert_eq!(distance("dot"), Some(VectorDistance::Dot));
    assert_eq!(distance("embedding"), Some(VectorDistance::Cosine));
    let catalog = crate::catalog::build_catalog(&schema).unwrap();
    let doc = &catalog.node_types["Doc"];
    assert_eq!(doc.vector_distance("plain"), VectorDistance::L2);
    assert_eq!(doc.vector_distance("l2"), VectorDistance::L2);
    assert_eq!(doc.vector_distance("dot"), VectorDistance::Dot);
    assert_eq!(doc.vector_distance("embedding"), VectorDistance::Cosine);
    assert_eq!(
        catalog.edge_types["Similar"].vector_distance("signal"),
        VectorDistance::Cosine
    );

    for (source, needle) in [
        (
            r#"node Doc { e: Vector(3, distance: euclidean) }"#,
            "unknown distance `euclidean`; the distances are l2, cosine, dot",
        ),
        (
            r#"node Doc { e: Vector(3, metric: "cosine") }"#,
            "unknown option 'metric'; it admits distance",
        ),
        (
            r#"node Doc { e: Vector(3, distance: dot, distance: dot) }"#,
            "repeats the option 'distance'",
        ),
        (
            r#"node Doc { e: Vector(3, distance: 2) }"#,
            "unknown distance `2`",
        ),
        (
            r#"interface I { e: Vector(3, distance: cosine) }
node Doc implements I { e: Vector(3) }"#,
            "interface I declares it as Vector(3) with distance cosine",
        ),
    ] {
        let error = parse_schema(source).unwrap_err().to_string();
        assert!(error.contains(needle), "{source}: {error}");
    }
}

#[test]
fn test_reject_zero_vector_dimension() {
    let input = r#"
node Doc {
embedding: Vector(0)
}
"#;
    let err = parse_schema(input).unwrap_err();
    assert!(err.to_string().contains("Vector dimension"));
}

#[test]
fn test_reject_vector_dimension_larger_than_arrow_bound() {
    let input = r#"
node Doc {
embedding: Vector(2147483648)
}
"#;
    let err = parse_schema(input).unwrap_err();
    assert!(err.to_string().contains("exceeds maximum supported"));
}

#[test]
fn test_parse_error() {
    let input = "node { }"; // missing type name
    assert!(parse_schema(input).is_err());
}

#[test]
fn test_parse_error_diagnostic_has_span() {
    let input = "node { }";
    let err = parse_schema_diagnostic(input).unwrap_err();
    assert!(err.span.is_some());
}

#[test]
fn test_admission_reserves_leading_underscore_property_names() {
    for name in ["_rowid", "_row_id", "_ROWID", "_foo", "__id", "__manifest"] {
        let declarations = [
            format!("interface I {{ {name}: String }}"),
            format!("node N {{ {name}: String }}"),
            format!("node N {{}} edge E: N -> N {{ {name}: String }}"),
        ];
        for source in declarations {
            let error = parse_schema(&source).unwrap_err().to_string();
            assert!(
                error.contains("reserved for system columns"),
                "unexpected error: {error}"
            );
            assert!(error.contains(name), "unexpected error: {error}");
        }
    }

    parse_schema("node N { id: String @key src: String dst: String }")
        .expect("'id'/'src'/'dst' are ordinary user property names on admission");
}

#[test]
fn test_legacy_vintage_admission_keeps_historical_names_and_reserves_upgrade_targets() {
    use crate::catalog::schema_ir::{SYSTEM_COLUMNS_LEGACY, SYSTEM_COLUMNS_V3};

    parse_schema_for_vintage("node N { _row_id: String }", SYSTEM_COLUMNS_LEGACY)
        .expect("legacy evolution restates historically legal underscore names");

    let error = parse_schema_for_vintage("node N { id: String }", SYSTEM_COLUMNS_LEGACY)
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("collides with this graph's physical"),
        "unexpected error: {error}"
    );

    for source in [
        "node N { __id: String }",
        "node N {} edge E: N -> N { __src: String }",
        "node N {} edge E: N -> N { __dst: String }",
    ] {
        let error = parse_schema_for_vintage(source, SYSTEM_COLUMNS_LEGACY)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("reserved for the system column upgrade"),
            "unexpected error: {error}"
        );
    }

    parse_schema_for_vintage("node N { __src: String }", SYSTEM_COLUMNS_LEGACY)
        .expect("'__src' collides with nothing on legacy nodes");

    parse_schema_for_vintage("node N { id: String @key }", SYSTEM_COLUMNS_V3)
        .expect("current-vintage targets keep the freed names");
}

#[test]
fn test_persisted_contract_keeps_historical_underscore_names() {
    const LANCE_RESERVED: [&str; 5] = [
        "_rowid",
        "_rowaddr",
        "_rowoffset",
        "_row_created_at_version",
        "_row_last_updated_at_version",
    ];

    for name in LANCE_RESERVED {
        let source = format!("node N {{ {name}: String }}");
        let error = parse_persisted_schema_contract(&source)
            .unwrap_err()
            .to_string();
        assert!(error.contains("exported"), "unexpected error: {error}");
    }

    parse_persisted_schema_contract("node N { _row_id: String _rowid2: String _ROWID: String }")
        .expect("persisted contracts predate the underscore reservation and stay readable");
}

// The split is load-bearing for upgrades: a stored catalog that legally
// declared `_distance`/`_score` before the reservation must keep opening, so
// the load-side predicate (enforced in `validate_schema_ir` on every catalog
// load) must NEVER absorb the search-output names.
#[test]
fn test_search_output_names_are_not_storage_system_columns() {
    for name in ["_distance", "_score"] {
        assert!(!crate::schema::is_reserved_storage_system_column(name));
        assert!(crate::schema::is_reserved_search_output_column(name));
    }
}

// New declarations of Lance's search output names are refused with the
// ranking rationale, NOT the pre-RC export remedy; the reservation is
// parse-time only (see the load-side twin in schema_ir tests: stored
// catalogs carrying these names keep opening).
#[test]
fn test_reject_search_output_column_property_names_at_parse_only() {
    for name in ["_distance", "_score"] {
        let error = parse_schema(&format!("node N {{ {name}: String }}"))
            .unwrap_err()
            .to_string();
        assert!(error.contains("reserved"), "unexpected error: {error}");
        assert!(error.contains(name), "unexpected error: {error}");
        assert!(
            error.contains("search"),
            "search-output reservation must carry the ranking rationale, not the \
             pre-RC Lance remedy: {error}"
        );
    }
}

#[test]
fn test_parse_edge_body_constraint_key() {
    let input = r#"
node Person { name: String }
edge Knows: Person -> Person {
since: Date
@key(@src, @dst, since)
}
"#;
    let schema = parse_schema(input).unwrap();
    match &schema.declarations[1] {
        SchemaDecl::Edge(e) => {
            assert!(
                e.constraints
                    .iter()
                    .any(|c| matches!(c, Constraint::Key(v) if v == &["@src", "@dst", "since"]))
            );
        }
        _ => panic!("expected Edge"),
    }
}

#[test]
fn test_parse_edge_key_endpoints_only() {
    let input = r#"
node Person { name: String }
edge Knows: Person -> Person {
@key(@src, @dst)
}
"#;
    let schema = parse_schema(input).unwrap();
    match &schema.declarations[1] {
        SchemaDecl::Edge(e) => {
            assert!(
                e.constraints
                    .iter()
                    .any(|c| matches!(c, Constraint::Key(v) if v == &["@src", "@dst"]))
            );
        }
        _ => panic!("expected Edge"),
    }
}

#[test]
fn test_reject_edge_key_missing_endpoint() {
    let cases = [
        (
            "missing dst",
            "@key(@src)",
            "@key on edge Knows must include both endpoints (missing '@dst')",
        ),
        (
            "missing src",
            "@key(@dst)",
            "@key on edge Knows must include both endpoints (missing '@src')",
        ),
        (
            "missing both",
            "@key(since)",
            "@key on edge Knows must include both endpoints (missing '@src')",
        ),
        (
            "user src is not an endpoint",
            "src: String\n@key(src, @dst)",
            "@key on edge Knows must include both endpoints (missing '@src')",
        ),
        (
            "user dst is not an endpoint",
            "dst: String\n@key(@src, dst)",
            "@key on edge Knows must include both endpoints (missing '@dst')",
        ),
    ];
    for (case, constraint, expected) in cases {
        let input = format!(
            "node Person {{ name: String }}\nedge Knows: Person -> Person {{\nsince: Date\n{constraint}\n}}\n"
        );
        let error = parse_schema_diagnostic(&input).expect_err(case);
        assert_eq!(
            error.to_string(),
            format!("parse error: {expected}"),
            "{case}"
        );
    }
}

#[test]
fn test_reject_multiple_edge_keys() {
    let input = r#"
node Person { name: String }
edge Knows: Person -> Person {
since: Date
@key(@src, @dst)
@key(@src, @dst, since)
}
"#;
    let error = parse_schema_diagnostic(input).expect_err("two @key groups");
    assert_eq!(
        error.to_string(),
        "parse error: edge type Knows has multiple @key constraints; only one is supported"
    );
}

#[test]
fn test_edge_key_body_group_is_the_only_accepted_spelling() {
    // The parenthesized form in type-annotation position is a grammar error.
    let type_level_group = r#"
node Person { name: String }
edge Knows: Person -> Person @key(src, dst) {
since: Date
}
"#;
    let error = parse_schema_diagnostic(type_level_group).expect_err("type-level @key(...)");
    assert!(
        error.to_string().contains("unexpected constraint_name"),
        "got: {error}"
    );

    // A bare type-level @key annotation stays refused, matching nodes.
    let type_level_bare = r#"
node Person { name: String }
edge Knows: Person -> Person @key {
since: Date
}
"#;
    let error = parse_schema_diagnostic(type_level_bare).expect_err("type-level bare @key");
    assert_eq!(
        error.to_string(),
        "parse error: @key is not supported on edges (edge Knows)"
    );

    // Property-level @key stays refused: a single-property key can never
    // include both endpoints.
    let property_level = r#"
node Person { name: String }
edge Knows: Person -> Person {
since: Date @key
}
"#;
    let error = parse_schema_diagnostic(property_level).expect_err("property-level @key");
    assert_eq!(
        error.to_string(),
        "parse error: @key is not supported on edge properties (edge Knows.since)"
    );
}

#[test]
fn test_reject_reserved_logical_property_names() {
    for name in ["from", "to"] {
        let input = format!(
            "node Person {{ name: String }}\nedge Knows: Person -> Person {{\n{name}: String\n}}\n"
        );
        let error = parse_schema_diagnostic(&input).expect_err(name);
        assert_eq!(
            error.to_string(),
            format!("parse error: property name '{name}' is reserved on edge types (Knows.{name})"),
            "{name}"
        );
    }
    // Node types keep today's latitude (test_parse_annotation pins a node
    // property named `id`); the reservation is edge-scoped.
    parse_schema("node Person { from: String to: String src: String dst: String }")
        .expect("nothing is reserved on node types");
}

#[test]
fn test_reject_repeated_key_column() {
    let edge = r#"
node Person { name: String }
edge Knows: Person -> Person {
since: Date
@key(@src, @dst, since, since)
}
"#;
    let error = parse_schema_diagnostic(edge).expect_err("repeated edge member");
    assert_eq!(
        error.to_string(),
        "parse error: @key on Knows repeats member 'since'"
    );
    let node = r#"
node Person {
name: String
@key(name, name)
}
"#;
    let error = parse_schema_diagnostic(node).expect_err("repeated node member");
    assert_eq!(
        error.to_string(),
        "parse error: @key on Person repeats member 'name'"
    );
}

#[test]
fn test_reject_edge_key_column_rules() {
    let cases = [
        (
            "nullable member",
            "since: Date?",
            "@key(@src, @dst, since)",
            "@key property Knows.since cannot be nullable",
        ),
        (
            "list member",
            "tags: [String]",
            "@key(@src, @dst, tags)",
            "@key is not supported on list property Knows.tags",
        ),
        (
            "vector member",
            "embedding: Vector(3)",
            "@key(@src, @dst, embedding)",
            "@key is not supported on vector property Knows.embedding",
        ),
        (
            "blob member",
            "payload: Blob",
            "@key(@src, @dst, payload)",
            "@key is not supported on blob property Knows.payload",
        ),
        (
            "unknown member",
            "since: Date",
            "@key(@src, @dst, weight)",
            "@key on Knows references unknown property 'weight'",
        ),
    ];
    for (case, property, constraint, expected) in cases {
        let input = format!(
            "node Person {{ name: String }}\nedge Knows: Person -> Person {{\n{property}\n{constraint}\n}}\n"
        );
        let error = parse_schema_diagnostic(&input).expect_err(case);
        assert_eq!(
            error.to_string(),
            format!("parse error: {expected}"),
            "{case}"
        );
    }
}

/// `@index(fulltext, analyzer = ..., scorer = ...)` declares the property's
/// full-text index with its analysis; `@index(fulltext)` and a bare `@index`
/// declare the same index with GQ 2's analysis (the GQ 3 RFC
/// section 4, Schema: Text).
#[test]
fn full_text_index_declares_its_analyzer_and_scorer() {
    use crate::schema::analysis::{
        AnalyzerProfile, FullTextAnalysis, FullTextScorer, declared_analysis,
    };
    let schema = parse_schema(
        r#"
node Doc {
    slug: String @key
    title: String @index(fulltext, analyzer: english_v1)
    body: String @index(fulltext, analyzer: standard_v1, scorer: bm25_v1)
    note: String @index(fulltext, analyzer: standard_folded_v1, scorer: none)
    tag: String @index(fulltext, scorer: none)
    plain: String @index(fulltext)
    legacy: String @index
}
"#,
    )
    .unwrap();
    let SchemaDecl::Node(node) = &schema.declarations[0] else {
        panic!("expected Node");
    };
    let analysis = |name: &str| {
        let prop = node.properties.iter().find(|p| p.name == name).unwrap();
        declared_analysis(&prop.annotations)
    };
    assert_eq!(
        analysis("title"),
        Some(FullTextAnalysis {
            analyzer: Some(AnalyzerProfile::EnglishV1),
            scorer: FullTextScorer::Bm25V1,
        })
    );
    assert_eq!(
        analysis("body"),
        Some(FullTextAnalysis {
            analyzer: Some(AnalyzerProfile::StandardV1),
            scorer: FullTextScorer::Bm25V1,
        })
    );
    assert_eq!(
        analysis("note"),
        Some(FullTextAnalysis {
            analyzer: Some(AnalyzerProfile::StandardFoldedV1),
            scorer: FullTextScorer::None,
        })
    );
    assert_eq!(
        analysis("tag"),
        Some(FullTextAnalysis {
            analyzer: None,
            scorer: FullTextScorer::None,
        })
    );
    // `@index(fulltext)` with no options declares the full-text index with
    // the defaults; plain `@index` declares none.
    assert_eq!(
        analysis("plain"),
        Some(FullTextAnalysis {
            analyzer: None,
            scorer: FullTextScorer::Bm25V1,
        })
    );
    assert_eq!(analysis("legacy"), None);
    for property in ["title", "body", "note", "tag", "plain", "legacy"] {
        assert!(
            node.constraints
                .iter()
                .any(|c| matches!(c, Constraint::Index(v) if v == &[property])),
            "{property} declares its index"
        );
    }
}

#[test]
fn full_text_index_refuses_unknown_options_profiles_scorers_and_types() {
    for (schema, needle) in [
        (
            r#"node Doc { body: String @index(fulltext, analyzer: english) }"#,
            r#"unknown analyzer "english"; the profiles are "standard_v1", "standard_folded_v1", "english_v1""#,
        ),
        (
            r#"node Doc { body: String @index(fulltext, analyzer: english_v2) }"#,
            "unknown analyzer \"english_v2\"",
        ),
        (
            r#"node Doc { body: String @index(fulltext, scorer: bm25) }"#,
            r#"unknown scorer "bm25"; the scorers are "bm25_v1", "none""#,
        ),
        (
            r#"node Doc { body: String @index(fulltext, tokenizer: "simple") }"#,
            "unknown option 'tokenizer ='; it admits analyzer and scorer",
        ),
        (
            r#"node Doc { body: String @index(fulltext, analyzer: english_v1, analyzer: standard_v1) }"#,
            "repeats the option 'analyzer'",
        ),
        (
            r#"node Doc { n: I32 @index(fulltext) }"#,
            "needs a String property",
        ),
        (
            r#"node Doc { kind: enum(a, b) @index(fulltext) }"#,
            "an enum takes a scalar index",
        ),
        (
            r#"node Doc { tags: [String] @index(fulltext) }"#,
            "not supported on list property",
        ),
        (
            r#"node Doc { body: String @index @index(fulltext) }"#,
            "declares @index multiple times",
        ),
        (
            "node A { k: String @key }\nedge E: A -> A { note: String @index(fulltext, analyzer: english_v1) }",
            "full-text analysis is declared on node properties",
        ),
        (
            "interface Named { name: String @index(fulltext, analyzer: english_v1) }\nnode A implements Named { k: String @key }",
            "declare the full-text index on the implementing node's property",
        ),
    ] {
        let error = parse_schema(schema).unwrap_err().to_string();
        assert!(error.contains(needle), "{schema}: {error}");
    }
}

/// `@index(fulltext)` after a property is that property's index; on a type
/// that also declares a property named `fulltext` the text also reads as a
/// body-level index on it, so it is refused instead of read either way.
#[test]
fn full_text_index_after_a_property_is_refused_beside_a_property_named_fulltext() {
    let error = parse_schema("node Doc { fulltext: String\n body: String @index(fulltext) }")
        .unwrap_err()
        .to_string();
    assert!(error.contains("is ambiguous"), "{error}");
    // Written first in the body, it is still the body-level index.
    let schema = parse_schema("node Doc { @index(fulltext)\n fulltext: String }").unwrap();
    let SchemaDecl::Node(node) = &schema.declarations[0] else {
        panic!("expected Node");
    };
    assert!(
        node.constraints
            .iter()
            .any(|c| matches!(c, Constraint::Index(v) if v == &["fulltext"]))
    );
}

/// A reserved word names no edge (the GQ 3 RFC, section 3): a schema being
/// admitted that declares an edge whose triple spelling, its name with the
/// first letter lower-cased, is one of `and or not is null in` is refused,
/// naming the edge and the `@rename_from` fix; an accepted schema that
/// already declares one still opens. Any other edge name, a node or a
/// property named so, is admitted.
#[test]
fn an_edge_named_with_a_reserved_word_is_refused_at_admission_and_opens_when_accepted() {
    for word in ["In", "And", "Or", "Not", "Is", "Null"] {
        let source = format!("node A {{ k: String @key }}\nedge {word}: A -> A\n");
        let refused = parse_schema(&source).unwrap_err().to_string();
        assert!(
            refused.contains(&format!("edge `{word}` is named with a reserved word"))
                && refused.contains(&format!("@rename_from({word})")),
            "{word}: {refused}"
        );
        parse_persisted_schema_contract(&source).unwrap_or_else(|e| panic!("{word}: {e}"));
    }
    for admitted in [
        "node A { k: String @key }\nedge InCollection: A -> A\n",
        "node A { k: String @key }\nedge Inside: A -> A\n",
        "node In { k: String @key  in: String? }\n",
    ] {
        parse_schema(admitted).unwrap_or_else(|e| panic!("{admitted}: {e}"));
    }
}

/// A schema writes a named argument `name: value` and an enumerated value or
/// a name bare (the GQ 3 RFC, its 2026-12-05 entry). A schema being admitted
/// with `name = value`, a quoted enumerated value or a quoted name is
/// refused, naming the spelling it is written with now; an accepted schema
/// written the old way still opens, to the same declarations.
#[test]
fn an_old_argument_spelling_is_refused_at_admission_and_opens_when_accepted() {
    for (old, written, canonical) in [
        (
            r#"node D { k: String @key  t: String @index(fulltext, analyzer = "english_v1") }"#,
            r#"analyzer = "english_v1""#,
            r#"node D { k: String @key  t: String @index(fulltext, analyzer: english_v1) }"#,
        ),
        (
            r#"node D { k: String @key  t: String @index(fulltext, scorer: "none") }"#,
            r#"scorer: "none""#,
            r#"node D { k: String @key  t: String @index(fulltext, scorer: none) }"#,
        ),
        (
            r#"node D { k: String @key  v: Vector(2, distance = "cosine") }"#,
            r#"distance = "cosine""#,
            r#"node D { k: String @key  v: Vector(2, distance: cosine) }"#,
        ),
        (
            r#"node D { k: String @key  t: String  v: Vector(2) @embed("t", model = "m") }"#,
            r#""t""#,
            r#"node D { k: String @key  t: String  v: Vector(2) @embed(t, model: "m") }"#,
        ),
        (
            r#"node D @rename_from("Old") { k: String @key }"#,
            r#""Old""#,
            r#"node D @rename_from(Old) { k: String @key }"#,
        ),
    ] {
        let refused = parse_schema(old).unwrap_err().to_string();
        assert!(
            refused.contains(&format!("`{written}` is written `"))
                && refused.contains("still opens"),
            "{old}: {refused}"
        );
        let opened = parse_persisted_schema_contract(old).unwrap_or_else(|e| panic!("{old}: {e}"));
        let now = parse_schema(canonical).unwrap_or_else(|e| panic!("{canonical}: {e}"));
        assert_eq!(opened, now, "{old}");
    }
    // A model name is a String value, quoted; every other value of a
    // named argument keeps its literal.
    parse_schema(r#"node D { k: String @key  t: String  v: Vector(2) @embed(t, model: "openai/text-embedding-3-small") }"#)
        .unwrap();
}
