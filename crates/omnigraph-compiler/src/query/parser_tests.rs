use super::*;

#[test]
fn test_parse_basic_query() {
    let input = r#"
query get_person($name: String) {
match {
    $p: Person { name: $name }
}
return { $p.name, $p.age }
}
"#;
    let qf = parse_query(input).unwrap();
    let q = qf.single_decl();
    assert_eq!(q.name, "get_person");
    assert_eq!(q.params.len(), 1);
    assert_eq!(q.params[0].name, "name");
    assert_eq!(q.match_clause.len(), 1);
    assert_eq!(q.return_clause.len(), 2);
}

#[test]
fn test_parse_query_metadata_annotations() {
    let input = r#"
query semantic_search($q: String)
@description("Find semantically similar documents.")
@instruction("Use for conceptual search; prefer keyword_search for exact terms.")
{
match {
    $d: Doc
}
return { $d.slug }
}
"#;
    let qf = parse_query(input).unwrap();
    let q = qf.single_decl();
    assert_eq!(
        q.description.as_deref(),
        Some("Find semantically similar documents.")
    );
    assert_eq!(
        q.instruction.as_deref(),
        Some("Use for conceptual search; prefer keyword_search for exact terms.")
    );
}

#[test]
fn test_duplicate_query_description_is_rejected() {
    let input = r#"
query q()
@description("one")
@description("two")
{
match {
    $p: Person
}
return { $p.name }
}
"#;
    let err = parse_query(input).unwrap_err();
    assert!(err.to_string().contains("duplicate @description"));
}

#[test]
fn test_parse_no_params() {
    let input = r#"
query adults() {
match {
    $p: Person
    $p.age > 30
}
return { $p.name, $p.age }
order { $p.age desc }
}
"#;
    let qf = parse_query(input).unwrap();
    let q = qf.single_decl();
    assert_eq!(q.name, "adults");
    assert!(q.params.is_empty());
    assert_eq!(q.match_clause.len(), 2);
    assert_eq!(q.order_clause.len(), 1);
    assert!(q.order_clause[0].descending);
}

#[test]
fn test_parse_undirected_traversal() {
    // `$a <edge> $b`, bare + bounded + inside not{}.
    let input = r#"
query related($name: String) {
match {
    $p: Person { name: $name }
    $p <knows> $f
    $p <knows>{1,3} $g
    not { $f <knows> $g }
}
return { $f.name }
}
"#;
    let qf = parse_query(input).unwrap();
    let q = qf.single_decl();
    match &q.match_clause[1] {
        Clause::Traversal(t) => {
            assert_eq!(t.selector, EdgeSelector::Named("knows".to_string()));
            assert!(t.undirected, "bare undirected form");
            assert_eq!((t.min_hops, t.max_hops), (1, Some(1)));
        }
        c => panic!("expected Traversal, got {c:?}"),
    }
    match &q.match_clause[2] {
        Clause::Traversal(t) => {
            assert!(t.undirected, "bounded undirected form");
            assert_eq!((t.min_hops, t.max_hops), (1, Some(3)));
        }
        c => panic!("expected Traversal, got {c:?}"),
    }
    match &q.match_clause[3] {
        Clause::Subquery(block) => match &block.clauses[0] {
            Clause::Traversal(t) => assert!(t.undirected, "undirected inside not{{}}"),
            c => panic!("expected Traversal in not, got {c:?}"),
        },
        c => panic!("expected a not block, got {c:?}"),
    }
}

#[test]
fn test_parse_traversal() {
    let input = r#"
query friends_of($name: String) {
match {
    $p: Person { name: $name }
    $p knows $f
}
return { $f.name, $f.age }
}
"#;
    let qf = parse_query(input).unwrap();
    let q = qf.single_decl();
    assert_eq!(q.match_clause.len(), 2);
    match &q.match_clause[1] {
        Clause::Traversal(t) => {
            assert_eq!(t.src, "p");
            assert_eq!(t.selector, EdgeSelector::Named("knows".to_string()));
            assert_eq!(t.dst, "f");
            assert_eq!(t.min_hops, 1);
            assert_eq!(t.max_hops, Some(1));
        }
        _ => panic!("expected Traversal"),
    }
}

#[test]
fn test_parse_negation() {
    let input = r#"
query unemployed() {
match {
    $p: Person
    not { $p worksAt $_ }
}
return { $p.name }
}
"#;
    let qf = parse_query(input).unwrap();
    let q = qf.single_decl();
    assert_eq!(q.match_clause.len(), 2);
    match &q.match_clause[1] {
        Clause::Subquery(block) => {
            assert_eq!(block.keyword, BlockKeyword::Not);
            assert_eq!((block.func, block.op), (AggFunc::Count, CompOp::Eq));
            assert_eq!(block.clauses.len(), 1);
            match &block.clauses[0] {
                Clause::Traversal(t) => {
                    assert_eq!(t.src, "p");
                    assert_eq!(t.selector, EdgeSelector::Named("worksAt".to_string()));
                    assert_eq!(t.dst, "_");
                    assert_eq!(t.min_hops, 1);
                    assert_eq!(t.max_hops, Some(1));
                }
                _ => panic!("expected Traversal inside negation"),
            }
        }
        _ => panic!("expected a not block"),
    }
}

#[test]
fn test_parse_aggregation() {
    let input = r#"
query friend_counts() {
match {
    $p: Person
    $p knows $f
}
return {
    $p.name
    count($f) as friends
}
order { friends desc }
limit 20
}
"#;
    let qf = parse_query(input).unwrap();
    let q = qf.single_decl();
    assert_eq!(q.return_clause.len(), 2);
    match &q.return_clause[1].expr {
        Expr::Aggregate { func, .. } => {
            assert_eq!(*func, AggFunc::Count);
        }
        _ => panic!("expected Aggregate"),
    }
    assert_eq!(q.return_clause[1].alias.as_deref(), Some("friends"));
    assert_eq!(q.limit, Some(20));
}

#[test]
fn test_parse_two_hop() {
    let input = r#"
query friends_of_friends($name: String) {
match {
    $p: Person { name: $name }
    $p knows $mid
    $mid knows $fof
}
return { $fof.name }
}
"#;
    let qf = parse_query(input).unwrap();
    let q = qf.single_decl();
    assert_eq!(q.match_clause.len(), 3);
}

#[test]
fn test_parse_reverse_traversal() {
    let input = r#"
query employees_of($company: String) {
match {
    $c: Company { name: $company }
    $p worksAt $c
}
return { $p.name }
}
"#;
    let qf = parse_query(input).unwrap();
    let q = qf.single_decl();
    assert_eq!(q.match_clause.len(), 2);
    match &q.match_clause[1] {
        Clause::Traversal(t) => {
            assert_eq!(t.src, "p");
            assert_eq!(t.selector, EdgeSelector::Named("worksAt".to_string()));
            assert_eq!(t.dst, "c");
            assert_eq!(t.min_hops, 1);
            assert_eq!(t.max_hops, Some(1));
        }
        _ => panic!("expected Traversal"),
    }
}

#[test]
fn test_parse_bounded_traversal() {
    let input = r#"
query q() {
match {
    $a: Person
    $a knows{1,3} $b
}
return { $b.name }
}
"#;
    let qf = parse_query(input).unwrap();
    let q = qf.single_decl();
    match &q.match_clause[1] {
        Clause::Traversal(t) => {
            assert_eq!(t.min_hops, 1);
            assert_eq!(t.max_hops, Some(3));
        }
        _ => panic!("expected Traversal"),
    }
}

#[test]
fn test_parse_unbounded_traversal() {
    let input = r#"
query q() {
match {
    $a: Person
    $a knows{1,} $b
}
return { $b.name }
}
"#;
    let qf = parse_query(input).unwrap();
    let q = qf.single_decl();
    match &q.match_clause[1] {
        Clause::Traversal(t) => {
            assert_eq!(t.min_hops, 1);
            assert_eq!(t.max_hops, None);
        }
        _ => panic!("expected Traversal"),
    }
}

#[test]
fn test_parse_multi_query_file() {
    let input = r#"
query q1() {
match { $p: Person }
return { $p.name }
}
query q2() {
match { $c: Company }
return { $c.name }
}
"#;
    let FileBody::Queries(queries) = parse_query(input).unwrap().body else {
        panic!("expected query declarations");
    };
    assert_eq!(queries.len(), 2);
}

#[test]
fn test_parse_complex_negation() {
    let input = r#"
query knows_alice_not_bob() {
match {
    $a: Person { name: "Alice" }
    $b: Person { name: "Bob" }
    $p: Person
    $p knows $a
    not { $p knows $b }
}
return { $p.name }
}
"#;
    let qf = parse_query(input).unwrap();
    let q = qf.single_decl();
    assert_eq!(q.match_clause.len(), 5);
}

#[test]
fn test_parse_filter_string() {
    let input = r#"
query test() {
match {
    $p: Person
    $p.name != "Bob"
}
return { $p.name }
}
"#;
    let qf = parse_query(input).unwrap();
    let q = qf.single_decl();
    match &q.match_clause[1] {
        Clause::Filter(f) => {
            assert_eq!(comparison(f).1, CompOp::Ne);
        }
        _ => panic!("expected Filter"),
    }
}

/// The parts of a comparison-rooted filter clause.
fn comparison(filter: &Expr) -> (&Expr, CompOp, &Expr) {
    filter
        .comparison_parts()
        .unwrap_or_else(|| panic!("expected a comparison, got {filter:?}"))
}

#[test]
fn test_parse_filter_string_decodes_escapes() {
    let input = r#"
query test() {
match {
    $p: Person
    $p.name = "Bob\n\"Builder\"\t\\"
}
return { $p.name }
}
"#;
    let qf = parse_query(input).unwrap();
    let q = qf.single_decl();
    match &q.match_clause[1] {
        Clause::Filter(f) => match comparison(f).2 {
            Expr::Literal(Literal::String(value)) => {
                assert_eq!(value, "Bob\n\"Builder\"\t\\");
            }
            other => panic!("expected string literal, got {:?}", other),
        },
        _ => panic!("expected Filter"),
    }
}

#[test]
fn test_parse_string_literal_rejects_unknown_escape() {
    let input = r#"
query test() {
match {
    $p: Person
    $p.name = "Bob\q"
}
return { $p.name }
}
"#;
    let err = parse_query(input).unwrap_err();
    assert!(err.to_string().contains("unsupported escape sequence"));
}

#[test]
fn test_parse_bool_literals() {
    let input = r#"
query flags() {
match {
    $p: Person
    $p.active = true
    $p.active != false
}
return { $p.name }
}
"#;
    let qf = parse_query(input).unwrap();
    let q = qf.single_decl();
    match &q.match_clause[1] {
        Clause::Filter(f) => match comparison(f).2 {
            Expr::Literal(Literal::Bool(value)) => assert!(*value),
            other => panic!("expected bool literal, got {:?}", other),
        },
        _ => panic!("expected Filter"),
    }
    match &q.match_clause[2] {
        Clause::Filter(f) => match comparison(f).2 {
            Expr::Literal(Literal::Bool(value)) => assert!(!*value),
            other => panic!("expected bool literal, got {:?}", other),
        },
        _ => panic!("expected Filter"),
    }
}

#[test]
fn test_parse_contains_filter() {
    let input = r#"
query tagged($tag: String) {
match {
    $p: Person
    $p.tags contains $tag
}
return { $p.name }
}
"#;
    let qf = parse_query(input).unwrap();
    let q = qf.single_decl();
    match &q.match_clause[1] {
        Clause::Filter(f) => {
            let (left, op, right) = comparison(f);
            assert_eq!(op, CompOp::Contains);
            assert!(matches!(
                left,
                Expr::PropAccess { variable, property } if variable == "p" && property == "tags"
            ));
            assert!(matches!(right, Expr::Variable(v) if v == "tag"));
        }
        _ => panic!("expected Filter"),
    }
}

/// The mutation `where` is the same expression as a read filter, so
/// `contains` and `starts_with` are legal there over the target's property.
#[test]
fn test_parse_contains_and_starts_with_in_mutation_predicate() {
    for (input, op, property) in [
        (
            "query drop_person($tag: String) { delete Person where tags contains $tag }",
            CompOp::Contains,
            "tags",
        ),
        (
            "query drop_person($q: String) { delete Person where name starts_with $q }",
            CompOp::StartsWith,
            "name",
        ),
    ] {
        let qf = parse_query(input).unwrap();
        let Mutation::Delete(delete) = &qf.single_decl().mutations[0] else {
            panic!("expected a delete");
        };
        let (left, parsed_op, right) = comparison(&delete.predicate);
        assert_eq!(parsed_op, op);
        assert_eq!(*left, Expr::mutation_property("Person", property));
        assert!(matches!(right, Expr::Variable(_)));
    }
}

/// `expected` is the filter of `match { $p: Person  $f: Person  <filter> }`.
fn parse_filter_of(filter: &str) -> Expr {
    let input = format!(
        "query q($q: String) {{ match {{ $p: Person  $f: Person  {filter} }} return {{ $p.name }} }}"
    );
    let qf = parse_query(&input).unwrap_or_else(|error| panic!("{filter}: {error}"));
    match &qf.single_decl().match_clause[2] {
        Clause::Filter(expr) => expr.clone(),
        other => panic!("{filter}: expected a filter, got {other:?}"),
    }
}

fn prop(variable: &str, property: &str) -> Expr {
    Expr::PropAccess {
        variable: variable.to_string(),
        property: property.to_string(),
    }
}

fn int(value: i64) -> Expr {
    Expr::Literal(Literal::Integer(i128::from(value)))
}

fn and(left: Expr, right: Expr) -> Expr {
    Expr::Binary {
        left: Box::new(left),
        op: BinaryOp::And,
        right: Box::new(right),
    }
}

fn or(left: Expr, right: Expr) -> Expr {
    Expr::Binary {
        left: Box::new(left),
        op: BinaryOp::Or,
        right: Box::new(right),
    }
}

fn not(inner: Expr) -> Expr {
    Expr::Not(Box::new(inner))
}

#[test]
fn test_parse_precedence_ladder() {
    let a = || Expr::comparison(prop("p", "a"), CompOp::Eq, int(1));
    let b = || Expr::comparison(prop("p", "b"), CompOp::Eq, int(2));
    let c = || Expr::comparison(prop("p", "c"), CompOp::Eq, int(3));
    let null_test = |negated: bool| Expr::IsNull {
        expr: Box::new(prop("p", "email")),
        negated,
    };
    for (filter, expected) in [
        ("$p.a = 1 or $p.b = 2 and $p.c = 3", or(a(), and(b(), c()))),
        (
            "($p.a = 1 or $p.b = 2) and $p.c = 3",
            and(or(a(), b()), c()),
        ),
        (
            "$p.a = 1 and $p.b = 2 and $p.c = 3",
            and(and(a(), b()), c()),
        ),
        ("$p.a = 1 or $p.b = 2 or $p.c = 3", or(or(a(), b()), c())),
        ("not $p.a = 1 and $p.b = 2", and(not(a()), b())),
        ("not ($p.a = 1 and $p.b = 2)", not(and(a(), b()))),
        ("not not $p.a = 1", not(not(a()))),
        (
            "$p.email is not null and $p.a = 1",
            and(null_test(true), a()),
        ),
        ("not $p.email is null", not(null_test(false))),
        (
            "($p.a = 1) = true",
            Expr::comparison(a(), CompOp::Eq, Expr::Literal(Literal::Bool(true))),
        ),
        (
            "($p.a = 1) is null",
            Expr::IsNull {
                expr: Box::new(a()),
                negated: false,
            },
        ),
        ("(($p.a = 1))", a()),
        ("$p.active", prop("p", "active")),
        ("$q", Expr::Variable("q".to_string())),
    ] {
        assert_eq!(parse_filter_of(filter), expected, "{filter}");
    }
}

#[test]
fn test_parse_chained_comparison_is_a_positional_error() {
    let input =
        "query q() { match { $p: Person  $f: Person  $p.age < $f.age < 3 } return { $p.name } }";
    let error = parse_query(input).unwrap_err().to_string();
    assert!(error.starts_with("parse error:"), "{error}");
    assert!(!error.contains("chained"), "{error}");
}

#[test]
fn test_parse_bare_search_conjunct_is_spelled_true() {
    let search = Expr::Search {
        field: Box::new(prop("p", "name")),
        query: Box::new(Expr::Variable("q".to_string())),
    };
    let predicate = Expr::comparison(
        search.clone(),
        CompOp::Eq,
        Expr::Literal(Literal::Bool(true)),
    );
    let age = Expr::comparison(prop("p", "age"), CompOp::Gt, int(3));
    assert_eq!(parse_filter_of("search($p.name, $q)"), predicate);
    assert_eq!(
        parse_filter_of("search($p.name, $q) and $p.age > 3"),
        and(predicate.clone(), age.clone())
    );
    assert_eq!(
        parse_filter_of("$p.age > 3 and search($p.name, $q) = true"),
        and(age.clone(), predicate)
    );
    assert_eq!(
        parse_filter_of("search($p.name, $q) or $p.age > 3"),
        or(search.clone(), age)
    );
    assert_eq!(parse_filter_of("not search($p.name, $q)"), not(search));
}

#[test]
fn test_parse_not_brace_stays_the_pattern_negation() {
    let input = r#"
query q() {
match {
    $p: Person
    not { $p knows $f }
    not $p.active
}
return { $p.name }
}
"#;
    let qf = parse_query(input).unwrap();
    let q = qf.single_decl();
    assert!(
        matches!(&q.match_clause[1], Clause::Subquery(subquery) if subquery.keyword == BlockKeyword::Not)
    );
    assert!(matches!(&q.match_clause[2], Clause::Filter(Expr::Not(_))));
}

#[test]
fn test_parse_boolean_words_are_word_bounded_and_reserved_words_never_edge_names() {
    assert_eq!(
        parse_filter_of("$p.trueish = 1"),
        Expr::comparison(prop("p", "trueish"), CompOp::Eq, int(1))
    );
    let qf = parse_query("query q() { delete Person where falsey = 1 and false_ = true }").unwrap();
    let Mutation::Delete(delete) = &qf.single_decl().mutations[0] else {
        panic!("expected a delete");
    };
    assert_eq!(
        delete.predicate,
        and(
            Expr::comparison(
                Expr::mutation_property("Person", "falsey"),
                CompOp::Eq,
                int(1)
            ),
            Expr::comparison(
                Expr::mutation_property("Person", "false_"),
                CompOp::Eq,
                Expr::Literal(Literal::Bool(true))
            ),
        )
    );
    let param = |name: &str| Expr::Variable(name.to_string());
    assert_eq!(parse_filter_of("$a and $b"), and(param("a"), param("b")));
    assert_eq!(parse_filter_of("$a or $b"), or(param("a"), param("b")));
    let qf =
        parse_query("query q() { match { $p: Person  $p andy $f } return { $p.name } }").unwrap();
    assert!(matches!(
        &qf.single_decl().match_clause[1],
        Clause::Traversal(traversal) if traversal.selector == EdgeSelector::Named("andy".to_string())
    ));
    for (clause, edge, undirected, binding) in [
        (r#"$p "in" $f"#, "in", false, None),
        (r#"$p "knows" $f"#, "knows", false, None),
        (r#"$p <"not"> $f"#, "not", true, None),
        (r#"$p $w:"in"{1,2} $f"#, "in", false, Some("w")),
    ] {
        let source =
            format!("query q() {{ match {{ $p: Person  {clause} }} return {{ $p.name }} }}");
        let qf = parse_query(&source).unwrap();
        let Clause::Traversal(traversal) = &qf.single_decl().match_clause[1] else {
            panic!("expected a traversal: {source}");
        };
        assert_eq!(
            traversal.selector,
            EdgeSelector::Named(edge.to_string()),
            "{source}"
        );
        assert_eq!(traversal.undirected, undirected, "{source}");
        assert_eq!(traversal.edge_binding.as_deref(), binding, "{source}");
    }
    let unnamed = r#"query q() { match { $p: Person  $p "two words" $f } return { $p.name } }"#;
    assert_eq!(
        parse_query(unnamed).unwrap_err().to_string(),
        "parse error: `\"two words\"` is not an edge name; a quoted edge is its bare name in quotes, as in `$a \"in\" $b`"
    );
}

#[test]
fn test_parse_reserved_words() {
    let reserved_property = |word: &str| {
        format!(
            "parse error: `{word}` is a reserved word; a property of that name is written `$p.{word}` in a read and cannot be named bare in a mutation `where`"
        )
    };
    for word in ["and", "or", "not", "is", "null", "in"] {
        let read =
            format!("query q() {{ match {{ $p: Person  {word} = 1 }} return {{ $p.name }} }}");
        assert_eq!(
            parse_query(&read).unwrap_err().to_string(),
            reserved_property(word),
            "{read}"
        );
        let mutation = format!("query q() {{ delete Person where {word} = 1 }}");
        assert_eq!(
            parse_query(&mutation).unwrap_err().to_string(),
            reserved_property(word),
            "{mutation}"
        );
        let alias = format!("query q() {{ match {{ $p: Person }} return {{ $p.age as {word} }} }}");
        assert_eq!(
            parse_query(&alias).unwrap_err().to_string(),
            format!("parse error: `{word}` is a reserved word and cannot be a return alias"),
            "{alias}"
        );
    }
    assert_eq!(
        parse_filter_of("$p.and = 1"),
        Expr::comparison(prop("p", "and"), CompOp::Eq, int(1))
    );
    let binding =
        parse_query("query q() { match { $p: Person { and: 1, null: 2 } } return { $p.or } }")
            .unwrap();
    let Clause::Binding(binding) = &binding.single_decl().match_clause[0] else {
        panic!("expected a binding");
    };
    assert_eq!(binding.prop_matches[0].prop_name, "and");
    assert_eq!(binding.prop_matches[1].prop_name, "null");
    let insert = parse_query("query q() { insert Person { and: 1, is: 2 } }").unwrap();
    let Mutation::Insert(insert) = &insert.single_decl().mutations[0] else {
        panic!("expected an insert");
    };
    assert_eq!(insert.assignments[0].property, "and");
    assert_eq!(insert.assignments[1].property, "is");
    let identifiers =
        parse_query("query q() { match { $p: Person  $p.android = nothing } return { $p.age as notnull, $p.name as island } }")
            .unwrap();
    let decl = identifiers.single_decl();
    assert_eq!(
        parse_filter_of("$p.android = nothing"),
        Expr::comparison(
            prop("p", "android"),
            CompOp::Eq,
            Expr::AliasRef("nothing".to_string())
        )
    );
    assert_eq!(decl.return_clause[0].alias.as_deref(), Some("notnull"));
    assert_eq!(decl.return_clause[1].alias.as_deref(), Some("island"));
    assert_eq!(
        parse_filter_of("$p.in = 1"),
        Expr::comparison(prop("p", "in"), CompOp::Eq, int(1))
    );
    assert_eq!(
        parse_filter_of("$p.index in $inside"),
        Expr::In {
            needle: Box::new(prop("p", "index")),
            list: Box::new(Expr::Variable("inside".to_string())),
        }
    );
    assert_eq!(
        parse_filter_of("not $p.age in [1, 2]"),
        not(Expr::In {
            needle: Box::new(prop("p", "age")),
            list: Box::new(Expr::Literal(Literal::List(vec![
                Literal::Integer(1),
                Literal::Integer(2)
            ]))),
        })
    );
    let chained = "query q() { match { $p: Person  $p.age in $a in $b } return { $p.name } }";
    assert!(parse_query(chained).is_err(), "{chained}");
}

#[test]
fn test_parse_mutation_where_boolean_shapes() {
    let qf = parse_query(
        r#"
query exact() {
delete Knows where @src = "a" and @dst = "b" or not since is null
}
"#,
    )
    .unwrap();
    let Mutation::Delete(delete) = &qf.single_decl().mutations[0] else {
        panic!("expected a delete");
    };
    let endpoint = |field: &str, value: &str| {
        Expr::comparison(
            Expr::mutation_property("Knows", field),
            CompOp::Eq,
            Expr::Literal(Literal::String(value.to_string())),
        )
    };
    assert_eq!(
        delete.predicate,
        or(
            and(endpoint("@src", "a"), endpoint("@dst", "b")),
            not(Expr::IsNull {
                expr: Box::new(Expr::mutation_property("Knows", "since")),
                negated: false,
            })
        )
    );
}

#[test]
fn test_parse_assignment_and_binding_match_values_are_expressions() {
    let qf = parse_query(
        r#"
query q($flag: Bool, $cut: I64) {
match { $p: Person { active: $flag or $cut > 3, name: age } }
return { $p.name }
}
"#,
    )
    .unwrap();
    let Clause::Binding(binding) = &qf.single_decl().match_clause[0] else {
        panic!("expected a binding");
    };
    assert_eq!(
        binding.prop_matches[0].value,
        or(
            Expr::Variable("flag".to_string()),
            Expr::comparison(Expr::Variable("cut".to_string()), CompOp::Gt, int(3))
        )
    );
    assert_eq!(
        binding.prop_matches[1].value,
        Expr::mutation_property("Person", "age")
    );
    let qf =
        parse_query("query q($cut: I64) { insert Person { active: not $cut > 3, name: @id } }")
            .unwrap();
    let Mutation::Insert(insert) = &qf.single_decl().mutations[0] else {
        panic!("expected an insert");
    };
    assert_eq!(
        insert.assignments[0].value,
        not(Expr::comparison(
            Expr::Variable("cut".to_string()),
            CompOp::Gt,
            int(3)
        ))
    );
    assert_eq!(
        insert.assignments[1].value,
        Expr::mutation_property("Person", "@id")
    );
}

#[test]
fn test_parse_boolean_projection_with_alias() {
    let qf = parse_query(
        "query q() { match { $p: Person } return { $p.slug, $p.age > 30 as adult, $p.email is not null as reachable } }",
    )
    .unwrap();
    let decl = qf.single_decl();
    assert_eq!(
        decl.return_clause[1].expr,
        Expr::comparison(prop("p", "age"), CompOp::Gt, int(30))
    );
    assert_eq!(decl.return_clause[1].alias.as_deref(), Some("adult"));
    assert_eq!(
        decl.return_clause[2].expr,
        Expr::IsNull {
            expr: Box::new(prop("p", "email")),
            negated: true,
        }
    );
    assert_eq!(decl.return_clause[2].alias.as_deref(), Some("reachable"));
}

#[test]
fn test_parse_starts_with_filter() {
    let input = r#"
query autocomplete($q: String) {
match {
    $p: Person
    $p.name starts_with $q
}
return { $p.name }
}
"#;
    let qf = parse_query(input).unwrap();
    let q = qf.single_decl();
    match &q.match_clause[1] {
        Clause::Filter(f) => {
            let (left, op, right) = comparison(f);
            assert_eq!(op, CompOp::StartsWith);
            assert!(matches!(
                left,
                Expr::PropAccess { variable, property } if variable == "p" && property == "name"
            ));
            assert!(matches!(right, Expr::Variable(v) if v == "q"));
        }
        _ => panic!("expected Filter"),
    }
}

#[test]
fn test_parse_triangle() {
    let input = r#"
query triangles($name: String) {
match {
    $a: Person { name: $name }
    $a knows $b
    $b knows $c
    $c knows $a
}
return { $b.name, $c.name }
}
"#;
    let qf = parse_query(input).unwrap();
    let q = qf.single_decl();
    assert_eq!(q.match_clause.len(), 4);
}

#[test]
fn test_parse_avg_aggregation() {
    let input = r#"
query avg_age_by_company() {
match {
    $p: Person
    $p worksAt $c
}
return {
    $c.name
    avg($p.age) as avg_age
    count($p) as headcount
}
order { headcount desc }
}
"#;
    let qf = parse_query(input).unwrap();
    let q = qf.single_decl();
    assert_eq!(q.return_clause.len(), 3);
}

#[test]
fn test_parse_insert_mutation() {
    let input = r#"
query add_person($name: String, $age: I32) {
insert Person {
    name: $name
    age: $age
}
}
"#;
    let qf = parse_query(input).unwrap();
    let q = qf.single_decl();
    match q.mutations.first().expect("expected mutation") {
        Mutation::Insert(ins) => {
            assert_eq!(ins.type_name, "Person");
            assert_eq!(ins.assignments.len(), 2);
        }
        _ => panic!("expected Insert mutation"),
    }
}

#[test]
fn test_parse_update_mutation() {
    let input = r#"
query set_age($name: String, $age: I32) {
update Person set {
    age: $age
} where name = $name
}
"#;
    let qf = parse_query(input).unwrap();
    let q = qf.single_decl();
    match q.mutations.first().expect("expected mutation") {
        Mutation::Update(upd) => {
            assert_eq!(upd.type_name, "Person");
            assert_eq!(upd.assignments.len(), 1);
            let (property, op, _) = comparison(&upd.predicate);
            assert_eq!(*property, Expr::mutation_property("Person", "name"));
            assert_eq!(op, CompOp::Eq);
        }
        _ => panic!("expected Update mutation"),
    }
}

#[test]
fn test_parse_delete_mutation() {
    let input = r#"
query drop_person($name: String) {
delete Person where name = $name
}
"#;
    let qf = parse_query(input).unwrap();
    let q = qf.single_decl();
    match q.mutations.first().expect("expected mutation") {
        Mutation::Delete(del) => {
            assert_eq!(del.type_name, "Person");
            let (property, op, _) = comparison(&del.predicate);
            assert_eq!(*property, Expr::mutation_property("Person", "name"));
            assert_eq!(op, CompOp::Eq);
        }
        _ => panic!("expected Delete mutation"),
    }
}

#[test]
fn test_parse_date_and_datetime_literals() {
    let input = r#"
query dated() {
match {
    $e: Event
    $e.on = date("2026-02-14")
    $e.at >= datetime("2026-02-14T10:00:00Z")
}
return { $e.id }
}
"#;
    let qf = parse_query(input).unwrap();
    let q = qf.single_decl();
    match &q.match_clause[1] {
        Clause::Filter(f) => match comparison(f).2 {
            Expr::Literal(Literal::Date(v)) => assert_eq!(v, "2026-02-14"),
            other => panic!("expected date literal, got {:?}", other),
        },
        _ => panic!("expected Filter"),
    }
    match &q.match_clause[2] {
        Clause::Filter(f) => match comparison(f).2 {
            Expr::Literal(Literal::DateTime(v)) => assert_eq!(v, "2026-02-14T10:00:00Z"),
            other => panic!("expected datetime literal, got {:?}", other),
        },
        _ => panic!("expected Filter"),
    }
}

#[test]
fn test_parse_now_expression_and_mutation_value() {
    let input = r#"
query clock() {
match {
    $e: Event
    $e.at <= now()
}
return { now() as ts }
}
"#;
    let qf = parse_query(input).unwrap();
    let q = qf.single_decl();
    match &q.match_clause[1] {
        Clause::Filter(f) => assert!(matches!(comparison(f).2, Expr::Now)),
        _ => panic!("expected Filter"),
    }
    assert!(matches!(q.return_clause[0].expr, Expr::Now));

    let mutation = parse_query(
        r#"
query stamp() {
update Event set { updated_at: now() } where created_at <= now()
}
"#,
    )
    .unwrap();
    match mutation.single_decl().mutations.first().unwrap() {
        Mutation::Update(update) => {
            assert!(matches!(update.assignments[0].value, Expr::Now));
            let (property, op, value) = comparison(&update.predicate);
            assert_eq!(*property, Expr::mutation_property("Event", "created_at"));
            assert_eq!(op, CompOp::Le);
            assert!(matches!(value, Expr::Now));
        }
        _ => panic!("expected update mutation"),
    }
}

#[test]
fn test_parse_multi_mutation() {
    let input = r#"
query add_and_link($name: String, $age: I32, $friend: String) {
insert Person { name: $name, age: $age }
insert Knows { from: $name, to: $friend }
}
"#;
    let qf = parse_query(input).unwrap();
    let q = qf.single_decl();
    assert_eq!(q.mutations.len(), 2);
    assert!(matches!(&q.mutations[0], Mutation::Insert(ins) if ins.type_name == "Person"));
    assert!(matches!(&q.mutations[1], Mutation::Insert(ins) if ins.type_name == "Knows"));
}

#[test]
fn test_parse_multi_mutation_mixed_ops() {
    let input = r#"
query create_and_clean($name: String, $age: I32, $old: String) {
insert Person { name: $name, age: $age }
delete Person where name = $old
}
"#;
    let qf = parse_query(input).unwrap();
    let q = qf.single_decl();
    assert_eq!(q.mutations.len(), 2);
    assert!(matches!(&q.mutations[0], Mutation::Insert(_)));
    assert!(matches!(&q.mutations[1], Mutation::Delete(_)));
}

#[test]
fn test_parse_single_mutation_backward_compat() {
    let input = r#"
query add($name: String, $age: I32) {
insert Person { name: $name, age: $age }
}
"#;
    let qf = parse_query(input).unwrap();
    assert_eq!(qf.single_decl().mutations.len(), 1);
}

#[test]
fn test_parse_list_literal() {
    let input = r#"
query listy() {
match { $p: Person { tags: ["rust", "db"] } }
return { $p.tags }
}
"#;
    let qf = parse_query(input).unwrap();
    let q = qf.single_decl();
    match &q.match_clause[0] {
        Clause::Binding(b) => match &b.prop_matches[0].value {
            Expr::Literal(Literal::List(items)) => {
                assert_eq!(items.len(), 2);
            }
            other => panic!("expected list literal, got {:?}", other),
        },
        _ => panic!("expected Binding"),
    }
}

#[test]
fn test_parse_nearest_ordering_and_vector_param_type() {
    let input = r#"
query similar($q: Vector(3)) {
match { $d: Doc }
return { $d.id }
order { nearest($d.embedding, $q) }
limit 5
}
"#;
    let qf = parse_query(input).unwrap();
    let q = qf.single_decl();
    assert_eq!(q.params[0].type_name, "Vector(3)");
    assert_eq!(q.order_clause.len(), 1);
    assert!(!q.order_clause[0].descending);
    match &q.order_clause[0].expr {
        Expr::Nearest {
            variable,
            property,
            query,
        } => {
            assert_eq!(variable, "d");
            assert_eq!(property, "embedding");
            assert!(matches!(query.as_ref(), Expr::Variable(v) if v == "q"));
        }
        other => panic!("expected nearest ordering, got {:?}", other),
    }
}

#[test]
fn test_parse_nearest_with_spaced_vector_param_type() {
    let input = r#"
query similar($q: Vector( 3 ) ?) {
match { $d: Doc }
return { $d.id }
order { nearest($d.embedding, $q) }
limit 5
}
"#;
    let qf = parse_query(input).unwrap();
    let q = qf.single_decl();
    assert_eq!(q.params[0].type_name, "Vector(3)");
    assert!(q.params[0].nullable);
}

#[test]
fn test_parse_list_and_datetime_param_types() {
    let input = r#"
query tasks($tags: [String], $days: [Date]?, $due_at: DateTime) {
match { $t: Task }
return { $t.slug }
}
"#;
    let qf = parse_query(input).unwrap();
    let q = qf.single_decl();
    assert_eq!(q.params[0].type_name, "[String]");
    assert!(!q.params[0].nullable);
    assert_eq!(q.params[1].type_name, "[Date]");
    assert!(q.params[1].nullable);
    assert_eq!(q.params[2].type_name, "DateTime");
}

#[test]
fn test_parse_nearest_rejects_direction_modifier() {
    let input = r#"
query similar($q: Vector(3)) {
match { $d: Doc }
return { $d.id }
order { nearest($d.embedding, $q) desc }
limit 5
}
"#;
    assert!(parse_query(input).is_err());
}

#[test]
fn test_parse_nearest_expression_in_return_projection() {
    let input = r#"
query similar($q: Vector(3)) {
match { $d: Doc }
return { $d.id, nearest($d.embedding, $q) as score }
order { nearest($d.embedding, $q) }
limit 5
}
"#;
    let qf = parse_query(input).unwrap();
    let q = qf.single_decl();
    assert_eq!(q.return_clause.len(), 2);
    match &q.return_clause[1].expr {
        Expr::Nearest {
            variable,
            property,
            query,
        } => {
            assert_eq!(variable, "d");
            assert_eq!(property, "embedding");
            assert!(matches!(query.as_ref(), Expr::Variable(v) if v == "q"));
        }
        other => panic!(
            "expected nearest expression in return projection, got {:?}",
            other
        ),
    }
    assert_eq!(q.return_clause[1].alias.as_deref(), Some("score"));
}

#[test]
fn test_parse_search_clause_sugar() {
    let input = r#"
query q($q: String) {
match {
    $s: Signal
    search($s.summary, $q)
}
return { $s.slug }
}
"#;
    let qf = parse_query(input).unwrap();
    let q = qf.single_decl();
    assert_eq!(q.match_clause.len(), 2);
    match &q.match_clause[1] {
        Clause::Filter(f) => {
            let (left, op, right) = comparison(f);
            assert_eq!(op, CompOp::Eq);
            assert!(matches!(right, Expr::Literal(Literal::Bool(true))));
            match left {
                Expr::Search { field, query } => {
                    assert!(matches!(
                        field.as_ref(),
                        Expr::PropAccess { variable, property } if variable == "s" && property == "summary"
                    ));
                    assert!(matches!(query.as_ref(), Expr::Variable(v) if v == "q"));
                }
                other => panic!("expected search expression, got {:?}", other),
            }
        }
        other => panic!("expected filter clause, got {:?}", other),
    }
}

#[test]
fn test_parse_fuzzy_clause_with_max_edits() {
    let input = r#"
query q($q: String) {
match {
    $s: Signal
    fuzzy($s.summary, $q, 2)
}
return { $s.slug }
}
"#;
    let qf = parse_query(input).unwrap();
    let q = qf.single_decl();
    assert_eq!(q.match_clause.len(), 2);
    match &q.match_clause[1] {
        Clause::Filter(f) => {
            let (left, op, right) = comparison(f);
            assert_eq!(op, CompOp::Eq);
            assert!(matches!(right, Expr::Literal(Literal::Bool(true))));
            match left {
                Expr::Fuzzy {
                    field,
                    query,
                    max_edits,
                } => {
                    assert!(matches!(
                        field.as_ref(),
                        Expr::PropAccess { variable, property } if variable == "s" && property == "summary"
                    ));
                    assert!(matches!(query.as_ref(), Expr::Variable(v) if v == "q"));
                    assert!(matches!(
                        max_edits.as_deref(),
                        Some(Expr::Literal(Literal::Integer(2)))
                    ));
                }
                other => panic!("expected fuzzy expression, got {:?}", other),
            }
        }
        other => panic!("expected filter clause, got {:?}", other),
    }
}

#[test]
fn test_parse_match_text_clause_sugar() {
    let input = r#"
query q($q: String) {
match {
    $s: Signal
    match_text($s.summary, $q)
}
return { $s.slug }
}
"#;
    let qf = parse_query(input).unwrap();
    let q = qf.single_decl();
    assert_eq!(q.match_clause.len(), 2);
    match &q.match_clause[1] {
        Clause::Filter(f) => {
            let (left, op, right) = comparison(f);
            assert_eq!(op, CompOp::Eq);
            assert!(matches!(right, Expr::Literal(Literal::Bool(true))));
            match left {
                Expr::MatchText { field, query } => {
                    assert!(matches!(
                        field.as_ref(),
                        Expr::PropAccess { variable, property } if variable == "s" && property == "summary"
                    ));
                    assert!(matches!(query.as_ref(), Expr::Variable(v) if v == "q"));
                }
                other => panic!("expected match_text expression, got {:?}", other),
            }
        }
        other => panic!("expected filter clause, got {:?}", other),
    }
}

#[test]
fn test_parse_bm25_expression_in_order() {
    let input = r#"
query q($q: String) {
match { $s: Signal }
return { $s.slug, bm25($s.summary, $q) as score }
order { bm25($s.summary, $q) desc }
limit 5
}
"#;
    let qf = parse_query(input).unwrap();
    let q = qf.single_decl();
    assert_eq!(q.return_clause.len(), 2);
    match &q.return_clause[1].expr {
        Expr::Bm25 { field, query } => {
            assert!(matches!(
                field.as_ref(),
                Expr::PropAccess { variable, property } if variable == "s" && property == "summary"
            ));
            assert!(matches!(query.as_ref(), Expr::Variable(v) if v == "q"));
        }
        other => panic!("expected bm25 expression, got {:?}", other),
    }
    assert_eq!(q.order_clause.len(), 1);
    assert!(q.order_clause[0].descending);
}

#[test]
fn test_parse_rrf_ordering_with_nearest_and_bm25() {
    let input = r#"
query q($vq: Vector(3), $tq: String) {
match { $s: Signal }
return { $s.slug }
order { rrf(nearest($s.embedding, $vq), bm25($s.summary, $tq), 60) desc }
limit 5
}
"#;
    let qf = parse_query(input).unwrap();
    let q = qf.single_decl();
    assert_eq!(q.order_clause.len(), 1);
    assert!(q.order_clause[0].descending);
    match &q.order_clause[0].expr {
        Expr::Rrf {
            primary,
            secondary,
            k,
        } => {
            assert!(matches!(primary.as_ref(), Expr::Nearest { .. }));
            assert!(matches!(secondary.as_ref(), Expr::Bm25 { .. }));
            assert!(matches!(
                k.as_deref(),
                Some(Expr::Literal(Literal::Integer(60)))
            ));
        }
        other => panic!("expected rrf expression, got {:?}", other),
    }
}

#[test]
fn test_parse_error_diagnostic_has_span() {
    let input = r#"
query q() {
match {
    $p: Person
}
return { $p.name
}
"#;
    let err = parse_query_diagnostic(input).unwrap_err();
    assert!(err.position.is_some());
}

#[test]
fn test_parse_traversal_edge_binding() {
    // `$p $w:knows $f` — the optional edge binding names the matched edge
    // so its properties become addressable (`$w.since`).
    let input = r#"
query rated_friends($name: String) {
match {
    $p: Person { name: $name }
    $p $w:knows $f
    $p $x:<knows> $g
    $p knows $h
}
return { $f.name }
}
"#;
    let qf = parse_query(input).unwrap();
    let q = qf.single_decl();
    assert_eq!(q.match_clause.len(), 4);
    match &q.match_clause[1] {
        Clause::Traversal(t) => {
            assert_eq!(t.src, "p");
            assert_eq!(t.selector, EdgeSelector::Named("knows".to_string()));
            assert_eq!(t.dst, "f");
            assert!(!t.undirected);
            assert_eq!(t.edge_binding.as_deref(), Some("w"));
        }
        c => panic!("expected Traversal, got {c:?}"),
    }
    match &q.match_clause[2] {
        Clause::Traversal(t) => {
            assert!(t.undirected, "binding composes with undirected form");
            assert_eq!(t.edge_binding.as_deref(), Some("x"));
        }
        c => panic!("expected Traversal, got {c:?}"),
    }
    match &q.match_clause[3] {
        Clause::Traversal(t) => {
            assert_eq!(t.edge_binding, None, "binding stays optional");
        }
        c => panic!("expected Traversal, got {c:?}"),
    }
}

fn parse_branch(input: &str) -> BranchStmt {
    match parse_query(input).unwrap().body {
        FileBody::Branch(stmt) => stmt,
        FileBody::Queries(queries) => panic!(
            "expected a branch statement, got {} declarations",
            queries.len()
        ),
        FileBody::Show(id) => panic!("expected a branch statement, got show {id:?}"),
        FileBody::Explain(_) | FileBody::ExplainLoad(_) => {
            panic!("expected a branch statement, got an explain statement")
        }
        FileBody::Commit(write) => panic!("expected a branch statement, got {write:?}"),
        FileBody::Load(stmt) => panic!("expected a branch statement, got {stmt:?}"),
    }
}

fn create(name: &str, from: Option<&str>) -> BranchStmt {
    BranchStmt::Write(BranchWrite::Create {
        name: name.to_string(),
        from: from.map(|from| BranchCreateFrom::Branch(from.to_string())),
    })
}

fn create_at(name: &str, commit: &str) -> BranchStmt {
    BranchStmt::Write(BranchWrite::Create {
        name: name.to_string(),
        from: Some(BranchCreateFrom::Commit(commit.to_string())),
    })
}

fn delete(name: &str) -> BranchStmt {
    BranchStmt::Write(BranchWrite::Delete {
        name: name.to_string(),
    })
}

fn merge(source: &str, into: Option<&str>) -> BranchStmt {
    BranchStmt::Write(BranchWrite::Merge {
        source: source.to_string(),
        into: into.map(str::to_string),
        as_commit: false,
    })
}

fn parse_commit(input: &str) -> CommitWrite {
    match parse_query(input).unwrap().body {
        FileBody::Commit(write) => write,
        other => panic!("expected a commit statement, got {other:?}"),
    }
}

fn parse_load(input: &str) -> LoadStmt {
    match parse_query(input).unwrap().body {
        FileBody::Load(stmt) => stmt,
        other => panic!("expected a load statement, got {other:?}"),
    }
}

#[test]
fn load_statement_parses_every_option() {
    let stmt = parse_load(
        "load csv \"s3://bucket/imports/knows.csv\" into edge:Knows mode append delimiter \"|\" header columns (from, to, creationDate);",
    );
    assert_eq!(
        stmt,
        LoadStmt {
            source: "s3://bucket/imports/knows.csv".to_string(),
            target: LoadTarget::Edge("Knows".to_string()),
            mode: LoadStmtMode::Append,
            delimiter: b'|',
            header: true,
            columns: Some(vec![
                "from".to_string(),
                "to".to_string(),
                "creationDate".to_string()
            ]),
        }
    );
    assert_eq!(stmt.statement_name(), "load csv");
    assert_eq!(stmt.target.table_key(), "edge:Knows");
}

#[test]
fn load_statement_defaults_to_comma_and_header_names() {
    for mode in ["overwrite", "append", "upsert", "replace"] {
        let input =
            format!("load csv \"file:///tmp/person.csv\" into node:Person mode {mode} header");
        let stmt = parse_load(&input);
        assert_eq!(stmt.target, LoadTarget::Node("Person".to_string()));
        assert_eq!(stmt.mode.as_str(), mode);
        assert_eq!(serde_json::to_value(stmt.mode).unwrap(), mode);
        assert_eq!(
            serde_json::from_value::<LoadStmtMode>(mode.into()).unwrap(),
            stmt.mode
        );
        assert_eq!(stmt.render(), input);
        assert_eq!(stmt.delimiter, b',');
        assert!(stmt.header);
        assert_eq!(stmt.columns, None);
    }
}

#[test]
fn serialized_load_modes_reject_retired_and_unknown_names() {
    for (name, message) in [
        ("merge", "mode merge was removed"),
        ("unknown", "overwrite, append, replace or upsert"),
    ] {
        let err = serde_json::from_value::<LoadStmtMode>(name.into()).unwrap_err();
        assert!(err.to_string().contains(message), "{err}");
    }
}

#[test]
fn load_statement_refusals_name_the_missing_or_repeated_part() {
    let cases = [
        (
            "load csv \"s3://b/p.csv\" into node:Person header",
            "names its mode",
        ),
        (
            "load csv \"s3://b/p.csv\" into node:Person mode append",
            "names its columns",
        ),
        (
            "load csv \"s3://b/p.csv\" into node:Person mode append mode replace header",
            "`mode` is given twice",
        ),
        (
            "load csv \"s3://b/p.csv\" into node:Person mode merge header",
            "mode merge was removed: use replace for whole rows or upsert to preserve omitted fields",
        ),
        (
            "load csv \"s3://b/p.csv\" into node:Person mode append columns (a, a)",
            "column `a` is named twice",
        ),
        (
            "load csv \"s3://b/p.csv\" into node:Person mode append header delimiter \"||\"",
            "one printable ASCII character",
        ),
        (
            "load csv \"\" into node:Person mode append header",
            "non-empty URI",
        ),
        (
            "load csv \"s3://b/p.csv\" into node:Person mode append header\nquery q() { match { $p: Person } return { $p.id } }",
            "a load statement stands alone in its file",
        ),
    ];
    for (input, expected) in cases {
        let error = parse_query(input).unwrap_err().to_string();
        assert!(
            error.contains(expected),
            "{input}: expected {expected:?} in {error:?}"
        );
    }
}

#[test]
fn load_statement_is_not_a_declaration() {
    let file = parse_query("load csv \"s3://b/p.csv\" into node:Person mode append header");
    assert_eq!(
        file.unwrap().into_declarations().unwrap_err(),
        "`load csv` is a load statement, not a query declaration"
    );
}

#[test]
fn as_commit_marks_a_mutation_declaration_or_a_merge() {
    let decl =
        parse_query("query add($n: String) as commit {\n    insert Person { name: $n }\n}\n")
            .unwrap();
    let decl = decl.single_decl();
    assert_eq!(decl.write_mode, MutationWriteMode::AsCommit);
    assert_eq!(decl.mutations.len(), 1);
    let plain =
        parse_query("query add($n: String) {\n    insert Person { name: $n }\n}\n").unwrap();
    assert_eq!(plain.single_decl().write_mode, MutationWriteMode::Publish);
    let annotated = parse_query(
        "query add($n: String) @description(\"adds\") as commit {\n    insert Person { name: $n }\n}\n",
    )
    .unwrap();
    assert_eq!(
        annotated.single_decl().write_mode,
        MutationWriteMode::AsCommit
    );

    let err =
        parse_query("query q() as commit {\n    match { $p: Person }\n    return { $p.name }\n}\n")
            .unwrap_err();
    assert!(
        err.to_string()
            .contains("`as commit` applies to a mutation; query `q` is read-only"),
        "{err}"
    );
    let diagnostic = parse_query_diagnostic(
        "query q() as commit {\n    match { $p: Person }\n    return { $p.name }\n}\n",
    )
    .unwrap_err();
    assert_eq!(diagnostic.code, Q005);
    assert_eq!(
        diagnostic.position,
        Some(Position::at("query q() as commit {", 10))
    );

    assert_eq!(
        parse_branch("branch merge b0 into main as commit"),
        BranchStmt::Write(BranchWrite::Merge {
            source: "b0".to_string(),
            into: Some("main".to_string()),
            as_commit: true,
        })
    );
    assert_eq!(
        parse_branch("branch merge b0 as commit"),
        BranchStmt::Write(BranchWrite::Merge {
            source: "b0".to_string(),
            into: None,
            as_commit: true,
        })
    );
    assert_eq!(
        parse_branch(r#"branch merge "as" into commit"#),
        merge("as", Some("commit"))
    );
    for input in [
        "branch merge as commit",
        "branch merge b0 as commitx",
        "branch merge b0 ascommit",
        "branch merge b0 as",
        "branch create b0 as commit",
        "query q() ascommit {\n    insert Person { name: \"a\" }\n}\n",
    ] {
        assert!(parse_query(input).is_err(), "{input}");
    }
}

#[test]
fn as_unattached_branch_marks_a_mutation_declaration_with_an_optional_base() {
    let root = parse_query(
        "query add($n: String) as unattached branch {\n    insert Person { name: $n }\n}\n",
    )
    .unwrap();
    assert_eq!(
        root.single_decl().write_mode,
        MutationWriteMode::Unattached { base: None }
    );
    assert_eq!(root.single_decl().mutations.len(), 1);

    let literal = parse_query(
        "query add($n: String) as unattached branch on \"01ARZ3NDEKTSV4RRFFQ69G5FAV\" {\n    insert Person { name: $n }\n}\n",
    )
    .unwrap();
    assert_eq!(
        literal.single_decl().write_mode,
        MutationWriteMode::Unattached {
            base: Some(UnattachedBase::Literal(
                "01ARZ3NDEKTSV4RRFFQ69G5FAV".to_string()
            )),
        }
    );

    let param = parse_query(
        "query add($n: String, $base: String) @description(\"adds\") as unattached branch on $base {\n    insert Person { name: $n }\n}\n",
    )
    .unwrap();
    assert_eq!(
        param.single_decl().write_mode,
        MutationWriteMode::Unattached {
            base: Some(UnattachedBase::Param("base".to_string())),
        }
    );

    let read_only =
        "query q() as unattached branch {\n    match { $p: Person }\n    return { $p.name }\n}\n";
    let err = parse_query(read_only).unwrap_err();
    assert!(
        err.to_string()
            .contains("`as unattached branch` applies to a mutation; query `q` is read-only"),
        "{err}"
    );
    let diagnostic = parse_query_diagnostic(read_only).unwrap_err();
    assert_eq!(diagnostic.code, Q005);
    assert_eq!(
        diagnostic.position,
        Some(Position::at("query q() as unattached branch {", 10))
    );

    for operand in ["\"\"", "\" 01ARZ\"", "\"01ARZ \"", "\"01\\tARZ\""] {
        let input = format!(
            "query add($n: String) as unattached branch on {operand} {{\n    insert Person {{ name: $n }}\n}}\n"
        );
        let diagnostic = parse_query_diagnostic(&input).unwrap_err();
        assert_eq!(diagnostic.code, Q004, "{input}");
        assert!(
            diagnostic.message.contains("is not a commit id"),
            "{input}: {}",
            diagnostic.message
        );
    }

    for input in [
        "branch merge b0 as unattached branch",
        "branch merge b0 into main as unattached branch",
        "query q() as unattached {\n    insert Person { name: \"a\" }\n}\n",
        "query q() as unattachedbranch {\n    insert Person { name: \"a\" }\n}\n",
        "query q() as unattached branch on {\n    insert Person { name: \"a\" }\n}\n",
        "query q() as unattached branch on b0 {\n    insert Person { name: \"a\" }\n}\n",
        "query q() as unattached branch onx \"01ARZ\" {\n    insert Person { name: \"a\" }\n}\n",
        "query q() as commit as unattached branch {\n    insert Person { name: \"a\" }\n}\n",
    ] {
        assert!(parse_query(input).is_err(), "{input}");
    }
}

#[test]
fn commit_statements_name_one_graph_commit_id() {
    let id = "hb1.01ARZ3NDEKTSV4RRFFQ69G5FAV.3.01ARZ3NDEKTSV4RRFFQ69G5FAW";
    let publish = parse_commit(&format!("commit publish \"{id}\""));
    assert_eq!(
        publish,
        CommitWrite::Publish {
            graph_commit_id: id.to_string()
        }
    );
    assert_eq!(publish.statement_name(), "commit publish");
    assert_eq!(publish.graph_commit_id(), id);
    let dropped = parse_commit(&format!("commit drop \"{id}\";"));
    assert_eq!(
        dropped,
        CommitWrite::Drop {
            graph_commit_id: id.to_string()
        }
    );
    assert_eq!(dropped.statement_name(), "commit drop");
    assert_eq!(
        parse_commit(&format!("  commit\n  publish \"{id}\" // later\n")),
        publish
    );
    for input in [
        "commit publish",
        "commit publish hb1.x",
        "commit publish \"\"",
        "commit publish \" id\"",
        "commit publishx \"id\"",
        "commit list",
        "commitpublish \"id\"",
        &format!("commit publish \"{id}\"\nbranch list"),
        &format!("query q() {{\n    insert Person {{ name: \"a\" }}\n}}\ncommit publish \"{id}\""),
    ] {
        assert!(parse_query(input).is_err(), "{input}");
    }
    let err = parse_query(&format!("commit publish \"{id}\"\nbranch list")).unwrap_err();
    assert!(
        err.to_string()
            .contains("a commit statement stands alone in its file"),
        "{err}"
    );
    assert_eq!(
        parse_query(&format!("commit drop \"{id}\""))
            .unwrap()
            .into_declarations()
            .unwrap_err(),
        "`commit drop` is a commit statement, not a query declaration"
    );
    assert_eq!(parse_branch("branch create commit"), create("commit", None));
}

#[test]
fn branch_statements_parse_with_and_without_their_defaults() {
    let created = parse_branch("branch create b0");
    assert_eq!(created, create("b0", None));
    assert!(created.is_write());
    assert_eq!(created.statement_name(), "branch create");
    assert_eq!(
        parse_branch("branch create b0 from main"),
        create("b0", Some("main"))
    );
    let deleted = parse_branch("branch delete b0");
    assert_eq!(deleted, delete("b0"));
    assert!(deleted.is_write());
    assert_eq!(deleted.statement_name(), "branch delete");
    let merged = parse_branch("branch merge b0");
    assert_eq!(merged, merge("b0", None));
    assert!(merged.is_write());
    assert_eq!(merged.statement_name(), "branch merge");
    assert_eq!(
        parse_branch("branch merge b0 into main"),
        merge("b0", Some("main"))
    );
    let listed = parse_branch("branch list");
    assert_eq!(listed, BranchStmt::List);
    assert!(!listed.is_write());
    assert_eq!(listed.statement_name(), "branch list");
    assert_eq!(
        parse_branch("  branch\n  list // trailing comment\n"),
        BranchStmt::List
    );
}

#[test]
fn branch_control_reads_parse_as_reads() {
    let read = |stmt: BranchStmt| match stmt {
        BranchStmt::Read(read) => read,
        other => panic!("expected a branch control read, got {other:?}"),
    };
    let names = |source: &str, into: Option<&str>| (source.to_string(), into.map(str::to_string));

    let diff = parse_branch("branch diff feature");
    assert!(!diff.is_write());
    assert_eq!(diff.statement_name(), "branch diff");
    assert_eq!(
        read(diff),
        BranchRead::Diff {
            sides: BranchDiffSides::Branch {
                source: "feature".to_string(),
                into: None,
            },
            page: DiffPageClause::default(),
        }
    );
    assert_eq!(
        read(parse_branch(
            r#"branch diff feature into main after page "tok" limit 50"#
        )),
        BranchRead::Diff {
            sides: BranchDiffSides::Branch {
                source: "feature".to_string(),
                into: Some("main".to_string()),
            },
            page: DiffPageClause {
                after_page: Some("tok".to_string()),
                limit: Some(50),
            },
        }
    );
    // A commit id is quoted: it is not an identifier.
    assert_eq!(
        read(parse_branch(
            r#"branch diff "hb1.01ARZ3NDEKTSV4RRFFQ69G5FAV.0.01ARZ3NDEKTSV4RRFFQ69G5FAV" to main limit 1"#
        )),
        BranchRead::Diff {
            sides: BranchDiffSides::Between {
                from: "hb1.01ARZ3NDEKTSV4RRFFQ69G5FAV.0.01ARZ3NDEKTSV4RRFFQ69G5FAV".to_string(),
                to: "main".to_string(),
            },
            page: DiffPageClause {
                after_page: None,
                limit: Some(1),
            },
        }
    );

    let base = parse_branch("branch merge-base feature into main");
    assert!(!base.is_write());
    assert_eq!(base.statement_name(), "branch merge-base");
    let (source, into) = names("feature", Some("main"));
    assert_eq!(read(base), BranchRead::MergeBase { source, into });

    let dry = parse_branch("branch merge feature dry run");
    assert!(!dry.is_write());
    assert_eq!(dry.statement_name(), "branch merge dry run");
    let (source, into) = names("feature", None);
    assert_eq!(read(dry), BranchRead::MergeDryRun { source, into });
    let (source, into) = names("feature", Some("main"));
    assert_eq!(
        read(parse_branch("branch merge feature into main dry run")),
        BranchRead::MergeDryRun { source, into }
    );

    // `dry run` is the clause, never a branch named `dry`; quoted, it is one.
    assert_eq!(parse_branch(r#"branch merge "dry""#), merge("dry", None));
    assert!(parse_query("branch merge dry run").is_err());
    for input in [
        "branch merge feature dry run as commit",
        "branch merge feature as commit dry run",
        "branch merge-base feature dry run",
        "branch diff feature to",
        "branch diff feature into main to other",
        "branch diff feature limit 0",
        "branch diff feature limit 5 after page \"tok\"",
        "branch diffx feature",
        "branch merge-basefeature",
    ] {
        assert!(parse_query(input).is_err(), "{input}");
    }
}

#[test]
fn branch_names_outside_the_identifier_alphabet_are_quoted() {
    assert_eq!(
        parse_branch(r#"branch create "review/add-benchmark""#),
        create("review/add-benchmark", None)
    );
    assert_eq!(
        parse_branch(r#"branch merge "release.1.2" into "Main""#),
        merge("release.1.2", Some("Main"))
    );
    assert_eq!(parse_branch(r#"branch delete "a\"b""#), delete("a\"b"));
    assert_eq!(parse_branch(r#"branch create "b 0""#), create("b 0", None));
    assert!(parse_query("branch create B0").is_err());
    assert!(parse_query("branch create 0b").is_err());
    assert!(parse_query("branch create review/add-benchmark").is_err());
    assert_eq!(parse_branch("branch create list"), create("list", None));
    assert_eq!(parse_branch("branch delete from"), delete("from"));
    assert_eq!(parse_branch("branch merge into"), merge("into", None));
    assert_eq!(
        parse_branch(r#"branch create "from" from main"#),
        create("from", Some("main"))
    );
    assert!(parse_query("branch create from main").is_err());
    assert!(parse_query("branch create b0 from").is_err());
}

#[test]
fn branch_create_from_commit_names_a_graph_commit() {
    let id = "hb1.01ARZ3NDEKTSV4RRFFQ69G5FAV.3.01ARZ3NDEKTSV4RRFFQ69G5FAW";
    assert_eq!(
        parse_branch(&format!(r#"branch create fix from commit "{id}""#)),
        create_at("fix", id)
    );
    assert_eq!(
        parse_branch(r#"branch create "fix/import" from commit "01ARZ3NDEKTSV4RRFFQ69G5FAV""#),
        create_at("fix/import", "01ARZ3NDEKTSV4RRFFQ69G5FAV")
    );
    // A bare `commit` with no quoted id after it is a branch called `commit`.
    assert_eq!(
        parse_branch("branch create b0 from commit"),
        create("b0", Some("commit"))
    );
    assert_eq!(
        parse_branch(r#"branch create b0 from "commit""#),
        create("b0", Some("commit"))
    );
    // The id is quoted; an unquoted word after `from commit` is refused.
    assert!(parse_query("branch create b0 from commit main").is_err());
    assert!(parse_query(r#"branch create b0 from commit """#).is_err());
    assert!(parse_query(r#"branch create b0 from commit " x""#).is_err());
    assert!(parse_query("branch merge b0 into").is_err());
    assert!(parse_query("branch list all").is_err());
}

#[test]
fn branch_keywords_end_at_a_word_boundary() {
    assert!(parse_query("branch create b0").is_ok());
    for input in [
        "branch createb0",
        "branchcreate b0",
        "branch merge b0 intomain",
        "branch listing",
        "branch_list",
        "branch",
    ] {
        assert!(parse_query(input).is_err(), "{input}");
    }
}

#[test]
fn branch_name_refusals_keep_the_spelled_and_acted_on_name_identical() {
    let err = parse_query(r#"branch create """#).unwrap_err();
    assert!(err.to_string().contains("cannot be empty"), "{err}");
    let err = parse_query(r#"branch create " ""#).unwrap_err();
    assert!(
        err.to_string().contains("leading or trailing whitespace"),
        "{err}"
    );
    let err = parse_query(r#"branch merge b0 into "main ""#).unwrap_err();
    assert!(
        err.to_string().contains("leading or trailing whitespace"),
        "{err}"
    );
    let err = parse_query(r#"branch create "b\n0""#).unwrap_err();
    assert!(err.to_string().contains("control character"), "{err}");
}

#[test]
fn branch_statement_never_shares_a_file_with_a_declaration() {
    let decl = "query q() {\n    match { $p: Person }\n    return { $p.name }\n}\n";
    assert!(parse_query(decl).is_ok());
    let err = parse_query(&format!("branch create b0\n{decl}")).unwrap_err();
    assert!(
        err.to_string()
            .contains("a branch statement stands alone in its file"),
        "{err}"
    );
    let err = parse_query("branch create b0\nbranch create b1\n").unwrap_err();
    assert!(
        err.to_string()
            .contains("a branch statement stands alone in its file"),
        "{err}"
    );
    assert!(parse_query(&format!("{decl}branch create b0\n")).is_err());
    assert!(
        parse_query("query m() {\n    insert Person { name: \"a\" }\n    branch create b0\n}\n")
            .is_err()
    );
    let err = parse_query("mutation { insert Person { name: \"a\" } }").unwrap_err();
    assert!(err.to_string().contains("expected query_file"), "{err}");
}

fn parse_explained(input: &str) -> QueryDecl {
    match parse_query(input).unwrap().body {
        FileBody::Explain(decl) => decl,
        other => panic!("expected an explain statement, got {other:?}"),
    }
}

#[test]
fn explain_statement_wraps_one_declaration() {
    let decl = parse_explained(
        "explain query q($n: String) {\n    match { $p: Person { name: $n } }\n    return { $p.name }\n}\n",
    );
    assert_eq!(decl.name, "q");
    assert_eq!(decl.params.len(), 1);
    assert_eq!(decl.return_clause.len(), 1);
    let decl =
        parse_explained("  explain\n  query m() { insert Person { name: \"a\" } } // trailing\n");
    assert_eq!(decl.mutations.len(), 1);
}

#[test]
fn explain_statement_never_shares_a_file_with_a_declaration() {
    let decl = "query q() {\n    match { $p: Person }\n    return { $p.name }\n}\n";
    let err = parse_query(&format!("explain {decl}{decl}")).unwrap_err();
    assert!(
        err.to_string()
            .contains("an `explain` statement stands alone in its file"),
        "{err}"
    );
    let err = parse_query(&format!("explain {decl}explain {decl}")).unwrap_err();
    assert!(
        err.to_string()
            .contains("an `explain` statement stands alone in its file"),
        "{err}"
    );
    for input in [
        format!("{decl}explain {decl}"),
        format!("explain {decl}branch list\n"),
        format!("branch list\nexplain {decl}"),
    ] {
        let error = parse_query(&input).unwrap_err();
        assert!(
            error.diagnostic().is_some_and(|diagnostic| {
                diagnostic.kind == crate::query::diagnostic::QueryDiagnosticKind::Parse
            }),
            "{input}: {error}"
        );
    }
}

#[test]
fn explain_load_statement_wraps_the_bare_load_statement() {
    const LOAD: &str = "load csv \"s3://b/k.csv\" into edge:Knows mode overwrite header";
    let bare = parse_load(LOAD);
    let file = parse_query(&format!("explain {LOAD}")).unwrap();
    let FileBody::ExplainLoad(stmt) = &file.body else {
        panic!("expected an explain load statement, got {:?}", file.body);
    };
    assert_eq!(*stmt, bare);
    assert!(!file.body.is_explain());
    assert_eq!(
        file.body.clone().into_read_declarations().unwrap_err(),
        "`explain load csv` is answered as a load plan by the read doors, not as a query declaration"
    );
    assert_eq!(
        file.body.into_declarations().unwrap_err(),
        "`explain` is a statement, not a query declaration"
    );
}

#[test]
fn explain_load_statement_meets_the_load_and_explain_refusals() {
    let decl = "query q() {\n    match { $p: Person }\n    return { $p.name }\n}\n";
    let cases = [
        (
            "explain load csv \"s3://b/k.csv\" into edge:Knows header\n".to_string(),
            "names its mode",
        ),
        (
            format!("explain load csv \"s3://b/k.csv\" into edge:Knows mode overwrite header\n{decl}"),
            "an `explain` statement stands alone in its file",
        ),
        (
            "explain load csv \"s3://b/k.csv\" into edge:Knows mode overwrite header\nbranch list\n".to_string(),
            "an `explain` statement stands alone in its file",
        ),
    ];
    for (input, expected) in cases {
        let error = parse_query(&input).unwrap_err().to_string();
        assert!(
            error.contains(expected),
            "{input}: expected {expected:?} in {error:?}"
        );
    }
}

#[test]
fn explain_keyword_ends_at_a_word_boundary_and_needs_a_declaration() {
    let decl = "query q() {\n    match { $p: Person }\n    return { $p.name }\n}\n";
    for input in [
        "explainquery q() { match { $p: Person } return { $p.name } }".to_string(),
        format!("explain_ {decl}"),
        "explain".to_string(),
        "explain branch list".to_string(),
        format!("explain explain {decl}"),
    ] {
        let error = parse_query(&input).unwrap_err();
        assert!(
            error.diagnostic().is_some_and(|diagnostic| {
                diagnostic.kind == crate::query::diagnostic::QueryDiagnosticKind::Parse
            }),
            "{input}: {error}"
        );
    }
}

#[test]
fn explain_stays_an_identifier_inside_bodies() {
    let input = r#"
query explain($e: String) {
match {
    $p: Person { explain: $e }
}
return { $p.explain as explain }
}
"#;
    let qf = parse_query(input).unwrap();
    assert_eq!(qf.single_decl().name, "explain");
}

#[test]
fn branch_keywords_stay_identifiers_inside_bodies() {
    let input = r#"
query q($b: String) {
match {
    $p: Person { branch: $b }
    $p merge $q
    $q.list = "x"
}
return { $p.branch, $q.into as create }
}
"#;
    let qf = parse_query(input).unwrap();
    assert_eq!(qf.single_decl().name, "q");
    let insert =
        parse_query("query m() {\n    insert Knows { from: \"a\", to: \"b\" }\n}\n").unwrap();
    assert_eq!(insert.single_decl().mutations.len(), 1);
}

fn set(id: SettingId, value: SettingValue) -> SettingStmt {
    SettingStmt::Set { id, value }
}

fn ident(text: &str) -> SettingValue {
    SettingValue::Ident(text.to_string())
}

#[test]
fn settings_prefix_parses_before_every_body() {
    let decl = "query q() {\n    match { $p: Person }\n    return { $p.name }\n}\n";
    let file = parse_query(&format!(
        "set merge_lineage = off;\nreset merge_lineage;\nset ann_nprobes = 0;\nreset all;\n{decl}"
    ))
    .unwrap();
    assert_eq!(
        file.settings,
        vec![
            set(SettingId::MergeLineage, ident("off")),
            SettingStmt::Reset {
                id: Some(SettingId::MergeLineage)
            },
            set(SettingId::AnnNprobes, SettingValue::Integer(0)),
            SettingStmt::Reset { id: None },
        ]
    );
    assert_eq!(file.single_decl().name, "q");

    let merge = parse_query("set merge_lineage = off;\nbranch merge b0 into main;\n").unwrap();
    assert_eq!(
        merge.settings,
        vec![set(SettingId::MergeLineage, ident("off"))]
    );
    assert!(
        matches!(merge.body, FileBody::Branch(ref stmt) if *stmt == merge_stmt("b0", Some("main")))
    );
    assert!(matches!(
        parse_query("branch list").unwrap().body,
        FileBody::Branch(BranchStmt::List)
    ));

    let only_settings = parse_query("set merge_lineage = on;").unwrap();
    assert_eq!(only_settings.settings.len(), 1);
    assert!(matches!(only_settings.body, FileBody::Queries(ref queries) if queries.is_empty()));
    let empty = parse_query("").unwrap();
    assert!(empty.settings.is_empty());
    assert!(matches!(empty.body, FileBody::Queries(ref queries) if queries.is_empty()));

    let quoted = parse_query("set merge_lineage = \"off\";\nshow all;").unwrap();
    assert_eq!(
        quoted.settings,
        vec![set(
            SettingId::MergeLineage,
            SettingValue::Str("off".to_string())
        )]
    );
    assert!(matches!(quoted.body, FileBody::Show(None)));
    assert!(matches!(
        parse_query("show merge_lineage;").unwrap().body,
        FileBody::Show(Some(SettingId::MergeLineage))
    ));
    assert!(matches!(
        parse_query("  set\n  stage_write_concurrency = 3 ; // width\n show all ;")
            .unwrap()
            .body,
        FileBody::Show(None)
    ));
}

fn merge_stmt(source: &str, into: Option<&str>) -> BranchStmt {
    merge(source, into)
}

#[test]
fn empty_kind_separates_a_settings_only_file_from_no_statement() {
    use crate::query::ast::EmptyFile;

    assert_eq!(
        parse_query("").unwrap().empty_kind(),
        Some(EmptyFile::NoStatement)
    );
    assert_eq!(
        parse_query("set merge_lineage = on;").unwrap().empty_kind(),
        Some(EmptyFile::SettingsOnly)
    );
    assert_eq!(
        parse_query("set merge_lineage = on;\nshow all;")
            .unwrap()
            .empty_kind(),
        None
    );
    assert_eq!(
        parse_query("query q() {\n    match { $p: Person }\n    return { $p.name }\n}\n")
            .unwrap()
            .empty_kind(),
        None
    );
}

#[test]
fn settings_statements_are_checked_against_the_definition() {
    for (input, needle) in [
        (
            "set merge_lineage = v3;",
            "unknown value `v3` for setting `merge_lineage`; expected one of off, on, verify",
        ),
        ("set traversal = v2;", "unknown setting `traversal`"),
        ("reset traversal;", "unknown setting `traversal`"),
        ("show traversal;", "unknown setting `traversal`"),
        (
            "set ann_nprobes = \"many\";",
            "takes an integer of at least 0, got a string `many`",
        ),
        (
            "set stage_write_concurrency = 0;",
            "takes an integer in 1..=64, got 0",
        ),
        (
            "set stage_write_concurrency = 99999999999999999999;",
            "takes an integer in 1..=64, got 99999999999999999999",
        ),
        (
            "set merge_lineage = 5;",
            "unknown value `5` for setting `merge_lineage`",
        ),
        (
            "set search.nprobes = 5;",
            "unknown setting `search.nprobes`",
        ),
    ] {
        let err = parse_query_diagnostic(input).unwrap_err();
        assert!(
            err.message.contains(needle),
            "{input}: {} (the full text is `settings::tests::messages_follow_the_definition`'s)",
            err.message
        );
        assert!(err.position.is_some(), "{input} carries a position");
    }
    let rendered = parse_query("set merge_lineage = v3;")
        .unwrap_err()
        .to_string();
    assert!(
        rendered.starts_with("parse error: unknown value `v3` for setting `merge_lineage`"),
        "{rendered}"
    );
}

#[test]
fn settings_prefix_peek_agrees_with_the_parser() {
    let decl = "query q() {\n    match { $p: Person }\n    return { $p.name }\n}\n";
    for (input, expected) in [
        (format!("set merge_lineage = off;\n{decl}"), true),
        (
            format!("  \t\r\n// pinned\n/* block\n */ reset all;\n{decl}"),
            true,
        ),
        (format!("/* set merge_lineage = off; */\n{decl}"), false),
        (format!("// set merge_lineage = off;\n{decl}"), false),
        (decl.to_string(), false),
        ("show all;".to_string(), false),
        ("setmerge_lineage = off;".to_string(), false),
        ("reset_all;".to_string(), false),
        (
            "/* never closed set merge_lineage = off;".to_string(),
            false,
        ),
        (String::new(), false),
    ] {
        assert_eq!(has_settings_prefix(&input), expected, "{input:?}");
        if expected {
            assert!(
                !parse_query(&input).unwrap().settings.is_empty(),
                "{input:?}"
            );
        } else if let Ok(file) = parse_query(&input) {
            assert!(file.settings.is_empty(), "{input:?}");
        }
    }
}

#[test]
fn settings_keywords_end_at_a_word_boundary_and_stand_at_the_head() {
    for input in [
        "setmerge_lineage = off;",
        "set merge_lineage = off",
        "set merge_lineage off;",
        "set search . nprobes = 5;",
        "resetall;",
        "showall;",
        "show all",
        "show all; show all;",
        "branch list; set merge_lineage = off;",
        "query q() {\n    match { $p: Person }\n    return { $p.name }\n}\nset merge_lineage = off;",
    ] {
        assert!(parse_query(input).is_err(), "{input}");
    }
    let err = parse_query("show all;\nbranch list").unwrap_err();
    assert!(
        err.to_string()
            .contains("a show statement stands alone in its file"),
        "{err}"
    );
    let err = parse_query(
        "branch list;\nquery q() {\n    match { $p: Person }\n    return { $p.name }\n}\n",
    )
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("a branch statement stands alone in its file"),
        "{err}"
    );
}

#[test]
fn settings_keywords_stay_identifiers_inside_bodies() {
    let input = r#"
query q($all: String) {
match {
    $p: Person { set: $all }
    $p show $q
    $q.reset = "x"
}
return { $p.set, $q.traversal as all }
}
"#;
    let file = parse_query(input).unwrap();
    assert!(file.settings.is_empty());
    assert_eq!(file.single_decl().name, "q");
    assert_eq!(parse_branch("branch create set"), create("set", None));
    assert_eq!(parse_branch("branch create all"), create("all", None));
}

#[test]
fn test_parse_edge_selectors_issue_659() {
    for (spelling, selector, undirected) in [
        (
            "(knows | likes)",
            EdgeSelector::Alternation(vec!["knows".into(), "likes".into()]),
            false,
        ),
        (
            "<knows | likes>",
            EdgeSelector::Alternation(vec!["knows".into(), "likes".into()]),
            true,
        ),
        ("*", EdgeSelector::Wildcard, false),
        ("<*>", EdgeSelector::Wildcard, true),
        (
            "(knows | \"in\")",
            EdgeSelector::Alternation(vec!["knows".into(), "in".into()]),
            false,
        ),
    ] {
        for bounds in ["", "{1,1}"] {
            let source = format!(
                "query q() {{ match {{ $a $e:{spelling}{bounds} $b }} return {{ $e.@type }} }}"
            );
            let parsed = parse_query(&source).unwrap();
            let Clause::Traversal(traversal) = &parsed.single_decl().match_clause[0] else {
                panic!("expected traversal");
            };
            assert_eq!(traversal.selector, selector, "{source}");
            assert_eq!(traversal.undirected, undirected, "{source}");
            assert_eq!((traversal.min_hops, traversal.max_hops), (1, Some(1)));
            assert_eq!(traversal.edge_binding.as_deref(), Some("e"));
        }
    }
    for selector in [
        "(knows |)",
        "(| knows)",
        "(knows | \"bad name\")",
        "(knows | *)",
    ] {
        let source = format!("query q() {{ match {{ $a {selector} $b }} return {{ $a }} }}");
        assert!(parse_query(&source).is_err(), "{source}");
    }
    let parsed = parse_query("query q() { match { $a (knows) $b } return { $a } }").unwrap();
    assert!(
        parsed
            .single_decl()
            .match_clause
            .iter()
            .all(|clause| !matches!(clause, Clause::Traversal(_)))
    );
}

#[test]
fn query_without_parameter_list_reports_q002_at_the_name_end_with_fix() {
    let err =
        parse_query_diagnostic("query name {\n  match { $p: Person }\n  return { $p.name }\n}")
            .unwrap_err();
    assert_eq!(err.code.as_str(), "Q002");
    assert_eq!(
        err.message,
        "expected `(`: a query declares its parameters even when it has none"
    );
    assert_eq!(err.fix.as_deref(), Some("query name()"));
    let at = err.position.expect("positioned at the name's end");
    assert_eq!((at.line, at.column, at.byte), (1, 11, 10));
    assert!(err.stage.is_none());
    let rendered = parse_query("query name {").unwrap_err().to_string();
    assert_eq!(
        rendered,
        "parse error: expected `(`: a query declares its parameters even when it has none"
    );
    // A well-formed declaration before the broken one leaves the fix's
    // subject the broken one.
    let err =
        parse_query_diagnostic("query a() { match { $p: Person } return { $p.name } }\nquery b {")
            .unwrap_err();
    assert_eq!(err.fix.as_deref(), Some("query b()"));
    assert_eq!(err.position.unwrap().line, 2);
    // The declaration keeps its parameter list when it has one.
    assert!(parse_query("query a() { match { $p: Person } return { $p.name } }").is_ok());
}

#[test]
fn query_diagnostic_suggestion_edits_preserve_source_and_reparse() {
    for source in [
        "query name { match { $p: Person } return { $p.name } }",
        "/* café */\nquery name /* keep */ { match { $p: Person } return { $p.name } }",
        "query name // keep\n{ match { $p: Person } return { $p.name } }",
        "query first() { match { $p: Person } return { $p.name } }\nquery name { match { $p: Person } return { $p.name } }",
        "query name @description(\"hello\") { match { $p: Person } return { $p.name } }",
    ] {
        let diagnostic = parse_query_diagnostic(source).unwrap_err();
        assert_eq!(diagnostic.code, Q002, "{source}");
        let json = serde_json::to_value(&diagnostic).unwrap();
        let suggestion = &json["suggestion"];
        assert_eq!(
            suggestion["applicability"], "machine_applicable",
            "{source}"
        );
        let edits = suggestion["edits"].as_array().unwrap();
        assert_eq!(edits.len(), 1);
        let edit = &edits[0];
        let byte = source.find("query name").unwrap() + "query name".len();
        assert_eq!(edit["start"], byte);
        assert_eq!(edit["end"], byte);
        assert_eq!(edit["replacement"], "()");
        let mut repaired = source.to_string();
        repaired.replace_range(byte..byte, edit["replacement"].as_str().unwrap());
        parse_query_diagnostic(&repaired).unwrap();
    }

    for source in [
        "query name garbage",
        "query café {",
        "query name {",
        "query name { match { $p: Person } return { $p.name } } query second { match { $p: Person } return { $p.name } }",
    ] {
        let json = serde_json::to_value(parse_query_diagnostic(source).unwrap_err()).unwrap();
        assert!(json.get("suggestion").is_none(), "{source}: {json}");
    }
    let source = "queryname { match { $p: Person } return { $p.name } }";
    assert_eq!(parse_query_diagnostic(source).unwrap_err().code, Q001);
    parse_query_diagnostic("query name /* keep */ () { match { $p: Person } return { $p.name } }")
        .unwrap();
}

#[test]
fn handwritten_query_diagnostics_locate_the_refused_token() {
    for (source, token, code) in [
        (
            "/* café */\nquery q() { delete Person where in = 1 }",
            "in =",
            Q005,
        ),
        (
            "query q() { match { $p: Person } return { $p.name as in } }",
            "in }",
            Q005,
        ),
        (
            "query q() { match { $p: Person } return { 9999999999999999999999999999999999999999 as n } }",
            "9999999999999999999999999999999999999999",
            Q005,
        ),
        (
            "query q() { match { $p: Person } return { $p.name } limit 99999999999999999999999 }",
            "99999999999999999999999",
            Q005,
        ),
        (
            r#"query q() { match { $p: Person } return { "bad\x" as n } }"#,
            r#""bad\x""#,
            Q005,
        ),
        (r#"set engine = "bad\x";"#, r#""bad\x""#, Q003),
        (r#"branch create "bad\x""#, r#""bad\x""#, Q004),
        (
            "query q() { match { $p: Person } return { $p.name } order { (nearest($p.embedding, [1.0])) desc } }",
            "desc",
            Q005,
        ),
    ] {
        let diagnostic = parse_query_diagnostic(source).unwrap_err();
        assert_eq!(diagnostic.code, code, "{source}: {diagnostic}");
        assert_eq!(
            diagnostic.position,
            Some(Position::at(source, source.find(token).unwrap())),
            "{source}"
        );
        assert!(diagnostic.stage.is_none());
    }
}

#[test]
fn grammar_mismatch_reports_q001_at_the_deepest_failure() {
    let err = parse_query_diagnostic("mutation { insert Person { name: \"a\" } }").unwrap_err();
    assert_eq!(err.code.as_str(), "Q001");
    assert!(err.message.starts_with("expected "), "{}", err.message);
    assert_eq!(err.position.unwrap().byte, 0);
    assert!(err.fix.is_none());
    // A settings refusal is positioned at the offending token.
    let err = parse_query_diagnostic("set merge_lineage = v3;").unwrap_err();
    assert_eq!(err.code.as_str(), "Q003");
    let at = err.position.unwrap();
    assert_eq!((at.line, at.column), (1, 21));
}

/// Every shape that recurses once per repetition is refused with `Q006`
/// before the grammar runs, on a thread with the default 2 MiB stack the
/// server's workers use; parsed, these sources overflow it.
#[test]
fn deeply_nested_sources_are_refused_before_the_grammar_recurses() {
    std::thread::Builder::new()
        .stack_size(2 << 20)
        .spawn(|| {
            let filter = |expr: String| {
                format!("query q() {{ match {{ $p: Person\n {expr} }} return {{ $p.name }} }}")
            };
            let n = 100_000;
            for source in [
                filter(format!("{}$p.age > 1{}", "(".repeat(n), ")".repeat(n))),
                filter(format!("{}$p.age > 1", "not ".repeat(n))),
                filter(format!(
                    "{}$p.age > 1{}",
                    "not { ".repeat(n),
                    " }".repeat(n)
                )),
                filter(format!("$p.age in {}1{}", "[".repeat(n), "]".repeat(n))),
                filter(vec!["$p.age > 1"; n].join(" or ")),
                filter(vec!["$p.age > 1"; n].join(" and ")),
            ] {
                let diagnostic = parse_query_diagnostic(&source).unwrap_err();
                assert_eq!(diagnostic.code, crate::query::codes::Q006);
                assert!(diagnostic.fix.is_some());
            }
            let within = filter(format!("{}$p.age > 1{}", "(".repeat(48), ")".repeat(48)));
            assert!(parse_query_diagnostic(&within).is_ok());
        })
        .unwrap()
        .join()
        .unwrap();
}

/// A minus signs a literal, never a count and never a projection juxtaposed on
/// one line without a comma; refusals a `.gqt` case cannot pin, since a body
/// that does not parse makes the case invalid.
#[test]
fn a_minus_signs_a_literal_never_a_count() {
    let integer = parse_filter_of("$p.age = -1");
    let (left, op, right) = comparison(&integer);
    assert_eq!(*left, prop("p", "age"));
    assert_eq!(op, CompOp::Eq);
    assert_eq!(*right, int(-1));
    let float = parse_filter_of("$p.score < -0.5");
    let (_, op, right) = comparison(&float);
    assert_eq!(op, CompOp::Lt);
    assert_eq!(*right, Expr::Literal(Literal::Float(-0.5)));
    for source in [
        "query q() { match { $p: Person } return { $p.name, -1 as d } }",
        "query q() { match { $p: Person } return {\n    $p.name\n    -1 as d\n} }",
    ] {
        let qf = parse_query(source).unwrap_or_else(|error| panic!("{source}: {error}"));
        assert_eq!(qf.single_decl().return_clause.len(), 2, "{source}");
    }
    for (source, token, code) in [
        (
            "query q() { match { $p: Person } return { $p.name } limit -1 }",
            "-1",
            Q001,
        ),
        (
            "query q() { match { $p: Person $p knows{-1,2} $f } return { $p.name } }",
            "-1",
            Q001,
        ),
        ("set ann_nprobes = -1;", "-1", Q001),
        (
            "query q($v: Vector(-1)) { match { $p: Person } return { $p.name } }",
            "-1",
            Q001,
        ),
        ("branch diff a to b limit -1", "-1", Q001),
        (
            "query q() { match { $p: Person $p.age = - 1 } return { $p.name } }",
            "- 1",
            Q001,
        ),
        (
            "query q() { match { $p: Person $p.age = -$f.age } return { $p.name } }",
            "-$f",
            Q001,
        ),
        (
            "query q() { match { $p: Person } return { $p.name, $p.age -1 as d } }",
            "-1 as",
            Q005,
        ),
        (
            "query q() { match { $p: Person } return { $p.name, $p.age-1 as d } }",
            "-1 as",
            Q005,
        ),
    ] {
        let diagnostic = parse_query_diagnostic(source).unwrap_err();
        assert_eq!(diagnostic.code, code, "{source}: {diagnostic}");
        assert_eq!(
            diagnostic.position,
            Some(Position::at(source, source.find(token).unwrap())),
            "{source}"
        );
    }
}

#[test]
fn entity_binding_annotations_parse_beside_the_others_in_any_order() {
    let decl = parse_query(
        r#"query q($slug: String, $owner: String?)
@row_node("t.slug", "Task")
@description("d")
@param_node("slug", "Task")
@row_node("owner_task", "Task")
@param_node("owner", "Person")
{
    match { $t: Task { slug: $slug } }
    return { $t.slug, $t.slug as owner_task }
}"#,
    )
    .unwrap();
    let decl = decl.single_decl();
    fn pairs(bindings: &[EntityBinding]) -> Vec<(&str, &str)> {
        bindings
            .iter()
            .map(|b| (b.name.as_str(), b.node_type.as_str()))
            .collect()
    }

    assert_eq!(
        pairs(&decl.param_nodes),
        [("slug", "Task"), ("owner", "Person")]
    );
    assert_eq!(
        pairs(&decl.row_nodes),
        [("t.slug", "Task"), ("owner_task", "Task")]
    );
    assert_eq!(decl.description.as_deref(), Some("d"));
}

#[test]
fn a_declaration_without_entity_bindings_declares_none() {
    let parsed =
        parse_query("query q() @description(\"d\") { match { $t: Task } return { $t.slug } }")
            .unwrap();
    let decl = parsed.single_decl();
    assert!(decl.param_nodes.is_empty() && decl.row_nodes.is_empty());
}

#[test]
fn a_name_is_bound_once_per_entity_binding_annotation() {
    for (annotation, source) in [
        (
            "@param_node",
            "@param_node(\"a\", \"Task\") @param_node(\"a\", \"Task\")",
        ),
        (
            "@param_node",
            "@param_node(\"a\", \"Task\") @param_node(\"a\", \"Person\")",
        ),
        (
            "@row_node",
            "@row_node(\"t.slug\", \"Task\") @row_node(\"t.slug\", \"Task\")",
        ),
    ] {
        let err = parse_query(&format!(
            "query q($a: String) {source} {{ match {{ $t: Task }} return {{ $t.slug }} }}"
        ))
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("more than one") && err.contains(annotation),
            "{source}: {err}"
        );
    }
    // The same name is a parameter and a column in different annotations.
    parse_query(
        "query q($t: String) @param_node(\"t\", \"Task\") @row_node(\"t\", \"Task\") \
         { match { $x: Task } return { $x.slug as t } }",
    )
    .unwrap();
}

#[test]
fn entity_binding_annotations_take_two_quoted_strings() {
    for source in [
        "@param_node(slug, \"Task\")",
        "@param_node(\"slug\")",
        "@param_node(\"slug\", \"Task\", \"x\")",
        "@param_node(\"slug\", Task)",
        "@row_node(\"t.slug\")",
        "@row_node($t, \"Task\")",
    ] {
        assert!(
            parse_query(&format!(
                "query q() {source} {{ match {{ $t: Task }} return {{ $t.slug }} }}"
            ))
            .is_err(),
            "{source} must not parse"
        );
    }
}
