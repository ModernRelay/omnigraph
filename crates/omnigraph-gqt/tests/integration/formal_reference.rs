//! The Lean specification against the reference interpreter on core terms
//! the engine does not run yet (the Lean harness RFC): the recursion `Fix`,
//! which this release's checker refuses (`T86`) and stage Rec adds.
//!
//! The engine-versus-reference law (`law_engine_reference.rs`) compares the
//! three on every read the engine runs. A term outside it has two readers
//! only, so this file compares those two, on the reference's own recursion
//! fixture: a `Fix` assembled from two checked reads, the base arm and the
//! step with its scan replaced by the recursive relation, as
//! `omnigraph-reference`'s tests assemble it. Skipped without an oracle
//! (`OMNIGRAPH_FORMAL_ORACLE`), and a failure where one is required.

use std::collections::HashMap;
use std::sync::Arc;

use omnigraph_compiler::catalog::{Catalog, build_catalog};
use omnigraph_compiler::ir::core::{CoreDecl, CoreRead, Term};
use omnigraph_compiler::query::check::check_source;
use omnigraph_compiler::query::value::Literal;
use omnigraph_compiler::schema::parser::parse_schema;
use omnigraph_gqt::formal::{self, Agreement, FormalAnswer};
use omnigraph_gqt_core::ReferenceRefusal;
use omnigraph_reference::{Graph, Interpreter};

const SCHEMA: &str = "node Person { name: String @key }\nedge Knows: Person -> Person";

/// A chain with a cycle and a branch: ann, bob, cyd and back to ann; cyd
/// also knows dee, and eve knows no one.
const DATA: &str = r#"{"type":"Person","data":{"name":"ann"}}
{"type":"Person","data":{"name":"bob"}}
{"type":"Person","data":{"name":"cyd"}}
{"type":"Person","data":{"name":"dee"}}
{"type":"Person","data":{"name":"eve"}}
{"edge":"Knows","id":"k1","from":"ann","to":"bob","data":{}}
{"edge":"Knows","id":"k2","from":"bob","to":"cyd","data":{}}
{"edge":"Knows","id":"k3","from":"cyd","to":"ann","data":{}}
{"edge":"Knows","id":"k4","from":"cyd","to":"dee","data":{}}"#;

fn reads(catalog: &Catalog, source: &str) -> Vec<CoreRead> {
    check_source(catalog, source)
        .unwrap()
        .into_iter()
        .map(|(name, checked)| match checked.unwrap().core {
            CoreDecl::Read(read) => *read,
            CoreDecl::Write(_) => panic!("`{name}` is a write"),
        })
        .collect()
}

/// The scan of `var` in `term` replaced by the recursive relation `name`.
fn scan_to_rec_ref(term: &mut Term, var: &str, name: &str) {
    if matches!(term, Term::Scan { var: v, .. } if v == var) {
        *term = Term::RecRef {
            name: name.into(),
            ty: Default::default(),
        };
        return;
    }
    match term {
        Term::Expand { input, .. }
        | Term::Filter { input, .. }
        | Term::Project { input, .. }
        | Term::Group { input, .. }
        | Term::Order { input, .. }
        | Term::Cut { input, .. } => scan_to_rec_ref(Arc::make_mut(input), var, name),
        Term::Correlate { outer, inner, .. } => {
            scan_to_rec_ref(Arc::make_mut(outer), var, name);
            scan_to_rec_ref(Arc::make_mut(inner), var, name);
        }
        _ => {}
    }
}

/// The output column `from` of `term`'s top projection renamed `to`:
/// whether there was one.
fn renamed_output(term: &mut Term, from: &str, to: &str) -> bool {
    match term {
        Term::Project { items, .. } => match items.iter_mut().find(|(n, _)| n == from) {
            Some((name, _)) => {
                *name = to.to_string();
                true
            }
            None => false,
        },
        Term::Order { input, .. } | Term::Cut { input, .. } => {
            renamed_output(Arc::make_mut(input), from, to)
        }
        _ => false,
    }
}

/// Everyone `$from` reaches through `knows`, as a least fixpoint: the base
/// arm unioned with one more hop from the recursive relation.
fn reachable(catalog: &Catalog) -> CoreRead {
    let mut terms = reads(
        catalog,
        "query base($from: String) { match { $p: Person, $p knows $q, $p.name = $from } \
         return { $q } }
query step() { match { $q: Person, $q knows $r } return { $r as $next } }",
    )
    .into_iter();
    let base = terms.next().unwrap();
    let mut step = terms.next().unwrap().term;
    // The step names its column `next`, since a return alias never names a
    // bound variable (`T68`); the recursion reads it as `q`.
    assert!(renamed_output(&mut step, "next", "q"));
    scan_to_rec_ref(&mut step, "q", "reachable");
    let mut read = base.clone();
    read.term = Term::Fix {
        name: "reachable".into(),
        body: Arc::new(Term::Union {
            left: Arc::new(base.term),
            right: Arc::new(step),
        }),
        rounds: None,
        lattice: Vec::new(),
    };
    read
}

#[test]
fn lean_equals_the_reference_on_a_recursion_through_a_cycle() {
    let Some(oracle) = formal::oracle().unwrap() else {
        assert!(
            !formal::required(),
            "{} is set and {} names no oracle",
            formal::REQUIRE_ENV,
            formal::ORACLE_ENV
        );
        eprintln!("skipping: {} names no oracle", formal::ORACLE_ENV);
        return;
    };
    let catalog = build_catalog(&parse_schema(SCHEMA).unwrap()).unwrap();
    let graph = Graph::from_export(&catalog, DATA).unwrap();
    let read = reachable(&catalog);
    for (from, reached) in [("ann", 4), ("dee", 0), ("eve", 0)] {
        let params = HashMap::from([("from".to_string(), Literal::String(from.into()))]);
        let reference = Interpreter::new(&catalog, &graph, &params)
            .run(&read)
            .map(|(rows, _)| rows)
            .map_err(|refusal| ReferenceRefusal::Unsupported(refusal.to_string()));
        assert_eq!(reference.as_ref().map(Vec::len), Ok(reached), "from {from}");
        let lean = match oracle.answer(&catalog, &graph, &read, &params).unwrap() {
            FormalAnswer::Rows(rows, _) => Ok(rows),
            FormalAnswer::Refused(refusal) => Err(refusal),
            FormalAnswer::Unsupported(what) => {
                panic!("Lean does not evaluate the recursion: {what}")
            }
        };
        assert_eq!(
            formal::compare(&lean, &reference, false),
            Agreement::Agrees,
            "from {from}: lean {lean:?}, reference {reference:?}"
        );
    }
}

/// `Call` binds its arguments in the caller's scope and evaluates the
/// declared read's closed body: Lean and the reference agree on a read that
/// calls a helper with a literal and with its own parameter.
#[test]
fn lean_equals_the_reference_on_a_call_of_a_declared_read() {
    let Some(oracle) = formal::oracle().unwrap() else {
        assert!(
            !formal::required(),
            "{} is set and {} names no oracle",
            formal::REQUIRE_ENV,
            formal::ORACLE_ENV
        );
        eprintln!("skipping: {} names no oracle", formal::ORACLE_ENV);
        return;
    };
    let catalog = build_catalog(&parse_schema(SCHEMA).unwrap()).unwrap();
    let graph = Graph::from_export(&catalog, DATA).unwrap();
    let source = "query friends($n: String) { match { $p: Person, $p knows $q, $p.name = $n } \
                  return { $q } }
query of_ann() { match { from friends(\"ann\") } return { $q.name as $friend } }
query of($who: String) { match { from friends($who) } return { $q.name as $friend } }";
    let reads = reads(&catalog, source);
    for (name, who, friends) in [
        ("of_ann", None, 1),
        ("of", Some("cyd"), 2),
        ("of", Some("eve"), 0),
    ] {
        let read = reads.iter().find(|read| read.name == name).unwrap();
        let params: HashMap<String, Literal> = who
            .map(|who| ("who".to_string(), Literal::String(who.into())))
            .into_iter()
            .collect();
        let reference = Interpreter::new(&catalog, &graph, &params)
            .run(read)
            .map(|(rows, _)| rows)
            .map_err(|refusal| ReferenceRefusal::Unsupported(refusal.to_string()));
        assert_eq!(
            reference.as_ref().map(Vec::len),
            Ok(friends),
            "{name} {who:?}"
        );
        let lean = match oracle.answer(&catalog, &graph, read, &params).unwrap() {
            FormalAnswer::Rows(rows, _) => Ok(rows),
            FormalAnswer::Refused(refusal) => Err(refusal),
            FormalAnswer::Unsupported(what) => panic!("Lean does not evaluate the call: {what}"),
        };
        assert_eq!(
            formal::compare(&lean, &reference, false),
            Agreement::Agrees,
            "{name} {who:?}: lean {lean:?}, reference {reference:?}"
        );
    }
}
