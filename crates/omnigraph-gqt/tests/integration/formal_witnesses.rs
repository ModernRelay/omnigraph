//! The witnesses of the Lean theorems, as GQT cases (the Lean harness RFC).
//!
//! `formal/GQ/Witness.lean` holds, for a theorem, a small graph and the
//! reads that show what the theorem says, as GQ text. This test compiles
//! each read with the compiler, runs it on the engine, the reference
//! interpreter and the Lean specification, requires the three answers to be
//! one, has the Lean side check the witness's claims over them, and writes
//! the witness as `cases/formal_<name>.gqt` with the answers written out.
//! The checked-in case must be the one this test writes: it is a derived
//! file, and `OMNIGRAPH_GQ_BLESS=1` rewrites it.
//!
//! The corpus then runs each case like any other, so the engine keeps
//! returning the answers the theorems are about on every pull request,
//! whether or not a Lean toolchain is at hand. This test needs the oracle
//! (`OMNIGRAPH_FORMAL_ORACLE`) and is skipped without it, or fails where
//! the oracle is required (`OMNIGRAPH_FORMAL_REQUIRE`).

use std::fmt::Write as _;
use std::path::PathBuf;
use std::sync::Arc;

use omnigraph::Session;
use omnigraph::db::Omnigraph;
use omnigraph::loader::LoadMode;
use omnigraph::settings::SessionSettings;
use omnigraph_compiler::ParamMap;
use omnigraph_gqt::formal::{self, Agreement, FormalAnswer, Witness};
use omnigraph_gqt_core::{canonical_json, judge_reference};
use serde_json::Value;

/// One read of a witness: its text, its rows, whether it writes an `order`
/// (a case compares rows in order only for a read that does), and its
/// result columns.
struct Shown {
    source: String,
    rows: Vec<Value>,
    orders: bool,
    shape: Vec<String>,
}

/// Whether the read `name` of `source` writes an `order` clause.
fn writes_an_order(source: &str, name: &str) -> bool {
    use omnigraph_compiler::query::syntax::{Body, DeclBody, parse::parse_source};
    let Ok(file) = parse_source(source) else {
        return false;
    };
    let Body::Decls(decls) = &file.body else {
        return false;
    };
    decls.iter().any(|decl| {
        decl.name == name && matches!(&decl.body, DeclBody::Read(body) if !body.order.is_empty())
    })
}

/// The witness's reads, each answered alike by the engine, the reference
/// and Lean, with the witness's claims checked over Lean's answers.
async fn show(witness: &Witness) -> Result<Vec<Shown>, String> {
    let dir = tempfile::tempdir().map_err(|e| e.to_string())?;
    let db = Omnigraph::init(dir.path().to_str().unwrap(), &witness.schema)
        .await
        .map_err(|e| format!("init failed: {e}"))?;
    let session = Session::from_defaults(Arc::new(db), SessionSettings::default());
    session
        .load_jsonl(&witness.seed.join("\n"), LoadMode::Overwrite)
        .await
        .map_err(|e| format!("load failed: {e}"))?;
    let mut shown = Vec::new();
    for (name, source) in &witness.queries {
        let answers = omnigraph_gqt::answers(&session, source, name, &ParamMap::new()).await?;
        let (reference, ordered) = answers
            .reference
            .clone()
            .map_err(|refusal| format!("`{name}`: the reference refused: {refusal}"))?;
        let Some(FormalAnswer::Rows(rows, lean_ordered)) = answers.formal else {
            return Err(format!(
                "`{name}`: Lean answered no rows: {:?}",
                answers.formal
            ));
        };
        if lean_ordered != ordered {
            return Err(format!(
                "`{name}`: Lean calls the rows ordered = {lean_ordered}, the reference {ordered}"
            ));
        }
        if let Agreement::Disagrees(why) | Agreement::RefusedOtherwise { formal: why, .. } =
            formal::compare(&Ok(rows.clone()), &Ok(reference.clone()), ordered)
        {
            return Err(format!("`{name}`: Lean and the reference disagree: {why}"));
        }
        judge_reference(&Ok(reference), &answers.engine.map(|rows| (rows, ordered)))
            .map_err(|why| format!("`{name}`: {why}"))?;
        let read = omnigraph_compiler::query::check::check_source(&session.catalog(), source)
            .ok()
            .and_then(|checked| checked.into_iter().find(|(n, _)| n == name))
            .and_then(|(_, checked)| checked.ok())
            .ok_or_else(|| format!("`{name}` does not check"))?;
        let omnigraph_compiler::ir::core::CoreDecl::Read(read) = read.core else {
            return Err(format!("`{name}` is a write"));
        };
        shown.push(Shown {
            source: source.clone(),
            rows,
            orders: writes_an_order(source, name),
            shape: read
                .result
                .cols
                .iter()
                .map(|col| format!("{}: {}", col.name, col.ty.display()))
                .collect(),
        });
    }
    let failed =
        omnigraph_gqt::failed_witness_claims(&session, &witness.name, &witness.queries).await?;
    if !failed.is_empty() {
        return Err(format!(
            "the witness no longer shows what it claims: {failed:?}"
        ));
    }
    Ok(shown)
}

/// The witness as a GQT case.
fn case_text(witness: &Witness, shown: &[Shown]) -> String {
    let mut out = String::from("# issue: none\n");
    let _ = writeln!(
        out,
        "# notes: A witness of the Lean theorems {} (formal/GQ/Proof).",
        witness.theorems.join(", ")
    );
    for note in &witness.notes {
        let _ = writeln!(out, "# notes: {note}");
    }
    out.push_str(
        "# notes: Written by the formal_witnesses test from formal/GQ/Witness.lean, with the rows\n\
         # notes: the Lean specification returns: change the witness there, never this file.\n\n\
         --- runner\ntimeout_ms: 10000\nenvironments:\n  - target: omnigraph-engine\n    \
         storage: local-filesystem\n\n",
    );
    let _ = writeln!(out, "--- schema\n{}\n", witness.schema);
    let _ = writeln!(out, "--- seed\n{}", witness.seed.join("\n"));
    for read in shown {
        let _ = writeln!(out, "\n--- query\n{}\n", read.source);
        let mut rows: Vec<String> = read.rows.iter().map(canonical_json).collect();
        if read.orders {
            out.push_str("--- expect ordered\n");
        } else {
            rows.sort();
            out.push_str("--- expect unordered\n");
        }
        for row in rows {
            let _ = writeln!(out, "{row}");
        }
        let _ = writeln!(out, "\n--- expect shape\n{}", read.shape.join("\n"));
    }
    out
}

fn case_path(witness: &Witness) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("cases")
        .join(format!("formal_{}.gqt", witness.name))
}

/// Every witness of the Lean library is answered alike by the engine, the
/// reference interpreter and the Lean specification, shows what it claims,
/// and is the checked-in GQT case of its name; no other `formal_` case
/// exists.
#[test]
fn every_lean_witness_is_a_current_gqt_case() {
    let Some(oracle) = formal::oracle().unwrap() else {
        assert!(
            !formal::required(),
            "{} is set and {} names no oracle",
            formal::REQUIRE_ENV,
            formal::ORACLE_ENV
        );
        eprintln!(
            "skipping: {} names no oracle, so no witness is checked",
            formal::ORACLE_ENV
        );
        return;
    };
    let witnesses = oracle.witnesses().unwrap();
    assert!(!witnesses.is_empty(), "the Lean library defines no witness");
    let bless = std::env::var(omnigraph_gqt::BLESS_ENV).is_ok_and(|v| v == "1");
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut stale = Vec::new();
    for witness in &witnesses {
        let shown = runtime
            .block_on(show(witness))
            .unwrap_or_else(|why| panic!("witness `{}`: {why}", witness.name));
        let text = case_text(witness, &shown);
        let path = case_path(witness);
        if std::fs::read_to_string(&path).ok().as_deref() != Some(&text) {
            if bless {
                std::fs::write(&path, &text).unwrap();
            } else {
                stale.push(path.display().to_string());
            }
        }
    }
    assert!(
        stale.is_empty(),
        "these cases are not what their Lean witnesses emit; rerun with {}=1 and review the \
         diff: {stale:?}",
        omnigraph_gqt::BLESS_ENV
    );
    let expected: Vec<String> = witnesses
        .iter()
        .map(|w| format!("formal_{}.gqt", w.name))
        .collect();
    let cases = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("cases");
    for entry in std::fs::read_dir(cases).unwrap() {
        let name = entry.unwrap().file_name().to_string_lossy().to_string();
        assert!(
            !name.starts_with("formal_") || expected.contains(&name),
            "`{name}` is a case of no Lean witness: delete it, or define its witness"
        );
    }
}
