//! Law 1c, the binding law: every reader of a read's arguments accepts and
//! refuses what the binding rule does (invariant 9: binding validates every
//! declared parameter, an unused one included).
//!
//! The rule is stated once, as a table, in the Lean specification
//! (`formal/GQ/Spec/Bind.lean`). The generator
//! (`omnigraph_compiler::arbitrary::args`) crosses every declaration (each
//! scalar kind, a list of each, a vector; nullable and not; with a default)
//! with every case: each shape of written value as the argument (a String
//! for an integer, a list for a scalar, a scalar for a list, a vector of
//! another length, null, a misspelled date, …), no argument, an argument no
//! declaration names, and the reserved clock name. A case about the
//! declaration's own argument runs under every use a read can make of the
//! parameter: unused, compared with a stored property, and returned, where
//! each row holds the bound value itself.
//!
//! The law: the engine, the reference interpreter and the Lean
//! specification each accept the arguments exactly where the table does,
//! and where they accept, each binds the value the table binds: its rows
//! are the Lean specification's, an integer and a float of one value kept
//! apart. A refusal is a judgment like any other. A reader that accepts
//! what the table refuses, or the reverse, disagrees, and so does one that
//! gives no verdict. Without an oracle no reader holds the table's value,
//! so the engine's rows and the reference's are compared with each other.
//!
//! Two files beside this one hold what the law reads:
//!
//! * `law_binding/accepted.tsv`: the table over the generator's shapes, one
//!   line per declaration. It is derived: with a Lean oracle
//!   (`OMNIGRAPH_FORMAL_ORACLE`) the law asks the rule for every verdict and
//!   requires the file to hold exactly those (`OMNIGRAPH_GQ_BLESS=1`
//!   rewrites it). Without one, the law reads the file, so the engine and
//!   the reference are held to the table where no Lean toolchain is
//!   installed.
//! * `law_binding/known.tsv`: the disagreements that are known and open,
//!   each cell named. The law fails on a disagreement the file does not
//!   name, and on a named one that no longer occurs. Nothing writes a new
//!   line to it: `OMNIGRAPH_GQ_BLESS=1` with an oracle only drops the lines
//!   that no longer occur, so a fixed reader takes its lines with it.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;

use omnigraph::Session;
use omnigraph::db::Omnigraph;
use omnigraph::loader::LoadMode;
use omnigraph::settings::SessionSettings;
use omnigraph_compiler::ParamMap;
use omnigraph_compiler::arbitrary::Choices;
use omnigraph_compiler::arbitrary::args::{
    ArgCase, ArgShape, BINDING_SCHEMA, BINDING_SEED, CLOCK_ROW, Declaration, GenBinding, ParamUse,
    UNDECLARED_ROW,
};
use omnigraph_gqt::Answers;
use omnigraph_gqt::formal::{self, BindingVerdict, FormalAnswer};
use omnigraph_gqt_core::{EngineRefusal, ReferenceRefusal};

/// The values drawn inside each shape: the gate draws each shape's first
/// value, which the seed rows hold; the nightly twin draws four, which is
/// every value of every shape.
const DRAWS: u32 = 1;
const NIGHTLY_DRAWS: u32 = 4;

const ACCEPTED: &str = "law_binding/accepted.tsv";
const KNOWN: &str = "law_binding/known.tsv";

/// A file of the law: each line a label and, after the last tab, the names
/// it lists.
type Table = BTreeMap<String, BTreeSet<String>>;

fn data_path(file: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/integration")
        .join(file)
}

/// The file's leading comment and its lines.
fn read_table(file: &str) -> (String, Table) {
    let text = std::fs::read_to_string(data_path(file)).unwrap_or_default();
    let header: String = text
        .lines()
        .take_while(|line| line.starts_with('#'))
        .map(|line| format!("{line}\n"))
        .collect();
    let table = text
        .lines()
        .filter(|line| !line.starts_with('#') && !line.trim().is_empty())
        .map(|line| {
            let (label, names) = line.rsplit_once('\t').unwrap_or((line, ""));
            (
                label.to_string(),
                names.split_whitespace().map(str::to_string).collect(),
            )
        })
        .collect();
    (header, table)
}

/// Writes `rows` under `header`, the labels in `order` first.
fn write_table(file: &str, header: &str, rows: &Table, order: &[String]) {
    let mut text = header.to_string();
    let listed = |label: &String| {
        let names: Vec<&str> = rows[label].iter().map(String::as_str).collect();
        format!("{label}\t{}\n", names.join(" "))
    };
    for label in order.iter().filter(|label| rows.contains_key(*label)) {
        text.push_str(&listed(label));
    }
    for label in rows.keys().filter(|label| !order.contains(label)) {
        text.push_str(&listed(label));
    }
    std::fs::write(data_path(file), text).unwrap();
}

const ACCEPTED_HEADER: &str = "\
# The binding table over the binding law's argument shapes: for each declaration,
# the shapes of written value it accepts, and `missing` where it accepts no
# argument. Derived from formal/GQ/Spec/Bind.lean by law_binding.rs with a Lean
# oracle; OMNIGRAPH_GQ_BLESS=1 rewrites it. Change the rule there, never here.
";

/// The binding table and the open disagreements, as the two files pin
/// them: what a law holds a reader to where it does not ask the rule.
pub(crate) struct Pinned {
    accepted: Table,
    known_header: String,
    known: Table,
}

impl Pinned {
    pub(crate) fn read() -> Self {
        let (_, accepted) = read_table(ACCEPTED);
        let (known_header, known) = read_table(KNOWN);
        // The Lean specification's binder is the rule, so it is never a
        // reader with a known disagreement.
        assert!(
            known.keys().all(|label| !label.starts_with("lean ")),
            "{KNOWN} names the Lean specification, which reads the table itself"
        );
        Self {
            accepted,
            known_header,
            known,
        }
    }

    /// Whether the table accepts the cell (its row and the name in it).
    /// `None` where it has no such row.
    pub(crate) fn accepts(&self, (row, name): &(String, String)) -> Option<bool> {
        self.accepted.get(row).map(|names| names.contains(name))
    }

    /// Whether the disagreement `who` (a reader and what it does: `reference
    /// accepts`) is open at the cell.
    pub(crate) fn known(&self, who: &str, (row, name): &(String, String)) -> bool {
        self.known
            .get(&format!("{who}\t{row}"))
            .is_some_and(|names| names.contains(name))
    }

    /// Whether any disagreement is open at the cell.
    pub(crate) fn open(&self, (row, name): &(String, String)) -> bool {
        self.known.iter().any(|(label, names)| {
            label.rsplit_once('\t').is_some_and(|(_, at)| at == row) && names.contains(name)
        })
    }
}

/// What each reader did with a read's arguments: bound them (`Some(true)`),
/// refused the input (`Some(false)`), or gave no verdict.
pub(crate) fn verdicts(answers: &Answers) -> Vec<(&'static str, Option<bool>)> {
    let engine = !matches!(answers.engine, Err(EngineRefusal::Input(_)));
    let reference = match &answers.reference {
        Err(ReferenceRefusal::Input(_)) => Some(false),
        Err(ReferenceRefusal::Unsupported(_)) => None,
        _ => Some(true),
    };
    let mut readers = vec![("engine", Some(engine)), ("reference", reference)];
    if let Some(lean) = &answers.formal {
        readers.push((
            "lean",
            match lean {
                FormalAnswer::Refused(ReferenceRefusal::Input(_)) => Some(false),
                FormalAnswer::Unsupported(_) => None,
                _ => Some(true),
            },
        ));
    }
    readers
}

/// What two readers do that names no one reader: the engine's rows and the
/// reference's differ, or are the same where one of the two is known to
/// bind another value. Only a run without an oracle reports it.
const UNATTRIBUTED: &str = "the engine and the reference answer";

/// The disagreements of one reader with the value the table binds.
fn binds_another_value(reader: &str) -> String {
    format!("{reader} binds another value")
}

/// A reader's rows as a bag compared exactly ([`omnigraph_gqt_core::exact_row`]): a
/// number keeps its kind and every bit. The corpus's row comparison takes
/// `2` and `2.0` as one number and `-0.0` as `0.0`, which is right for a
/// column and wrong for a parameter: an `I64` that holds the float 2.0, or
/// an `F64` that lost its sign, is not bound as the table binds it.
fn kinded_rows(rows: &[serde_json::Value]) -> Vec<String> {
    let mut rows: Vec<String> = rows.iter().map(omnigraph_gqt_core::exact_row).collect();
    rows.sort_unstable();
    rows
}

#[derive(Default)]
struct Tally {
    cases: usize,
    accepted: usize,
    refused: usize,
    /// Verdicts compared with the table's, one per reader per case: each
    /// reader's that agree, of its total.
    verdicts: BTreeMap<&'static str, (usize, usize)>,
    /// Row sets compared where every reader bound the arguments: a
    /// reader's with the Lean specification's, or the engine's with the
    /// reference's where no oracle takes part.
    rows: usize,
    rows_agreed: usize,
}

fn run_binding_law(draws: u32) {
    let oracle = formal::oracle().unwrap();
    assert!(
        oracle.is_some() || !formal::required(),
        "{} is set and {} names no oracle",
        formal::REQUIRE_ENV,
        formal::ORACLE_ENV
    );
    let lean = oracle.is_some();
    let pinned = Pinned::read();
    let bless = std::env::var(omnigraph_gqt::BLESS_ENV).is_ok_and(|v| v == "1");
    let trace = std::env::var_os("OMNIGRAPH_LAW_TRACE").is_some();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let session = runtime.block_on(async {
        let db = Omnigraph::init(dir.path().to_str().unwrap(), BINDING_SCHEMA)
            .await
            .unwrap();
        let session = Session::from_defaults(Arc::new(db), SessionSettings::default());
        session
            .load_jsonl(BINDING_SEED, LoadMode::Overwrite)
            .await
            .unwrap();
        session
    });

    let mut tally = Tally::default();
    // The table as the rule gives it, where a Lean oracle is asked.
    let mut derived = Table::new();
    let mut table: BTreeMap<(String, String), bool> = BTreeMap::new();
    // The disagreements found: the reader and what it does, and the cell.
    let mut found: BTreeSet<(String, String, String)> = BTreeSet::new();
    // Without an oracle, per cell: whether the engine's rows and the
    // reference's differ under some use, and whether exactly one of the two
    // is known to bind another value there.
    let mut apart: BTreeMap<(String, String), (bool, bool)> = BTreeMap::new();
    let declarations = Declaration::all();
    for declaration in &declarations {
        for case in ArgCase::all() {
            // An undeclared argument and the clock are judged beside every
            // declaration, in the read that reads none.
            let uses = if case.concerns_the_declaration() {
                declaration.uses()
            } else {
                vec![ParamUse::Unused]
            };
            for (usage, draw) in uses
                .into_iter()
                .flat_map(|usage| (0..draws).map(move |draw| (usage, draw)))
            {
                let stream = [draw; 4];
                let case =
                    GenBinding::generate(&mut Choices::new(&stream), *declaration, case, usage);
                let (row, name) = case.cell();
                let params: ParamMap = case.params.iter().cloned().collect();
                let describe = || {
                    format!(
                        "{row}, {name} ({:?})\n--- query\n{}\n--- params\n{:?}",
                        case.usage, case.source, case.params
                    )
                };

                // The table's verdict: the rule's, or the pinned one.
                let asked = omnigraph_gqt::binding_verdict(&session, &case.source, "q", &params)
                    .unwrap_or_else(|e| panic!("{e}\n{}", describe()));
                let accepts = match asked {
                    Some(BindingVerdict::Accepts) => true,
                    Some(BindingVerdict::Refuses(_)) => false,
                    Some(BindingVerdict::NoRow(why)) => {
                        panic!("the binding rule has no row: {why}\n{}", describe())
                    }
                    None => pinned
                        .accepts(&(row.clone(), name.clone()))
                        .unwrap_or_else(|| {
                            panic!("{ACCEPTED} has no row `{row}`; derive it with a Lean oracle")
                        }),
                };
                if let Some(earlier) = table.insert((row.clone(), name.clone()), accepts) {
                    assert_eq!(
                        earlier,
                        accepts,
                        "the rule gives two verdicts for one cell, so the shape is no one \
                         shape\n{}",
                        describe()
                    );
                }
                let names = derived.entry(row.clone()).or_default();
                if accepts {
                    names.insert(name.clone());
                }

                let answers = runtime
                    .block_on(omnigraph_gqt::answers(&session, &case.source, "q", &params))
                    .unwrap_or_else(|e| panic!("{e}\n{}", describe()));
                tally.cases += 1;
                if accepts {
                    tally.accepted += 1;
                } else {
                    tally.refused += 1;
                }
                let mut disagree = |who: String| {
                    if trace {
                        eprintln!(
                            "DISAGREE {who}: {}\n  engine {:?}\n  reference {:?}\n  lean {:?}",
                            describe(),
                            answers.engine,
                            answers.reference,
                            answers.formal
                        );
                    }
                    found.insert((who, row.clone(), name.clone()));
                };
                let mut all_accept = accepts;
                for (reader, verdict) in verdicts(&answers) {
                    let (agreed, judged) = tally.verdicts.entry(reader).or_default();
                    *judged += 1;
                    let how = match verdict {
                        Some(verdict) if verdict == accepts => {
                            *agreed += 1;
                            continue;
                        }
                        Some(true) => "accepts",
                        Some(false) => "refuses",
                        None => "gives no verdict",
                    };
                    all_accept = false;
                    disagree(format!("{reader} {how}"));
                }
                // Where every reader binds the arguments, each binds the
                // value the table does.
                if all_accept {
                    let engine = answers.engine.as_ref().ok().map(|rows| kinded_rows(rows));
                    let reference = answers
                        .reference
                        .as_ref()
                        .ok()
                        .map(|(rows, _)| kinded_rows(rows));
                    match &answers.formal {
                        Some(FormalAnswer::Rows(rows, _)) => {
                            let bound = Some(kinded_rows(rows));
                            for (reader, rows) in [("engine", &engine), ("reference", &reference)] {
                                tally.rows += 1;
                                if *rows == bound {
                                    tally.rows_agreed += 1;
                                } else {
                                    disagree(binds_another_value(reader));
                                }
                            }
                        }
                        Some(other) => panic!(
                            "the Lean specification bound the arguments and answered no rows: \
                             {other:?}\n{}",
                            describe()
                        ),
                        None => {
                            let cell = (row.clone(), name.clone());
                            let one_known = pinned.known(&binds_another_value("engine"), &cell)
                                != pinned.known(&binds_another_value("reference"), &cell);
                            tally.rows += 1;
                            if engine == reference {
                                tally.rows_agreed += 1;
                            }
                            // The use that shows the value decides for
                            // the cell.
                            apart.entry(cell).or_insert((false, one_known)).0 |=
                                engine != reference;
                        }
                    }
                }
            }
        }
    }
    // Without an oracle: the cells where the two readers' rows differ are
    // the ones where exactly one of them is known to bind another value.
    for ((row, name), (differ, one_known)) in &apart {
        if differ != one_known {
            found.insert((
                format!(
                    "{UNATTRIBUTED} {}",
                    if *differ {
                        "with other rows"
                    } else {
                        "with the same rows"
                    }
                ),
                row.clone(),
                name.clone(),
            ));
        }
    }

    let by_reader: Vec<String> = tally
        .verdicts
        .iter()
        .map(|(reader, (agreed, judged))| format!("{reader} on {agreed} of {judged}"))
        .collect();
    eprintln!(
        "the binding law: {} declarations, {} shapes, {} cases ({} the table accepts, {} it \
         refuses); verdicts that agree with the table: {}{}; where every reader binds, {} of \
         {} {}; {} cells hold an open disagreement",
        declarations.len(),
        ArgShape::ALL.len(),
        tally.cases,
        tally.accepted,
        tally.refused,
        by_reader.join(", "),
        if lean {
            ""
        } else {
            " (no Lean oracle took part)"
        },
        tally.rows_agreed,
        tally.rows,
        if lean {
            "row sets hold the value the table binds"
        } else {
            "pairs of the engine's and the reference's row sets are equal"
        },
        found.len(),
    );

    // The pinned table is the one the rule derives.
    if lean && derived != pinned.accepted {
        if bless {
            let mut order: Vec<String> = declarations.iter().map(Declaration::spelling).collect();
            order.extend([UNDECLARED_ROW.to_string(), CLOCK_ROW.to_string()]);
            write_table(ACCEPTED, ACCEPTED_HEADER, &derived, &order);
        } else {
            let differ: BTreeSet<&String> = derived
                .keys()
                .chain(pinned.accepted.keys())
                .filter(|row| derived.get(*row) != pinned.accepted.get(*row))
                .collect();
            panic!(
                "{ACCEPTED} is not the table formal/GQ/Spec/Bind.lean derives; rerun with {}=1 \
                 and review the diff. Rows that differ: {differ:?}",
                omnigraph_gqt::BLESS_ENV
            );
        }
    }

    // The open disagreements are exactly the known ones.
    let mut observed = Table::new();
    for (who, row, name) in &found {
        observed
            .entry(format!("{who}\t{row}"))
            .or_default()
            .insert(name.clone());
    }
    let cells = |table: &Table| -> BTreeSet<String> {
        table
            .iter()
            .flat_map(|(label, names)| names.iter().map(move |name| format!("{label}\t{name}")))
            .collect()
    };
    // Without an oracle no run attributes a bound value to a reader: those
    // lines were judged as pairs above.
    let attributed: Table = pinned
        .known
        .iter()
        .filter(|(label, _)| lean || !label.contains(" binds another value\t"))
        .map(|(label, names)| (label.clone(), names.clone()))
        .collect();
    let (seen, known) = (cells(&observed), cells(&attributed));
    let new: Vec<&String> = seen.difference(&known).collect();
    let resolved: Vec<&String> = known.difference(&seen).collect();
    // Only a run with an oracle observes every kind of line, so only it
    // rewrites the file.
    if lean && bless && new.is_empty() && !resolved.is_empty() {
        write_table(KNOWN, &pinned.known_header, &observed, &[]);
        return;
    }
    assert!(
        new.is_empty() && resolved.is_empty(),
        "the binding law's disagreements are not the known ones ({KNOWN}).\n{} new, each a \
         reader that binds otherwise than the table (OMNIGRAPH_LAW_TRACE=1 prints each \
         case):\n{}\n{} no longer occur, so their entries must go ({}=1 with a Lean oracle \
         drops them):\n{}",
        new.len(),
        new.iter()
            .map(|cell| format!("NEW\t{cell}\n"))
            .collect::<String>(),
        resolved.len(),
        omnigraph_gqt::BLESS_ENV,
        resolved
            .iter()
            .map(|cell| format!("GONE\t{cell}\n"))
            .collect::<String>(),
    );
}

/// Every reader binds a read's arguments as the binding table does, over
/// every declaration and every case, and where they bind them, they return
/// the same rows.
#[test]
fn every_reader_binds_arguments_as_the_table_does() {
    run_binding_law(DRAWS);
}

#[test]
#[ignore = "nightly: every value of every argument shape against every declaration; the gate draws one"]
fn every_reader_binds_arguments_as_the_table_does_at_nightly_breadth() {
    run_binding_law(NIGHTLY_DRAWS);
}
