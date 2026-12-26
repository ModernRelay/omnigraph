# The Lean specification of the GQ core

**Audience:** anyone changing the core IR, an operator's meaning, or a planner
rewrite
**Authority:** how to build, run and extend the Lean harness; the design and
its reasons are in
[the Lean harness RFC](../docs/rfcs/2026-12-01-lean-harness-for-the-gq-core.md)

This directory is a Lean 4 package, `gq`, that holds three things:

1. **A specification.** `GQ/Spec` mirrors the core IR
   (`crates/omnigraph-compiler/src/ir/core.rs`, `ir/expr.rs`) and evaluates it
   from the operator table of [the query language RFC](../docs/rfcs/2026-11-07-gq-3.md),
   section 2: `eval : Ctx → Row → Term → Except Error (List Row)`.
2. **Proofs.** `GQ/Proof` proves laws of that evaluator for every snapshot, row
   and term, with no `sorry`, `axiom` or `native_decide`.
3. **An oracle.** `gq-oracle` is the evaluator compiled to an executable. The
   Rust test suite sends it checked reads and compares its answers with the
   engine's and the reference interpreter's.

A query is written once, as GQ text. It reaches Lean through the Omnigraph
parser and type checker, which export the checked core term as JSON
(`omnigraph_compiler::ir::wire`). Nothing transcribes a term by hand.

## Build and check

Install [elan](https://github.com/leanprover/elan); it reads `lean-toolchain`
and selects Lean 4.36.0. The package has no dependency beyond the Lean
distribution.

```bash
cd formal
lake build --wfail          # the specification, every proof, the audit, the oracle
```

A cold build takes under ten seconds. It fails on a warning, on a `sorry`, an
`axiom` or a `native_decide` anywhere in the library, and on a `.lean` file
under `GQ/` that nothing imports (`GQ/Audit.lean`).

## Run the oracle against the engine

```bash
# from the repository root
export OMNIGRAPH_FORMAL_ORACLE="$PWD/formal/.lake/build/bin/gq-oracle"
cargo test -p omnigraph-gqt --locked --test integration -- law_engine_reference:: law_binding:: formal_
```

- `law_engine_reference::` is the engine-versus-reference law over generated
  schemas, graphs and reads. With the variable set, Lean answers every judged
  read too and must equal the reference exactly: a float by its bit pattern,
  so `-0.0` is not `0.0` (`omnigraph_gqt_core::exact_row`).
- `law_binding::` is the binding law: every reader accepts and refuses a
  read's arguments as [the binding table](#the-binding-table) does. With the
  variable set, the table is derived from `GQ/Spec/Bind.lean` and must be the
  pinned one.
- `formal_witnesses::` runs each witness of `GQ/Witness.lean` on the engine,
  the reference and Lean, and checks that
  `crates/omnigraph-gqt/cases/formal_*.gqt` is what the witness emits.
- `formal_reference::` compares Lean with the reference on recursion, which
  the engine does not run yet.

Without the variable these tests run as before or skip, printing why. Set
`OMNIGRAPH_FORMAL_REQUIRE=1` where a missing oracle must fail, as the `Formal`
CI job does.

The oracle is a child process with an empty environment. It links the Lean
runtime statically and needs only the system C library, so no Lean variable
reaches it and none of Lean's libraries reaches the Rust process. Run the
built binary directly; never start it through `lake exe`, which sets
`LD_LIBRARY_PATH` to the toolchain's own libraries for everything it spawns.

A read the specification does not evaluate yet answers `unsupported`. That is
never agreement: the law counts it apart and fails when fewer than a quarter
of its judgments reach a Lean verdict. The measured share on the generated
reads is 63% (10,918 of 17,237 judgments of both read laws at both
breadths, on 2026-12-14); the rest are rankings and registry rows the
executable has no kernel for.

## Layout

| Path | Holds |
|---|---|
| `GQ/Spec/Value.lean` | values, floats as bit patterns, the fixed value order |
| `GQ/Spec/Term.lean` | the mirror of `Term`, `IRExpr` and the types they hold |
| `GQ/Spec/Snapshot.lean` | one snapshot: nodes, edges, type ids, rows |
| `GQ/Spec/Expr.lean` | scalar expressions: three-valued logic, guards, arithmetic, errors |
| `GQ/Spec/ExactSum.lean` | a float `sum` and `avg`: the exact total, rounded once |
| `GQ/Spec/Eval.lean` | the operators and `eval` |
| `GQ/Spec/Bind.lean` | the binding rule: the written values each declared parameter accepts, as one table |
| `GQ/Spec/Run.lean` | a read's answer: its arguments bound, its term evaluated |
| `GQ/Spec/Observe.lean` | the three observations (list, bag, set) and agreement |
| `GQ/Proof/` | the proofs, one file per subject |
| `GQ/Witness.lean` | witnesses: a graph and reads, as GQ text, per theorem |
| `GQ/Wire/` | the JSON codec, derived from the declarations, and the wire schema |
| `GQ/Oracle/` | the executable's kernels and its request protocol |
| `GQ/Audit.lean` | the library-wide checks the build runs |
| `wire-schema.json` | every wire type's constructors and fields, pinned |

`GQ/Spec` imports nothing from `GQ/Proof`, `GQ/Wire` or `GQ/Oracle`. The
theorems hold for every `Kernels` (float arithmetic and registry rows are
parameters of the evaluator); `GQ/Oracle/Kernels.lean` is one instance, used
only by the executable.

## What is proved

| Law | Theorem | File |
|---|---|---|
| The value order is total, and null follows every value | `Value.cmp_trans`, `Value.cmp_total`, `Value.cmp_eq_iff`, `Value.null_last` | `Proof/ValueOrder.lean` |
| Rows that tie are equal in every column | `tie_eq_iff` | `Proof/ValueOrder.lean` |
| Every cut is total: `Order`'s output depends on the bag alone | `opOrder_perm`, `opOrder_agree` | `Proof/Order.lean` |
| `limit` without `order` is deterministic | `opCut_perm`, `tieSort_eq_of_perm` | `Proof/Order.lean` |
| A filter crosses an ordered cut exactly when the kept prefix is full or no later row passes | `filter_cut_iff`, `filter_take_iff` | `Proof/Order.lean` |
| A filter that answers on a relation answers on its cut, not the reverse | `opFilter_cut_ok` | `Proof/Order.lean` |
| Edge collapse: the same set when the edge column is fresh and dead | `edge_collapse_set`, `edge_collapse_exists` | `Proof/Expand.lean` |
| Edge collapse: the same bag exactly when no source has two edges to one neighbour | `edge_collapse_bag_iff` | `Proof/Expand.lean` |
| Row bounds of `Filter`, `Project`, `Group`, `Union`, `Order`, `Cut`, `Correlate`, `Expand` | `eval_filter_length`, `eval_cut_length`, … | `Proof/Bounds.lean` |
| The computed agreement check decides the relation | `agrees_iff`, `Observation.same_iff` | `Spec/Observe.lean` |
| A parameter declared as one value never binds a list, an `F32` or `F64` one included | `bindValue_one_list`, `bindValue_float_scalar_list` | `Proof/Bind.lean` |
| A list parameter binds only a list, and a vector only a list of its dimension | `bindValue_many_not_list`, `bindValue_vector_length` | `Proof/Bind.lean` |
| Null binds exactly where the declaration is nullable | `bindValue_null` | `Proof/Bind.lean` |
| Binding judges every declaration, used or not, and never binds the clock's name | `bindParams_names`, `bindParams_clock` | `Proof/Bind.lean` |

## The binding table

Which written value a declared parameter accepts is stated once, in
`GQ/Spec/Bind.lean`: `ScalarType.accepts` lists the shapes each scalar kind
takes, `Declared` keeps one value, a list and a vector apart as three
constructors, and `bindParams` gives each declaration its argument, its
default or null. `run` binds through it and nothing else decides whether an
argument binds. The bridge sends each argument as it was written, so no
conversion happens on the way.

The engine and the reference interpreter each have a binder of their own. The
binding law (`crates/omnigraph-gqt/tests/integration/law_binding.rs`) holds
all three readers to the table, never to each other. It crosses every
declaration with every shape of written value
(`omnigraph_compiler::arbitrary::args`), asks the rule for each verdict
through the oracle's `binding` request, and requires each reader to accept
exactly there. Where all accept, each must bind the value the rule binds: a
read that returns the parameter answers Lean's rows, with an integer and a
float of one value kept apart.

The verdicts over the generator's shapes are pinned in
`law_binding/accepted.tsv` beside the law, so the engine and the reference
are held to the table where no Lean toolchain is installed. To change the
rule, change `GQ/Spec/Bind.lean` and derive the file again:

```bash
cd formal && lake build --wfail && cd ..
OMNIGRAPH_FORMAL_ORACLE="$PWD/formal/.lake/build/bin/gq-oracle" OMNIGRAPH_GQ_BLESS=1 \
  cargo test -p omnigraph-gqt --locked --test integration law_binding::
```

The diff of `accepted.tsv` is the change to the rule, one shape per word. A
reader that then binds otherwise fails the law. `law_binding/known.tsv` lists
the disagreements that are open, cell by cell; nothing writes a new line to
it, and the law fails on a line that no longer occurs.

## Change the core IR

A variant or a field added to `Term`, `IRExpr` or a type they hold stops the
build in this order, each step naming the next:

1. `ir/wire.rs` no longer compiles: its encoders match exhaustively. Encode
   the new form.
2. The compiler's test `the_core_export_writes_the_pinned_constructor_sets`
   fails: the export no longer matches `wire-schema.json`.
3. Change `GQ/Spec/Term.lean` to match. Lean's pattern matching then refuses
   `eval` and every proof that does not handle the new form.
4. Regenerate the pin from the Lean declarations and commit it:

   ```bash
   cd formal && lake build && .lake/build/bin/gq-oracle --wire-schema > wire-schema.json
   ```

Both sides are tested against that one file, so neither can move alone. The
bridge also compares the built oracle's schema with the file before it sends
a request, so a stale binary is refused.

## Add a theorem and its witness

1. State the law over `eval` or over an operator function, under one of the
   three observations of `GQ/Spec/Observe.lean`. Name every precondition in
   the statement.
2. Prove it in a file under `GQ/Proof/` and import the file from `GQ/Audit.lean`
   (the build fails until you do).
3. Add a witness to `GQ/Witness.lean`: the smallest graph on which the law can
   be seen, the reads as GQ text, and claims that two reads agree or differ
   under a named observation.
4. Emit the case and review the diff:

   ```bash
   cd formal && lake build && cd ..
   OMNIGRAPH_FORMAL_ORACLE="$PWD/formal/.lake/build/bin/gq-oracle" OMNIGRAPH_GQ_BLESS=1 \
     cargo test -p omnigraph-gqt --locked --test integration formal_witnesses::
   ```

   The case lands in `crates/omnigraph-gqt/cases/formal_<name>.gqt` with the
   rows Lean returned, after the engine and the reference returned the same
   rows and the claims held. The corpus then runs it on every pull request.
