---
rfc: "2026-12-01-lean-harness-for-the-gq-core"
title: "A Lean harness for the GQ core"
track: maintainer
status: draft
implementation: in-progress
authors:
  - Ragnor Comerford (@ragnorc)
created: 2026-12-01
updated: 2026-12-14
discussion: "https://github.com/ragnorc/omnigraph/pull/3"
supersedes: []
superseded_by: []
blocked_on:
  - "The GQ 3 RFC accepted and its implementation merged: this harness specifies that core, and stacks on its branch until then"
---

# RFC: A Lean harness for the GQ core

"GQ 3" stays this RFC's working name for the language; users read it as GQ,
and so do the harness's README, Lean documentation, messages and cases.

```text
Contract: keeps read:1, read:10, read:11
```

The harness changes no statement of [the contract](../dev/contract.md). It
adds evidence for three that [the GQ 3 RFC](2026-11-07-gq-3.md) restates: the
one total order of a sorted read (`read:1`), three-valued logic over null
(`read:10`), and a read's rows being a function of its commit (`read:11`).

## Summary

The core of GQ 3 gets a second executable reading, written in Lean 4 from the
operator table of the GQ 3 RFC, section 2, and a library of proofs over it.
Three parts make it a harness and not a model beside the code:

1. **One specification of the real IR.** `formal/GQ/Spec` mirrors `Term`, the
   17-variant core IR the planner reads, and evaluates it:
   `eval : Ctx → Row → Term → Except Error (List Row)`. Every theorem is about
   that one evaluator.
2. **One bridge.** The compiler exports a checked read as JSON; Lean decodes
   it with decoders derived from its own type declarations. A query is
   written once, as GQ text, and goes through the Omnigraph parser and type
   checker. The two constructor sets are pinned against one checked-in file.
3. **Three answers per read.** The compiled Lean evaluator joins the
   engine-versus-reference law as a third oracle, and each theorem's witness
   is emitted as a GQT case that the corpus runs on every pull request.

The first slice, in the pull request that carries this RFC, covers the
relational operators (`Scan`, `Expand`, `Filter`, `Project`, `Group`,
`Correlate`, `Union`, `Order`, `Cut`, `Call`, the leaves, and `Fix` over
sets), proves the value order, the cut laws, the row bounds and the
single-hop laws, and runs in CI. Search, writes, the registry's kernels and
the planner's rewrites are later stages ([Rollout](#rollout)).

What does not change: GQ 3's semantics, the core IR, the engine, the
reference interpreter's answers, and the required CI contexts.

## Motivation

GQ 3 states its core as an algebra with laws, and the repository checks those
laws on sampled inputs: eight generated laws compare the engine with a
reference interpreter, both written in Rust by the same team from the same
text. Three things are missing.

**Proof.** A sampled law says nothing about the inputs it did not draw. The
laws that matter most are the ones a planner relies on when it moves an
operator: that a filter may not cross a cut, that a `limit` is a function of
its input's rows and not of their order, that dropping an edge binding
changes multiplicity and nothing else. Each is a statement over every graph.

**An independent reading.** The engine and the reference interpreter are
compared with each other, so a misreading they share is invisible. On its
first day the third reading found one: the reference interpreter bound a
String argument to an `I64` parameter, reading its digits, where the engine
refused the input ([Evidence](#evidence-and-tests)).

**A place for the next laws.** Planner rewrites, the monotonicity check of
recursion (`T70`), and the RFC's open question 18 each need a definition of
"the same answer" and a term language to state them in. Without one shared
definition, each gets its own.

A first experiment, `lean-gq` (a separate private repository, 2026-11),
proved three laws in Lean 4 and ran generated cases against the engine. Its
review found what a harness has to fix:

| Finding | Consequence here |
|---|---|
| Three separate models (a list of edges, a `Pattern` type, lists under `take`), none of them the core IR | one specification, of `Term` itself |
| GQ text built from string templates beside the Lean patterns, with nothing linking the two | GQ text is the only form of a query; Lean receives the compiler's term |
| Each theorem defined "same answer" for itself | three observations, defined once |
| The edge-collapse rewrite silently assumed the edge variable is never read | every precondition is a hypothesis of the statement |
| `lake exe` leaked `LD_LIBRARY_PATH` into the Rust runner, which then loaded Lean's `libgcc_s` and failed with `GCC_12.0.0 not found` | Rust starts the built binary directly, with an empty environment; Lean starts nothing |

Its three good ideas are kept: a worked example with its answer written out,
a proof over every graph, and the witness emitted as a GQT case.

## User and operational behavior

Nothing a user of Omnigraph sees changes. A developer sees four things.

**A Lean package.** `formal/` builds with `lake build --wfail` in under ten
seconds and has no dependency beyond the Lean distribution, pinned in
`formal/lean-toolchain`. [Its README](../../formal/README.md) is the how-to.

**A third answer in one law.** With `OMNIGRAPH_FORMAL_ORACLE` naming the
built `gq-oracle`, `law_engine_reference` asks Lean for every judged read and
fails when Lean and the reference disagree, printing all three answers.
Without the variable the law runs as before. `OMNIGRAPH_FORMAL_REQUIRE=1`
turns a missing oracle into a failure.

**A pin that stops a one-sided change.** A variant added to the core IR fails
to compile in the export, then fails the export's pin test, then fails the
Lean build until the mirror, the evaluator and the proofs handle it. The
README lists the steps.

**Derived GQT cases.** `crates/omnigraph-gqt/cases/formal_*.gqt` are written
by a test from `formal/GQ/Witness.lean`. They are edited there, never by
hand, and the corpus runs them like any other case.

One CI workflow, `Formal`, builds the proofs and runs the law with the
oracle. It is not a required context.

## Research

What each source does, and what this design copies or avoids. Each was read
at the source: the repository at a commit, or the paper's text.

### Cedar

[`cedar-policy/cedar-spec`](https://github.com/cedar-policy/cedar-spec) at
`0e8c45c`, and
[How We Built Cedar](https://arxiv.org/abs/2407.01688) (FSE 2024). An
executable Lean model is the specification; the Rust implementation is
checked against it by differential random testing, about a hundred fuzz
targets, each six hours a day.

- *Copy:* definitions and proofs in separate trees with a one-way import
  rule, and a lint that every proof file is imported (theirs is
  `lake lint`, `lakefile.lean:66-102`). Compare outcomes by kind and never by
  message. One pinned toolchain, no Mathlib (they use Batteries only).
  Generators that are typed, hand-written and measured. Minimised failures
  kept as tests that run on both sides.
- *Avoid:* a hand-written decoder that skips unknown fields
  (`CedarProto/Expr.lean:972-1029`): a constructor added in Rust decodes to a
  default, and nothing pins the two constructor sets. An undocumented JSON
  AST, which they abandoned for protobuf (cedar-spec pull request 488).
  Skipping unmodelled cases by matching error text (`cedar-drt/src/tests.rs:55`, open since 2023). A
  build with no `sorry` or axiom gate. Linking through environment variables
  and a dynamic `libleanshared` (`set_env_vars.sh`). Uncached Lean rebuilds
  in every job at about eight minutes each.
- *Numbers:* 1,673 lines of model and 5,714 of proof at publication; the tree
  is now about 13,000 and 97,000. Proofs found 4 bugs, differential testing
  21, of which 10 by Lean parity. Plan for proof to outweigh specification by
  much more than the paper's ratio.

### MGQL

[`EngineeringSoftware/mgql`](https://github.com/EngineeringSoftware/mgql) at
`4ce4878`, and its paper ([arXiv 2608.24565](https://arxiv.org/abs/2608.24565),
OOPSLA 2026). A Lean 4 semantics of a read-only fragment of ISO GQL, with
type soundness and an equivalence between a big-step and a small-step
evaluator.

- *Copy:* edge uniqueness as a predicate over a row
  (`Record.isTrail`, `Semantics.lean:514-532`) laid over walk semantics,
  which is the form open question 18 needs: one switchable filter. Fuel with
  a proved bound in place of `partial`. Zero dependencies. An audit script
  that greps for `sorry` and prints the axioms of named theorems.
- *Avoid:* a list as the bag and `=` as sameness (`qStep_correct`), which is
  order-sensitive and cannot be compared with an engine. Query terms encoded
  by hand, with no parser, so the specification never sees query text. Golden
  rows written by the specification's authors, with no independent oracle.
  Null for every failure. The artifact also disagrees with its paper on edge
  uniqueness across comma-separated patterns (`Test.lean:990-995` against the
  paper's pattern-list join), which is what a statement kept in two places
  does.
- *Not covered there:* `ORDER BY`, `LIMIT`, `OPTIONAL`, grouping, a value
  order, any operator law or rewrite.

### Verified SQL semantics and rewrites

- [HoTTSQL and Cosette](https://github.com/uwdb/Cosette) (PLDI 2017, CIDR
  2017): a relation is a function from tuples to univalent types, equivalence
  is equality of those functions. 23 rewrite rules proved, among them
  semi-join rules. No `NULL`, no `ORDER BY`, no `LIMIT`; not executable.
  *Copy* the vocabulary of multiplicity identities. *Avoid* the carrier.
- [UDP](https://arxiv.org/abs/1802.02229) (VLDB 2018): an axiomatized
  semiring and a decision procedure, in Lean 3. Complete only for unions of
  conjunctive queries; 39 of 232 Calcite pairs fit; 18 of 46 rule files in
  the artifact contain `sorry`. *Avoid* axiomatized semantics, which cannot
  run.
- [SQLCoq](https://framagit.org/formaldata/sqlformalsemantics) (CPP 2019) and
  [DBCert](https://arxiv.org/abs/2203.08941) (OOPSLA 2022): executable finite
  bags specified by multiplicity, `NULL` with three-valued logic, correlated
  subqueries, `GROUP BY`. `ORDER BY` is future work. DBCert assumed an
  associative float `sum`, an axiom it calls unsound. *Copy* a bag specified
  by multiplicity with a canonical sorted listing. *Avoid* float aggregates
  inside the proved core.
- [Ricciotti and Cheney](https://arxiv.org/abs/2003.11331) (Coq) and
  [Guagliardo and Libkin](http://www.vldb.org/pvldb/vol11/p27-guagliardo.pdf)
  (validated on 100,000 random queries against PostgreSQL and Oracle): bags
  as normalized lists behind an interface of multiplicity lemmas. *Copy* the
  interface: rewrite proofs should not do raw list induction.
- [Q\*cert](https://github.com/querycert/qcert): bags are lists up to
  `Permutation`; rewrites come in two tiers, untyped (equal results,
  failures included) and typed (a well-typed left side gives an equal
  right). *Copy* the two tiers for expressions that can fail.
- [DatalogCert](https://framagit.org/formaldata/datalogcert) (Coq) and
  [CertifyingDatalog](https://drops.dagstuhl.de/storage/00lipics/lipics-vol352-itp2025/LIPIcs.ITP.2025.36/LIPIcs.ITP.2025.36.pdf)
  (Lean 4, ITP 2025): the least fixpoint as an iteration bounded by the
  cardinality of a finite domain. No mechanized proof that semi-naive equals
  naive was found. *Copy* fuel equal to the domain bound. *Avoid* assuming
  semi-naive evaluation comes free.
- [provenance-lean](https://github.com/PierreSenellart/provenance-lean)
  (ProvSQL; Lean 4.36, Mathlib, about 144,000 lines): relations as
  `Multiset`, a proved decorrelation after Galindo-Legaria and Joshi, and
  published theorem statements restated against the evolving library. It
  needs its own sort because `Multiset.sort` does not reduce in the kernel,
  and its recursion is noncomputable. *Copy* the decorrelation statement and
  the split between order-reading and symmetric aggregates. *Avoid* the
  carrier and a noncomputable `Fix`.
- Automated provers ([QED](https://vldb.org/pvldb/vol17/p3602-wang.pdf),
  [SQLSolver](https://par.nsf.gov/servlets/purl/10548354),
  [VeriEQL](https://arxiv.org/abs/2403.03193)): none handles the ordering
  semantics of `LIMIT`. VeriEQL compares as bags by default and as lists when
  sorted. *Copy* the two observations. *Avoid* relying on any of them for an
  ordered or limited plan.

Three conclusions the literature supports. No proof-assistant source proves a
filter pushed across a `LIMIT`; `take` does not respect permutation, so a cut
rule is stated against list equality or after a sort by a total order.
Operators that can raise an error do not commute freely: CockroachDB runs
only "leakproof" operators on rows a plan would not otherwise show them, and
Galindo-Legaria and Joshi call guarded subqueries non-relational. And
three-valued logic breaks the textbook anti-join: with `R = {1, null}` and
`S = {null}`, `NOT IN` returns nothing and `NOT EXISTS` returns both rows.

### Lean mechanics

Checked against the Lean 4.36.0 sources and by building on the toolchain.

- Lean core carries what the proofs need: `List.Perm` with `map`, `filter`
  and `flatMap` lemmas, `mergeSort` with `mergeSort_perm` and
  `pairwise_mergeSort`, `Perm.eq_of_pairwise`, and the comparator classes
  `OrientedCmp`, `TransCmp` and `LawfulEqCmp` with instances for products and
  lists. Mathlib would add `Multiset`, `Finset` and its least-fixpoint theory
  over complete lattices, at the price of a cache of about 2.4 GB per CI job.
- `import Lean.Data.Json` gives derived decoders for nested inductive types.
  A constructor without fields is its name; one with fields is
  `{"name": {…}}`; a `UInt64` is a decimal string. A derived decoder refuses
  an unknown constructor and a missing field, and ignores an unknown field.
- Any `Lean.*` import links the whole Lean library: the executable is 124 MB
  and starts in about 30 ms. It links the runtime statically, needs only the
  system C library, and runs under `env -i`.
- `lake exe` sets `LD_LIBRARY_PATH` to the toolchain's library directory for
  what it spawns (`Lake/Config/Workspace.lean`, `augmentedEnvVars`); the
  bundled `libgcc_s.so.1` stops at `GCC_7.0.0`, which is the failure
  `lean-gq` hit.
- `native_decide` asserts one axiom per use since Lean 4.29, and a `sorry` is
  the axiom `sorryAx`, so one check of every declaration's axioms catches
  both.
- Linking Lean into a Rust test binary works and costs: an interface the
  manual calls unstable, `lean.h` accessors that are `static inline`, manual
  reference counts, one Lean thread, and a Lean panic that ends the test
  process. A subprocess costs about 70 µs per exchange.

## Design

Each choice below names the specific form and the general form, why one was
taken, and what it trades away.

### 1. What is specified: the core IR

*Specific:* a small model per law, as `lean-gq` had. *General:* one mirror of
`Term` and one evaluator, with every law a statement about it.

The general form is taken. The tree has the cases: 17 term variants, 13
expression variants, eight laws already written against the one IR, and a
planner that reads nothing else. A model per law is cheaper to write and
proves nothing about the term the planner moves; three models already
disagreed about what a row is.

```text
eval : Ctx → Row → Term → Except Error (List Row)
```

`Ctx` holds one `Snapshot` (axiom A2), the bound parameters, the kernels and
the current value of each recursive read. A relation is the list of its rows;
what the list's order means is said by `Term.ordered`, a function of the
term, as the RFC's `Order` row says it.

*Trades away:* the mirror has to follow every change to the IR. The pin
(choice 3) makes that a compile error and two test failures, in a fixed
order, and not a review item.

### 2. Values that cannot be ill-formed

Three places where the specific form is the type:

- **A list holds no list.** `Value` is an `Atom` or a list of `Atom`s. The
  RFC's value table says `List<scalar>` and refuses nested relations to keep
  the algebra first-order; the Lean type cannot spell a nested list. It also
  removes nested induction from every proof about values.
- **A float is its bit pattern.** `Atom.float` holds the 64 bits. The total
  order, the comparison order (`-0.0 = 0.0`), finiteness and negation are
  functions of the bits, defined and proved in Lean. Arithmetic is a
  parameter (choice 4). "Not distinct" is then Lean's equality, with no
  second relation.
- **A `Date` and a `DateTime` are instants,** days and milliseconds since the
  epoch, read from their spelling by the compiler's one parse. Two spellings
  of one instant are one value by construction.

The fixed value order is defined by an injective key into a product of
ordered types (`Value.key`), so reflexivity, antisymmetry and transitivity
are the product's laws, taken from Lean core's instances. The tie rule is the
same construction over a row.

*Trades away:* a later stage that admits a list of lists, or a `Path` with
structure a list of references does not carry, changes `Value` and the
proofs that read it. That is the intended order: the type moves first.

### 3. The bridge: JSON to a child process, formats derived, sets pinned

Three sub-choices.

**Transport.** *Options:* link Lean into the Rust test binary (Cedar), or
start the compiled evaluator as a child process and exchange one JSON line
per request. The child process is taken. It needs no build script, no
`LEAN_LIB_DIR`, no dynamic library and no ABI; a Lean panic or an exhausted
stack ends one request and the next starts a fresh process; and the
`LD_LIBRARY_PATH` failure cannot occur, because Rust starts the binary with
an empty environment and Lean starts nothing. The cost is encoding the
snapshot for every request, which is nothing at the size of a generated graph
and is the first thing to measure when the corpus joins
([Unresolved questions](#unresolved-questions)).

**Format.** *Options:* protobuf with a schema file (Cedar, after abandoning
an undocumented JSON form), or JSON whose shape is derived. JSON is taken,
with the shape owned by the Lean declarations: `deriving FromJson` writes
every decoder, so the Lean type is the format and no decoder is written by
hand. The Rust side writes that shape through encoders that match each type
exhaustively. A float travels as its bit pattern in decimal digits, an
integer as an exact number within 64 bits.

**The pin.** *Specific:* a list of constructor names kept by hand on each
side and compared. *General:* each side derives its own set from its type
declarations, and both are tested against one checked-in file,
`formal/wire-schema.json`.

The general form is taken; there are 36 wire types today. On the Lean side an
elaborator walks every inductive type reachable from the request and the
answer and lists each constructor's fields (`GQ/Wire/Schema.lean`). On the
Rust side two macros produce an encoder and its table of constructor and
field names from one list of match arms (`ir::wire`), so the table cannot
name what the encoder does not write, and the match has no wildcard arm, so
the compiler refuses an unencoded variant. Three tests hold the pin: the
compiler's (its 26 types equal the file's entries), the bridge's (all 36
equal the file exactly), and the `Formal` job's (the built oracle prints the
file). The bridge also asks the oracle for its schema before the first
request and refuses a binary built from other declarations.

*Trades away:* wire names follow Lean's conventions, not Rust's, and a few
differ from the IR's because Lean reserves the word (`varRef` for
`Variable`, `ifElse` for `If`, `declaredRecall`). The export is a second
public surface of the compiler crate. Its one consumer is this harness, and
nothing promises its shape across releases.

### 4. What the semantics is parameterized over

*Specific:* write each float operation and each registry row (`lower`,
`round`, `cast`, …) in Lean so that it equals its Rust kernel. *General:*
make them parameters of the evaluator.

The general form is taken, for a reason the RFC already states: each row is
computed by a kernel, and the RFC fixes each row's rule, not its
implementation. `Kernels` holds IEEE arithmetic over bit patterns and the
registry rows. Every theorem is quantified over `Kernels`, so no proof
depends on floating point, Unicode case mapping or a math library.

The executable needs one instance. It uses Lean's native `Float` and
`Float32`, converts integers to floats with one correct rounding, and carries
three registry rows whose answer is exact in Lean (`length`, `size`, `abs`).
Any other row answers `unsupported`.

*Trades away:* coverage of the differential law until kernels are added. On
the generated reads Lean reaches a verdict on 63% of judgments; the rest are
rankings (the search stage) and registry rows.

### 5. Three outcomes, and agreement that does not compare codes

An evaluation answers rows or an `Error`: a run-time refusal with the RFC's
`E` code, a refusal of the arguments, or `unsupported`.

`unsupported` is never an answer. The differential law counts it apart from
agreement and fails when fewer than a quarter of its judgments reach a Lean
verdict, so the law cannot pass by judging nothing. Cedar skips unmodelled
cases by matching error text; here the third outcome is a constructor.

Two evaluations *agree* when both answer rows the observation finds the
same, or both refuse. Agreement does not compare codes, because the RFC does
not fix which refusal a read reports when its rows fail in different ways
(section 5). A law that does preserve the code says so as an equation.

### 6. Three observations, defined once

`GQ/Spec/Observe.lean` defines what a caller can tell apart:

| Observation | Same when | Read by |
|---|---|---|
| `list` | equal lists | an ordered relation |
| `bag` | a permutation | every other relation |
| `set` | the same members | `exists`, `distinct`, a semi-join |

Each theorem names its observation. The carrier is `List Row` with
`List.Perm` as bag equality, which is what the executable precedents use
(Q\*cert, VeriEQL, Ricciotti and Cheney) and what Lean core has lemmas for; a
multiset carrier never reached `ORDER BY` or `LIMIT` in any source read. A
computed check, `agrees`, is proved to decide the relation, and is what the
witnesses' claims run.

### 7. Operators as list functions

Each operator is a function of rows (`opFilter`, `opOrder`, `opCut`,
`opExpand`, `opGroup`), defined apart from the recursion over the term. A law
about an operator is then a lemma about a list function, and its statement
on `eval` is one unfolding away. A fallible traversal is characterized once
(`mapExcept_ok`: where it answers, it is the map of a pure function), so
proofs about answered rows do no induction over `Except`.

Proof style follows Cedar's guide where it applies: no `sorry`, `axiom` or
`native_decide` anywhere in the library, enforced by a check of every
declaration's axioms at build time (`GQ/Audit.lean`), not by a grep; the
same file fails the build when a `.lean` file under `GQ/` is imported by
nothing.

*Mathlib is not used.* Lean core has the permutation, sorting and comparator
lemmas this slice needs. The trade is real at stage Rec, where a least
fixpoint over a finite lattice is what Mathlib's fixpoint theory already
proves; that stage decides, against a measured CI cost.

### 8. Witnesses: written in Lean, compiled by Rust, answered by Lean

A witness (`GQ/Witness.lean`) is a schema, a seed, reads as GQ text, the
theorems it is a case of (names checked to exist), and claims: two reads
give the same answer, or do not, under a named observation.

A test compiles each read, runs it on the engine, the reference and Lean,
requires the three answers to be one, has Lean check the claims over its
answers to the compiled terms, and writes the witness as a GQT case with the
rows Lean returned. The checked-in case must be the one the test writes.

So the query text is written once; no term is transcribed; the answer is
written out in a file a reviewer can read and challenge; and the corpus keeps
checking the engine against it on every pull request, with or without a Lean
toolchain.

*Trades away:* emitting a case needs both toolchains, and the case files are
derived state in the tree, kept honest by the test that rewrites them.
"Smallest" is the author's claim today; a bounded search for a minimal
counterexample is a later stage.

### 9. The reference interpreter's reading and rendering are shared

The Lean oracle reads the snapshot through the reference interpreter's
reading of the engine's export (`Graph::rows`) and renders its rows with the
reference's renderer (`Interpreter::render_rows`). The alternative, a second
reader and renderer in the bridge, would be about 250 lines that restate how
an exported number becomes an `F32` and how a node renders as an object.

*Trades away:* independence at the two ends. A value the reference misreads
from the export, or a row it misrenders, Lean inherits. What the three
readers do not share is the evaluation of the term, which is what the laws
are about.

### 10. Where it lives

`formal/` in this repository, changed in the same pull request as the core
IR, because the pin fails otherwise. Cedar keeps its specification in a
second repository coupled by branch name, with `version = "*"` path
dependencies; a pin across repositories cannot fail a pull request in the
one that broke it.

The bridge is a module of `omnigraph-gqt` (`src/formal.rs`), the reference
interpreter's one caller, and not a crate of its own: it has one user.

### 11. One semantics kept once: when Lean replaces the reference interpreter

Not in this slice. Today the engine has two readings beside it, and the
second already earned its place by finding a defect in the first. The
reference interpreter stays the corpus's oracle until the Lean evaluator
covers what it covers. The replacement is one decision with stated gates
([Rollout](#rollout), stage 8): every operator and registry row evaluated,
the whole GQT corpus judged by Lean within the case budget, a toolchain
story for a contributor who has no Lean installed, and the rendering and
export reading moved out of `omnigraph-reference`. Until then a change to
the core's meaning changes the RFC, the reference and the Lean specification
in one pull request, and the three-way law is what says they moved together.

### 12. The binding rule is one table, and every binder is held to it

A read's arguments are bound before its term is evaluated, and three
programs bind them: the engine, the reference interpreter and the Lean
specification. Invariant 9 says binding validates every declared parameter;
nothing said which written values a declared type accepts.

The first slice gave Lean a binder written as code beside the evaluator. A
review of that slice found that it bound a list to a parameter declared
`F64`, which the engine refuses. One predicate, `isFloat`, answered both
"is a float scalar" and "is a vector", and the arm that takes a list asked
it. No law saw it: every generator drew an argument of its parameter's
declared type, so the three binders were only ever compared on arguments
they all accept.

Two forms were open.

- *Specific:* correct the predicate and add a case for a list given to an
  `F64` parameter. It costs little. It leaves three binders, compared with
  each other and only on well-typed arguments, so the next disagreement of
  this kind is as invisible as this one was.
- *General:* state the rule once as data, make the Lean binder an
  interpretation of it, and hold every binder to it on every kind of
  argument. It costs a table, a generator and a law.

The general form is chosen. The tree has the cases it serves: three binders,
and eleven scalar kinds in three declared forms whose accepted values
differ. It also leaves fewer concepts: the old binder, its two predicates
and the bridge's own conversion of an argument by its declared type, a
fourth partial binder, are gone.

- **The table** is `GQ/Spec/Bind.lean`. `ScalarType.accepts` lists, for each
  scalar kind, the shapes of written value it takes. `Declared` has three
  constructors, one value, a list and a vector, so the form is a case
  analysis and no predicate decides it. `bindParams` gives each declaration
  the caller's argument, else its default, else null where it is nullable.
- **Predicates are named by what they select.** `floatWidth?` answers for
  `F32` and `F64` only; `elementFloatWidth?` answers for those and for a
  vector's elements. `isFloat` and `isSingle` are removed from the binder
  and from expression evaluation.
- **The bridge sends an argument as it was written.** A `Date` or `DateTime`
  literal carries the instant the compiler's one parse reads from it, or
  none where that parse refuses the spelling.
- **What follows from the table is proved** for every declaration
  (`GQ/Proof/Bind.lean`): a parameter declared as one value never binds a
  list, so the reported defect is not expressible; a list parameter binds
  only a list; a vector only a list of its dimension; null binds exactly
  where the declaration is nullable; binding answers one value for each
  declaration, used or not.
- **The binding law** (`law_binding.rs`) asks the rule for its verdict
  through the oracle's `binding` request and requires the engine, the
  reference interpreter and Lean's own `run` each to accept exactly there.
  A reader is compared with the table, never with another reader. A refusal
  is a verdict, and a reader that gives none disagrees. Where all accept,
  each must bind the value the rule binds: in a read that returns the
  parameter, its rows are Lean's, with an integer and a float of one value
  kept apart, since an `I64` that holds the float 2.0 answers a `limit` or
  a division differently.
- **The generator** (`omnigraph_compiler::arbitrary::args`) is three finite
  lists, so coverage is a property of the lists and not of a draw: 64
  declarations (each scalar kind, a list of each but `Blob`, a vector;
  nullable and not; with a default), 50 shapes of written value, and the
  cases built from them (a shape as the argument, no argument, a shape as
  an undeclared argument, the clock's name). The engine-versus-reference
  law draws one case per generated read as well, so a parameter used as a
  `limit`, a ranking's vector or a list element is held to the same table.
- **The verdicts are pinned** in `law_binding/accepted.tsv`, derived from
  the Lean rule and refused when stale wherever an oracle runs. Without one,
  the law reads the file, so the engine and the reference are held to the
  table on a machine with no Lean toolchain.
- **Open disagreements are listed cell by cell** in `law_binding/known.tsv`.
  The law fails on one the file does not name and on a named one that no
  longer occurs. Nothing writes a new line to the file.

This trades three things away. The table states the engine's behaviour
where the GQ 3 RFC is silent (a whole float for an integer parameter, a null
element in a list, and the exceptions to it for `[Date]` and `[DateTime]`),
so on those rows it is a description until the RFC decides them. The pinned
file is a second copy of the rule's verdicts; it is derived and compared in
the `Formal` job, not on a machine without Lean. And the law runs every
cell, about 80 seconds, where a sampled law would run a few.

## Invariants

No [architectural invariant](../dev/invariants.md) is weakened.

- **9, query semantics are typed structures.** The harness reads the typed
  core term and nothing else; the export adds no meaning the term does not
  hold. A comparison of an integer with a float that reaches the Lean
  evaluator without the explicit `Cast` invariant 9 requires is refused as
  unsupported, so a term that breaks the invariant shows as a missing
  verdict, not as an answer. The invariant's binding clause gets its exact
  form: the binding table of design choice 12, which the invariant now names.
- **12, one source of truth.** The Lean specification is a second reading of
  the RFC's operator table, held to the first by the three-way law. It is not
  a shadow of the engine's state, and nothing in a product path reads it.
- **13, evidence matches the boundary.** The laws are tested where they are
  stated: on the core term, at the GQT crate that owns the reference
  comparison.

No deny-list item applies. Nothing here touches storage, publication or
Lance.

## Compatibility and reversibility

Nothing ships to a user: the export is not called by any product path, the
oracle is a test tool, and `omnigraph-gqt` is not published. Removing the
harness is deleting `formal/`, `ir/wire.rs`, `formal.rs`, three test files,
three cases and one workflow; the four functions added to
`omnigraph-reference` are public and unused without it.

The wire format has no compatibility promise. A change to it changes
`wire-schema.json`, both sides and the built binary in one pull request, and
a stale binary is refused by its schema.

## Alternatives

- **Do nothing; keep the sampled laws.** They are good and stay. They do not
  prove, and the engine and the reference share authors and a first reading.
- **Prove in Rust with a verifier (Verus, Kani, Creusot).** These verify
  Rust code against a specification, which is the step after having one. The
  Cedar team modelled and did not verify for the reason that holds here:
  verifiers constrain how the production code is written.
- **An SMT-based equivalence checker for the planner (QED, SQLSolver).** None
  models the ordering semantics of a limit, and a decision procedure for a
  fragment says nothing about a rewrite outside it.
- **Dafny.** Cedar moved off it: SMT automation suited meta-theory poorly and
  proofs timed out across solver versions
  ([Cedar's proposal to port its formalization to Lean](https://github.com/cedar-policy/rfcs/blob/main/text/0032-port-formalization-to-lean.md)).
- **Keep the experiment in its own repository.** A pin across repositories
  fails nobody's pull request.
- **Replace the reference interpreter now.** It would remove a reading before
  the new one covers search, the registry and the corpus, and would make a
  Lean toolchain a requirement of every GQT run on the same day.

## Evidence and tests

Owners, per [the testing map](../dev/testing.md):

| Evidence | Owner |
|---|---|
| The laws, proved | `formal/GQ/Proof/`, built by `lake build --wfail`; the audit in `GQ/Audit.lean` |
| The export writes the pinned constructor sets | `omnigraph-compiler`, `ir::wire::tests` |
| The export and the bridge cover the pinned schema exactly | `omnigraph-gqt`, `formal::tests` |
| Engine, reference and Lean agree on generated reads | `omnigraph-gqt`, `tests/integration/law_engine_reference.rs` |
| Each witness is answered alike three ways, holds its claims, and is its checked-in case | `omnigraph-gqt`, `tests/integration/formal_witnesses.rs` |
| Lean and the reference agree on recursion | `omnigraph-gqt`, `tests/integration/formal_reference.rs` |
| The engine, the reference and Lean bind arguments as the binding table does, and return the same rows where they bind | `omnigraph-gqt`, `tests/integration/law_binding.rs`; one case per generated read in `law_engine_reference.rs` |
| The generator's lists hold each declaration and shape once, and every generated binding read type-checks | `omnigraph-compiler`, `arbitrary::args::tests` |
| The engine returns the witnesses' rows | the GQT corpus, `cases/formal_*.gqt` |

**Proved in this slice,** each for every snapshot, row, term and `Kernels`:

- The fixed value order is a total order: reflexive, antisymmetric to
  equality, transitive, total, with null after every value
  (`Value.cmp_eq_iff`, `Value.cmp_trans`, `Value.cmp_total`,
  `Value.null_last`).
- Rows that tie under the tie rule are equal in every column (`tie_eq_iff`).
- Every cut is total: `Order`'s output is a function of the bag of its input
  (`opOrder_perm`, `opOrder_agree`), and so is a `Cut` over an unordered
  relation (`opCut_perm`), which is `limit` without `order`.
- A filter and an ordered cut commute exactly when the kept prefix is full
  or no later row passes (`filter_cut_iff`); a filter that answers on a
  relation answers on its cut and not the reverse (`opFilter_cut_ok`).
- Edge collapse: over a single hop whose edge column is fresh, the edge form
  with that column removed and the endpoint form are the same set
  (`edge_collapse_set`), agree under any test that does not read the edge
  column (`edge_collapse_exists`), and are the same bag exactly when no
  source has two selector edges to one neighbour (`edge_collapse_bag_iff`).
- The operator table's row bounds for `Filter`, `Project`, `Group`, `Union`,
  `Order`, `Cut`, `Correlate` and `Expand` with its edge bound, on `eval`
  (`GQ/Proof/Bounds.lean`).
- Of the binding table, for every declaration: one value never binds a list
  (`bindValue_one_list`, `bindValue_float_scalar_list`), a list parameter
  binds only a list (`bindValue_many_not_list`), a vector only a list of its
  dimension (`bindValue_vector_length`), null binds exactly where the
  declaration is nullable (`bindValue_null`), binding answers one value for
  each declared parameter in order (`bindParams_names`), and the clock's
  name is never bound (`bindParams_clock`).

**Tested, not proved:** that the engine and the reference implement the
specification. On 2026-12-14, over the engine-versus-reference law and the
placement law at their gate and nightly breadths together (4,170 generated
reads, with every metamorphic variant), Lean reached a verdict on 10,918 of
17,237 judgments and agreed with the reference on every one. The other
6,319 were unsupported: rankings, and registry rows the executable has no
kernel for. On 2026-12-02 it was 11,934 of 18,928; the judgments are fewer
because `case` is now the only second spelling a read is respelled with.

The binding law: 64 declarations against 50 shapes of written value make
12,750 cases at the gate, of which the table accepts 4,538 and refuses
8,212. On 2026-12-01, with 49 shapes and before the engine and the reference
interpreter shared a binder, the engine's verdicts agreed with the table on
12,372 of 12,500,
Lean's on all, and the reference's on 5,454; every disagreement fell in
2,522 cells `law_binding/known.tsv` named (findings 1 and 7). Since both bind
through the compiler's one binder (`omnigraph_compiler::query::bind`), each
reader agrees with the table on all 12,750, where every reader binds 9,076
of 9,076 row sets hold the value the table binds, and `known.tsv` names no
cell. With every value of every shape, 51,000 cases, the same holds: 36,304
of 36,304 row sets. Measured again on 2026-12-14, with the same counts.

**What the harness found.**

1. *The reference interpreter bound arguments its declarations do not
   accept, and bound others as another value.* For a parameter declared
   `I64`, the String `"2"` bound as the integer 2 and the read answered a
   row; the engine and Lean refused the input. The binding law found the
   whole of it: 2,436 cells the reference accepted and the table refuses (a
   Bool for a number, a list for a scalar, a scalar for a list, a vector of
   another length, a fractional float for an integer), and 84 where it kept
   an accepted value as written (an integer for `F64`, a whole float for an
   integer type), which a `limit` showed. Settled on the GQ 3 branch by
   `41e614bb`: the engine and the reference bind through the compiler's one
   binder (`omnigraph_compiler::query::bind`).
2. *The reference interpreter's value order was not transitive across
   integers and floats.* It compared a mixed pair through `f64`. Settled by
   `58ddea69`: it compares two values of one type only, and a mixed pair is
   an internal error that fails the case.
3. *The reference interpreter's `Fix` was ahead of its specification in one
   way and behind in two.* It ignored the lattice columns and stopped
   silently at its round limit. Settled by `b0377bf7`: a declared round
   budget's overrun is `E7` and a lattice `Fix` is unsupported. Lean's
   `fixLoop` refuses the same overrun with `E7`, counting rounds as the
   reference does (the `n`-th round may add rows, the `n + 1`-th may not
   start).
4. *The RFC did not fix the order a float `sum` adds in.* Settled by
   `611a9515`: a `sum` is the exact total rounded once to `F64`, and an
   `avg` that total divided by the count, rounded once; a zero total is
   `-0.0` only where every value is, and a total past the `F64` range is
   `E3` (contract `read:10`). The Lean specification follows
   (`GQ/Spec/ExactSum.lean`); its first slice added in row order.
5. *The RFC named two run-time refusals without codes.* Settled by
   `b0377bf7`: the round budget overrun is `E7` and the write conflict found
   through rows the existing `E4`.

6. *The Lean specification's first binder accepted a list for a float
   scalar.* An independent review of the first slice found it by reading
   the code; no law could, since none drew an argument its declaration does
   not accept. Design choice 12 is the fix and the fix of that gap.
7. *The engine judged two kinds of undeclared argument and ignored every
   other.* It checked the date spelling of every argument before it bound
   the declarations, so an undeclared `Date` with a time of day or
   `DateTime` finer than a millisecond refused the read, while any other
   undeclared argument, a misspelled `DateTime` included, bound. The shared
   binder kept the check, so the reference did the same. Settled by
   `0a5cffa3`: the binder judges declared arguments only, as the table
   does.
8. *A list of Blobs can be declared as a parameter, and no value is one.*
   The checker accepts `$x: [Blob]`; the engine then binds an empty list or
   a list of nulls and refuses every other argument. The binding table
   gives the declaration no row, Lean answers `unsupported` for it, and the
   generator does not draw it. Whether the checker should refuse the
   declaration is the GQ 3 RFC's to decide.
9. *Three rows of the table are the binder's behaviour where the GQ 3 RFC
   says nothing:* an integer parameter accepts a float with no fractional
   part; a list accepts a null element whether or not it is nullable; and
   `[DateTime]` never does, while `[Date]` does only where the list itself
   is nullable. The user guide states the first since `41e614bb`; the RFC
   states none. The three readers are held to these rows as they stand.
10. *The Lean specification rounded an `F32` value twice.* Its binder took
   an integer argument for an `F32` parameter to `F64` and then to `F32`,
   and its typed literals held an `F32` literal at `F64`. The compiler's
   binder (`41e614bb`) and the reference's literals round once, from the
   written value, to `F32`. The two differ on an integer such as
   `2^62 + 2^38 + 1`, which rounds once to `2^62 + 2^39` and through `F64`
   to `2^62`; no generated argument was one, so no law saw it. Fixed here,
   with that integer as an argument shape of the binding law.
11. *The engine's `min` and `max` over a keyed group holding `-0.0` and
   `0.0` return the zero they met first.* The reference and Lean return the
   least and greatest value in the fixed value order, `-0.0` and `0.0`;
   the engine lowers them to DataFusion's `min` and `max`, which compare the
   two zeros as IEEE 754 does, equal, so on its grouped path the answer
   depends on the order rows arrive in (without a group key it returns
   `-0.0`). The GQ 3 RFC stated the fixed value order for `Order`,
   `distinct` and grouping, and left `min` and `max` unstated. Seen on the
   GQ 3 branch at `40d45263` (DataFusion 55.3). Settled on the GQ 3 branch
   by `e28de904`: `min` and `max` take the least and greatest value in the
   fixed value order, grouped or not, for `F32` and `F64` (contract
   `read:10`). The `hunt:` test that held it gave way to the branch's
   ordinary
   `law_engine_reference::min_and_max_over_both_zeros_follow_the_fixed_value_order`,
   which covers a group, the whole read, a correlated block and a `let`.
12. *No row comparison saw the sign of a zero.* The corpus's comparison
   (`omnigraph_gqt_core::canonical_json`) folds `-0` into `0` and rounds a
   float to twelve decimals, which is why no law reported finding 11. The
   harness's own comparisons, Lean against the reference and each reader's
   bound value against Lean's, used it too; they now compare a float by its
   bit pattern, and the two readers agree bit for bit. The GQ 3 branch
   took the same comparison for the engine against the reference
   (`eee15ffc`), so one function, `omnigraph_gqt_core::exact_row`, keys
   every computed row the laws compare.

Findings 8 and 9 stay open. Findings 6 and 10 are fixed here, 12 here and
on the GQ 3 branch; findings 1 to 5, 7 and 11 on the GQ 3 branch by the
commits named, and this RFC changes none of its semantics.

## Rollout

Each stage is independently useful and leaves the tree green. `implementation`
moves to `partial` when stage 0 merges.

| Stage | Contents | Needs |
|---|---|---|
| **0** the harness (this slice) | the specification of the relational operators, the bridge and its pin, the third oracle, the observations, the first theorems, three witnesses, the `Formal` job | the GQ 3 branch |
| **1** typing | a type judgment for terms and expressions in Lean, agreeing with the exported column types; the coincidence lemma (an expression's value depends only on the columns it reads); well-typed terms never reach the evaluator's untyped fallbacks | 0 |
| **2** rewrites | each planner rewrite as a Lean function on terms with a soundness theorem under a named observation: filter pushdown, with the proof that it stops at a `Cut` and at a term that can fail; `exists` as a semi-join; decorrelation; edge collapse as a term rewrite, its freshness and deadness read from the term. A Rust planner rule cites its theorem's name, and a test refuses a citation that names no theorem | 1 |
| **3** kernels | the executable's registry rows (`cast`, `round`, the string rows, `stddev`, `percentile`) and float `%`; the coverage floor raised with the measured share | 0 |
| **4** search | `Score`, `ApproxTopK` and `Fuse` with scorers and analyzers as parameters; section 4's population laws (eligibility before selection, target identity, windows apart) as theorems | 0 |
| **5** recursion | `Fix` over lattice columns; that the `T70` check on a term implies a monotone step; termination within the domain bound; a round budget overrun as a typed refusal; naive against semi-naive | 1; a decision on Mathlib |
| **6** the corpus | every direct-engine read step of the GQT corpus judged by Lean as well, and the nightly laws run with the oracle; the cost of encoding a snapshot per request measured | 3, 4 |
| **7** writes | the three sinks and a write's groups; one snapshot for a write's selections | 1 |
| **8** one reference | the decision whether Lean replaces `omnigraph-reference` as the corpus's oracle, against the gates of design choice 11 | 3, 4, 6 |
| **Q18** repeated edges | open question 18 of the GQ 3 RFC stated in Lean: edge distinctness as a row predicate over a pattern's edge columns, the reads whose rows it changes characterized, and a witness of the anchor matching itself | 1 |

## Unresolved questions

1. Whether the export stays a compiler module or moves behind a feature
   before the compiler crate's next release, since it is a public surface
   with one consumer.
2. Whether stage 5 takes Mathlib for its fixpoint theory or proves the finite
   case in core, decided by measured CI cost against proof size.
3. Whether the child process holds at corpus scale or the snapshot should be
   sent once per case; the first measurement is stage 6's.
4. Where a planner rule cites its theorem: an attribute on the rule, a table,
   or the rule's name.
5. Whether `Formal` becomes a required context once stage 2 makes a planner
   change depend on it.

## Decision log

- 2026-12-01: drafted with the first slice. The Lean specification is a
  second reading beside the reference interpreter, not its replacement; the
  bridge is a child process and derived JSON; the wire's constructor sets
  are derived on both sides and pinned to one file; Mathlib is not used.
- 2026-12-01: after a review found the Lean binder accepting a list for a
  float scalar, the binding rule became one table that the Lean binder
  interprets, with its consequences proved, and a law that holds the engine,
  the reference and Lean to the table on every declaration and every shape
  of argument (design choice 12). Open disagreements are listed by cell and
  cannot grow unseen.
- 2026-12-01: rebased on the GQ 3 branch's shared binder, exact float sums
  and `E7`. Every listed disagreement closed, and the Lean specification
  follows the decided sum, mean and round budget.
- 2026-12-02: rebased on the GQ 3 branch at `91d8624a`. The Lean binder and
  typed literals round an `F32` value once, as the compiler's binder does
  (finding 10), and the findings name the commits that settled them.
- 2026-12-02: rebased on the GQ 3 branch at `40d45263` (main's Lance 15 and
  DataFusion 55). The engine now keeps `-0.0` and `0.0` apart in every
  grouping path (`f213c345`), as Lean's grouping and `distinct` already did
  by bit pattern; nothing in the model changed for it. Lean's comparisons
  became exact (finding 12), which exposed finding 11.
- 2026-12-14: merged the GQ 3 branch at `628c9cad`, not rebased, since the
  pull request's history is public. It brings main's two further merges,
  the amendments and rulings (tests as elements of `match`, one spelling per
  name and option, `T68`'s drawn-column exemption), the `lint --fix` fix,
  property braces as parser sugar, and the user-facing name GQ. The core IR
  and the binding table did not move: the wire pin, the binding law's
  counts and `known.tsv` are unchanged, and braces lower to the written-out
  term (`every_surface_form_lowers_to_the_term_the_table_names`), so no
  Lean declaration changed. The harness's reads were respelled, which
  changed the witness cases' query text and no row. The branch settled
  finding 11 (`e28de904`) and took finding 12's comparison for the engine
  (`eee15ffc`), so the harness's `hunt:` test and its copy of `exact_row`
  are gone.
