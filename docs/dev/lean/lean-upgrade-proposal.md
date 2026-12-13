# Lean policy audit upgrade proposal

**Test what a caller can observe across requests.** A caller who cannot query
`main` can create a branch from it and read the inherited snapshot if their
combined grants allow both steps. A later write to `main` leaves the fork
at its original head. The [audit](README.md) now compares that sequence
with the in-process server alongside the individual policy decisions.

`Contract: keeps E6, branch:1, branch:4`. The [contract](../contract.md#decisions)
leaves D9 open. The advisory runs on applied policies in `policy validate`
and on candidates in `cluster validate` and `cluster plan`. A finding is
advisory by default. The cluster policy can require
[deployment invariants](README.md#deployment-invariants).

## Implementation status

Sections 1–8 are implemented. The separate proof of equivalence with Cedar
remains deferred. The Lean sources
live in [verification/lean](../../../verification/lean/) in the same checkout
as the policy engine. See [the audit guide](README.md#reproduce) for commands
and proof boundaries.

| Acceptance criterion | Evidence in the default check |
|---|---|
| §1 Server observations | [Lean operations](../../../verification/lean/OperationTable.lean) compared with [HTTP cases](../../../crates/omnigraph-server/tests/integration/auth_policy/operations.rs), including snapshot identity |
| §2 Several rules | [Seeded generator](../../../verification/lean/Generate.lean) with 500 distinct accepted policies and 100 invalid inputs |
| §3 Sensitivity | [104 single changes](../../../verification/lean/Mutations.lean) compiled and detected by a differing row |
| §4 Exact reasons | [Fixed](../../../verification/lean/DecisionTable.lean) and generated cases checked by [the Rust example](../../../crates/omnigraph-policy/examples/decision_table.rs), with `matched_minimum` and `no_match_iff_denied` proved in Lean |
| §5 Cedar | [Duplicate-permit proof](../../../verification/lean/Policy.lean) and [statement of assumptions](README.md#relationship-to-cedar) |
| §6 Indirect reads | [Soundness and completeness](../../../verification/lean/Branches.lean) for the caller under `seesRows`, plus comparison of all witnesses and their granting actions and rule IDs |
| §7 CI | [Test Workspace](../../../.github/workflows/ci.yml) runs the check on full CI builds |
| §8 Changes over time | [Temporal proofs](../../../verification/lean/Temporal.lean), 25 observations across twelve [live policy deployments](../../../crates/omnigraph-server/tests/boot_settings.rs) and [permission and fork changes](../../../verification/lean/TransitionTable.lean) checked against Rust |

The original review on 2026-12-13 at `a544031e` compared 390 fixed inputs.
The expanded matrix adds reversed rule IDs, export-only cases and
multiple witnesses with overlapping grants. Its
single-action grid covers all 16 source and target scope pairs with fixed group membership.
The generated cases extend coverage without exhausting all possible rules
or proving the Rust implementation correct.

## Acceptance criteria

### 1. Compare operations with the server

Extend [the HTTP policy suite](../../../crates/omnigraph-server/tests/integration/auth_policy.rs)
using [shared fixtures](../../../crates/omnigraph-server/tests/support/mod.rs).
Run the same cases through Lean and the in-process server. Compare a stable
table of case, actor, operation, authorization outcome and observed snapshot.
Use symbolic snapshot labels derived from equality of real commit IDs.
Keep HTTP status, response content and state assertions in Rust.

Start with the exact `forkPolicy` used by `fork_observation` and
`transfer_without_source_read`. The overlapping-groups fixture uses a
different policy. For each transfer from protected `main` to an unprotected
destination, verify that `member` cannot query **or export** the live source,
can perform the transfer and can query the destination.

| Case | Required observations |
|---|---|
| Named fork | The source head at creation, the creation receipt and the first query of the fork name the same commit. Advance the source with a separate writer. The fork still returns the original commit and rows. |
| Overlapping groups, blind creator and export-only reader | Check grants separately and combined. Include a creator who cannot read either branch. Exercise an actual export for a caller who cannot query the destination. |
| Merge and preview | Preview requires both reads. Publication requires `branch_merge`. Exercise both directions of `preview_independent` and verify a nonconflicting source change reaches the target. |
| Load | A missing target with explicit `from` needs `change` and `branch_create`. An existing target needs only `change`. A missing target without `from` is a separate missing-branch case. |
| Stored query or mutation | Add a fixture with `invoke_query`. Run an authorized call first to establish that the query exists. Missing invocation permission returns 404. Missing inner `read` or `change` returns 403. |

Require an actual authorization denial where expected. Invalid requests,
missing fixtures and merge conflicts must fail the comparison. For denied
writes, verify the branch set and heads are unchanged. Distinguish a load
failure after a successful fork ([D14](../contract.md#decisions)).

**Done when** the tables agree on the current behavior in both theorems and
the cases above. Both theorems also include a refusal under `guarded`, the
proposed [#1586](https://github.com/ModernRelay/omnigraph/pull/1586) rule.
Keep that clause in Lean until a server build implements the guard.

Lean models authorization for merge and load. Rust owns assertions about
their resulting data. Keep `edit` with [cluster authorization](../../../crates/omnigraph-cluster/src/authorization.rs).
It models who can propose an effective policy change on an initialized
cluster. A manager's candidate can still fail validation. The
[authority checks](README.md#who-can-grant-themselves-access) cover both
cluster owners and delegated graph policy changes. Compare the escalation
warnings for all subsets of the four deployment permissions.

### 2. Generate policies with several rules

Use a deterministic generator in standard Lean. Give the script a seed and
count. Emit each policy and its expected results, then load it through the
corresponding Rust loader. Include overlapping groups, redundant grants,
multi-action rules, empty protected lists and separate server and cluster
actions in a cluster bundle. Exercise invalid combinations separately.

**Done when** at least 500 distinct accepted policies agree across the three
loaders in the default run. Count rejections separately and compare them too.
On a mismatch print the seed, case number, loader, input and differing result.

### 3. Check which mistakes the comparison detects

Run the unmodified model first. In temporary copies, substitute each other
branch slot in `Action.axis` and resource kind in `Action.resource` for each
action. Flip each entry of the `Scope.admits` truth table individually.

**Done when** all 57 slot changes, 38 resource changes and nine scope changes
compile as executable definitions and produce a differing row. Report the
first differing row for each change and list any survivors. A broken build
is a test failure and earns no credit for detecting a changed decision.

### 4. Compare the exact matching rule

[PolicyEngine::evaluate](../../../crates/omnigraph-policy/src/lib.rs) maps Cedar's
determining policies back to original rule IDs and takes the lexicographic
minimum. Preserve those IDs alongside the Lean rules. For each request,
compute the minimum ID among rules satisfying `Rule.grants`.

**Done when** Lean and Rust agree on the Boolean and `matched_rule_id` for
every request in the fixed and generated policy sets. An allow must name the
minimum. A denial in this permit-only fragment must have no ID. Include two
matching rules in reverse lexical order. Keep `may_act_on_graph` Boolean.
Report evaluation errors separately from denials.

### 5. State which Cedar results apply

Relate [Cedar's authorization proofs](https://github.com/cedar-policy/cedar-spec/blob/b182068fb59ab06789b565e177156b7abceeafce/cedar-lean/Cedar/Thm/Authorization.lean)
to [the local proofs](../../../verification/lean/Policy.lean) in the audit README.

| Cedar result | Local obligation |
|---|---|
| `allowed_only_if_explicitly_permitted`, `default_deny` | Cite beside `allows_iff`, `compile_correct` and `deny_iff`. |
| `unchanged_allow_when_add_permit`, `forbid_trumps_permit` | State the permit-only and fixed-classification assumptions of `monotone`. |
| `order_and_dup_independent` | Extend `order_independent` with a proof that repeating a permit preserves the Boolean. A new rule ID can change the diagnostic. Duplicate actions in one rule remain invalid. |
| `determiningPolicies_of` | Cedar reports satisfied permits on allow and satisfied forbids on deny. Omnigraph selects one ID as described in §4. |

[Cedar's typechecking theorem](https://github.com/cedar-policy/cedar-spec/blob/b182068fb59ab06789b565e177156b7abceeafce/cedar-lean/Cedar/Thm/Typechecking.lean)
requires successful typechecking and a request and entities conforming to a
well-formed environment. Omnigraph runs strict validation. Its generated
conditions use group membership, identifier equality and Boolean context
checks. They contain no extension calls, arithmetic or entity attribute reads.

**Done when** the duplicate-permit proof replays and the README records
which assumptions have evidence. Keep request construction and evaluation
errors outside the proof until the environment and translation are justified.
Distinguish direct consequences of definitions such as `guard_suffices` from
equivalences such as `compile_correct` and `checkCaller_iff`.

### 6. Explain possible indirect reads

[The CLI's `policy validate`](../../../crates/omnigraph-cli/src/commands/control/mod.rs)
inspects applied policies. Candidate checks use the same analysis.
Each warning describes a possible transfer. It checks a single caller across
all groups, counts both query and export, and considers future branches.
These choices answer three questions for the diagnostic.

- **Whose access matters?** `checkCaller` combines all of one actor's grants.
  Its path theorem covers chains initiated by that same actor under a fixed
  policy. `AudienceSafe` covers every destination reader, including deliberate
  sharing by a different publisher.
- **What counts as seeing data?** `reads` covers queries. `seesRows` includes
  export. The export-only example distinguishes them.
- **Which transfers are feasible?** Supply the operations and possible pairs
  of branch classes. If only `main` is protected, a new protected branch is
  impossible. State any conservative assumptions about future branches.

**Done when** the diagnostic reports every violating actor, operation,
source and destination class, together with all contributing rules and
groups. Prove that every witness violates the chosen implication, every
violation has a witness in the report and the report is empty exactly
when `checkCaller` passes. Compare the paths, actions and rule IDs with
Rust on generated cases. Check group names in Rust after rule lookup.

An operator can opt into `no_indirect_reads` to reject a candidate policy
with any such finding. This checks the entire policy at deployment.
The [comparison table](../../../verification/lean/InvariantTable.lean)
also covers enabling and removing constraints and the distinction between
bootstrap and later permission changes.

### 7. Run the baseline in CI early

Run [check.sh](../../../verification/lean/check.sh) in the existing
[full CI workflow](../../../.github/workflows/ci.yml) with the pinned
toolchain. Include the operation comparison.
Narrow filters on the policy crate and handlers would miss changes to the
engine, cluster, lockfile or toolchain.

**Done when** a failed proof, kernel replay, axiom audit or comparison fails
the job and the log identifies the failing check or differing case.

### 8. Changes over time

Track branch lifetimes and commits independently of protection class. Use
the grants and classification in effect when each new request is admitted.
Removing `branch_create` alone prevents a new fork and leaves the inherited
snapshot on an existing fork. Query and export each require their own current
permission. Compare those results with one running server across changes
to membership, grants and protected names.

**Done when** the model proves which snapshot survives unrelated changes,
distinguishes name reuse, and states what additional assumption extends the
caller guarantee to a chain of forks across policy changes. Include a server
case where two individually warning-free policies expose an inherited
snapshot in sequence. The [audit](README.md#changes-over-time) explains why
checking one policy misses this case and [what the comparison can detect](README.md#comparing-two-policies).

## Deferred proof of equivalence with Cedar

Keep the main audit standalone. For a separate
proof, pin the [tested Cedar revision](https://github.com/cedar-policy/cedar-spec/blob/b182068fb59ab06789b565e177156b7abceeafce/cedar-lean/lean-toolchain)
and its dependencies. It uses Lean and Batteries 4.36.0. The full upstream
directory contains 408 Lean files. [Cargo.lock](../../../Cargo.lock) pins
Rust Cedar 4.11.2, whose [corresponding spec tag](https://github.com/cedar-policy/cedar-spec/blob/v4.11.2/cedar-lean/lean-toolchain)
uses Lean 4.30.0. Explain the semantic differences relevant to the generated
fragment before relying on the newer revision.

The proof would relate `allows` on compiled rules to Cedar's `isAuthorized`
for translated policies, entities and requests under explicit assumptions.
The Rust compiler and server call sites would still need independent checks.
