# Branch protection on `main`

The [checked-in policy](../../.github/branch-protection.json) takes effect when
an administrator applies it. GitHub enforces the live branch rule, which can
differ from the file.

## Current policy

To see which checks the branch rule currently requires for a merge, run:

```bash
gh api repos/ModernRelay/omnigraph/branches/main/protection/required_status_checks --jq '.contexts[]'
```

The checked-in policy specifies these five status checks:

- `CI Gate`
- `Check Workflow Action Pins`
- `GQ Logic Tests`
- `Fix Regression Gate`
- `PR Title`

Checks are strict; under the merge queue the entry is built on the current
`main`, and GitHub does not require the author to update the pull request
branch first.

## CI Gate

`CI Gate` is the `ci_gate` job at the end of `ci.yml`. It needs every `ci.yml`
job that blocks `main`, runs under `if: always()` so it reports whatever those
jobs did, and hands their results to `scripts/ci_gate.py`, whose verdict is
the context. The jobs it needs, and so the jobs that block `main`:

- `classify_changes` (`Classify Changes`)
- `check_agents_md` (`Check AGENTS.md Links`)
- `workflow_action_pins` (`Check Workflow Action Pins`)
- `cargo_deny` (`Dependency Guard (cargo deny)`)
- `graph_vocabulary_guard` (`Graph Vocabulary Guard`)
- `fmt` (`Format (rustfmt)`)
- `lint` (`Lint (clippy)`)
- `test` (`Test Workspace`)
- `storage_upgrade_compatibility` (`Storage Upgrade Compatibility`)
- `test_aws_feature` (`Test omnigraph-server --features aws`)

A failed or cancelled job blocks the merge. The gate accepts a skipped job
only when its condition permits a skip for the event and change class. It
refuses unknown or missing jobs, unsupported events or refs, and invalid
classifier output. See the conditions in [the gate script](../../scripts/ci_gate.py).

To add, rename or remove a blocking job, update the gate’s `needs:` list
and the script’s table in the same pull request. `scripts/check-merge-group-triggers.py`, a step of `Check Workflow
Action Pins`, holds the two lists equal and pins the gate's wiring: `if:
always()`, no `continue-on-error` on the gate or on any job it needs, exactly
a SHA-pinned checkout and an unconditional `python3 scripts/ci_gate.py` step
with explicit `shell: bash` and the four expected `env:` values, and a
validator job with no condition, no dependencies and no error suppression that runs the validator
and the gate's self-test. The gate, its dependencies and the validator use
block-form job mappings so every guarded key can be inspected. The `needs:`
list accepts block and flow form, including multi-line flow lists.

`Check Workflow Action Pins` is required on its own and not only through the
gate: a gate edited to lose `always()` reports `skipped` when a dependency
fails, GitHub counts that skip as green, and the validator's red inside the
gate's `needs:` would be hidden by the very job it checks. Its own context
cannot be hidden that way. Disabling the validator and the gate in the same
pull request is what review is for: `.github/CODEOWNERS` does not cover
`.github/` or `scripts/`, and no approval is required, so that diff has a
history but no mechanical stop.

Read the [CI job guide](ci.md#pull-request-gates) to see which jobs run for a
change. Storage upgrade qualification and the dependency guard run for every
class. If a new RustSec advisory blocks all PRs, fix the lockfile or review
a `deny.toml` exception. The nightly dependency job checks `main` too.

`Test Workspace` blocks on pull requests and merge groups when engine input
changes. The format fence, RustFS S3 shards and Azurite are reporting
checks. Wait for them to finish on the PR and resolve a red result before
selecting **Merge when ready**. A failing post-merge run on `main` stops
merges until it is fixed or reverted.

The file also specifies:

- zero required approvals and no code-owner review gate;
- all review conversations resolved;
- linear history only;
- force pushes and deletion of `main` disabled;
- no administrator bypass (`enforce_admins: true`): the rule binds
  administrators too, and the pull request page offers no bypass checkbox.

Administrators configure the merge queue and its parameters on the rule page.

## Merge queue

Every merge into `main` goes through the merge queue with the squash method.
The queue takes a pull request once its required contexts are green, builds a
temporary `gh-readonly-queue/main/…` branch from the current `main` plus the
entries ahead of it, fires the `merge_group` event there, and merges only when
every required context has reported green on that branch. A required context
that never reports on the merge-group branch holds the entry until the queue's
status-check timeout removes it, so `ci.yml`, `gq-logic-tests.yml`,
`fix-regression-gate.yml`, and `pr-title.yml` list `merge_group` under `on:`, the `Format
(rustfmt)` and `Lint (clippy)` job conditions accept the event beside
`pull_request`, and `scripts/check-merge-group-triggers.py`, a step of `Check
Workflow Action Pins`, fails the build when a workflow owning a required
context loses the trigger, the job that owns a required context reads the
event without deciding on `merge_group`, or the gate's wiring drifts from the
shape above. The `if:` of a job inside the gate is not validated statically:
the table of `scripts/ci_gate.py` restates it, and a job the gate needs that
skipped on the queue where its `if:` says it runs makes the gate red there,
so the queue shows the gap instead of waiting it out. The
classifier diffs the merge group's own `base_sha` and
`head_sha` from the event payload; GitHub does not document whether that base
is `main`'s tip or the entry ahead, so an entry may run the work of the
entries ahead as well as its own, never less. A
context required only on the rule page and absent from the JSON is invisible
to the validator; if its workflow lacks the trigger, every entry stalls until
the timeout.

The format fence, Windows local-root tests, RustFS and Azurite integrations,
arm64 benchmark tests, deployment checks and vocabulary guard skip the queue
branch. The DST pinned suite reports there but does not hold the queue.

The PR metadata checks run the policy from `main` on `pull_request_target`.
The [PR gates](ci.md#pull-request-gates) describe their title, regression
and release-note rules. On `merge_group` the entry has no PR body:
`Fix Regression Gate` reports success, and `PR Title` checks the first line
of `merge_group.head_commit.message` after stripping the appended ` (#N)`.
A later title, body or label edit reruns the PR check only. It cannot change
the captured squash subject. GitHub does not document whether a newly red PR
check removes an already queued entry.

Landing a pull request: click **Merge when ready** once the reporting
contexts have reported; GitHub queues the pull request when its required
contexts are green. A queued entry whose merge-group checks fail, or that hits
the timeout, is removed and is not re-queued by itself: push the fix, wait for
the pull-request checks, click again (a flaky failure re-queues on the click
alone). An entry ahead that fails makes the queue rebuild the entries behind
it. A queue that was unticked and not re-ticked shows itself on every pull
request page: the button reads Squash and merge instead of Merge when ready.

Rule-page values, not carried by the JSON and set by an administrator to
match this list: merge method Squash and merge; build concurrency 5; minimum
entries to merge 1, or after 5 minutes; maximum entries to merge 5; **Only
merge non-failing pull requests** on (the removal rule above holds only with
it on; off, a red entry lands behind a green one); status-check timeout 90
minutes, above the 60-minute ceilings of `Test Workspace` and `Test
omnigraph-server --features aws` on a cold cache. `Storage Upgrade
Compatibility` has a 120-minute ceiling, so a run of it that outlasts the
queue timeout removes its entry.

A group merges as one push of `main` carrying one squash commit per entry, so
the post-merge runs (`Test Workspace`, the fence, the shards, Azurite, the
vocabulary guard) cover the whole group at once, and a
revert picks the entry's own squash commit out of that push.

Renaming a context required by the live branch rule also requires updating that rule:
the old name never reports again, so loosen the live rule first, land the
change (the JSON edit rides in the same pull request as the workflow edit;
the validator refuses the pair split), then re-apply the JSON; other pull
requests landing inside that window are not held to the loosened context.
For a job required only through the gate, update `needs:` and the script's
table in one pull request.

When `main` is red, prefer a pull request that fixes the cause and keeps the
job blocking. If a job the gate needs must stop blocking for a while (a
predecessor-release download, a dead action pin, a runner outage the fix
cannot remove), a pull request drops it from `needs:` and from the script's
table, and from every validator that separately requires it. For `Storage
Upgrade Compatibility`, `check-storage-upgrade-ci.py` also requires the job;
the two-list edit alone stays red. The remaining blocking jobs and all other
required contexts must still pass. Record the reason and the restoration in
the pull request, and restore every relaxed invariant together.

Two jobs need special handling. `classify_changes` supplies `run_full_ci` to
the gate and to other jobs, and `ci_gate.py` always requires its success.
Removing it from the two lists cannot make the gate pass: repair the
classifier, or revise the verdict and every dependent condition and output
binding together. `workflow_action_pins` cannot be relaxed by removing it
from the two lists either: its own context is required.

If the gate or the validator cannot execute at all (the checkout action or
the runners are down), no `needs:` edit helps, and the settings-based route
remains: an administrator unticks the context that cannot report on the rule
page, lands the fix, and restores the prior settings. Removing `CI Gate`
affects jobs required only through it. Jobs listed separately in the live rule
remain required. Hold unrelated merges during the change, then verify the
restored rule and queue settings. Unticking the queue alone changes
nothing, because the status requirement binds with or without the queue.
Untick the queue only for a queue-specific failure while the pull request's
own checks are green; without the queue, strict checks require the branch to
be current with `main`, so update it and let its checks re-run before Squash
and merge. These are settings edits an administrator makes by hand and
records in the pull request that needed them.

The branch protection endpoint that `scripts/apply-branch-protection.sh` drives
has no field for the queue, so it is set on the rule page and checked there
after every apply.

## Code owners

`.github/CODEOWNERS` names the reviewers GitHub requests for workspace
members: one anchored line per member directory (under `crates/`, `tools/`
and `skills/`), plus one for `/deny.toml`, the dependency allowlist. A member
without a line, like every other path, requests nobody. GitHub reads the copy on `main`,
requests the listed people when a pull request is opened ready for review,
marked ready, or gains a matching path in a later push, and never requests the
pull request's own author. Two handles on
one line means both are requested; when patterns overlap, the last matching
line wins. It is advisory only: `require_code_owner_reviews` stays false, so
nobody's approval is required and a green pull request merges as before.
Listed handles need write access to the repository. GitHub reports an invalid
line only on the file view and under Settings, never on a pull request, and
that line then requests nobody. Nothing in CI checks the file, so a crate added
to the workspace needs its line added by hand. Add or move your handle in a
normal pull request.

## Preview and apply

From the repository root:

```bash
DRY_RUN=1 ./scripts/apply-branch-protection.sh
./scripts/apply-branch-protection.sh
```

The script removes the JSON's explanatory `_comment` and updates
`repos/ModernRelay/omnigraph/branches/main/protection`. It requires an
authenticated `gh` token with repository-administration permission.

To change the policy (the five names or any other setting the JSON carries;
which jobs block `main` is changed in `ci.yml` instead, see CI Gate):

1. Update `.github/branch-protection.json` in a PR.
2. After merge, have an administrator run the apply script.
3. Compare the live state with the reviewed file:

```bash
gh api repos/ModernRelay/omnigraph/branches/main/protection
```

4. Open the rule page and confirm Require merge queue and the rule-page values
   in the Merge queue section are still set; the endpoint above does not show
   them. If any is unset, re-tick it and re-enter the values before the next
   merge.
