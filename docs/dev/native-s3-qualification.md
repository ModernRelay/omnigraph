# Native S3 qualification

**Audience:** the release maintainer, and an operator who writes the serving
role's IAM policy
**Authority:** the S3 permissions that boot and takeover need, and the manual
qualification run against AWS; the takeover design is in
[server takeover and recovery](../decisions/2026-11-29-server-state-transitions-and-recovery.md)

## Permissions

In addition to normal graph access, boot and takeover need `s3:GetObject`
on the control objects and lease records and `s3:ListBucket` for lease
observation and confirmed absence. The serving role uses these conditional
`s3:PutObject` requests under `__cluster/`.

| Object | Required write |
|---|---|
| `lock.json` | Create with `If-None-Match: *`. Acquisition from a released or superseded owner and clean release both use `If-Match` on the ETag read. A successful release leaves a released marker at the key. |
| `lease/<lock-id>/beat-<seq>.json`, `lease/<old-lock-id>/superseded.json` | Create with `If-None-Match: *` to renew a lease or initiate ordinary takeover, respectively. |
| `state.json` | Replace the existing ledger using `If-Match` on its ETag. Fresh bootstrap alone also needs create-if-absent permission. |
| `operations.json` | On confirmed absence, create with `If-None-Match: *`. Stamp a valid existing record with `If-Match` on its ETag. Both writes are boot requirements even when no recorded operation is requested. |

Lease maintenance also uses `s3:DeleteObject` under `__cluster/lease/*`.
After acknowledging beat `n`, the owner advances its deadline and tries to
prune beat `n−2` when it exists. The next renewal takes priority when due.
Failed or interrupted pruning can leave an old beat until clean release.
On clean shutdown it stops renewal, lists and deletes its lease directory's
contents, then issues a delete for the exact `lease/<lock-id>` key. If
directory cleanup returns an error, the owner logs it and proceeds to the
checked release of `lock.json`.
Repeated pruning failures grow the live owner's directory. A successor
lists the whole directory on each observation. Beats left after a clean
release are inert. Takeover intentionally retains the predecessor's
directory and supersession marker.
[Lease renewal](../../crates/omnigraph-cluster/src/lease.rs) ·
[Checked release](../../crates/omnigraph-cluster/src/admission.rs) ·
[Lease cleanup](../../crates/omnigraph-cluster/src/store.rs)

Qualify the effective serving role with conditional writes on the keys
above and lease cleanup scoped to `__cluster/lease/*`. Keep deletion of
`lock.json`, `state.json` and `operations.json` denied for that role.
Use a fresh prefix for each trial. Run any required administrative
ownership transfer in the deployment recovery case under its own role.

- Boot with recorded operations disabled, first with an absent operation
  record and then with a valid existing record. Verify both stamps and
  readiness in each run. Let a lease reach beat 2, verify beat 0 disappears,
  and cleanly release it. Verify the owner's current lease keys are gone
  and `lock.json` holds its released marker.
- Repeat with access denied only for lease deletion. After S3 refuses the
  prune, verify a later beat succeeds and beat 0 remains. A clean shutdown
  must report the cleanup warning, leave the beats visible, and still
  publish its released lock marker.
- Deny creation of the supersession marker on a held, silent lease.
  The successor must report a permission failure before acquiring the lock
  and leave both stamps intact. Separately deny the conditional PUT on a
  valid operation record. The ledger keeps its completed successor stamp,
  the operation record keeps the predecessor stamp, and startup reports a
  permission failure before readiness.

The deployment operator owns hosted IAM policy, rollout order and
qualification with the deployed serving role. It qualifies clean boot even
with recorded operations disabled and qualifies takeover before enabling
it. Omnigraph owns the native request contracts and their AWS tests.

## Manual release qualification

Before publishing AWS takeover support
for the first time, and whenever its lock, stamp or claim protocol changes,
the release maintainer runs the ignored
[CLI real-server test](../../crates/omnigraph-cli/tests/integration/cli_cluster_e2e.rs)
from a clean checkout of the candidate on Unix. It needs Python 3.9 or
later, AWS CLI v2, and temporary access through a profile or another AWS
credential provider that can assume these five distinct roles.

| Set this environment variable | Role for the disposable test prefix |
|---|---|
| `OMNIGRAPH_S3_TEST_ADMIN_ROLE_ARN` | Bootstrap a fresh cluster, inspect its objects and perform exact-ID recovery after the writers have stopped. |
| `OMNIGRAPH_S3_TEST_SERVE_ROLE_ARN` | Use the graph, conditional writes and lease cleanup described above. |
| `OMNIGRAPH_S3_TEST_DENY_LEASE_DELETE_ROLE_ARN` | Same as the serving role with deletion denied under `__cluster/lease/*`. |
| `OMNIGRAPH_S3_TEST_DENY_SUPERSEDE_ROLE_ARN` | Same as the serving role with creation of `__cluster/lease/*/superseded.json` denied. |
| `OMNIGRAPH_S3_TEST_DENY_OPERATION_STAMP_ROLE_ARN` | Same as the serving role with the conditional replacement of an existing `__cluster/operations.json` denied. |

Set `AWS_REGION`, `OMNIGRAPH_S3_TEST_BUCKET` (a regional general-purpose
bucket) and `OMNIGRAPH_S3_TEST_PREFIX` (a disposable prefix). The admin
role's account is the expected bucket owner. For a cross-account bucket,
set `OMNIGRAPH_S3_TEST_BUCKET_OWNER` to its 12-digit account ID. Use a
bucket lifecycle rule for cleanup. Each invocation creates a unique
prefix and leaves the objects available for inspection.

```bash
set -euo pipefail
export OMNIGRAPH_RELEASE_CHANNEL=edge
export OMNIGRAPH_SOURCE_VERSION="$(git rev-parse HEAD)"
cargo build --release --locked --target-dir target -p omnigraph-server --features aws
env "CARGO_BIN_EXE_omnigraph-server=$PWD/target/release/omnigraph-server" \
  cargo test --release --locked --target-dir target -p omnigraph-cli --test integration \
  cli_cluster_e2e::native_aws_s3_takeover -- --exact --ignored --nocapture \
  2>&1 | tee native-aws-s3-takeover.log
grep -Eq '^test result: ok\. 1 passed; 0 failed; 0 ignored;' native-aws-s3-takeover.log
```

Keep the log with the release qualification record. It identifies the
candidate, verified regional AWS endpoint, prefix, individual cases and
S3 request IDs. The test passes only when six crash orderings and four
permission trials complete. The servers use the candidate’s default lease
for renewal and takeover. They send signed requests through
a loopback fixture that forwards them to the regional S3 endpoint over
verified HTTPS. The [RustFS CI job](../../.github/workflows/ci.yml)
exercises the emulator and runs the offline tests for the fixture.

For the three crash cases, hold the outgoing conditional request in a test
fixture outside its sender. Once the fixture has the full request, kill the
server with `SIGKILL`, wait for its exit, and let the successor acquire the
normal lease. At the specified point, forward the original signed request
to S3 while its signature is valid. Record the key, precondition and S3
response. A losing PUT must fail its precondition on that key. An
authentication or transport error fails the test. A configured qualification
run fails if any case skips or uses an S3-compatible emulator.

1. **Branch publication.** Seed acknowledged commits on `main` and a peer
   branch. Hold A's next manifest PUT. In one run deliver it before B's
   claim lands. B's first authenticated read must show A's new row. Verify
   that A's commit is the head of `main`, occurs once in history and has
   the original head as its parent. In a second run deliver it after the
   claim. S3 rejects the stale create, `main` retains its original graph
   commit and the row is absent. B's next write succeeds. In both runs
   verify the acknowledged rows and ancestry on both branches and the
   peer's original head.
2. **Deployment acceptance.** In a separate run hold A's conditional PUT
   accepting deployment D. If it wins before B's ledger stamp, ordinary
   startup reports `cluster_deployment_outstanding` and cannot serve.
   After the documented recovery checks, reconcile D by exact ID and
   verify its retained input and result on restart. If B stamps the clean
   ledger first, S3 rejects A's PUT, D is absent and B serves.
3. **Crash between stamps.** Start with both records stamped `(A, g)`,
   where A is the lock ID and g is its generation after fresh bootstrap.
   Hold A's PUT adding a known operation ID to the valid record and kill A.
   Let S3 commit B's `state.json` stamp, hold
   its successful reply in the fixture, and kill B before it can send
   its `operations.json` stamp. Verify the fixture saw no operation PUT
   from B and read the objects directly. The ledger must contain
   `(B, g+1)` and the operation record must still contain `(A, g)`. Admit C.
   In one run, park C after it stamps the ledger and reads the operation
   record. Deliver A's PUT, wait for S3 to accept it, then release C.
   C's first operation stamp conflicts. C rereads and preserves the operation
   exactly once under its original ID. In the other run deliver A's PUT
   after C's stamp. S3 rejects it and the ID stays absent. Inspect the
   durable record before any status lookup can settle it. In both runs
   assert that `state.json` and `operations.json` each contain `(C, g+2)`,
   the ledger's deployment history and `state_revision` survived, and C
   can serve a graph write after claiming `main`.

