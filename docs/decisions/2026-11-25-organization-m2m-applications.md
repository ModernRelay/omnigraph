# Organization M2M applications in the CLI

**Decides:** `omnigraph organization m2m-applications` administers the client applications that unattended workloads sign in as, and a disclosed client secret reaches exactly one place, a named owner-only file.
**Contract:** keeps E6
**Code:** `crates/omnigraph-cli/src/managed/organization/m2m_applications.rs`, `crates/omnigraph-cli/src/managed/organization/custody.rs`, `crates/omnigraph-cli/src/credential_sources/oauth.rs`
**Held by:** `crates/omnigraph-cli/tests/integration/cli_cluster.rs`

## Context

An unattended workload signs in with a client ID and a client secret through
an `oauth_client_credentials` profile. Operators had to create that
application and rotate its secret in the identity provider's own tools. The
steps that decide safety were outside the CLI: which organization owns the
application, which permissions it carries, which actor ID a policy names, and
where the secret goes. The managed control plane discloses a client secret
once and never again, so delivery and uncertain outcomes decide whether a
secret is lost or leaked. Rotation must not cut a workload off.

## Decision

- Four commands extend `organization`: `list`, `create`, `secret rotate` and
  `delete`. They run from the administrator's profile, refuse `--target`,
  `--graph` and `--as`, and add no Omnigraph server endpoint.
- An M2M application is an identity, not a grant. Creating one changes no
  Cedar policy. Deleting one leaves policy and issued tokens as they are.
- The transport strips every `client_secret` field. Secret generation is the
  one call that keeps it. The command moves it at once into a type with no
  `Debug`, `Display` or `Serialize`, so its only use is the file write.
  Output is built from validated structures, never from the response body.
- The file is staged owner-only in the destination directory before the
  first remote write, then written, synced and renamed. The CLI refuses a
  symbolic link, a directory, a path with no file name, and a path that
  coincides with another file the CLI writes. A replacement keeps the old
  file's owner and group or refuses. Platforms without Unix permission bits
  refuse `create` and `secret rotate` before any request.
- Every write needs `--idempotency-key`. The CLI derives one key per remote
  write from it and records progress after each step in
  `m2m-applications.json`. A retry resumes at the first unrecorded step and
  never creates a second application or secret.
- A delivery is recorded as a salted SHA-256 of the value written. A secret
  the request did not record as delivered refuses with
  `m2m_application_secret_undelivered`. The CLI never generates a
  replacement on its own.
- `create` writes the profile before it generates the secret, so a rotation
  through that profile recovers a lost secret.
- Rotation lists the secrets before it generates one and decides once what
  to revoke: the IDs `--revoke` names, else the single earlier secret, else
  nothing. Several candidates and no `--revoke` refuse before any write.
- Rotation revokes only after a token exchange with the bytes in the file
  succeeds. A failed exchange revokes nothing
  (`m2m_application_secret_unproven`). A file that no longer holds the
  delivered value refuses (`m2m_application_secret_file_changed`).
- `delete` takes an exact client ID or name, refuses an ambiguous name, and
  follows the CLI's destructive-write confirmation.
- The user guide is
  [M2M applications](../user/cli/managed-m2m-applications.md).

## Rejected

- **Printing the secret, or a stdout option:** terminals, CI logs and agent
  transcripts keep stdout, and the secret cannot be disclosed again.
- **The operator configuration or the OS store:** the configuration is
  shared and refuses literal secrets, and unattended hosts usually have no
  OS store.
- **Revoking every earlier secret on rotation:** it cuts off any other host
  that holds one.
- **Revoking before proving:** a provider delay or a bad file would leave
  the workload with no working secret.
- **A new top-level command family:** it would duplicate profile selection,
  scope refusal and request custody, and split one concept across two trees.
- **`--profile` as the application profile in `rotate`:** the flag already
  selects the administrator, so it would mean the caller in one command and
  the subject in the next.
- **A generated idempotency key:** a key printed on stderr is lost exactly
  when a retry needs it.
- **Progress records in the organization custody file:** an older CLI
  validates that file strictly and would refuse all organization writes.
