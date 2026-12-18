# RFC: Organization M2M applications in the CLI

> **Archived. Do not edit.** This page records what was decided and why, at the
> time it was decided. It does not describe current behavior. To change the
> decision, propose a new RFC. The full text is in this file's Git history.

**Outcome:** accepted and shipped in PR #1546.

## Problem

An M2M (machine-to-machine) application is the identity that an unattended
workload signs in with, using a client id and a client secret. Administrators
had to create it and change its secret in the identity provider's own tools. The
steps that decide whether it is safe were outside the CLI: which organization
owns it, which permissions it has, which actor a policy must name, and where the
secret goes.

The service shows a client secret once and never again. A lost response can
therefore lose the secret, and careless output can leak it. Changing a secret
must not cut off a running workload.

## Decision

- `organization m2m-applications` lists, creates and deletes applications and
  rotates their secrets. An administrator runs it from their own profile. It
  adds nothing to the Omnigraph server.
- An application is an identity, not a permission. Creating one gives no access
  to any graph until a cluster's policy names its actor. Deleting one changes no
  policy, and tokens already issued last until they expire.
- A secret goes to one place: a file the administrator names, readable only by
  its owner. It never appears in output, JSON, errors, logs, saved requests or
  the configuration.
- The file is prepared before the first remote change, so a folder that cannot
  be written stops the command while nothing exists yet. Symbolic links and
  existing files are refused, though replacing a file can be allowed. A replaced
  file keeps its owner, or the command refuses.
- Every change needs an idempotency key from the caller. The CLI records each
  finished step, so a retry continues where it stopped. It never creates a
  second application or a second secret.
- If a secret was created but not delivered, the CLI says so and gives its id.
  It does not create a replacement by itself.
- `create` can add a profile for the application, and does this before it
  creates the secret. A lost secret can then be replaced by a rotation through
  that profile.
- Rotation writes the new secret, signs in with it, and only then revokes the
  old one. If the sign-in fails, nothing is revoked.
- Rotation proves and revokes only while the file still holds the secret it
  wrote. If someone has restored an older secret, it refuses and revokes
  nothing.
- If there was exactly one earlier secret, rotation revokes it. If there were
  several, it refuses before any change until the caller names the ones to
  revoke.

## Rejected

- **Print the secret, or offer to.** Terminals, CI logs and agent transcripts
  keep output, and the secret cannot be shown again.
- **Store it in the configuration or the system keychain.** The configuration is
  shared and copied. Machines that run unattended workloads often have no
  keychain.
- **Revoke every earlier secret on rotation.** It would cut off another machine
  that uses one of them, which is why an application can have several.
- **Revoke before testing the new secret.** A delay at the provider or a bad
  file would leave the workload with no working secret.
- **A new top-level command.** Applications belong to an organization just as
  members do, with the same permissions and the same retry rules.
- **Use `--profile` for the application's profile in a rotation.** That flag
  already means the administrator who runs the command.
- **Make an idempotency key when none is given.** A printed key is easily lost,
  and that is exactly when a retry needs it.
- **Keep the progress records in the existing file for organization requests.**
  An older CLI checks that file strictly, and would then refuse every
  organization change.

## Left out

- Creating or rotating a secret on a platform without owner-only file
  permissions. It is refused, because no automated test covered such a platform.
- A rotation that keeps the old secret for a while, for several machines that
  share it. This stayed an open question.
