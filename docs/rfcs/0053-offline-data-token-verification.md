# RFC 0053: Offline data-token verification

> **Archived. Do not edit.** This page records what was decided and why, at the
> time it was decided. It does not describe current behavior. To change the
> decision, propose a new RFC. The full text is in this file's Git history.

**Outcome:** accepted and shipped. Two later decisions changed parts of it. The RFC
Identity credentials and applied policy authorization removed the list of
permissions that the first version of the credential carried. RFC 0059 replaced the
way the CLI chooses a managed cluster and its address.

## Problem

The server accepted only static tokens from its own configuration. A managed
service can sign users in, but the credential for that service must never be sent
to a graph server. The server needed to accept short-lived credentials from an
outside issuer, and to keep working while the issuer is unreachable.

## Decision

- The operator gives the server a public trust file at startup. The file names the
  issuer, its public keys, and the one cluster and storage root that it is valid
  for. The server refuses to start if the file is invalid or names another root.
- The credential is a short-lived signed token (a JWT with an ES256 signature). The
  server checks it offline. It makes no network call and keeps no token database.
- The formats of the credential and of the trust file are fixed and strict. An
  unknown field, a repeated field or an unsupported version refuses the whole
  thing.
- The actor is `principal:<id>`, taken from the signed credential. The caller cannot
  choose it.
- A valid signature proves only who the caller is. Every protected operation still
  needs a permit in the cluster's applied policy. With no policy, all of them are
  refused.
- A refused credential never becomes an anonymous request and never falls back to a
  static token. Static tokens can stay beside signed ones for emergency access, and
  they are matched first.
- A credential is checked when the request is admitted. A request that is already
  running continues after the credential expires.
- There is no immediate revocation. An issued credential works until it expires, or
  until the server restarts without its signing key.
- To change a key, restart the server with the old and the new key together. Keep
  the old one until every credential signed with it has expired.
- Whoever supplies the trust file is responsible for naming the right account and
  cluster. The server does not read the managed service's private records to check.
- The CLI keeps the data credential in the operating system's keychain, apart from
  the sign-in session. Ordinary data requests need no call to the issuer. Signing
  out does not cancel a data credential that was already issued.
- The CLI does not repeat a write whose answer was lost. It can send a load again
  only when the server's answer proves that the load was refused before it started.

## Rejected

- **Ask the issuer about each token, or fetch its keys over the network.** Serving
  would then depend on the issuer.
- **Put the credentials in the static-token store of each graph.** That adds state
  for rotation and expiry, which a signed credential already carries.
- **Treat a valid signature as full permission.** That bypasses the policy, and it
  could allow actions that the owner of the graph never granted.
- **Read the managed service's private identity format in the server.** It would tie
  the open-source server to one way of creating clusters.
