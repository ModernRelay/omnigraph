# Identity trust files

A server can accept short-lived credentials from an outside issuer. A public
JSON file, mounted on the server, says which issuer to trust and which cluster
the trust is for. There are two formats, one for each kind of credential:

| Credential | Server option | File |
|---|---|---|
| Signed data credential | `--data-token-trust FILE` | [Data credential trust](#data-credential-trust) |
| OIDC access token | `--oidc-identity-trust FILE` | [OIDC identity admission](#oidc-identity-admission) |

This page is the reference for whoever writes these files.
[HTTP server](server.md#signed-data-credentials) explains when to use them. Both
files are normally machine-written. Neither contains a secret or a graph
permission: [policy](policy.md) decides what an identity can do.

## Rules for both files

- The file is a regular file. A symbolic link to one is accepted.
- An unknown field, a repeated field or a value out of bounds refuses the whole
  file. At startup, that stops the server before any graph opens.
- `canonical_root` must equal the storage root the server resolves from
  `--cluster`, byte for byte, in at most 4,096 bytes. A local root is an absolute
  path written as a `file://` URI.
- An identifier (`account_id`, `cluster_id`, `cluster_incarnation` and every
  principal id) is 1 to 128 ASCII letters, digits, `_` or `-`.

- A URL is written in its normalized form: lowercase host, no default port such as
  `:443`.

The server does not check that the account, cluster and incarnation are the
right ones for that storage root. Whoever writes the file is responsible for
that.

## Data credential trust

The file is read once, at startup, and is at most 64 KiB. Changing it needs a
restart.

```json
{
  "version": 1,
  "canonical_root": "s3://customer/root",
  "account_id": "account-1",
  "cluster_id": "cluster-1",
  "cluster_incarnation": "incarnation-1",
  "issuer": "https://control.example",
  "audience": "urn:omnigraph:data:cluster-1",
  "keys": [
    { "kid": "<64 lowercase hex characters>", "public_key_pem": "<SPKI PEM>" }
  ]
}
```

| Field | Rule |
|---|---|
| `version` | `1` |
| `issuer` | An origin with no path or trailing slash, at most 2,048 bytes. `https`, or `http` for `localhost`, `127.0.0.1` and `[::1]` |
| `audience` | Exactly `urn:omnigraph:data:<cluster_id>` |
| `keys` | 1 to 4 different ECDSA P-256 public keys |
| `keys[].kid` | The SHA-256 of the key's DER-encoded SPKI, in lowercase hex |

### The credential

A credential is a JWT of at most 8,192 bytes. Its header has exactly three
fields: `typ` is `JWT`, `alg` is `ES256`, and `kid` names a key in the file. The
signature is the 64-byte form that JWTs use. Some signing services return an
ASN.1 DER signature, which must be converted first. The claims are exactly these:

| Claim | Rule |
|---|---|
| `version` | `2` |
| `iss`, `aud`, `account_id`, `cluster_id`, `cluster_incarnation` | Equal to the file |
| `sub` | The principal id. The server's actor is `principal:<sub>` |
| `principal_kind` and `assurance` | `human` with `verified_human`, or `automation` with `verified_workload` |
| `iat`, `exp` | Unix seconds. `exp` is 60 to 86,400 seconds after `iat`. `iat` can be at most 30 seconds in the future. Expiry has no grace period |
| `jti` | An identifier. It is a label: the server does not check that it is new |

A credential with any other claim is refused, a permission claim included. It can
be used many times until it expires.

### Rotate a key

1. Add the new key beside the old one and restart the server.
2. Start signing with the new key.
3. Keep the old key for at least 86,430 seconds after its last use, then remove
   it and restart.

## OIDC identity admission

The file is at most 256 KiB. The server reads it again every five seconds, so a
publisher can replace it while the server runs.

The `organization_id`, each key's `kid` and each principal's `subject` must be
nonempty strings without control characters. Lengths are measured in UTF-8 bytes.

```json
{
  "version": 1,
  "revision": 42,
  "generated_at": 1765965600,
  "expires_at": 1765965900,
  "issuer": "https://login.example",
  "audience": "https://graphs.example.com",
  "organization_id": "org_123",
  "account_id": "account-1",
  "cluster_id": "cluster-1",
  "cluster_incarnation": "incarnation-1",
  "canonical_root": "s3://customer/root",
  "keys": [
    { "kid": "key-1", "kty": "RSA", "alg": "RS256", "use": "sig", "n": "<base64url>", "e": "AQAB" }
  ],
  "principals": [
    { "subject": "user_456", "principal_id": "alice" }
  ]
}
```

| Field | Rule |
|---|---|
| `version` | `1` |
| `revision` | A positive number that grows with every change |
| `generated_at`, `expires_at` | Unix seconds, at most 300 seconds apart. `generated_at` can be at most 30 seconds in the future, and `expires_at` must not have passed |
| `issuer`, `audience` | `https` URLs of at most 2,048 bytes, with no user, query or fragment |
| `organization_id` | At most 512 bytes |
| `keys` | 1 to 4 RSA keys of 2,048 to 4,096 bits with different `kid` values. `kid` is at most 128 bytes, and the exponent is 65537 or 3. `n` and `e` are base64url without padding. Copy only the six fields shown: an extra field from a provider's key set, such as `x5c`, refuses the file |
| `principals` | At most 1,000. Each `subject` (at most 512 bytes) and each `principal_id` appears once |

### Replace the file

Publish each update as a whole file, atomically. The server accepts an update
only when:

- the issuer, audience, organization, account, cluster, incarnation and root are
  unchanged. Changing one needs a restart;
- `revision` and `generated_at` do not go backward;
- a file with the same `revision` has the same bytes.

If an update is refused, the server logs a warning and keeps the last good file
until that file's own `expires_at`. After that it answers a valid token with
`503 service_unavailable` until a new file is accepted. The server never fetches
keys over the network, so a publisher must renew the file before it expires.

To remove a user, publish a file without them. If publishing stops, an admission
that was already published can last up to 330 seconds: 300 seconds of lifetime and
30 of clock difference.

### The token

An access token is a JWT of at most 16 KiB, signed with RS256. Its `kid` header
names a key in the file. A `typ` header, when present, is `JWT` or `at+jwt`. A
token with a `crit`, `enc` or `zip` header is refused.

| Claim | Rule |
|---|---|
| `iss`, `aud`, `org_id` | Equal to the file. `aud` is one string, not a list |
| `sub` | A `subject` in `principals`. The actor is `principal:<principal_id>` |
| `client_id` | Required. A nonempty string of at most 512 bytes, with no control characters |
| `iat`, `exp` | `exp` is at most 300 seconds after `iat`. `iat` can be at most 30 seconds in the future. Expiry has no grace period |
| `nbf` | Optional, and not in the future |
| `act`, `impersonator` | Absent or null: a delegated or impersonated token is refused |
| `sub_profile` | Absent or `user` |

Other claims, such as roles, are ignored. A token that fails these checks gets 401. A valid token whose `sub` is not in
`principals` gets `403 not_admitted`.
