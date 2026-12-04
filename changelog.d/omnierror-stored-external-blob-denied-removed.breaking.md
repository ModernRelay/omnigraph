- Rust callers: `OmniError::StoredExternalBlobDenied` is removed, because a
  write no longer reads or authorizes a stored external Blob reference it
  carries. Delete any `match` arm for it. See [Blobs][stored-denied-removed].

[stored-denied-removed]: ../docs/user/blobs.md
