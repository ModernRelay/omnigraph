- Run saved queries again to replace their [replay envelopes][replay-semantics-8-plans].
  Integer averages and the handling of signed zeros have changed. Every
  envelope now requires `semantics_version` 8, even for unaffected queries.
  Older binaries also refuse the new envelopes.

[replay-semantics-8-plans]: ../docs/user/queries/explain.md#profile
