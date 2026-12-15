- HTTP clients must remove extra [request fields][strict-branch-inputs],
  misplaced URL parameters and undeclared stored query arguments. These
  now return `400 bad_request` before execution so a typo cannot silently
  select `main` or turn a merge preview into a write.

[strict-branch-inputs]: ../docs/user/operations/server.md#request-fields
