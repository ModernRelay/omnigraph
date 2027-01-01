- Branch creation (`POST /branches`), branch merge (`POST /branches/merge`),
  change baseline (`POST /changes/baseline`), load (`POST /load`), and NDJSON
  load query parameters (`POST /load/ndjson`) reject unknown fields with HTTP
  400 Bad Request. Remove any extra keys from client requests. See
  [server operations][server-ops].

[server-ops]: ../docs/user/operations/server.md
