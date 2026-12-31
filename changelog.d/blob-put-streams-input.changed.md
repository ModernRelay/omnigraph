- Remote `blob put` streams regular files and spools stdin to disk.
  Embedded callers can stream input with `put_blob_body_at_as` under
  the same 32 MiB ceiling.
