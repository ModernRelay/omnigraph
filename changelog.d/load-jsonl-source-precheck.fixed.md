- A JSONL load source over the `load_source_max_bytes` setting (default 32 MiB)
  is now refused from its length before it is read or parsed, at every door:
  the CLI checks the file's metadata, the server checks the declared
  `Content-Length` and the running body total, and the engine checks an
  in-memory source before any attempt state exists. Before, the whole file was
  read and parsed first (a 625 MB overwrite spent 32 s and 2.9 GB of memory
  before the refusal). The refusal is the typed `resource_limit` with the
  resource `load_source_bytes`, and its message, like the `load csv` refusal
  `csv_source_bytes`, now names the setting, its environment variable
  `OMNIGRAPH_LOAD_SOURCE_MAX_BYTES` and the CSV bulk path.
