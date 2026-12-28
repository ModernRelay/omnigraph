- Change pages stream Blob images. Limit temporary files with
  `--max-spool-bytes` or SDK collection with `collect_with_limit`.
  Busy streams return HTTP 429. Honor `Retry-After` and retry.
