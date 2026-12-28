- Omnigraph refuses writes with missing, expired or truncated Blob sidecars.
  Cleanup stops before deletion if a retained Managed reference needs bytes
  missing from storage.
