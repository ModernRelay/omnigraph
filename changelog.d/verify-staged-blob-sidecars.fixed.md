- Writes reject missing, expired or truncated Blob sidecars. A collected
  parent file yields a retryable conflict. Cleanup stops before deletion if
  retained Managed bytes are missing.
