- The CLI now sends remote [`load --check`][remote-load-check] requests only to
  validation routes. With a 0.18.0 or 0.18.1 CLI, a server older than 0.18.0
  could publish the batch.

[remote-load-check]: ../docs/user/mutations/load-check-and-report.md#check-a-load-without-writing
