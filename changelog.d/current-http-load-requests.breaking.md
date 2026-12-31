- HTTP clients must use [`/load/check` or `/load/ndjson/check`][http-load-validation] for previews and remove `check` from all load requests, even when false. Update [mock responses][http-current-responses] to include accurate `row_count` and `columns` covering every row field on reads, `system_columns` and `catalogue_source` on schemas and consistent `kind` and `published` on commit receipts.

[http-load-validation]: ../docs/user/mutations/load-check-and-report.md#check-a-load-without-writing
[http-current-responses]: ../docs/user/operations/server.md
