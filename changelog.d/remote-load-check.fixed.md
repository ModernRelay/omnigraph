- The CLI sends remote [`load --check`][remote-load-check] requests only to a validation route. Servers through 0.18.1 refuse them without writing, so upgrade the CLI and server together.

[remote-load-check]: ../docs/user/mutations/load-check-and-report.md#check-a-load-without-writing
