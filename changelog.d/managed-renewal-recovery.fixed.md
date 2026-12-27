- The CLI saves unfinished sign-in renewals and resumes them on a later command. It honours the provider's or API's `Retry-After` even beyond two minutes and varies local retry times to spread out requests. See [cached access][managed-renewal-recovery].

[managed-renewal-recovery]: ../docs/user/cli/managed-data.md#cached-access-and-routing
