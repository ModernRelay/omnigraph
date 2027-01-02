- An `update` that assigns only values its rows already hold publishes no commit and returns `commit: null`, as in [atomicity][unchanged-update-atomicity]. One that assigns a Blob still publishes.

[unchanged-update-atomicity]: ../docs/user/mutations/index.md#atomicity
