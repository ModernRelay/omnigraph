- An `insert` or `replace` that omits a required `@embed` vector is refused with `T12`, not when it runs, and a graph whose stored queries do so is quarantined at server start. Before upgrading, find them with `omnigraph queries validate` and [assign the vector][required-embed-vector-upgrade].

[required-embed-vector-upgrade]: ../docs/user/operations/upgrade.md#mutations-that-omit-a-required-embed-vector
