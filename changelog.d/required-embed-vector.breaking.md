- An `insert` or `replace` that omits a required `@embed` vector is refused with `T12`, not when it runs, and a graph whose stored queries do so is quarantined at server start. Before you switch binaries, find them with the new CLI's `omnigraph queries validate`, then [assign the vector and deploy it with the release that is serving][required-embed-vector-upgrade].

[required-embed-vector-upgrade]: ../docs/user/operations/upgrade.md#mutations-that-omit-a-required-embed-vector
