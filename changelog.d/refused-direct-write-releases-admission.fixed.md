- A direct cluster write that fails with `effects: none` releases its lock, and `load --check` takes none. A lock left behind is named on stderr and in the disposition. See [writer topology][refused-direct-write-topology].

[refused-direct-write-topology]: ../docs/user/deployment.md#writer-topology
