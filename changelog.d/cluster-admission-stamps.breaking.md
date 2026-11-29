- Fresh clusters use ledger v3 to fence late writes to deployment and operation records. Serving and writing require a v3 root created by fresh bootstrap. Existing v1 and v2 clusters require their original toolchain. A server that observes a replaced lock or admission stamp closes admission on every graph. See [cluster deployments][cluster-admission-stamps].

[cluster-admission-stamps]: ../docs/user/clusters/index.md#direct-deployments-and-conversion
