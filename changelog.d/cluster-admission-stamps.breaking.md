- Cluster servers and direct writers require ledger v3 to fence late writes to deployment and operation records. Stop writers, settle outstanding I/O and run [`cluster upgrade-ledger --writers-stopped`][cluster-admission-stamp-upgrade] before upgrading an existing cluster.

[cluster-admission-stamp-upgrade]: ../docs/user/clusters/index.md#direct-deployments-and-conversion
