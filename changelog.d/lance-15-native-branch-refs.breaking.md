- Named graph branches on Lance 15 require a native ref to open their retained
  history. New branches persist this ref from their catalog registration, and
  cleanup keeps it as long as the branch tree is retained. Before switching
  binaries, use the originating binary to export any graph with named branch
  trees created without native refs. See [storage upgrade][native-branch-upgrade].

[native-branch-upgrade]: ../docs/user/operations/upgrade.md#storage-upgrade
