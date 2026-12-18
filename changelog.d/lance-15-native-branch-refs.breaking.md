- Lance 15 needs a native ref to open a named branch tree. New graphs keep
  it until cleanup can reclaim the tree. Use the originating binary to export
  branches created without refs. Before upgrading a graph with archived-only
  retired trees, clean it with that binary or export it. See [storage upgrade][native-branch-upgrade].

[native-branch-upgrade]: ../docs/user/operations/upgrade.md#storage-upgrade
