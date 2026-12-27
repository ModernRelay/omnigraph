- If a schema declares one name as both a node type and an edge type, a mutation that names it bare is refused with `T62`, and a graph whose stored queries do so is quarantined at server start. Before upgrading, find them with `omnigraph queries validate` and [write `node:Name` or `edge:Name`][shared-type-name-upgrade].

[shared-type-name-upgrade]: ../docs/user/mutations/shared-type-names.md#before-you-upgrade
