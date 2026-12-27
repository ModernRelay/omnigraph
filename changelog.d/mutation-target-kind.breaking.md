- When a node and an edge share a type name, bare `insert`, `upsert` and `replace` fail with `T62`. Invalid stored queries quarantine the graph at startup. Run `omnigraph queries validate` and [qualify the target][shared-type-name-upgrade]. For old updates and deletes, lint asks you to choose the binding.

[shared-type-name-upgrade]: ../docs/user/mutations/shared-type-names.md#before-you-upgrade
