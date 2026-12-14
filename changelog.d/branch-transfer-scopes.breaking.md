- With policy installed, direct `load --check --from` on a missing branch now requires `branch_create` as well as `change` on the destination, as on the server. [Grant creation for the source and destination together][branch-transfer-scopes] or check against an existing branch.

[branch-transfer-scopes]: ../docs/user/operations/policy.md#restrict-branch-creation-and-merge
