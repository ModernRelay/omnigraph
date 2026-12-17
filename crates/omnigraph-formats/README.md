# Internal formats

Generated from [the registry](src/lib.rs). Run `OMNIGRAPH_UPDATE_FORMATS=1 cargo test --locked -p omnigraph-formats --test integration developer_inventory_is_current` to refresh.

A version permits a particular use. The owner also checks the content, authority and recovery state. See the [upgrade matrix](../../docs/dev/versioning.md#storage-upgrade-support-matrix) for supported transitions.

## Encodings

The last column lists versions with a known evidence gap. A synthetic fixture can exercise a route without establishing compatibility with the original writer.

| Format | Owner | Location | Locator | Lifetime | Evidence gaps |
|---|---|---|---|---|---|
| `changes.token` | `omnigraph-engine` | Artifact `checksummed continuation` | JSON `version` | Immutable | 1 |
| `cli.binding` | `omnigraph-cli` | Operator `auth-state/<sha256>.json` | JSON `version` | Rewritten | 1 |
| `cli.credential` | `omnigraph-cli` | Operator `data credential by cluster incarnation` | JSON `version` | Rewritten | 2 |
| `cli.custody_migration` | `omnigraph-cli` | Artifact `.omnigraph/target-custody-migrated.json` | JSON `version` | Rewritten | 1 |
| `cli.legacy_accepted` | `omnigraph-cli` | Artifact `.omnigraph/last-lifecycle.json and archived legacy-accepted.json entries` | JSON `version` | Rewritten | 1 |
| `cli.legacy_context` | `omnigraph-cli` | Artifact `.omnigraph/context` | YAML version | Rewritten | 2 |
| `cli.lifecycle` | `omnigraph-cli` | Operator `lifecycle/<sha256>/pending-lifecycle.json and accepted-lifecycle.json requests` | JSON `version` | Rewritten | 1 |
| `cli.m2m` | `omnigraph-cli` | Operator `organization/<sha256>/m2m-applications.json entries` | JSON `version` | Rewritten | 1 |
| `cli.organization` | `omnigraph-cli` | Operator `organization/<sha256>/requests.json entries` | JSON `version` | Rewritten | 1 |
| `cli.session` | `omnigraph-cli` | Operator `keychain credential:<sha256>` | JSON `version` | Rewritten | 2 |
| `cli.session_index` | `omnigraph-cli` | Operator `keychain origin` | JSON `version` | Rewritten | 2 |
| `cli.skill` | `omnigraph-cli` | Artifact `.omnigraph-skill.json` | JSON `format` | Rewritten | 1 |
| `cluster.bootstrap_receipt` | `omnigraph-cluster` | Artifact `BootstrapServingReceipt` | JSON `version` | Immutable | 1 |
| `cluster.deployment_authorization` | `omnigraph-cluster` | Nested `cluster.ledger.outstanding.authorization` | JSON `version` | Rewritten | 2 |
| `cluster.deployment_bundle` | `omnigraph-cluster` | Cluster `__cluster/resources/deployment/<digest>.json` | JSON `version` | Immutable | 2 |
| `cluster.ledger` | `omnigraph-cluster` | Cluster `__cluster/state.json` | JSON `version` | Rewritten | 1, 2, 5 |
| `cluster.lock` | `omnigraph-cluster` | Cluster `__cluster/lock.json` | JSON `version` | Rewritten | 1, 2, 3 |
| `cluster.operations` | `omnigraph-cluster` | Cluster `__cluster/operations.json` | JSON `version` | Rewritten | 1 |
| `cluster.plan_authorization` | `omnigraph-cluster` | Artifact `PlanAuthorization` | JSON `version` | Immutable | 1 |
| `cluster.recovery_sidecar` | `omnigraph-cluster` | Cluster `__cluster/recoveries/<id>.json` | JSON `schema_version` | Rewritten | 1 |
| `graph.branch_entry` | `omnigraph-catalog` | Nested `__manifest config omnigraph.branch.* and omnigraph.tombstone` | first pipe-delimited field, except retired marker - | Immutable | 1 |
| `graph.candidate_property` | `omnigraph-catalog` | Nested `omnigraph.unpublished_graph_commit` | JSON `version` | Immutable | 1, 2 |
| `graph.catalog` | `omnigraph-catalog` | Graph `__manifest/` | Metadata `omnigraph:internal_schema_version` | Immutable | 1, 7, 10, 11, 12, 14, 15, 17, 18, 19, 20 |
| `graph.fts_compat` | `omnigraph-core` | Graph `_indices/<uuid>/omnigraph_fts_compat.json` | JSON `format_version` | Derived | 1 |
| `graph.init_claim` | `omnigraph-engine` | Graph `__init_claim.json` | JSON `version` | Rewritten | 1, 2, 3 |
| `graph.insert_absence` | `omnigraph-engine` | Nested `omnigraph.insert_absence` | transaction property vN | Immutable | 1 |
| `graph.legacy_directory` | `omnigraph-catalog` | Graph `__history/legacy/locator/directory.oglx` | `OGLD0001` then u32 | Immutable | 1 |
| `graph.legacy_id_shard` | `omnigraph-catalog` | Graph `__history/legacy/locator/ids/<n>.oglx` | `OGLI0001` | Immutable | 1 |
| `graph.legacy_layout` | `omnigraph-catalog` | Nested `graph.upgrade_intent.legacy.layout` | JSON `version` | Immutable | 1 |
| `graph.legacy_writer_shard` | `omnigraph-catalog` | Graph `__history/legacy/locator/writers/<n>.oglx` | `OGLW0001` | Immutable | 1 |
| `graph.merge_input_tag` | `omnigraph-core` | Graph `__manifest/_refs/tags/<name>.json` | Prefix `__omnigraph_merge_input_v1_` | Rewritten | 1 |
| `graph.no_by_source_delete` | `omnigraph-engine` | Nested `omnigraph.no_by_source_delete` | transaction property vN | Immutable | 1 |
| `graph.prepared_create` | `omnigraph-engine` | Nested `cluster.ledger.outstanding.graphs.*.create` | JSON `version` | Rewritten | 1 |
| `graph.prepared_schema_apply` | `omnigraph-engine` | Nested `cluster.ledger.outstanding.graphs.*.intent` | JSON `version` | Rewritten | 2 |
| `graph.prepared_schema_settlement` | `omnigraph-engine` | Nested `cluster.ledger.outstanding.graphs.*.settlement` | JSON `version` | Rewritten | 2 |
| `graph.retired_branch` | `omnigraph-core` | Nested `omnigraph.retired_manifest_branch` | JSON `version` | Rewritten | 1 |
| `graph.schema_archive` | `omnigraph-catalog` | Graph `__history/schemas/<sha256>.schema` | `OGSC0001` | Immutable | 1 |
| `graph.schema_identity` | `omnigraph-engine` | Nested `schema contract identity` | schema_identity_version | Immutable | 2 |
| `graph.schema_ir` | `omnigraph-compiler` | Nested `schema contract IR or _schema.ir.json` | JSON `ir_version` | Immutable | 2, 4, 5 |
| `graph.schema_state` | `omnigraph-engine` | Graph `__schema_state.json` | JSON `format_version` | Immutable | — |
| `graph.traversal_index` | `omnigraph-engine` | Graph `__graph_index/csr-current.bin` | `OGCSRIDX` then u32 | Derived | 3 |
| `graph.upgrade_intent` | `omnigraph-catalog` | Nested `omnigraph:storage_upgrade_pending` | JSON `protocol` | Immutable | 1, 2, 3, 4, 5, 6 |
| `graph.upgrade_receipt` | `omnigraph-catalog` | Nested `omnigraph:storage_upgrade_receipt` | JSON `protocol` | Immutable | 1, 2, 3, 4, 5, 6 |
| `plan.bound` | `omnigraph-planner` | Artifact `saved bound plan` | JSON `bound_plan_version` | Immutable | 11 |
| `plan.replay` | `omnigraph-planner` | Artifact `replay envelope` | JSON `replay_version` | Immutable | 1 |
| `plan.rules` | `omnigraph-planner` | Nested `plan.replay` | JSON `rules_version` | Immutable | 2 |
| `plan.semantics` | `omnigraph-planner` | Nested `plan.replay` | JSON `semantics_version` | Immutable | 4 |

## Operations

A dash means the operation does no such I/O.

| Format | Purpose | Reads | Writes |
|---|---|---|---|
| `changes.token` | commit-list-page | 1 | 1 |
| `changes.token` | commit-page | 1 | 1 |
| `changes.token` | diff-page | 1 | 1 |
| `changes.token` | feed-cursor | 1 | 1 |
| `changes.token` | feed-page | 1 | 1 |
| `cli.binding` | bind | — | 1 |
| `cli.binding` | recover rename | 1 | — |
| `cli.binding` | rename | — | 1 |
| `cli.binding` | resolve | 1 | — |
| `cli.credential` | cache | — | 2 |
| `cli.credential` | lookup | 2 | — |
| `cli.custody_migration` | recover | 1 | 1 |
| `cli.legacy_accepted` | archive | — | 1 |
| `cli.legacy_accepted` | lookup | 1 | — |
| `cli.legacy_accepted` | recover | 1 | — |
| `cli.legacy_context` | recover | 2 | — |
| `cli.lifecycle` | record | — | 1 |
| `cli.lifecycle` | recover | 1 | 1 |
| `cli.lifecycle` | resume | 1 | — |
| `cli.lifecycle` | submit | — | 1 |
| `cli.m2m` | record | — | 1 |
| `cli.m2m` | resume | 1 | — |
| `cli.organization` | record | — | 1 |
| `cli.organization` | resume | 1 | — |
| `cli.session` | renew | — | 2 |
| `cli.session` | restore | 2 | — |
| `cli.session` | save | — | 2 |
| `cli.session_index` | lookup | 2 | — |
| `cli.session_index` | remove | — | 2 |
| `cli.session_index` | save | — | 2 |
| `cli.skill` | export | 1 | 1 |
| `cluster.bootstrap_receipt` | bootstrap | — | 1 |
| `cluster.bootstrap_receipt` | claim bootstrap | 1 | — |
| `cluster.deployment_authorization` | deploy | — | 2 |
| `cluster.deployment_authorization` | validate ledger | 2 | — |
| `cluster.deployment_bundle` | capture | — | 2 |
| `cluster.deployment_bundle` | deploy | 2 | — |
| `cluster.deployment_bundle` | recover | 2 | — |
| `cluster.ledger` | CLI status | 2, 5 | — |
| `cluster.ledger` | Rust status_config_dir | 1, 2, 5 | — |
| `cluster.ledger` | admission stamp | 5 | 5 |
| `cluster.ledger` | bootstrap | — | 5 |
| `cluster.ledger` | convert | 1, 2 | 2 |
| `cluster.ledger` | deployment inspection | 2, 5 | — |
| `cluster.ledger` | deployment preflight | 2, 5 | — |
| `cluster.ledger` | graph access | 5 | — |
| `cluster.ledger` | live observation | 2, 5 | — |
| `cluster.ledger` | observe metadata | 1, 2, 5 | — |
| `cluster.ledger` | plan comparison | 1, 2, 5 | — |
| `cluster.ledger` | plan read authorization | 1, 2, 5 | — |
| `cluster.ledger` | serve | 5 | — |
| `cluster.ledger` | update | 5 | 5 |
| `cluster.ledger` | upgrade preflight | 1, 2, 5 | — |
| `cluster.lock` | acquire | 1, 2, 3 | 1, 3 |
| `cluster.lock` | bootstrap | — | 1 |
| `cluster.lock` | bootstrap handoff | 1, 2, 3 | 3 |
| `cluster.lock` | inspect | 1, 2, 3 | — |
| `cluster.lock` | release | 1, 2, 3 | 2 |
| `cluster.lock` | takeover | 3 | 3 |
| `cluster.lock` | unlock | 1, 2, 3 | — |
| `cluster.operations` | admission stamp | 1 | 1 |
| `cluster.operations` | operation | 1 | 1 |
| `cluster.plan_authorization` | apply plan | 1 | — |
| `cluster.plan_authorization` | authorize plan | — | 1 |
| `cluster.recovery_sidecar` | quarantine | 1 | — |
| `graph.branch_entry` | branch lookup | 1 | — |
| `graph.branch_entry` | create | — | 1 |
| `graph.branch_entry` | retire | — | 1 |
| `graph.branch_entry` | stamp upgrade | — | 1 |
| `graph.candidate_property` | proposal | 1 | 1 |
| `graph.candidate_property` | unattached branch | 2 | 2 |
| `graph.catalog` | convert | 8, 9, 13 | 19 |
| `graph.catalog` | create | — | 20 |
| `graph.catalog` | open | 14, 15, 16, 17, 18, 19, 20 | — |
| `graph.catalog` | publish | 14, 15, 16, 17, 18, 19, 20 | 16, 17, 18, 19, 20 |
| `graph.catalog` | resume conversion | 19 | — |
| `graph.catalog` | retained version | 6, 7, 8, 9, 10, 11, 12, 13 | — |
| `graph.catalog` | retired head | 8, 9, 10, 11, 12, 13 | — |
| `graph.catalog` | stamp upgrade | 14, 15, 16, 17, 18, 19 | 19 |
| `graph.catalog` | unstamped bootstrap | 1 | — |
| `graph.catalog` | upgrade check | 20 | — |
| `graph.fts_compat` | build | — | 1 |
| `graph.fts_compat` | verify | 1 | — |
| `graph.init_claim` | match claim | 2, 3 | — |
| `graph.init_claim` | prepared creation | — | 3 |
| `graph.init_claim` | standalone init | — | 1 |
| `graph.insert_absence` | insert | — | 1 |
| `graph.insert_absence` | upsert | — | 1 |
| `graph.insert_absence` | verify insert | 1 | — |
| `graph.legacy_directory` | convert | — | 1 |
| `graph.legacy_directory` | history | 1 | — |
| `graph.legacy_directory` | resume conversion | 1 | — |
| `graph.legacy_id_shard` | convert | — | 1 |
| `graph.legacy_id_shard` | history | 1 | — |
| `graph.legacy_id_shard` | resume conversion | 1 | — |
| `graph.legacy_layout` | convert | — | 1 |
| `graph.legacy_layout` | resume conversion | 1 | — |
| `graph.legacy_writer_shard` | convert | — | 1 |
| `graph.legacy_writer_shard` | history | 1 | — |
| `graph.legacy_writer_shard` | resume conversion | 1 | — |
| `graph.merge_input_tag` | merge | — | 1 |
| `graph.merge_input_tag` | retention | 1 | — |
| `graph.no_by_source_delete` | keyed merge | — | 1 |
| `graph.no_by_source_delete` | verify update | 1 | — |
| `graph.prepared_create` | apply | 1 | — |
| `graph.prepared_create` | prepare | — | 1 |
| `graph.prepared_create` | reconcile | 1 | — |
| `graph.prepared_create` | validate | 1 | — |
| `graph.prepared_schema_apply` | apply | 2 | — |
| `graph.prepared_schema_apply` | prepare | — | 2 |
| `graph.prepared_schema_apply` | reconcile | 2 | — |
| `graph.prepared_schema_apply` | settle | 2 | — |
| `graph.prepared_schema_apply` | validate | 2 | — |
| `graph.prepared_schema_settlement` | inspect | 2 | — |
| `graph.prepared_schema_settlement` | prepare | — | 2 |
| `graph.prepared_schema_settlement` | settle | 2 | — |
| `graph.retired_branch` | branch lookup | 1 | — |
| `graph.retired_branch` | convert | 1 | — |
| `graph.retired_branch` | retire | — | 1 |
| `graph.schema_archive` | archive | — | 1 |
| `graph.schema_archive` | convert | — | 1 |
| `graph.schema_archive` | history | 1 | — |
| `graph.schema_archive` | resume conversion | 1 | — |
| `graph.schema_identity` | accept | — | 2 |
| `graph.schema_identity` | validate | 2 | — |
| `graph.schema_ir` | accept with features | — | 5 |
| `graph.schema_ir` | accept without features | — | 2 |
| `graph.schema_ir` | validate | 2, 4, 5 | — |
| `graph.schema_state` | convert | 2 | — |
| `graph.traversal_index` | load | 3 | — |
| `graph.traversal_index` | optimize | — | 3 |
| `graph.upgrade_intent` | convert | — | 6 |
| `graph.upgrade_intent` | resume conversion | 6 | — |
| `graph.upgrade_intent` | retained fence | 1, 2, 3, 4, 5 | — |
| `graph.upgrade_receipt` | convert | — | 6 |
| `graph.upgrade_receipt` | recognize earlier receipt | 1, 2, 3, 4, 5 | — |
| `graph.upgrade_receipt` | resume conversion | 6 | — |
| `plan.bound` | load | 11 | — |
| `plan.bound` | save | — | 11 |
| `plan.replay` | replay | 1 | — |
| `plan.replay` | save | — | 1 |
| `plan.rules` | replay | 2 | — |
| `plan.rules` | save | — | 2 |
| `plan.semantics` | replay | 4 | — |
| `plan.semantics` | save | — | 4 |
