- [Delegate deployments][deployment-permissions] with `deploy`, `policy_manage` and `infrastructure_manage`, poll the original ID before acceptance and review newly granted policy and infrastructure authority in plans. Rust callers must extend exhaustive `PolicyAction` matches and grant deployment and schema permissions for identity-authorized schema plans.

[deployment-permissions]: ../docs/user/operations/deployment-permissions.md
