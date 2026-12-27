# Upgrade from 0.13 to 0.14

For the historical 0.13 to 0.14 transition, use the
[archived checklist](https://github.com/ModernRelay/omnigraph/blob/v0.18.1/docs/user/operations/upgrade-0.14.md)
with those binaries. For the current build, start with the
[storage requirements and rebuild procedure](upgrade.md#storage-upgrade).

## Rebuild operator configuration

Reconcile pending operations with the CLI that created them. Preserve the
original operator home and [configure new profiles and targets](../cli/targets.md#upgrade-from-the-old-format).

## Replace CLI invocations

Check target selection and authorization against the
[current command reference](../cli/reference.md). Review scripts before
letting them submit writes to the new deployment.
