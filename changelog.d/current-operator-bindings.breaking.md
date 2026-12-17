- Everyone with version 1 credential bindings, including 0.18.1 users with environment tokens, needs a [fresh operator home][operator-record-upgrade] and must sign in again or restore their token source. Resolve pending requests and renames with the original CLI first because `config recover-operations` no longer imports project records.

[operator-record-upgrade]: ../docs/user/cli/targets.md#upgrade-from-the-old-format
