- Scripts parsing [login, logout or credential status][cli-login-output] need `--json`. Read managed graph failures from top-level `type`, `recovery` and `renewal` when present. The `error` string is prose. Sign-in recovery can now use stdout in JSON mode and exit 2, as can invalid profile creation and unknown target inspection.

[cli-login-output]: ../docs/user/cli/login.md
