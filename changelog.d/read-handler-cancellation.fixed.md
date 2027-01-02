- Before a response starts, [server reads][read-handler-cancellation] stop on
  disconnect, deadline or deployment to the affected graph. Admitted writes continue.

[read-handler-cancellation]: ../docs/user/deployment.md#admission-limits
