- If a port or setting blocks ordinary [server startup][server-startup-lock] before
  graphs open, the server releases the writer lock once it confirms ownership
  and all writes have settled.

[server-startup-lock]: ../docs/user/operations/server.md#start-a-server
