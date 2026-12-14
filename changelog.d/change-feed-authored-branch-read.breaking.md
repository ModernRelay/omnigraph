- HTTP and MCP change feeds now require `read` on each commit's authoring branch, so a saved cursor on a fork can encounter `403`. [Resume with the missing permission or install a new baseline][feed-permission-recovery] to keep a replica in sync.

[feed-permission-recovery]: ../docs/user/branching/changes.md#resume-after-a-permission-change
