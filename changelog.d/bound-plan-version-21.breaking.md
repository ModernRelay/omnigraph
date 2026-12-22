- Regenerate saved query plans after upgrading. [Saved plans][bound-plan-21-guide] now use version 21 to record how the planner estimated each node’s row count and to represent the single empty row used by scalar expressions. Earlier binaries refuse these plans, and the new reader refuses earlier versions.

[bound-plan-21-guide]: ../docs/user/queries/explain.md
