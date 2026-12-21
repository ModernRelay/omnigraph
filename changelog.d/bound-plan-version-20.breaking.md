- Saved query plans now use envelope version 20, which records how the planner estimated each node’s row count. A plan saved by an earlier release is refused with "regenerate the saved plan", and an earlier release refuses version 20. Regenerate saved plans after you upgrade. See [explain][bound-plan-20-guide].

[bound-plan-20-guide]: ../docs/user/queries/explain.md
