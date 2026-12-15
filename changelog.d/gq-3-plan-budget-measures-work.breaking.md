- Every read now compiles under a plan budget, 32768 units of compile and planning work by default; a read that nests or chains many blocks past it is refused (`T70`). Declare `@budget(plan: n)` up to `plan_budget_limit`, or split the read. See the [traversal guide][plan-budget-work-guide].

[plan-budget-work-guide]: ../docs/user/queries/traversal.md
