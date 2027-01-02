- Graphs require format v20 and schema IR 5, and clusters also require ledger 5
  and current deployment and operation records. For v19 and earlier,
  [export each branch with the original build][current-formats-rebuild], then
  import it with 0.19.0 into a separate graph without the original commits
  or shared ancestry.

[current-formats-rebuild]: ../docs/user/operations/upgrade.md
