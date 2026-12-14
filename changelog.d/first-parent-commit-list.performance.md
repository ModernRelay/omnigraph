- `commit list` on a direct graph, and `list_commits` in the embedded engine,
  read only the `__history` blocks that hold the branch's own first-parent
  commits, not the history of every branch merged into it. A cold listing's
  reads no longer grow with the number of merged branches: with 0 to 6 merged
  branches it reads 4 history objects each time, where it read 6 to 20 before.
