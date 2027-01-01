- When `load --from` or `mutate --from` [creates a branch][first-write-branch],
  the command now refuses to write to a replacement with the same name,
  even at the same commit.

[first-write-branch]: ../docs/user/mutations/conditional.md#create-the-branch-with-the-first-write
