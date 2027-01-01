- Reads on a [claimed branch][claimed-read-freshness] now see an acknowledged
  write even if a branch deletion finishes late. A query also sees a commit
  already shown by `commit list` while its writer awaits a reply.

[claimed-read-freshness]: ../docs/user/operations/troubleshooting.md#writer-epoch
