- Fresh graphs use storage format 19. Cluster servers claim each graph’s `main` writer epoch before serving it. A successor preserves graph commits that landed before its claim and fences older writers. Supply `--claim` on an intentional direct publication after stopping the server. `branch list --detailed` reports the writer epoch and whether the answering process holds it. See [direct maintenance][main-claim-maintenance].

[main-claim-maintenance]: ../docs/user/operations/maintenance.md
