- Explain documents are `explain_version` 9: `Fuse` replaces `RankFuse`, a `bm25` is a `Score` node, `TargetCut`, `Let`, `Union`, `OptionalJoin` and `Correlate` are new, and `TextSearch`, a ranked scan's `eligibility` and `assumptions.full_text` are gone. Tools that read explain JSON accept version 9. See [explain][explain-version-9-guide].

[explain-version-9-guide]: ../docs/user/queries/explain.md
