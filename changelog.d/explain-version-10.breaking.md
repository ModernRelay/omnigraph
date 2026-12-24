- Explain documents are `explain_version` 10: `Fuse` replaces `RankFuse`, a `bm25` is a `Score` node, `TargetCut`, `Let`, `Union`, `OptionalJoin` and `Correlate` are new, and `TextSearch`, a ranked scan's `eligibility` and `assumptions.full_text` are gone. Tools that read explain JSON accept version 10. See [explain][explain-version-10-guide].

[explain-version-10-guide]: ../docs/user/queries/explain.md
