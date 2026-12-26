- [Cleanup][cleanup-active-reads] protects active reads in the same process. Index status reads the current branch head. Stop other processes reading the graph before cleanup.

[cleanup-active-reads]: ../docs/user/operations/maintenance.md#cleanup
