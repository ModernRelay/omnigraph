- `optimize`, `export` and `changes baseline` now take bulk compute weight under `bulk_compute_max`, so reads keep a share; a bulk operation waits 10 seconds, then is refused. See [compute admission][compute-admission].

[compute-admission]: ../docs/user/operations/compute-admission.md
