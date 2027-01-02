- The [cluster initializer][s3-list-first-boot] rechecks a path once if a timeout
  or dropped connection interrupts an S3 listing. If that check fails, it stops
  and keeps any lock it acquired.

[s3-list-first-boot]: ../docs/user/clusters/index.md#first-boot-from-a-bootstrap-receipt
