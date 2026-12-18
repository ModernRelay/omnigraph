# RFC 0064: Explicit storage upgrades

> **Archived. Do not edit.**

Existing graphs had to preserve commit history, snapshots and shared branch
ancestry across incompatible manifest formats. Export and import created a
new history. The decision was to support named offline conversions for
qualified sources, executed with writers stopped. Each handler declared
its inputs, preflight, irreversible effects, verification and recovery.
A durable intent fenced the conversion and let the owning build resume it.

An implicit open-time migration could change data during an ordinary read.
An arbitrary chain of conversions could not prove intermediate
preconditions or bound recovery. A destructive rewrite could lose the
source history and made rollback depend on a backup.

The Internal format registry RFC superseded this decision. The new contract
limits admission to current encodings, including for inspection and recovery,
and retires offline conversions. Operators keep old roots and their owning
builds when they need that history.
