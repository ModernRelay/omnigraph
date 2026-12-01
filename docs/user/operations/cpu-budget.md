# CPU budget

A process runs several thread pools: the Tokio runtime, Lance's compute and I/O
pools, Rayon's pool, the DataFusion partitions of a scan, and the widths of
`optimize` and `load`. Left alone, each sizes itself to the core count, so their
sum exceeds the host and several graphs on one machine can saturate it.

Set one number, the [`cpu_threads`](../queries/settings.md) process setting
(`OMNIGRAPH_CPU_THREADS`), and the server and the CLI size every pool from it
before starting. The default, `0`, sets no budget and every pool keeps its own
default, as before.

```bash
OMNIGRAPH_CPU_THREADS=4 omnigraph-server --cluster ./company-brain
```

The effective size of each pool is shown, so nobody has to derive it:

- the `cpu_budget` object of `GET /readyz` and of `omnigraph version --json`;
- the `process CPU budget` line the server logs at startup.

A pool's variable (`LANCE_IO_THREADS`, `RAYON_NUM_THREADS`,
`OMNIGRAPH_MAINTENANCE_CONCURRENCY` and the others `cpu_budget` lists) may lower
that pool under a budget. A value above the budget is refused at startup, naming
the variable. A pool variable that is not an integer is refused at startup with
its name, with or without a budget; it never crashes the process later.

`cpu_threads` sizes pools; it does not yet admit work by CPU. It bounds the
threads a process starts, not the cores it uses: one scan costs the same CPU
seconds with or without a budget, and the cores in use still follow how many
requests run at once. Plan the budget per process; a CPU admission limit that
bounds cores is future work.
The table that derives each pool is `POOLS` in
`crates/omnigraph/src/cpu_budget.rs`.
