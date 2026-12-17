# DeltaForge benchmark results

Published numbers from [`delta-forge-benchmarks/`](../README.md). Four standardized
read benchmarks against the same plain-Delta fixtures, four engines on
the same single-node host, plus a synthetic-source Delta write workload.

The read and write pages were last run on December 17, 2026, with
DeltaForge 1.8.0, DuckDB 2.0.1, and Spark 4.3.0 with delta-spark 4.5.0.
The headline table is in the [README](../README.md#results-at-a-glance-sf1).

Related docs in the bench repo: [setup](../docs/setup.md) ·
[design invariants](../docs/design.md) ·
[docker image](../docs/image.md) ·
[methodology](methodology.md).

## Benchmarks in this set

### Reads (df + DuckDB + Spark default + Spark tuned)

| Benchmark | Standard | Source | Queries | Tables |
| --- | --- | --- | --: | --: |
| [TPC-H](tpch.md) | TPC body | [`tpch_read_delta.py`](../workloads/tpch_read_delta.py) | 22 | 8 |
| [TPC-DS](tpcds.md) | TPC body | [`tpcds_read_delta.py`](../workloads/tpcds_read_delta.py) | 99 | 24 |
| [SSB](ssb.md) | O'Neil et al. 2009 | [`ssb_read_delta.py`](../workloads/ssb_read_delta.py) | 13 | 5 |
| [JOB](job.md) | Leis et al. VLDB 2015 | [`job_read_delta.py`](../workloads/job_read_delta.py) | 113 | 21 |

### Writes (df + Spark default + Spark tuned; DuckDB read-only)

| Benchmark | Source | Rows written | Source format |
| --- | --- | --: | --- |
| [Writes](writes.md) | [`synthetic_write_delta.py`](../workloads/synthetic_write_delta.py) | 10,000,000 | Synthetic in-memory generator (no on-disk input) |

### Graph analytics (GPU vs CPU, DeltaForge only)

Same Cypher `CALL algo.*` query run on the CPU and on the GPU
(`ON GPU THRESHOLD 1`) across four graph sizes. An honest crossover
study: it reports the algorithms and sizes where the GPU wins **and**
where the multi-core CPU stays competitive.

| Benchmark | Source | Sizes | Algorithms |
| --- | --- | --- | --- |
| [Graph GPU vs CPU](graph_gpu.md) | [`graph_gpu_vs_cpu.py`](../workloads/graph_gpu_vs_cpu.py) | 1M / 5M / 10M / 30M nodes | PageRank, Connected Components, Louvain, Triangle Count, Betweenness |

## Engines compared

Four engines reading the **same on-disk plain Delta tables** (no
deletion vectors, no column mapping, no row tracking):

- **DeltaForge**: the signed platform plus the co-located compute node it starts; tables registered once with `REGISTER DELTA TABLE`
- **DuckDB**: in-process, `delta_scan(...)` via the `delta` extension
- **Spark (default)**: PySpark 4.3 + delta-spark 4.5, `local[*]`,
  12 GB driver, no AQE override (stock settings apart from a heap large
  enough for JOB)
- **Spark (tuned)**: same versions, 12 GB driver + 4 GB off-heap, AQE
  / DPP / runtime bloom filter / ANSI / CBO / Kryo / Arrow on. Full
  config in [`engines/spark_tuned_engine.py`](../engines/spark_tuned_engine.py).

## What you'll find on each page

| Section | What's there |
| --- | --- |
| Completion summary | Did the engine finish every query? Where did it fail, or why was it stopped? |
| Warm-median table | Per-query times in milliseconds. The headline number. |
| Speedup vs DeltaForge | Engine-by-engine ratio. >1.0x = faster than df. |
| Host | Exact hardware the bench ran on |
| Engine versions | The release of every engine in the run |
| Reproducing this table | The two commands a reviewer types to recreate the numbers |

## Methodology

See [methodology.md](methodology.md) for the full measurement contract:
plain Delta fixture protocol, per-engine setup paths (DuckDB views,
Spark views, df tables registered once with `REGISTER DELTA TABLE`),
why df uses `SHOW STATS ACTUAL` instead of raw `execution_time_ms`,
what gets excluded from the published number and why, how results are
checked across engines, and which runs did not finish.

## Quick navigation

[Methodology](methodology.md) · [TPC-H](tpch.md) · [TPC-DS](tpcds.md) · [SSB](ssb.md) · [JOB](job.md) · [Writes](writes.md) · [Graph GPU vs CPU](graph_gpu.md)
