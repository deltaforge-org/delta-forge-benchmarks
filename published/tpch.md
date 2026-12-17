# TPC-H: DeltaForge benchmark

22 canonical TPC-H queries on the 8-table schema, SF=1.

> One page per benchmark; full methodology in [methodology.md](methodology.md).
> Other benchmarks: [TPC-H](tpch.md) · [TPC-DS](tpcds.md) · [SSB](ssb.md) · [JOB](job.md) · [Index](index.md)

## Completion summary

| engine | queries completed | warm-median (ms) | notes |
| --- | ---: | ---: | --- |
| DeltaForge | 22 / 22 | 180.71 | no failures |
| DuckDB | 22 / 22 | 147.17 | no failures |
| Spark (default) | 22 / 22 | 1,785.10 | no failures |
| Spark (tuned) | 22 / 22 | 1,950.49 | Py4JJavaError('An error occurred while calling o522.collectToPython.\n', JavaObject id=o523); 2 of the 10 q05 executions (warm runs 8 and 9) failed with java.lang.OutOfMemoryError: Java heap space in the 12 GB driver; q05's median is over its 7 successful warm runs |

## Warm-median execution time (ms)

The headline number per (engine, query) is the median of 9 warm runs.
df numbers are server-reported `SHOW STATS ACTUAL.total_time_ms`;
DuckDB and Spark numbers are wall around the SELECT (views pre-registered
in untimed setup, attach cost excluded for every engine).

| query | DeltaForge | DuckDB | Spark (default) | Spark (tuned) |
| --- | ---: | ---: | ---: | ---: |
| q01 | 447.95 | 107.41 | 4,149.20 | 2,939.82 |
| q02 | 136.42 | 129.04 | 2,517.76 | 2,236.29 |
| q03 | 233.05 | 125.93 | 1,811.32 | 2,311.36 |
| q04 | 165.31 | 96.41 | 1,532.27 | 1,874.59 |
| q05 | 256.29 | 192.24 | 2,519.70 | 4,030.51 |
| q06 | 96.75 | 62.16 | 392.59 | 423.18 |
| q07 | 224.68 | 189.70 | 2,176.01 | 2,230.63 |
| q08 | 215.99 | 242.63 | 2,318.27 | 2,746.41 |
| q09 | 289.48 | 242.69 | 2,647.28 | 2,385.21 |
| q10 | 235.18 | 210.68 | 1,984.79 | 1,904.81 |
| q11 | 98.62 | 65.85 | 1,466.69 | 1,452.11 |
| q12 | 177.74 | 86.74 | 1,042.29 | 1,602.55 |
| q13 | 183.69 | 164.08 | 1,312.90 | 1,996.18 |
| q14 | 96.25 | 107.84 | 678.63 | 934.27 |
| q15 | 154.68 | 77.64 | 1,437.11 | 1,259.32 |
| q16 | 123.15 | 168.04 | 1,296.00 | 1,332.51 |
| q17 | 221.76 | 147.11 | 1,928.48 | 2,938.32 |
| q18 | 457.12 | 166.19 | 2,850.09 | 3,282.75 |
| q19 | 173.27 | 121.82 | 706.37 | 989.34 |
| q20 | 169.87 | 169.86 | 1,592.34 | 1,453.65 |
| q21 | 379.95 | 294.14 | 4,005.90 | 3,838.71 |
| q22 | 114.11 | 147.23 | 1,758.88 | 1,590.96 |
| **median (across completed queries)** | **180.71** | **147.17** | **1,785.10** | **1,950.49** |

## Speedup vs DeltaForge (higher = faster than df)

| query | DuckDB | Spark (default) | Spark (tuned) |
| --- | ---: | ---: | ---: |
| q01 | 4.17x | 0.11x | 0.15x |
| q02 | 1.06x | 0.05x | 0.06x |
| q03 | 1.85x | 0.13x | 0.10x |
| q04 | 1.71x | 0.11x | 0.09x |
| q05 | 1.33x | 0.10x | 0.06x |
| q06 | 1.56x | 0.25x | 0.23x |
| q07 | 1.18x | 0.10x | 0.10x |
| q08 | 0.89x | 0.09x | 0.08x |
| q09 | 1.19x | 0.11x | 0.12x |
| q10 | 1.12x | 0.12x | 0.12x |
| q11 | 1.50x | 0.07x | 0.07x |
| q12 | 2.05x | 0.17x | 0.11x |
| q13 | 1.12x | 0.14x | 0.09x |
| q14 | 0.89x | 0.14x | 0.10x |
| q15 | 1.99x | 0.11x | 0.12x |
| q16 | 0.73x | 0.10x | 0.09x |
| q17 | 1.51x | 0.11x | 0.08x |
| q18 | 2.75x | 0.16x | 0.14x |
| q19 | 1.42x | 0.25x | 0.18x |
| q20 | 1.00x | 0.11x | 0.12x |
| q21 | 1.29x | 0.09x | 0.10x |
| q22 | 0.78x | 0.06x | 0.07x |

## Host

| | |
| --- | --- |
| CPU | Intel(R) Core(TM) i9-7980XE CPU @ 2.60GHz (12 physical cores / 24 threads) |
| Memory | 47.0 GiB total |
| Cgroup limit | 8 CPUs, 16 GiB memory |
| Disk | ext4 on /dev/sde: read 131 MB/s, write 167 MB/s |
| OS | Ubuntu 24.04.5 LTS, kernel 6.6.87.2-microsoft-standard-WSL2 |
| Virtualization | WSL2, hypervisor |
| Run started (UTC) | 2026-12-17T01:19:56+00:00 |
| Run id | `20261217T011956Z-b681719076f1-publish-tpch` |

## Engine versions

| engine | version |
| --- | --- |
| DeltaForge | DeltaForge 1.8.0, CLI: delta-forge-cli 1.8.0 |
| DuckDB | DuckDB 2.0.1 |
| Spark (default) | Spark 4.3.0 + delta-spark 4.5.0 |
| Spark (tuned) | Spark 4.3.0 + delta-spark 4.5.0 |

## Reproducing this table

```bash
docker run --rm --cpus=8 --memory=16g \
    -e DELTA_FORGE_LICENSE_KEY=<your-key> \
    -v "$PWD/results:/results" \
    ghcr.io/deltaforge-org/delta-forge-benchmarks:1.8.0 \
    --scale 1 --engines df,duckdb,spark-default,spark-tuned --workloads tpch_read_delta
```

Raw per-step records: [`20261217T011956Z-b681719076f1-publish-tpch/raw/`](../results/20261217T011956Z-b681719076f1-publish-tpch/raw/).
Manifest: [`20261217T011956Z-b681719076f1-publish-tpch/manifest.json`](../results/20261217T011956Z-b681719076f1-publish-tpch/manifest.json).

---

Next: [TPC-DS](tpcds.md) · [Methodology](methodology.md) · [Index](index.md)
