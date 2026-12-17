# SSB: DeltaForge benchmark

13 Star Schema Benchmark queries (O'Neil et al. 2009) on a 5-table star, SF=1.

> One page per benchmark; full methodology in [methodology.md](methodology.md).
> Other benchmarks: [TPC-H](tpch.md) · [TPC-DS](tpcds.md) · [SSB](ssb.md) · [JOB](job.md) · [Index](index.md)

## Completion summary

| engine | queries completed | warm-median (ms) | notes |
| --- | ---: | ---: | --- |
| DeltaForge | 13 / 13 | 141.45 | no failures |
| DuckDB | 13 / 13 | 90.51 | no failures |
| Spark (default) | 13 / 13 | 818.85 | no failures |
| Spark (tuned) | 13 / 13 | 854.16 | no failures |

## Warm-median execution time (ms)

The headline number per (engine, query) is the median of 9 warm runs.
df numbers are server-reported `SHOW STATS ACTUAL.total_time_ms`;
DuckDB and Spark numbers are wall around the SELECT (views pre-registered
in untimed setup, attach cost excluded for every engine).

| query | DeltaForge | DuckDB | Spark (default) | Spark (tuned) |
| --- | ---: | ---: | ---: | ---: |
| q11 | 83.39 | 42.76 | 818.85 | 788.07 |
| q12 | 86.12 | 58.15 | 709.20 | 699.17 |
| q13 | 84.91 | 81.91 | 783.35 | 688.84 |
| q21 | 141.45 | 85.14 | 871.41 | 878.52 |
| q22 | 141.84 | 85.99 | 820.92 | 854.16 |
| q23 | 142.52 | 83.11 | 770.49 | 926.76 |
| q31 | 227.46 | 142.30 | 1,343.45 | 1,391.93 |
| q32 | 94.14 | 106.39 | 790.51 | 824.45 |
| q33 | 111.98 | 90.51 | 785.00 | 833.86 |
| q34 | 99.66 | 92.92 | 811.21 | 797.22 |
| q41 | 273.50 | 148.80 | 967.96 | 982.15 |
| q42 | 176.33 | 141.66 | 960.57 | 1,019.49 |
| q43 | 235.96 | 105.47 | 972.12 | 984.56 |
| **median (across completed queries)** | **141.45** | **90.51** | **818.85** | **854.16** |

## Speedup vs DeltaForge (higher = faster than df)

| query | DuckDB | Spark (default) | Spark (tuned) |
| --- | ---: | ---: | ---: |
| q11 | 1.95x | 0.10x | 0.11x |
| q12 | 1.48x | 0.12x | 0.12x |
| q13 | 1.04x | 0.11x | 0.12x |
| q21 | 1.66x | 0.16x | 0.16x |
| q22 | 1.65x | 0.17x | 0.17x |
| q23 | 1.71x | 0.18x | 0.15x |
| q31 | 1.60x | 0.17x | 0.16x |
| q32 | 0.88x | 0.12x | 0.11x |
| q33 | 1.24x | 0.14x | 0.13x |
| q34 | 1.07x | 0.12x | 0.13x |
| q41 | 1.84x | 0.28x | 0.28x |
| q42 | 1.24x | 0.18x | 0.17x |
| q43 | 2.24x | 0.24x | 0.24x |

## Host

| | |
| --- | --- |
| CPU | Intel(R) Core(TM) i9-7980XE CPU @ 2.60GHz (12 physical cores / 24 threads) |
| Memory | 47.0 GiB total |
| Cgroup limit | 8 CPUs, 16 GiB memory |
| Disk | ext4 on /dev/sde: read 409 MB/s, write 113 MB/s |
| OS | Ubuntu 24.04.5 LTS, kernel 6.6.87.2-microsoft-standard-WSL2 |
| Virtualization | WSL2, hypervisor |
| Run started (UTC) | 2026-12-17T01:11:43+00:00 |
| Run id | `20261217T011143Z-702fd3e1545f-publish-ssb` |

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
    --scale 1 --engines df,duckdb,spark-default,spark-tuned --workloads ssb_read_delta
```

Raw per-step records: [`20261217T011143Z-702fd3e1545f-publish-ssb/raw/`](../results/20261217T011143Z-702fd3e1545f-publish-ssb/raw/).
Manifest: [`20261217T011143Z-702fd3e1545f-publish-ssb/manifest.json`](../results/20261217T011143Z-702fd3e1545f-publish-ssb/manifest.json).

---

Next: [JOB](job.md) · [Methodology](methodology.md) · [Index](index.md)
