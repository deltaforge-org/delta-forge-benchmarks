# Writes: DeltaForge benchmark

Synthetic 10M-row CTAS into plain Delta from deterministic in-memory generators. **10,000,000 rows written by each engine into its own plain
Delta directory from a deterministic synthetic source** (`generate_series`
on df, `range` on Spark, arithmetic-derived columns for 9 typed
columns). The measured timer covers the full `CTAS` statement.

> One page per benchmark; full methodology in [methodology.md](methodology.md).
> Other benchmarks: [TPC-H](tpch.md) · [TPC-DS](tpcds.md) · [SSB](ssb.md) · [JOB](job.md) · [Writes](writes.md) · [Index](index.md)

## Why DuckDB is not in this table

DuckDB's `delta` extension is **read-only**. There is no DuckDB code path
that writes a Delta-protocol table; the comparison is df vs Spark only.
DuckDB participates in every read benchmark in this suite.

## Throughput headline

| engine | runs completed | warm-median (ms) | rows/sec | MB/sec (est) | notes |
| --- | ---: | ---: | ---: | ---: | --- |
| DeltaForge | 10 / 10 | 2,368.75 | 4.22M | 422.2 | ok |
| DuckDB | skipped | - | - | - | engine not run |
| Spark (default) | 10 / 10 | 5,969.74 | 1.68M | 167.5 | ok |
| Spark (tuned) | 10 / 10 | 5,713.17 | 1.75M | 175.0 | ok |

MB/sec estimate uses ~100 bytes per row (the 9-column synthetic schema
averages out around there); the real on-disk Snappy-compressed parquet
size per row is smaller, so this number is closer to "logical row
throughput" than disk throughput.

## Wall-time distribution per engine

Wall-clock around the CTAS statement. 1 cold + 9 warm runs.

| engine | cold (ms) | warm min (ms) | warm median (ms) | warm p95 (ms) | warm max (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| DeltaForge | 2,719.96 | 2,327.72 | 2,368.75 | 2,531.29 | 2,597.61 |
| Spark (default) | 11,702.67 | 5,676.56 | 5,969.74 | 6,757.24 | 10,086.75 |
| Spark (tuned) | 11,101.99 | 5,470.31 | 5,713.17 | 7,016.88 | 10,156.12 |

## Speedup vs DeltaForge (rows/sec ratio)

Values > 1.0x mean the engine wrote faster than df; values < 1.0x mean df was faster.

| engine | rows/sec ratio |
| --- | ---: |
| DuckDB | - |
| Spark (default) | 0.40x |
| Spark (tuned) | 0.41x |

## Schema

9 columns covering 7 distinct types, all derived deterministically
from the row index `i`:

| Column | Type | Derivation |
| --- | --- | --- |
| id | BIGINT | i |
| customer_id | INT | `cast((i*13) % 10000 as int)` |
| order_date | DATE | `date_add(date '2024-01-01', cast(i % 365 as int))` |
| quantity | INT | `cast((i % 100) + 1 as int)` |
| unit_price | DECIMAL(10, 2) | `cast((i % 9999) / 100.0 as decimal(10, 2))` |
| discount | DOUBLE | `cast((i % 30) / 100.0 as double)` |
| region | STRING | 5-value `CASE` on `i % 5` |
| is_priority | BOOLEAN | `(i % 7) = 0` |
| notes | STRING | `concat('order_', lpad(cast(i % 10000 as varchar), 6, '0'))` |

Every engine produces byte-equivalent column content (modulo Delta writer
file layout); the only thing that differs across engines is the speed of
producing rows and persisting them as a Delta commit.

## Measurement contract for writes

Unlike the read benchmarks (where df is measured with `SHOW STATS
ACTUAL.total_time_ms` server-side), the write benchmark measures
**wall-clock around the CTAS for every engine**. df's wall includes
the CLI-to-server HTTP round-trip (~80-90 ms on localhost), which is a
small fraction of the multi-second CTAS but should be disclosed. In
exchange, every engine is on the same wall-clock contract: timer starts
before the SQL is issued, stops after the engine reports "done".

The measured SQL for each engine:

```sql
-- df
DROP DELTA TABLE IF EXISTS write_zone.bench.synth_fact WITH FILES;
CREATE DELTA TABLE write_zone.bench.synth_fact
    LOCATION '/workspace/data/synth_write/df/synth_fact' AS
SELECT <9 columns> FROM generate_series(0, 9999999) AS t(i);

-- Spark (default and tuned, separate target paths)
CREATE OR REPLACE TABLE delta.`<path>` USING DELTA AS
SELECT <9 columns> FROM range(0, 10000000) AS t(i);
```

The Spark `CREATE OR REPLACE TABLE` is atomic; df's two-statement
script (drop + create) covers the same semantic. Drop overhead on df
is ~100-200 ms versus several seconds of CTAS, so the wall_ms penalty
is bounded.

## Host

| | |
| --- | --- |
| CPU | Intel(R) Core(TM) i9-7980XE CPU @ 2.60GHz (12 physical cores / 24 threads) |
| Memory | 47.0 GiB total |
| Cgroup limit | 8 CPUs, 16 GiB memory |
| Disk | ext4 on /dev/sde: read 133 MB/s, write 170 MB/s |
| OS | Ubuntu 24.04.5 LTS, kernel 6.6.87.2-microsoft-standard-WSL2 |
| Virtualization | WSL2, hypervisor |
| Run started (UTC) | 2026-12-17T07:57:50+00:00 |
| Run id | `20261217T075750Z-4f4def4f3974-publish-writes` |

## Engine versions

| engine | version |
| --- | --- |
| DeltaForge | DeltaForge 1.8.0, CLI: delta-forge-cli 1.8.0 |
| Spark (default) | Spark 4.3.0 + delta-spark 4.5.0 |
| Spark (tuned) | Spark 4.3.0 + delta-spark 4.5.0 |

## Reproducing this table

```bash
docker run --rm --cpus=8 --memory=16g \
    -e DELTA_FORGE_LICENSE_KEY=<your-key> \
    -v "$PWD/results:/results" \
    ghcr.io/deltaforge-org/delta-forge-benchmarks:1.8.0 \
    --scale 1 --engines df,spark-default,spark-tuned --workloads synthetic_write_delta
```

Raw per-step records: [`20261217T075750Z-4f4def4f3974-publish-writes/raw/`](../results/20261217T075750Z-4f4def4f3974-publish-writes/raw/).
Manifest: [`20261217T075750Z-4f4def4f3974-publish-writes/manifest.json`](../results/20261217T075750Z-4f4def4f3974-publish-writes/manifest.json).

---

Next: [TPC-H](tpch.md) · [Methodology](methodology.md) · [Index](index.md)
