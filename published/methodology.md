# Methodology: DeltaForge benchmark suite

The published numbers in this directory are produced by
[`delta-forge-benchmarks/`](../). This page documents what each
number means and what it does not.

Related pages: [Index](index.md) · [TPC-H](tpch.md) · [TPC-DS](tpcds.md) · [SSB](ssb.md) · [JOB](job.md) · [Writes](writes.md)

## What the suite measures

Four standardized read benchmarks against the same on-disk **plain
Delta** tables (no deletion vectors, no column mapping, no row tracking)
on the same hardware:

| Benchmark | Standard | Queries | Tables |
| --- | --- | --: | --: |
| [TPC-H](tpch.md) | TPC body | 22 | 8 |
| [TPC-DS](tpcds.md) | TPC body | 99 | 24 |
| [SSB](ssb.md) | O'Neil et al. 2009 | 13 | 5 |
| [JOB](job.md) | Leis et al. VLDB 2015 | 113 | 21 |

## Engines under test

| Engine | Version | Mode | Reading Delta via |
| --- | --- | --- | --- |
| **DeltaForge** | release baked into the image (`DF_VERSION`, recorded in each run's manifest) | platform (control plane) plus the co-located compute node it starts, one host | catalog: `REGISTER DELTA TABLE` once, qualified names per query |
| **DuckDB** | as resolved from `requirements.txt`, recorded per run | in-process Python | `delta` extension (`delta_scan(...)`) |
| **Spark (default)** | PySpark 4.3.x + delta-spark 4.5.x, exact versions recorded per run | `local[*]`, 12 GB driver (stock heap is too small for JOB), no AQE override | `USING delta OPTIONS (path '...')` |
| **Spark (tuned)** | same | `local[*]`, 12 GB driver + 4 GB off-heap, AQE / DPP / runtime bloom filter / ANSI / CBO on | `USING delta OPTIONS (path '...')` |

The full spark-tuned config is committed verbatim in [`engines/spark_tuned_engine.py`](../engines/spark_tuned_engine.py)
with a one-line rationale per setting.

## Fixture protocol: "plain Delta"

Every benchmark reads from Delta tables written with all advanced
features explicitly **disabled**:

- `delta.enableDeletionVectors = false`
- `delta.columnMapping.mode = none`
- `delta.enableRowTracking = false`

This is the same baseline Delta protocol DuckDB's read-only delta
extension supports. Without this constraint, DuckDB would drop out and
the comparison would collapse to df vs Spark only.

## Run protocol: "1 cold + 9 warm"

For every (engine, query) pair the suite runs **1 cold + 9 warm**
executions. Warm runs are inside the same engine instance, so the
engine sees the second-and-later run against a warm metadata cache and
warm JIT.

The published headline is the **warm-median** of the 9 warm runs. p95
and cold time are recorded in the per-run JSONL but not the headline.

This matches the standard reporting shape used by most public TPC-H
and TPC-DS publications.

## Measurement contract (per engine)

This is where most "Spark is X times slower" benchmarks lose
credibility. The contract:

- **DeltaForge:** the Delta tables are registered in the catalog
  once per session, in untimed setup (`REGISTER DELTA TABLE
  <zone>.<schema>.<table> LOCATION '<table>'`), and each query names
  them by their qualified `zone.schema.table` name. The df engine
  adapter wraps the SELECT in a `SHOW STATS ACTUAL` envelope and
  reports its server-side `total_time_ms` as df's number: session
  authorization + planning + execution + streaming the result. The
  query runs on the compute node the platform starts on the same host.
  Network transport between the CLI, the control plane, and the compute
  node is not in the published time (see "What is not captured"); the
  authorization step is, although the in-process engines have none.

- **DuckDB:** views are registered once in untimed setup
  (`INSTALL delta; LOAD delta; CREATE OR REPLACE VIEW <t> AS SELECT *
  FROM delta_scan('<path>')`). The measured timer is wall-clock around
  `con.execute(...).fetchall()`. DuckDB runs in-process so wall equals
  server time; nothing to exclude.

- **Spark (default and tuned):** temp views are registered once in
  untimed setup (`CREATE OR REPLACE TEMPORARY VIEW <t> USING delta
  OPTIONS (path '<path>')`). The measured timer is wall-clock around
  `spark.sql(...).collect()`. PySpark talks to the JVM via py4j
  in-process so wall equals server time.

In all four cases the measured value answers the same question:
**"how long does the engine spend executing this SELECT?"** The
table-attach cost is paid by every engine in untimed setup, so it does
not appear in any headline.

### Why not bare `execution_time_ms` for df?

DeltaForge's CLI returns an `execution_time_ms` field on its query
response. That value is captured at the handler-return point, which is
before the partition-ticket drain finishes on the streaming path. At
SF=1 it under-reports real execution time by 3-5x. Using it would have
made df look ~3-5x faster than it actually is. The bench explicitly
discards it and uses the instrumented `SHOW STATS ACTUAL.total_time_ms`
instead.

## What is **not** captured

- **CLI-to-server HTTP round-trip cost for df.** The published df
  number is server-side. A user calling df from a remote CLI would
  also pay ~80-90 ms HTTP round-trip on top. The in-process engines
  (DuckDB, Spark) have no remote round-trip, so excluding df's makes
  the comparison apples-to-apples.

- **JVM cold-start.** Spark's first invocation per benchmark pays a
  ~7-10 second JVM + delta-spark Ivy resolution cost. That cost is
  reported separately as `cold_start.ready_ms` and `first_query_ms` and
  is not folded into the per-query warm-median.

- **OS page cache state.** The bench currently runs with `--no-purge`
  on this WSL2 host because Docker Desktop on Windows cannot back the
  privileged page-cache-drop sidecar; runs are flagged
  `cold-os-cache=unverified`. Cold timings on this host should be read
  as warmer-than-truly-cold; warm timings are unaffected.

- **Anything off-host.** All four benches run on a single Linux
  container with 8 cgroup CPUs and 16 GiB memory. No cluster, no
  network shuffles.

## Hardware (this publish)

Captured by the harness into each run's `manifest.json`. The published
table sits on:

```text
Run date:          December 17, 2026
Workstation:       Intel Core i9-7980XE @ 2.60 GHz
Host OS:           Microsoft Windows 11 Pro, build 26100
Virtualization:    Hyper-V -> WSL2 -> Docker Desktop (containerd)
WSL2 VM:           12 cores / 24 threads, 47 GiB RAM visible to the VM
Container OS:      Ubuntu 24.04.5 LTS (kernel 6.6.87.2-microsoft-standard-WSL2)
Container cgroup:  cpu=8 cores, memory=16384 MiB
Bench data path:   ext4 on /dev/sde (Docker Desktop virtual disk inside the WSL2 VM)
Disk probe:        read 131-2,822 MB/s, write 113-217 MB/s (256 MiB probe, per run)
```

Every engine runs inside the same 8-CPU / 16 GiB cgroup, one engine at a
time. Other heavy work on the workstation (a local Kubernetes test cluster)
was paused for the duration of every measured run.

**The disk was slower during this publish than during the previous one.**
The previous publish (May 2026) measured write throughput of 698-815 MB/s
on the same virtual disk; this one measured 113-217 MB/s. The read suites
are served mostly from the page cache after the cold run, so the
warm-median is the number least affected. The write benchmark is not: df's
10M-row CTAS rose from 1,542 ms to 2,369 ms between the two publishes while
Spark's fell slightly, and how much of df's change comes from the disk has
not been isolated.

The bench data lives on the WSL2-internal ext4 disk, not on the 9P-mounted
Windows path. The 9P bridge is what backs `/workspace` (the source-tree
mount); query latency is unaffected because the read benchmarks open
Delta files from the ext4 path.

**Why this matters for honest numbers:**

- This is a developer workstation under a Hyper-V + WSL2 + containerd
  stack, not a tuned bench server. Absolute numbers reflect that.
- A native Linux host (no Hyper-V, no WSL2) with a passthrough NVMe
  drive would likely produce 1.5-2x higher absolute throughput on the
  disk-bound queries.
- Engine-to-engine **ratios** travel across hardware reasonably well;
  the absolute milliseconds do not.
- The bench captures everything (CPU model, microcode, governor,
  cgroup limits, disk probe results, virt detection) into each run's
  `manifest.json` so reviewers can spot any apples-to-oranges drift.

A native Linux host or a Linux VM with passthrough disk would produce
higher absolute throughput; the engine-to-engine ratios are what
travels.

## Reproducibility

Every published number can be reproduced from the repo with the benchmark
container, which bakes in the signed DeltaForge release (platform, CLI and
compute node) and builds every fixture on first use. Each benchmark was run
in its own fresh container, pinned to the published envelope:

```bash
git clone https://github.com/deltaforge-org/delta-forge-benchmarks
cd delta-forge-benchmarks
# Pull the image for the release the tables were run on, or build it locally:
#   docker build -f docker/Dockerfile --build-arg DF_VERSION=1.8.0 -t deltaforge-benchmark .
IMAGE=ghcr.io/deltaforge-org/delta-forge-benchmarks:1.8.0

for w in tpch_read_delta tpcds_read_delta ssb_read_delta job_read_delta; do
  docker run --rm --cpus=8 --memory=16g \
    -e DELTA_FORGE_LICENSE_KEY=<your-key> \
    -v dfbench-activation:/home/bench/.deltaforge \
    -v "$PWD/results:/results" \
    "$IMAGE" --scale 1 --engines df,duckdb,spark-default,spark-tuned --workloads "$w"
done
docker run --rm --cpus=8 --memory=16g \
  -e DELTA_FORGE_LICENSE_KEY=<your-key> \
  -v dfbench-activation:/home/bench/.deltaforge \
  -v "$PWD/results:/results" \
  "$IMAGE" --scale 1 --engines df,spark-default,spark-tuned --workloads synthetic_write_delta
```

The `dfbench-activation` volume keeps one device activation across the
runs. Output lands in `results/<timestamp>-<host>-<tag>/`. Each run's
`manifest.json` records engine versions, host facts, hardware spec, and
the SHA-256 of every fixture source file, and `report.md` carries the
cross-engine correctness check described below.

## Correctness check

Every DuckDB and Spark result is hashed (rows sorted, each cell rendered
as text) and the hashes are compared per query; every engine's row count is
recorded. DeltaForge is timed through `SHOW STATS ACTUAL`, which returns
the statistics rather than the result rows, so DeltaForge is checked by row
count, not by hash.

Because the hash compares text, a double and a decimal hash differently
even when they are the same number. In this publish DuckDB and Spark agree
on every SSB and JOB query; their hashes differ on 4 TPC-H queries (q01,
q08, q14, q17) and 28 TPC-DS queries, the same queries as in the previous
publish. All of them compute averages or ratios. A value-by-value
comparison of those queries
([`reports/check_numeric_agreement.py`](../reports/check_numeric_agreement.py),
tolerance 1e-6 absolute or 1e-9 relative) finds:

- **31 queries agree.** DuckDB returns doubles; Spark returns decimals
  rounded to their scale, for example `25.522005853257337` against
  `25.522006` on TPC-H q01.
- **TPC-DS q78 differs in 2 of its 100 rows, by 0.01.** The query
  computes `round(ss_qty * 1.00 / other_qty, 2)`, and on those two rows
  the exact ratio is a half-way tie: 23/40 = 0.575 and 41/40 = 1.025.
  Spark keeps the division in decimal and rounds half up (0.58, 1.03);
  DuckDB computes the division as a double, which sits just below the tie
  in binary, and rounds down (0.57, 1.02). This is a rounding-mode
  difference on exact ties, not a wrong join or aggregate.

To repeat the check after a run:

```bash
docker run --rm -v dfbench-data:/workspace/data \
  --entrypoint /workspace/.venv/bin/python "$IMAGE" \
  /workspace/reports/check_numeric_agreement.py tpcds q02,q07,q78
```

## Runs that did not finish

- **Spark tuned on JOB.** Its first query, q01a, took 2,239 s on the cold
  run, and the first warm run was still going after 9 minutes. The time
  went into a single-threaded broadcast build: the tuned profile raises
  the broadcast threshold to 100 MB, and on JOB that makes Spark broadcast
  a large intermediate result. At that rate the 1,130 executions would
  not finish in any practical time, so the run was stopped and no JOB
  median is published for Spark tuned. Spark default (10 MB threshold)
  completes all 113 JOB queries.
- **Spark tuned on TPC-H q05.** 2 of its 10 executions (warm runs 8 and 9)
  failed with `java.lang.OutOfMemoryError: Java heap space` in the 12 GB
  driver. Its q05 median is over the 7 successful warm runs.

## Honest losses, in writing

DeltaForge is **not faster than DuckDB on most queries.** DuckDB is the
state of the art for vectorized single-node OLAP, and at SF=1 (where
fixture sizes are in the hundreds of MB) the contest is a fair fight
between two read-optimized engines. In this publish DuckDB's warm-median
is 1.2x (TPC-H) to 2.6x (JOB) faster than DeltaForge's, and DeltaForge
is 5x to 11x faster than both Spark profiles on every read suite.

The point of publishing this suite is **not** to claim DeltaForge wins
every query. It is to publish honest numbers from a reproducible
harness so the conversation about engine fit can be based on data
instead of marketing claims. Queries where DeltaForge loses are in
every published table, by name, with the slowdown factor.

## Graph GPU-vs-CPU contract

The [Graph GPU vs CPU](graph_gpu.md) benchmark is a different shape from
the read/write benches: one engine (DeltaForge), two **devices** (CPU vs
GPU), several graph sizes. Its contract:

- **Fair A/B by construction.** GPU execution in DeltaForge is opt-in via
  the `ON GPU` Cypher hint. The CPU arm is `USE <graph> CALL algo.X(...)`;
  the GPU arm is the identical statement with `ON GPU THRESHOLD 1`
  inserted. Nothing else differs. `THRESHOLD 1` forces GPU dispatch at
  every size so a small graph never falls back to CPU silently.

- **Only confirmed-GPU algorithms.** PageRank, Connected Components,
  Louvain, Betweenness, Triangle Count. Each has a GPU kernel verified by
  the `graph-gpu-10m-finance` correctness demo, so the GPU column cannot
  silently run CPU code.

- **Headline = warm-median synchronous `execution_time_ms`.** Unlike the
  SQL streaming path, a Cypher `CALL` runs synchronously inside the
  handler, so its `execution_time_ms` already covers plan + compute +
  result drain end to end. There is nothing to wrap in `SHOW STATS`
  (which is SQL-only and rejects Cypher), so the Cypher number is read
  directly.

- **One-time topology build is untimed setup.** `CREATE GRAPHCSR`
  (CSR sidecar) and `CREATE GRAPHGPU` (GPU buffer sidecar) run once in
  setup, exactly as the read benches pay table-attach cost in untimed
  setup. The warm-median therefore measures repeated-query compute on the
  cached topology, the number that matters for interactive analytics.

- **Per-phase GPU breakdown is not exposed.** The host->device transfer /
  kernel / readback split lives only in the engine's debug logs in this
  build; it is not reachable from a SQL/CLI client, so it is not
  published. The end-to-end time is what a client experiences.

- **Synthetic, reproducible graphs.** 1M / 5M / 10M / 30M nodes at
  ~4.5x edges per node, generated in-engine (`df_generate_table` +
  `generate_series`), no on-disk input. The 30M tier needs ~32 GB RAM;
  set `GRAPH_BENCH_SIZES_M="1,5,10"` on smaller hosts.

This is an honest crossover study: the table includes the algorithms
where the multi-core CPU stays competitive (sparse, memory-bandwidth
bound) right beside the ones where the GPU pulls ahead (compute bound),
so the reader can see the line rather than be told where it is.

## Source layout

| Path | What it is |
| --- | --- |
| [`workloads/tpch_read_delta.py`](../workloads/tpch_read_delta.py) | TPC-H workload definition |
| [`workloads/tpcds_read_delta.py`](../workloads/tpcds_read_delta.py) | TPC-DS workload definition |
| [`workloads/ssb_read_delta.py`](../workloads/ssb_read_delta.py) | SSB workload definition |
| [`workloads/job_read_delta.py`](../workloads/job_read_delta.py) | JOB workload definition |
| [`workloads/graph_gpu_vs_cpu.py`](../workloads/graph_gpu_vs_cpu.py) | Graph GPU-vs-CPU workload (synthetic graphs, CPU/GPU algorithm matrix) |
| [`reports/build_graph_gpu_report.py`](../reports/build_graph_gpu_report.py) | Graph GPU-vs-CPU crossover report builder |
| [`engines/df_engine.py`](../engines/df_engine.py) | DeltaForge adapter (`SHOW STATS ACTUAL` wrap for SQL, plain run for Cypher, OPEN preamble) |
| [`engines/duckdb_engine.py`](../engines/duckdb_engine.py) | DuckDB adapter |
| [`engines/spark_default_engine.py`](../engines/spark_default_engine.py) | Spark stock-defaults |
| [`engines/spark_tuned_engine.py`](../engines/spark_tuned_engine.py) | Spark tuned profile (~40 keys, every key rationalized) |
| [`data_gen/`](../data_gen/) | Per-benchmark fixture generators (plain-Delta protocol) |
| [`bench_runner.py`](../bench_runner.py) | Harness entry point |

If you spot a methodological issue, the channel is
[GitHub issues](https://github.com/) on this repo. PRs that improve the
methodology are welcomed.
