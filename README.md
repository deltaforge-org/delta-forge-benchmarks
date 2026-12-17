# delta-forge-benchmarks

Reproducible, scripted, single-host benchmark suite. Five workloads,
four engines, the **same plain Delta tables** on the **same hardware**:

- **TPC-H**: 22 queries, 8 tables
- **TPC-DS**: 99 queries, 24 tables
- **SSB**: 13 queries, 5-table star
- **JOB**: 113 queries, 21-table IMDB snapshot
- **Synthetic writes**: 10M-row CTAS from deterministic in-memory generators

Engines: **DeltaForge** vs **DuckDB** (read-only `delta` extension) vs
**Spark default** vs **Spark tuned**.

## Results at a glance (SF=1)

Warm-median across the queries in each benchmark, in milliseconds.
Smaller is faster. df numbers are server-reported
`SHOW STATS ACTUAL.total_time_ms`; DuckDB and Spark numbers are wall
around the SELECT (views pre-registered in untimed setup). Full per-query
tables on each per-benchmark page linked below.

| Benchmark | df (ms) | DuckDB (ms) | Spark default (ms) | Spark tuned (ms) | Detail |
| --- | ---: | ---: | ---: | ---: | --- |
| [TPC-H](published/tpch.md) | **181** | **147** | 1,785 | 1,950 (q05: 2 of 10 runs out of memory) | 22 queries |
| [TPC-DS](published/tpcds.md) | **240** | **190** | 1,758 | 1,795 | 99 queries |
| [SSB](published/ssb.md) | **141** | **91** | 819 | 854 | 13 queries |
| [JOB](published/job.md) | **971** | **377** | 4,833 | stopped (see below) | 113 queries |

Measured on DeltaForge 1.8.0, DuckDB 2.0.1, and Spark 4.3.0 with
delta-spark 4.5.0, on December 17, 2026.

DuckDB is faster than df on every read suite at SF=1, by 1.2x (TPC-H) to
2.6x (JOB). df is 5x to 11x faster than both Spark profiles on every read
suite. Spark default now completes all 113 JOB queries (in the previous
publish its JVM crashed after 21). **Spark tuned does not finish JOB**:
its first query, q01a, took 37 minutes on the cold run and its first warm
run was still going after 9 minutes, all of it a single-threaded broadcast
build caused by the profile's 100 MB broadcast threshold. We stopped it
and publish no JOB median for it. Spark tuned also lost 2 of its 10 TPC-H
q05 executions to a Java heap `OutOfMemoryError`; its q05 median is over
the 7 successful warm runs.

**Correctness.** DuckDB and Spark return identical results on every SSB
and JOB query. On 4 TPC-H and 28 TPC-DS queries their result hashes
differ, and a value-by-value comparison
([`reports/check_numeric_agreement.py`](reports/check_numeric_agreement.py))
shows why: on 31 of them the numbers agree and only their type differs
(DuckDB returns doubles, Spark returns decimals rounded to their scale).
On TPC-DS q78, 2 cells differ by 0.01 because the exact ratios are
half-way ties (23/40 = 0.575 and 41/40 = 1.025): Spark rounds the decimal
half up, while DuckDB rounds a binary double that sits just below the
tie. DeltaForge is checked by row count, not by hash (see
[methodology](published/methodology.md#correctness-check)).

### Write throughput (10M rows, plain Delta CTAS, synthetic source)

| Engine | warm-median (ms) | rows/sec | vs df |
| --- | ---: | ---: | ---: |
| **[DeltaForge](published/writes.md)** | **2,369** | **4.22 M** | 1.00x |
| Spark default | 5,970 | 1.68 M | 0.40x |
| Spark tuned | 5,713 | 1.75 M | 0.41x |

**df writes Delta tables about 2.5x faster than Spark on a single node.**
DuckDB sits this out (its `delta` extension is read-only). The virtual
disk was much slower during this publish than during the previous one
(the harness's write probe measured 113-217 MB/s, against 698-815 MB/s
in May 2026). df's write time rose from 1,542 ms to 2,369 ms over the
same period while Spark's fell slightly; how much of df's change comes
from the disk has not been isolated.

[All results pages →](published/index.md) ·
[Methodology →](published/methodology.md)

## Run it

Two ways to run, both using only official **signed releases** (nothing is built
from source). The **container is the simplest and most reproducible**: it is
fully self-contained and hermetic, so it never touches the host's ports, catalog,
or an existing DeltaForge install. The native install-script path runs the same
signed binaries directly on the host.

### Run with Docker (recommended)

Turnkey on a Linux host: the script **installs Docker if it is missing, starts it
if it is stopped**, pulls the prebuilt image, and runs the benchmark:

```bash
git clone https://github.com/deltaforge-org/delta-forge-benchmarks
cd delta-forge-benchmarks
DELTA_FORGE_LICENSE_KEY=<your-key> ./docker/run.sh
```

Already have Docker? Pull the prebuilt image (Linux/amd64) and run it directly.
It bakes in the signed platform + CLI and runs the whole benchmark headless
inside the container, so there is nothing to install on the host and nothing to
clean up:

```bash
docker run --rm \
  -e DELTA_FORGE_LICENSE_KEY=<your-key> \
  -v "$PWD/results:/results" \
  ghcr.io/deltaforge-org/delta-forge-benchmarks:latest
```

Prefer to be asked? Add `-it` for an interactive menu that lets you pick **one**
benchmark to run (TPC-H, TPC-DS, SSB, JOB, or the synthetic write), the engines,
the scale, and the run depth:

```bash
docker run --rm -it -e DELTA_FORGE_LICENSE_KEY=<your-key> -v "$PWD/results:/results" \
  ghcr.io/deltaforge-org/delta-forge-benchmarks:latest
```

Or gate it directly by passing flags after the image name (fully automated, no
prompts). Every benchmark is independently selectable with `--workloads`:

```bash
docker run --rm -e DELTA_FORGE_LICENSE_KEY=<your-key> -v "$PWD/results:/results" \
  ghcr.io/deltaforge-org/delta-forge-benchmarks:latest \
  --scale 10 --engines df,duckdb --workloads tpch_read_delta
```

Every run ends by writing a `report.md` (per-query timings) and a cross-engine
**correctness check** into the results dir: DuckDB's and Spark's result rows for
each query are hashed and compared, and every engine's row count is recorded.
DeltaForge is timed through `SHOW STATS ACTUAL`, which returns statistics rather
than the rows, so its answers are checked by row count, not by hash. The hash
compares values as text, so a decimal from one engine and a double from another
are reported as a difference even when the numbers agree.

A free license key takes a minute at
[console.deltaforge.org](https://console.deltaforge.org); results land in
`./results`. To reuse one device activation across runs, mount a named volume at
`/home/bench/.deltaforge` (for example `-v dfbench-activation:/home/bench/.deltaforge`).
The CPU-vs-GPU graph workload additionally needs
`--gpus all` plus the NVIDIA Container Toolkit on the host.

### Run natively (install script)

Prefer not to use Docker? The same signed binaries install and run directly on
the host. The platform boots fully **headless and unattended** (it bootstraps an
embedded database and compute node and activates your license on first start).

### 1. Set up (one line)

Downloads the signed DeltaForge platform + CLI and sets up the comparison engines.

**macOS / Linux**

```bash
curl -fsSL https://deltaforge.org/bench/install.sh | bash
```

**Windows (PowerShell)**

```powershell
irm https://deltaforge.org/bench/install.ps1 | iex
```

The installer checks your machine first (OS, CPU, Python, disk, free port) and,
if anything is missing, tells you exactly what and how to fix it. DeltaForge
needs a license key to run the engine, so the installer asks for one (free at
[console.deltaforge.org](https://console.deltaforge.org); takes a minute).

The platform it installs is the official signed `deltaforge` release, the same
binary the desktop app ships. The benchmark boots it with no browser wizard and
no manual activation: an embedded PostgreSQL and an embedded compute node come up
in-process and the device activates online on first start. Nothing is compiled,
on any OS.

### 2. Run

```bash
cd delta-forge-benchmarks
./bench                                  # on a terminal: interactive menu (pick one benchmark + engines + scale)
./bench --workloads tpch_read_delta      # gated: run just TPC-H, fully automated
./bench --scale 10                       # all four suites + the writes at SF=10
```

Run `./bench` on a terminal with no flags and it asks what to run (which
benchmark, which engines, the scale, and quick-vs-full depth), then executes
end to end. Pass any flag (or run without a terminal, as in CI) and it skips the
menu and runs exactly what you asked. On Windows use `.\bench.ps1`.

`./bench` starts DeltaForge headless, waits until it is ready, runs the queries
on every engine, renders the report, and shuts the platform (and its embedded
database) down when finished.

### 3. Read the results

Each run is saved under `results/<timestamp>-<host>-<tag>/`:

- `report.md` -- per-query cold/warm timings per engine, plus the cross-engine
  **correctness check** (DuckDB's and Spark's result rows hashed and compared,
  every engine's row count recorded; the report lists every query where the
  hashes differ).
- `summary.csv` -- one row per (workload, engine, query) for your own analysis.
- `manifest.json` + `raw/*.jsonl` -- host facts, engine versions, and every
  individual measurement, so nothing is hidden behind the headline number.

### Ports it uses

The benchmark runs entirely on loopback and needs two TCP ports free on the host:

| Port | Used for | Required | Notes |
| --- | --- | --- | --- |
| `3000` | control-plane HTTP API (the CLI talks to this) | yes | relocate with `DELTA_FORGE_BIND_ADDR` + `DF_CONTROL_URL` in `.env` if it is taken |
| `3031` | embedded compute node | yes | advertised on `127.0.0.1` |

It also starts its **own** embedded PostgreSQL on the first free port from `5442`
upward (`DELTAFORGE_PG_PORT`), so it never touches a PostgreSQL already on the
default `5432`. The most common conflict is a DeltaForge desktop app already
holding `3000`/`3031`: the desktop platform is single-instance per user, so stop
it (or move the benchmark to free ports) before running. The installer's
pre-flight check flags `3000` when it is occupied, and `./bench` / `.\bench.ps1`
refuse to start rather than collide.

---

**License.** DeltaForge needs a license key to run the engine, and the benchmark
does not bundle one: you bring your own. It is free and takes a minute, no credit
card, at [console.deltaforge.org](https://console.deltaforge.org). The installer
prompts for it interactively; if you would rather not be prompted (or are piping
the installer in), set it up front:

```bash
DELTA_FORGE_LICENSE_KEY=<your-key> curl -fsSL https://deltaforge.org/bench/install.sh | bash
```

The key is written into `.env`; `./bench` refuses to start until one is present,
and a key that the engine rejects (expired, wrong, or out of daily compute) stops
the run early with a one-line message rather than failing query by query.

**You need** a 64-bit Linux (x64), macOS (Apple Silicon or Intel), or Windows
(x64) PC, Python 3.11+, and an internet connection for the one-time download.
Bigger scales need more disk and RAM (SF=1 ≈ 1 GB). Full details:
[docs/setup.md](docs/setup.md).

## Hardware (these numbers)

```text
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
time. Other heavy work on the workstation (a local Kubernetes test
cluster) was paused for the duration of every measured run.

A native Linux host with a passthrough NVMe drive would produce
1.5-2x higher absolute throughput; **engine-to-engine ratios travel
across hardware reasonably well, absolute milliseconds do not.**

## Repository layout

```text
.
├── install.sh / install.ps1        # one-command setup (macOS+Linux / Windows)
├── bench / bench.ps1               # launcher: boot platform → run → tear down
├── README.md                       # this file (at-a-glance results)
├── docs/
│   ├── setup.md                    # install, run, scale tiers, hardware capture
│   └── design.md                   # design invariants, scope filter, future chapters
├── published/                      # marketing-linkable, per-bench markdown
│   ├── index.md                    # TOC
│   ├── methodology.md              # measurement contract
│   ├── tpch.md, tpcds.md, ssb.md, job.md, writes.md
├── bench_runner.py                 # the harness (invoked by ./bench)
├── engines/
│   ├── df_engine.py                # DeltaForge: drives deltaforge-cli against the platform
│   ├── duckdb_engine.py            # DuckDB with the read-only delta extension
│   ├── spark_default_engine.py     # Spark stock-defaults baseline
│   ├── spark_tuned_engine.py       # Spark tuned (~40 keys, every key rationalized)
│   └── _spark_session.py, _purge.py, host_facts.py
├── workloads/
│   ├── tpch_read_delta.py          # 22 TPC-H queries on plain Delta
│   ├── tpcds_read_delta.py         # 99 TPC-DS queries
│   ├── ssb_read_delta.py           # 13 SSB queries
│   ├── job_read_delta.py           # 113 JOB queries
│   ├── synthetic_write_delta.py    # 10M-row CTAS from synthetic source
│   └── tpch/, tpcds/, ssb/, job/ queries/*.sql
├── data_gen/                       # per-benchmark fixture generators
└── reports/                        # JSONL -> summary + publish markdown
```

The only DeltaForge artifacts the benchmark needs are the **platform** and the
**CLI**, both pulled from the official signed release. The platform embeds the
control plane and the compute node in a single process, so there is no separate
worker, no Postgres, and no Docker to manage.

## About DeltaForge

This repository benchmarks the DeltaForge engine. Background on the
engine, table-format support, BI drivers, and how single-node vs.
distributed execution decisions get made lives on deltaforge.org:

| Topic                            | Where                                                                                                |
| -------------------------------- | ---------------------------------------------------------------------------------------------------- |
| Engine overview                  | [deltaforge.org](https://deltaforge.org)                                                             |
| Why a native engine              | [pages/why.html](https://deltaforge.org/pages/why.html)                                              |
| Architecture                     | [pages/architecture.html](https://deltaforge.org/pages/architecture.html)                            |
| SQL engine                       | [pages/sql-engine.html](https://deltaforge.org/pages/sql-engine.html)                                |
| Vectorized compute               | [pages/compute-engine.html](https://deltaforge.org/pages/compute-engine.html)                        |
| Delta Lake table format          | [pages/table-format.html](https://deltaforge.org/pages/table-format.html)                            |
| Apache Iceberg + UniForm         | [pages/iceberg.html](https://deltaforge.org/pages/iceberg.html)                                      |
| ODBC driver                      | [pages/odbc.html](https://deltaforge.org/pages/odbc.html)                                            |
| ADBC driver + Power BI           | [pages/adbc.html](https://deltaforge.org/pages/adbc.html)                                            |
| BI driver micro-benchmark        | [pages/benchmarks-bi-drivers.html](https://deltaforge.org/pages/benchmarks-bi-drivers.html)          |
| Conformance against Apache Spark | [pages/conformance.html](https://deltaforge.org/pages/conformance.html)                              |
| Install                          | [pages/install.html](https://deltaforge.org/pages/install.html)                                      |
| Pricing                          | [pages/pricing.html](https://deltaforge.org/pages/pricing.html)                                      |
| Contact                          | [pages/contact.html](https://deltaforge.org/pages/contact.html)                                      |

If you reproduce the numbers in this repo, cite the deltaforge.org
page that matches the workload you measured plus the Git SHA recorded
in your run manifest.

## License

Apache License 2.0. See [`LICENSE`](LICENSE).

This repo bundles official PyPI distributions of Apache Spark, Delta
Lake, and DuckDB for benchmark purposes; each is credited under its
own license. The image is **not** a runtime endorsed by those
projects.
