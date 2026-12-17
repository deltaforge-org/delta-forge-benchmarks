# Bench run report

## Run context

- captured_at_utc: `2026-12-17T07:57:50+00:00`
- hostname:        `4f4def4f3974`
- cpu_model:       `unknown`
- mem_total_kb:    `None`
- kernel:          `unknown`
- python:          `{'delta-spark': '4.5.0', 'deltalake': '1.7.0', 'duckdb': '2.0.1', 'matplotlib': '3.11.2', 'pandas': '3.1.2', 'plotly': '7.2.0', 'psutil': '7.2.2', 'pyspark': '4.3.0', 'python_executable': '/workspace/.venv/bin/python', 'python_version': '3.12.3'}`
- scale:           SF=1
- engines:         `['df', 'spark-default', 'spark-tuned']`
- workloads:       `['synthetic_write_delta']`

## Cold-start (reported separately, NOT folded into query times)

| engine | session_ready_ms | first_query_ms |
|---|--:|--:|
| `df` | 34.5 | 202.4 |
| `spark-default` | 29224.9 | 2875.4 |
| `spark-tuned` | 10248.9 | 3112.1 |

## Correctness

All cross-engine result hashes agree where both engines ran the same step. No disagreements detected.

## Workload: `synthetic_write_delta`

| step | engine | cold_median_ms | warm_median_ms | warm_p95_ms | warm_mean_ms | warm_stddev_ms | warm_n | failures |
|---|---|--:|--:|--:|--:|--:|--:|--:|
| `write_10m_rows` | `df` | 2720.0 | 2368.7 | 2571.1 | 2416.6 | 100.7 | 9 | 0 |
| `write_10m_rows` | `spark-default` | 11702.7 | 5969.7 | 8754.9 | 6503.4 | 1384.0 | 9 | 0 |
| `write_10m_rows` | `spark-tuned` | 11102.0 | 5713.2 | 8900.4 | 6374.0 | 1492.7 | 9 | 0 |

