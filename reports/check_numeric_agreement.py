"""Value-by-value agreement check between DuckDB and Spark.

The run report flags a query when DuckDB's and Spark's result hashes differ.
The hash renders every cell as text, so a double (DuckDB's AVG and ratio
results) and a decimal rounded to its scale (Spark's) hash differently even
when the numbers agree. This script runs the flagged queries on both engines
against the same plain Delta fixtures and compares the rows cell by cell:
numbers within a tolerance, everything else exactly. For each query it prints
whether the results agree and, when they do, the first pair of values whose
text differs, so the representation difference is visible.

Run it inside the benchmark image after a run has built the fixtures (the
fixtures live in the data volume; DuckDB fetches its `delta` extension, so the
container needs network access):

    docker run --rm -v dfbench-data:/workspace/data \\
        --entrypoint /workspace/.venv/bin/python \\
        ghcr.io/deltaforge-org/delta-forge-benchmarks:<version> \\
        /workspace/reports/check_numeric_agreement.py tpcds q02,q07,q78

Arguments: the suite (`tpch` or `tpcds`, matching `workloads/<suite>/queries`
and `/workspace/data/<suite>_sf<scale>_delta`), a comma-separated query list,
and optionally `--scale N` (default 1). Exit code 0 when every query agrees,
1 when any query differs in row count or in a value.
"""
from __future__ import annotations

import argparse
import decimal
import math
from pathlib import Path

ROOT = Path("/workspace")

# Spark returns AVG and decimal ratios rounded to the result type's scale
# (often 6 digits), DuckDB returns the unrounded double. ABS_TOL covers that
# rounding; REL_TOL covers large magnitudes where 1e-6 absolute is too tight.
REL_TOL = 1e-9
ABS_TOL = 1e-6


def as_number(v):
    """The cell as a float when it is numeric, else None. Booleans are
    compared as values, not numbers."""
    if isinstance(v, bool):
        return None
    if isinstance(v, (int, float, decimal.Decimal)):
        return float(v)
    return None


def cells_agree(a, b) -> bool:
    na, nb = as_number(a), as_number(b)
    if na is not None and nb is not None:
        return math.isclose(na, nb, rel_tol=REL_TOL, abs_tol=ABS_TOL)
    return str(a) == str(b)


def sort_key(row):
    """Order rows the same way on both engines: numbers by a fixed-precision
    rendering (so 1.1 and Decimal('1.10') sort together), NULL first."""
    out = []
    for c in row:
        n = as_number(c)
        out.append("" if c is None else (f"{n:.6f}" if n is not None else str(c)))
    return tuple(out)


def delta_tables(delta_root: Path) -> list[str]:
    if not delta_root.is_dir():
        raise SystemExit(f"fixtures not found at {delta_root}; run the benchmark "
                         f"for this suite first so the data volume holds them")
    return sorted(p.name for p in delta_root.iterdir() if (p / "_delta_log").is_dir())


class DuckDB:
    def __init__(self, delta_root: Path, tables: list[str]):
        import duckdb
        self.con = duckdb.connect()
        self.con.execute("INSTALL delta; LOAD delta;")
        for t in tables:
            self.con.execute(
                f"CREATE OR REPLACE VIEW {t} AS SELECT * FROM delta_scan('{delta_root / t}')")

    def run(self, sql: str) -> list[tuple]:
        return self.con.execute(sql).fetchall()

    def close(self) -> None:
        self.con.close()


class Spark:
    def __init__(self, delta_root: Path, tables: list[str]):
        from delta import configure_spark_with_delta_pip
        from pyspark.sql import SparkSession
        builder = (SparkSession.builder.master("local[4]")
                   .appName("check_numeric_agreement")
                   .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                   .config("spark.sql.catalog.spark_catalog",
                           "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                   .config("spark.driver.memory", "6g"))
        self.spark = configure_spark_with_delta_pip(builder).getOrCreate()
        self.spark.sparkContext.setLogLevel("ERROR")
        for t in tables:
            self.spark.sql(f"CREATE OR REPLACE TEMPORARY VIEW {t} "
                           f"USING delta OPTIONS (path '{delta_root / t}')")

    def run(self, sql: str) -> list[tuple]:
        return [tuple(r) for r in self.spark.sql(sql).collect()]

    def close(self) -> None:
        self.spark.stop()


def compare(q: str, d: list[tuple], s: list[tuple]) -> bool:
    d, s = sorted(d, key=sort_key), sorted(s, key=sort_key)
    if len(d) != len(s):
        print(f"{q}: ROW COUNT DIFFERS duckdb={len(d)} spark={len(s)}")
        return False
    bad = [(i, j, d[i][j], s[i][j]) for i in range(len(d)) for j in range(len(d[i]))
           if not cells_agree(d[i][j], s[i][j])]
    if bad:
        i, j, a, b = bad[0]
        print(f"{q}: VALUES DIFFER in {len(bad)} cells; first at row {i} col {j}: "
              f"duckdb={a!r} spark={b!r}")
        return False
    text_diff = next(((d[i][j], s[i][j]) for i in range(len(d)) for j in range(len(d[i]))
                      if str(d[i][j]) != str(s[i][j])), None)
    if text_diff is None:
        how = "identical text"
    else:
        a, b = text_diff
        how = (f"text differs only in representation, e.g. duckdb {type(a).__name__} "
               f"{a!r} vs spark {type(b).__name__} {b!r}")
    print(f"{q}: AGREE ({len(d)} rows); {how}")
    return True


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("suite", choices=["tpch", "tpcds"])
    p.add_argument("queries", help="comma-separated query ids, e.g. q01,q08")
    p.add_argument("--scale", type=int, default=1)
    args = p.parse_args()

    queries = [q.strip() for q in args.queries.split(",") if q.strip()]
    if not queries:
        p.error("no query ids given")
    qdir = ROOT / "workloads" / args.suite / "queries"
    sql_by_q = {}
    for q in queries:
        f = qdir / f"{q}.sql"
        if not f.is_file():
            p.error(f"no query file {f}")
        sql_by_q[q] = f.read_text(encoding="utf-8").strip().rstrip(";")

    delta_root = ROOT / "data" / f"{args.suite}_sf{args.scale}_delta"
    tables = delta_tables(delta_root)
    duck = DuckDB(delta_root, tables)
    spark = Spark(delta_root, tables)
    all_agree = True
    try:
        for q in queries:
            all_agree &= compare(q, duck.run(sql_by_q[q]), spark.run(sql_by_q[q]))
    finally:
        duck.close()
        spark.close()
    return 0 if all_agree else 1


if __name__ == "__main__":
    raise SystemExit(main())
