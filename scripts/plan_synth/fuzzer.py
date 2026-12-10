"""50-row adversarial DuckDB NULL/duplicate counterexample fuzzer (#78 Trap 2 & 3)."""

import time
from dataclasses import dataclass

import duckdb
from local_spark import digest_rows

MS_PER_S = 1000.0
ADVERSARIAL_ROWS = 50
HOT_KEY_THRESHOLD = 15

SEED_ADVERSARIAL_SQL = """
CREATE TABLE dims (k INT, grp VARCHAR);
INSERT INTO dims VALUES (1, 'shared'), (2, 'warm'), (3, 'shared'), (NULL, 'null_grp');
CREATE TABLE regions (grp VARCHAR, tier VARCHAR, active BOOLEAN);
INSERT INTO regions VALUES ('shared', 'gold', true), ('warm', 'silver', true), ('cold', 'bronze', false);
CREATE TABLE orders (id INT, k INT, val DOUBLE);
INSERT INTO orders
SELECT i AS id,
       CASE WHEN i < 20 THEN 1
            WHEN i < 35 THEN NULL
            WHEN i < 42 THEN 2
            ELSE 3 END AS k,
       CAST((i % 7) * (CASE WHEN i < 20 THEN 10 ELSE 1 END) - 2 AS DOUBLE) AS val
FROM range(50) t(i);
"""


@dataclass(frozen=True, kw_only=True)
class FuzzVerdict:
    label: str
    passed: bool
    elapsed_ms: float
    orig_sha: str
    cand_sha: str
    reason: str


def _exec_duckdb(con: duckdb.DuckDBPyConnection, sql: str) -> str:
    spark_to_duck = sql.replace('LEFT ANTI JOIN', 'ANTI JOIN').replace('<=>', 'IS NOT DISTINCT FROM')
    rows = con.execute(spark_to_duck).fetchall()
    return digest_rows(rows)


def _seed_adversarial() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(':memory:')
    con.execute(SEED_ADVERSARIAL_SQL)
    return con


def _run_equiv_pair(
    con: duckdb.DuckDBPyConnection, label: str, orig_sql: str, cand_sql: str, ok_msg: str
) -> FuzzVerdict:
    t0 = time.perf_counter()
    orig_sha, cand_sha = _exec_duckdb(con, orig_sql), _exec_duckdb(con, cand_sql)
    elapsed_ms = round((time.perf_counter() - t0) * MS_PER_S, 2)
    con.close()
    passed = orig_sha == cand_sha
    return FuzzVerdict(
        label=label, passed=passed, elapsed_ms=elapsed_ms,
        orig_sha=orig_sha, cand_sha=cand_sha,
        reason=ok_msg if passed else 'COUNTEREXAMPLE: NULL/agg mismatch',
    )


def check_candidate_equivalence(label: str, orig_sql: str, cand_sql: str) -> FuzzVerdict:
    """Execute original vs candidate SQL on 50 adversarial NULL/duplicate rows in <50ms."""
    return _run_equiv_pair(_seed_adversarial(), label, orig_sql, cand_sql, 'exact multiset SHA parity on NULL/dup/neg')


def check_parquet_equivalence(label: str, views: dict[str, str], orig_sql: str, cand_sql: str) -> FuzzVerdict:
    """Execute original vs candidate SQL on real Parquet views in DuckDB and verify SHA parity."""
    con = duckdb.connect(':memory:')
    for name, path in views.items():
        con.execute(f"CREATE VIEW {name} AS SELECT * FROM read_parquet('{path}')")
    return _run_equiv_pair(con, label, orig_sql, cand_sql, 'exact SHA parity on real HF Parquet')
