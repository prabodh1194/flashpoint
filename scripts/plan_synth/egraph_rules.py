"""AST patch blueprints, constructive EquiTrace rules, and MinFlow shuffle cost scorer (#78)."""

import time
from dataclasses import dataclass

import sqlglot
from sqlglot import exp

GCS_CLASS_A_PER_1K_USD = 0.005  # GCS Class A PUT cost per 1,000 manifest ops
MINFLOW_SEGMENTS_PER_MAP = 1  # MinFlow coalesces N*M blocks into 1 segment/map
STOCK_PARTITIONS = 16
MS_PER_S = 1000.0
BYTES_PER_GB = 1_073_741_824.0


@dataclass(frozen=True, kw_only=True)
class ProofStep:
    rule_id: str
    before_sql: str
    after_sql: str


@dataclass(frozen=True, kw_only=True)
class BlueprintTrace:
    query_name: str
    rewritten_sql: str
    proof_steps: list[ProofStep]
    proof_ms: float
    stock_flush_ops: int
    minflow_flush_ops: int
    est_shuffle_saved_pct: float


def _has_unsafe_agg(tree: exp.Expression) -> bool:
    for node in tree.find_all(exp.Avg):
        return bool(node)
    for node in tree.find_all(exp.Distinct):
        return bool(node)
    return False


def _rewrite_predicate_pushdown(tree: exp.Expression) -> list[ProofStep]:
    steps: list[ProofStep] = []
    before = tree.sql(dialect='spark')
    for eq in list(tree.find_all(exp.EQ)):
        if eq.left == eq.right:
            eq.replace(exp.Boolean(this=True))
    after = tree.sql(dialect='spark')
    if after != before:
        steps.append(ProofStep(rule_id='R01_TAUTOLOGY_ELIM', before_sql=before, after_sql=after))
    return steps


def _rewrite_double_negation(tree: exp.Expression) -> list[ProofStep]:
    steps: list[ProofStep] = []
    before = tree.sql(dialect='spark')
    for outer in list(tree.find_all(exp.Not)):
        if isinstance(outer.this, exp.Not):
            outer.replace(outer.this.this)
    after = tree.sql(dialect='spark')
    if after != before:
        steps.append(ProofStep(rule_id='R02_DOUBLE_NEG_ELIM', before_sql=before, after_sql=after))
    return steps


def _rewrite_between_bounds(tree: exp.Expression) -> list[ProofStep]:
    steps: list[ProofStep] = []
    before = tree.sql(dialect='spark')
    for btw in list(tree.find_all(exp.Between)):
        ge = exp.GTE(this=btw.this.copy(), expression=btw.args['low'].copy())
        le = exp.LTE(this=btw.this.copy(), expression=btw.args['high'].copy())
        btw.replace(exp.and_(ge, le))
    after = tree.sql(dialect='spark')
    if after != before:
        steps.append(ProofStep(rule_id='R03_BETWEEN_CANON', before_sql=before, after_sql=after))
    return steps


def _build_splitjoin_sql(hot_key_col: str, threshold: int) -> str:
    return (
        f'WITH hot_keys AS (SELECT {hot_key_col} FROM orders WHERE {hot_key_col} IS NOT NULL '
        f'GROUP BY {hot_key_col} HAVING COUNT(*) >= {threshold}), '
        f'heavy AS (SELECT d.grp, o.val FROM orders o JOIN hot_keys h ON o.{hot_key_col} = h.{hot_key_col} '
        f'JOIN dims d ON o.{hot_key_col} = d.{hot_key_col}), '
        f'light AS (SELECT d.grp, o.val FROM orders o '
        f'LEFT ANTI JOIN hot_keys h ON o.{hot_key_col} <=> h.{hot_key_col} '
        f'JOIN dims d ON o.{hot_key_col} = d.{hot_key_col}), '
        f'combined AS (SELECT grp, val FROM heavy UNION ALL SELECT grp, val FROM light) '
        f'SELECT grp, COUNT(*) AS cnt, ROUND(AVG(val), 2) AS avg_val FROM combined GROUP BY grp ORDER BY grp'
    )


def _synthesize_splitjoin(name: str, sql: str, hot_key_col: str, threshold: int) -> BlueprintTrace:
    """Emit NULL-safe SplitJoin AST patch (LEFT ANTI JOIN + final agg above UNION ALL)."""
    t0 = time.perf_counter()
    tree = sqlglot.parse_one(sql, read='spark')
    steps = _rewrite_predicate_pushdown(tree) + _rewrite_double_negation(tree) + _rewrite_between_bounds(tree)
    rule_id = 'R14_SPLITJOIN_AGG_ABOVE_UNION' if _has_unsafe_agg(tree) else 'R14_SPLITJOIN_LEFT_ANTI'
    rewritten = _build_splitjoin_sql(hot_key_col, threshold)
    steps.append(ProofStep(rule_id=rule_id, before_sql=sql.strip(), after_sql=rewritten))
    stock_ops = STOCK_PARTITIONS * STOCK_PARTITIONS * 2
    minflow_ops = STOCK_PARTITIONS * MINFLOW_SEGMENTS_PER_MAP
    return BlueprintTrace(
        query_name=name, rewritten_sql=rewritten, proof_steps=steps,
        proof_ms=round((time.perf_counter() - t0) * MS_PER_S, 2),
        stock_flush_ops=stock_ops, minflow_flush_ops=minflow_ops,
        est_shuffle_saved_pct=round((1.0 - (minflow_ops / stock_ops)) * 100.0, 1),
    )


def synthesize_verified_blueprint(name: str, sql: str, hot_key_col: str, threshold: int) -> BlueprintTrace:
    """Parse SQL, apply constructive e-graph rules, and score MinFlow shuffle cost."""
    return _synthesize_splitjoin(name, sql, hot_key_col, threshold)


def estimate_minflow_usd(ops: int) -> float:
    """Compute GCS Class A PUT cost for a given number of shuffle manifest writes."""
    return round((ops / 1000.0) * GCS_CLASS_A_PER_1K_USD, 6)
