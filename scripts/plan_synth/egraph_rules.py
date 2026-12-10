"""Delegate AST patch synthesis to gateway.api.ast_rewriter + score MinFlow cost (#78)."""

import os
import sys
import time
from dataclasses import dataclass

GATEWAY_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..', 'gateway'))
if GATEWAY_DIR not in sys.path:
    sys.path.insert(0, GATEWAY_DIR)

from planner.ast_rewriter import rewrite_sql_splitjoin  # noqa: E402

GCS_CLASS_A_PER_1K_USD = 0.005  # GCS Class A PUT cost per 1,000 manifest ops
MINFLOW_SEGMENTS_PER_MAP = 1  # MinFlow coalesces N*M blocks into 1 segment/map
STOCK_PARTITIONS = 16
MS_PER_S = 1000.0


@dataclass(frozen=True, kw_only=True)
class ProofStep:
    rule_id: str
    summary: str


@dataclass(frozen=True, kw_only=True)
class BlueprintTrace:
    query_name: str
    rewritten_sql: str
    proof_steps: list[ProofStep]
    proof_ms: float
    stock_flush_ops: int
    minflow_flush_ops: int
    est_shuffle_saved_pct: float


def synthesize_verified_blueprint(name: str, sql: str, _unused_col: str, threshold: int) -> BlueprintTrace:
    """Invoke gateway's schema-agnostic sqlglot AST rewriter and score MinFlow flush cost."""
    t0 = time.perf_counter()
    res = rewrite_sql_splitjoin(sql, threshold=threshold)
    elapsed_ms = round((time.perf_counter() - t0) * MS_PER_S, 2)
    steps = [ProofStep(rule_id=s['rule_id'], summary=s['summary']) for s in res.proof_steps]
    stock_ops = STOCK_PARTITIONS * STOCK_PARTITIONS * 2
    minflow_ops = STOCK_PARTITIONS * MINFLOW_SEGMENTS_PER_MAP
    return BlueprintTrace(
        query_name=name,
        rewritten_sql=res.sql,
        proof_steps=steps,
        proof_ms=elapsed_ms,
        stock_flush_ops=stock_ops,
        minflow_flush_ops=minflow_ops,
        est_shuffle_saved_pct=round((1.0 - (minflow_ops / stock_ops)) * 100.0, 1),
    )


def estimate_minflow_usd(ops: int) -> float:
    """Compute GCS Class A PUT cost for a given number of shuffle manifest writes."""
    return round((ops / 1000.0) * GCS_CLASS_A_PER_1K_USD, 6)
