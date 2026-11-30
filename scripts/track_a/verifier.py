"""Differential semantic equivalence (SHA-256) and cost-envelope verifier."""

import hashlib
import json
from dataclasses import dataclass
from typing import Any

from track_a.models import EquivalenceResult, PromotionResult
from track_a.synthesizer import baseline_sql, bespoke_sql

MIN_SPEEDUP_RATIO = 1.05
DIGEST_PREFIX_LEN = 12


@dataclass(frozen=True, kw_only=True)
class CanonicalOutput:
    rows: list[list[Any]]
    sha256: str


def _canonical_digest(spark: Any, sql: str) -> CanonicalOutput:
    rows = spark.sql(sql).collect()
    parsed = sorted(
        [
            [int(r['pu']), int(r['trips']), float(r['fare']), float(r['avg_feb']) if r['avg_feb'] is not None else -1.0]
            for r in rows
        ],
        key=lambda item: item[0],
    )
    digest = hashlib.sha256(json.dumps(parsed).encode()).hexdigest()
    return CanonicalOutput(rows=parsed, sha256=digest)


def verify_equivalence(
    spark: Any,
    candidate_sql_fn: Any,
    sample_days: list[int],
) -> EquivalenceResult:
    """Check multiset + SHA-256 equivalence against baseline on sampled days."""
    digests: dict[int, str] = {}
    for day in sample_days:
        exp = _canonical_digest(spark, baseline_sql(day))
        act = _canonical_digest(spark, candidate_sql_fn(day))
        digests[day] = act.sha256
        if exp.sha256 != act.sha256 or exp.rows != act.rows:
            return EquivalenceResult(
                ok=False,
                message=f'mismatch day {day} exp={exp.sha256[:DIGEST_PREFIX_LEN]} act={act.sha256[:DIGEST_PREFIX_LEN]}',
                digests=digests,
            )
    return EquivalenceResult(ok=True, message=f'sha256 match days {sample_days}', digests=digests)


def verify_and_promote(
    spark: Any,
    sample_days: list[int],
    baseline_avg_ms: float,
    bespoke_sample_ms: float,
) -> PromotionResult:
    """Gate promotion on differential SHA-256 equivalence and positive speedup."""
    eq = verify_equivalence(spark, bespoke_sql, sample_days)
    speedup = baseline_avg_ms / max(bespoke_sample_ms, 1.0)
    promoted = eq.ok and speedup >= MIN_SPEEDUP_RATIO
    return PromotionResult(
        promoted=promoted,
        equivalence_ok=eq.ok,
        equivalence_msg=eq.message,
        sample_digests=eq.digests,
        speedup=round(speedup, 2),
        status='PINNED' if promoted else 'REJECTED',
    )
