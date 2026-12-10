#!/usr/bin/env python3
"""Run #78 AST patch blueprint + constructive proof trace + 50-row DuckDB fuzzer and write bench/plan-synth.md."""

from local_spark import write_bench_report
from plan_synth.egraph_rules import BlueprintTrace, estimate_minflow_usd, synthesize_verified_blueprint
from plan_synth.fuzzer import HOT_KEY_THRESHOLD, FuzzVerdict, check_candidate_equivalence

ORIG_SQL = (
    'SELECT d.grp, COUNT(*) AS cnt, ROUND(AVG(o.val), 2) AS avg_val '
    'FROM orders o JOIN dims d ON o.k = d.k GROUP BY d.grp ORDER BY d.grp'
)

BUGGY_NOT_IN_SQL = (
    'WITH hot AS (SELECT k FROM orders GROUP BY k HAVING COUNT(*) >= 15), '
    'h AS (SELECT d.grp, o.val FROM orders o JOIN hot ON o.k = hot.k JOIN dims d ON o.k = d.k), '
    'l AS (SELECT d.grp, o.val FROM orders o JOIN dims d ON o.k = d.k WHERE o.k NOT IN (SELECT k FROM hot)), '
    'u AS (SELECT grp, val FROM h UNION ALL SELECT grp, val FROM l) '
    'SELECT grp, COUNT(*) AS cnt, ROUND(AVG(val), 2) AS avg_val FROM u GROUP BY grp ORDER BY grp'
)

BUGGY_AVG_BELOW_UNION_SQL = (
    'WITH hot AS (SELECT k FROM orders WHERE k IS NOT NULL GROUP BY k HAVING COUNT(*) >= 15), '
    'h AS (SELECT d.grp, COUNT(*) AS cnt, AVG(o.val) AS avg_val FROM orders o JOIN hot ON o.k = hot.k JOIN dims d ON o.k = d.k GROUP BY d.grp), '
    'l AS (SELECT d.grp, COUNT(*) AS cnt, AVG(o.val) AS avg_val FROM orders o LEFT ANTI JOIN hot ON o.k <=> hot.k JOIN dims d ON o.k = d.k GROUP BY d.grp) '
    'SELECT grp, SUM(cnt) AS cnt, ROUND(AVG(avg_val), 2) AS avg_val FROM (SELECT * FROM h UNION ALL SELECT * FROM l) GROUP BY grp ORDER BY grp'
)


def _fmt_verdict(v: FuzzVerdict) -> str:
    status = 'PASS (Promoted)' if v.passed else 'REJECTED (Blocked)'
    return f'| {v.label} | **{status}** | {v.elapsed_ms} ms | `{v.orig_sha}` | `{v.cand_sha}` | {v.reason} |'


def _build_report(bp: BlueprintTrace, verdicts: list[FuzzVerdict]) -> list[str]:
    rules = [s.rule_id for s in bp.proof_steps]
    return [
        '# Track A x Track B: AST Patch Blueprint, Proof Gate & MinFlow Scorer (#78)',
        '',
        f'- Synthesized proof trace: `{rules}` in **{bp.proof_ms} ms**.',
        f'- MinFlow flush ops (`16` partitions): stock `{bp.stock_flush_ops}` (`${estimate_minflow_usd(bp.stock_flush_ops):.6f}`) -> MinFlow `{bp.minflow_flush_ops}` (`${estimate_minflow_usd(bp.minflow_flush_ops):.6f}`, **-{bp.est_shuffle_saved_pct}%** PUTs).',
        '',
        '## 50-Row Adversarial DuckDB Counterexample Fuzzer (`NULL` + Duplicates + Negatives)',
        '',
        '| Candidate Rewrite | Gate Verdict | Gate Latency | Orig SHA | Cand SHA | Diagnosis |',
        '|---|---|---:|---|---|---|',
    ] + [_fmt_verdict(v) for v in verdicts]


def main() -> None:
    bp = synthesize_verified_blueprint('Skewed AVG Join', ORIG_SQL, 'k', HOT_KEY_THRESHOLD)
    verdicts = [
        check_candidate_equivalence('Verified SplitJoin (LEFT ANTI + agg above UNION)', ORIG_SQL, bp.rewritten_sql),
        check_candidate_equivalence('Buggy LLM Candidate 1 (NOT IN with NULL hot-key)', ORIG_SQL, BUGGY_NOT_IN_SQL),
        check_candidate_equivalence('Buggy LLM Candidate 2 (AVG pushed below UNION)', ORIG_SQL, BUGGY_AVG_BELOW_UNION_SQL),
    ]
    if not verdicts[0].passed or verdicts[1].passed or verdicts[2].passed:
        raise RuntimeError(f'Fuzzer gate sanity check failed: {verdicts}')
    write_bench_report('plan-synth.md', _build_report(bp, verdicts))


if __name__ == '__main__':
    main()
