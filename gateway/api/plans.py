"""Bespoke query plan execution, SHA-256 verification, pinning, and rollback."""

import logging
import time
from dataclasses import dataclass

from api import plan_llm
from application import query_runner
from domain.models import OptimizeResponse, QueryResponse, SyncQueryData, pick
from infrastructure import spark_client, store_queries

log = logging.getLogger(__name__)

_ROLLBACK_ERR_LEN = 200


@dataclass(frozen=True, kw_only=True)
class PinnedRun:
    matched: bool
    strategy: str = ''
    data: SyncQueryData | None = None


def _attempt_pinned(name: str, ep: str, target_sql: str, qid: str, strategy: str) -> PinnedRun:
    try:
        data = query_runner.run_bounded_sql(name, ep, target_sql, f'{qid}-pin')
        return PinnedRun(matched=True, strategy=strategy, data=data)
    except Exception as exc:  # code-guard: keep
        log.warning('Pinned plan %s drifted (%s); rolling back', qid, exc)
        store_queries.update_plan_status(
            qid, 'rolled_back', rollback_reason=str(exc)[:_ROLLBACK_ERR_LEN]
        )
        return PinnedRun(matched=False)


def _execute_with_conf(name: str, ep: str, sql: str, qid: str, plan: dict) -> PinnedRun:
    previous = spark_client.apply_conf(ep, name, pick(plan, 'spark_conf', {}))
    try:
        target = pick(plan, 'bespoke_sql', sql) or sql
        strategy = str(pick(plan, 'strategy', ''))
        return _attempt_pinned(name, ep, target, qid, strategy)
    finally:
        spark_client.restore_conf(ep, name, previous)


def run_pinned_if_active(name: str, warehouse: dict, sql: str, qid: str) -> PinnedRun:
    """Run pinned bespoke plan when present; auto-rollback on execution drift."""
    plan = store_queries.get_plan(qid)
    if not plan or pick(plan, 'status', '') != 'pinned':
        return PinnedRun(matched=False)
    return _execute_with_conf(name, warehouse['endpoint'], sql, qid, plan)


def execute_sync_with_plan(name: str, warehouse: dict, sql: str) -> QueryResponse:
    """Run pinned bespoke plan if active, otherwise execute baseline SQL cleanly."""
    qid = query_runner.query_id(sql)
    pinned = run_pinned_if_active(name, warehouse, sql, qid)
    if pinned.matched and pinned.data is not None:
        profile = query_runner.fetch_query_dag(warehouse, spark_client.session_id(name) or '')
        return query_runner.record_sync_success(sql, name, pinned.data, profile, pinned.strategy)
    return query_runner.execute_sync_query(name, warehouse, sql)


def _pin_if_verified(
    name: str, qid: str, sql: str, cand: dict, base: SyncQueryData, opt: SyncQueryData
) -> str:
    base_sha = plan_llm.canonical_sha(base.columns, base.rows)
    opt_sha = plan_llm.canonical_sha(opt.columns, opt.rows)
    if opt_sha != base_sha or opt.duration_ms > base.duration_ms:
        return ''
    store_queries.put_plan(
        qid,
        {
            'warehouse_name': name,
            'original_sql': sql,
            'bespoke_sql': cand['bespoke_sql'] or sql,
            'spark_conf': cand['spark_conf'],
            'strategy': cand['strategy'],
            'rationale': cand['rationale'],
            'baseline_sha': base_sha,
            'baseline_ms': base.duration_ms,
            'bespoke_ms': opt.duration_ms,
            'status': 'pinned',
            'created_at': time.time(),
        },
    )
    return opt_sha


def _run_candidate(name: str, ep: str, sql: str, spark_conf: dict[str, str], qid: str):
    previous = spark_client.apply_conf(ep, name, spark_conf)
    try:
        return query_runner.run_bounded_sql(name, ep, sql, f'{qid}-opt')
    finally:
        spark_client.restore_conf(ep, name, previous)


def _warm_duration_ms(name: str, ep: str, sql: str, cand: dict, qid: str) -> int:
    return _run_candidate(name, ep, sql, cand['spark_conf'], f'{qid}-warm').duration_ms


def optimize_sync_query(name: str, warehouse: dict, sql: str) -> OptimizeResponse:
    """Synthesize, execute, SHA-256 verify, and conditionally pin an optimized plan."""
    qid, ep = query_runner.query_id(sql), warehouse['endpoint']
    base = query_runner.run_bounded_sql(name, ep, sql, f'{qid}-base')
    base_prof = query_runner.fetch_query_dag(warehouse, spark_client.session_id(name) or '')
    explain = spark_client.read_explain(ep, name, sql)
    cand = plan_llm.synthesize_plan(sql, explain, plan_llm.summarize_dag(base_prof))
    target_sql = cand['bespoke_sql'] or sql
    opt = _run_candidate(name, ep, target_sql, cand['spark_conf'], qid)
    opt_prof = query_runner.fetch_query_dag(warehouse, spark_client.session_id(name) or '')
    pinned_sha = _pin_if_verified(name, qid, sql, cand, base, opt)
    warm_ms = _warm_duration_ms(name, ep, target_sql, cand, qid) if pinned_sha else None
    ctx = plan_llm.OptimizeContext(
        qid=qid, base=base, opt=opt, cand=cand, pinned_sha=pinned_sha,
        warm_ms=warm_ms, base_prof=base_prof, opt_prof=opt_prof,
    )
    return plan_llm.build_optimize_response(ctx)
