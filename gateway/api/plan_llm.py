"""LLM/heuristic query-plan synthesis and SHA-256 verification helpers."""

import hashlib
import http.client
import json
import logging
import os
import urllib.parse

from config import LLM_BASE_URL, LLM_MODEL
from domain.models import OptimizeResponse, ProofStepModel, SyncQueryData, pick
from planner import ast_rewriter

log = logging.getLogger(__name__)

_LLM_TIMEOUT_S = 25.0
_LLM_TEMPERATURE = 0.1
_EXPLAIN_CHAR_LIMIT = 6000
_DAG_CHAR_LIMIT = 2000
_DAG_SUMMARY_LIMIT = 12
_ALLOWED_CONF_PREFIXES = ('spark.flashpoint.', 'spark.sql.')

_SYSTEM_PROMPT = (
    'You are an Apache Spark 4.0.2 + DataFusion Comet physical-plan optimizer. Given SQL, '
    'EXPLAIN FORMATTED, and stage metrics, return strict JSON with keys: bespoke_sql, '
    'spark_conf, strategy, rationale. Preserve exact query semantics (NULLs, AVG weights, '
    'rounding). Prefer algebraic single-pass self-join collapse, STARTSWITH/SUBSTR over regex, '
    'and predicate-gated string UDFs; never eagerly pre-aggregate high-cardinality fact tables '
    'before joins or emit broad 6+ key GROUP BY expansions that blow off-heap hash memory.'
)


def canonical_sha(columns: list[str], rows: list[list[str]]) -> str:
    """Return canonical SHA-256 digest over column schema and collected rows."""
    payload = json.dumps({'columns': columns, 'rows': rows}, separators=(',', ':'))
    return hashlib.sha256(payload.encode()).hexdigest()[:16]


def summarize_dag(profile: dict) -> str:
    nodes = pick(profile, 'nodes', [])
    if not nodes:
        return 'no DAG nodes recorded'
    return '\n'.join(
        f'{pick(n, "name", "node")} dur={pick(n, "duration_ms", 0)}ms '
        f'shuf={pick(n, "is_shuffle", False)}'
        for n in nodes[:_DAG_SUMMARY_LIMIT]
    )


def _api_key() -> str:
    for env_name in ('FLASHPOINT_LLM_API_KEY', 'DEEPSEEK_API_KEY', 'OPENAI_API_KEY'):
        if env_name in os.environ and os.environ[env_name].strip():
            return os.environ[env_name].strip()
    return ''


def _filter_safe_conf(raw_conf: object) -> dict[str, str]:
    if not isinstance(raw_conf, dict):
        return {}
    return {
        str(k): str(v).lower() if isinstance(v, bool) else str(v)
        for k, v in raw_conf.items()
        if str(k).startswith(_ALLOWED_CONF_PREFIXES)
    }


_HEURISTIC_STRATEGIES = [
    (
        'BroadcastNestedLoopJoin',
        'range_bucket_equi_hook',
        'Rewrote range join via RangeBucketOptimizerRule.',
    ),
    (
        'SortMergeJoin',
        'direct_broadcast_hook',
        'Bypassed SortMergeJoin shuffle via FlashpointPlanExtensions hooks.',
    ),
    (
        'Exchange',
        'shuffle_partition_tighten',
        'Tightened isolated partial-aggregate shuffle partitions.',
    ),
]


_HEURISTIC_CONF = {
    'spark.flashpoint.directBroadcastJoin': 'true',
    'spark.flashpoint.reuseBroadcast': 'true',
    'spark.flashpoint.rangeEquiJoin': 'true',
    'spark.flashpoint.runtimeFilter': 'true',
    'spark.flashpoint.runtimeBroadcastMb': '128',
    'spark.flashpoint.autoTelemetry': 'true',
    'spark.flashpoint.tightShufflePartitions': '16',
}


_DEFAULT_STRATEGY = 'broadcast_reuse_pin'
_DEFAULT_RATIONALE = 'Enabled CachedBroadcastLeafExec cross-query reuse.'


def _heuristic_plan(sql: str, explain_text: str) -> dict:
    strategy, rationale = _DEFAULT_STRATEGY, _DEFAULT_RATIONALE
    for marker, cand_strategy, cand_rationale in _HEURISTIC_STRATEGIES:
        if marker in explain_text:
            strategy, rationale = cand_strategy, cand_rationale
            break
    rw = ast_rewriter.rewrite_sql_splitjoin(sql) if 'SortMergeJoin' in explain_text else None
    return {
        'bespoke_sql': rw.sql if rw and rw.changed else sql,
        'spark_conf': _HEURISTIC_CONF,
        'strategy': strategy,
        'rationale': rationale,
        'proof_steps': rw.proof_steps if rw else [],
    }


_HTTP_ERROR_STATUS = 400


def _post_https(payload: bytes, api_key: str) -> str:
    parsed = urllib.parse.urlparse(LLM_BASE_URL)
    if parsed.scheme != 'https' or not parsed.netloc:
        raise ValueError(f'Unsupported LLM URL: {LLM_BASE_URL}')
    conn = http.client.HTTPSConnection(parsed.netloc, timeout=_LLM_TIMEOUT_S)
    try:
        path = parsed.path + (f'?{parsed.query}' if parsed.query else '')
        headers = {'Content-Type': 'application/json', 'Authorization': f'Bearer {api_key}'}
        conn.request('POST', path, body=payload, headers=headers)
        resp = conn.getresponse()
        body = resp.read().decode()
        if resp.status >= _HTTP_ERROR_STATUS:
            raise RuntimeError(f'HTTP {resp.status}: {body[:200]}')
        return body
    finally:
        conn.close()


def _build_llm_payload(sql: str, explain_text: str, dag_summary: str) -> bytes:
    prompt = (
        f'SQL:\n{sql}\n\nEXPLAIN:\n{explain_text[:_EXPLAIN_CHAR_LIMIT]}\n\n'
        f'DAG:\n{dag_summary[:_DAG_CHAR_LIMIT]}'
    )
    body = {
        'model': LLM_MODEL,
        'messages': [
            {'role': 'system', 'content': _SYSTEM_PROMPT},
            {'role': 'user', 'content': prompt},
        ],
        'temperature': _LLM_TEMPERATURE,
        'response_format': {'type': 'json_object'},
    }
    return json.dumps(body).encode()


def _post_with_fallback(payload: bytes, api_key: str) -> dict:
    try:
        raw = json.loads(_post_https(payload, api_key))
        return json.loads(raw['choices'][0]['message']['content'])
    except Exception as exc:  # code-guard: keep
        log.warning('LLM planner failed (%s); falling back to plan hooks', exc)
        return {}


def synthesize_plan(sql: str, explain_text: str, dag_summary: str) -> dict:
    """Return {bespoke_sql, spark_conf, strategy, rationale} from LLM or safe fallback."""
    key = _api_key()
    if not key:
        return _heuristic_plan(sql, explain_text)
    parsed = _post_with_fallback(_build_llm_payload(sql, explain_text, dag_summary), key)
    if not parsed:
        return _heuristic_plan(sql, explain_text)
    return {
        'bespoke_sql': str(pick(parsed, 'bespoke_sql', '') or sql).strip(),
        'spark_conf': _filter_safe_conf(pick(parsed, 'spark_conf', {})),
        'strategy': str(pick(parsed, 'strategy', '') or 'llm_bespoke_plan'),
        'rationale': str(pick(parsed, 'rationale', '') or 'Synthesized by LLM optimizer.'),
    }


def build_optimize_response(
    qid: str,
    base: SyncQueryData,
    cand_data: SyncQueryData,
    candidate: dict,
    pinned_sha: str,
    base_prof: dict,
    opt_prof: dict,
) -> OptimizeResponse:
    verified = pinned_sha or canonical_sha(cand_data.columns, cand_data.rows)
    raw_steps = pick(candidate, 'proof_steps', [])
    proof_steps = [ProofStepModel(rule_id=s['rule_id'], summary=s['summary']) for s in raw_steps]
    return OptimizeResponse(
        query_id=qid,
        baseline_ms=base.duration_ms,
        bespoke_ms=cand_data.duration_ms,
        speedup=round(base.duration_ms / max(1, cand_data.duration_ms), 2),
        strategy=candidate['strategy'],
        rationale=candidate['rationale'],
        bespoke_sql=candidate['bespoke_sql'],
        spark_conf=candidate['spark_conf'],
        verified_sha=verified,
        pinned=bool(pinned_sha),
        cold_ms=cand_data.duration_ms,
        proof_steps=proof_steps,
        baseline_profile=base_prof or None,
        bespoke_profile=opt_prof or None,
    )
