"""DBPlanBench patch blueprints, Track B MinFlow 2N^2 cost model, and 50-row fuzzer (#78)."""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import time
from dataclasses import dataclass, replace

import sqlglot
from sqlglot import exp

from planner import ast_rewriter
from planner.thermo.free_energy import (
    DEFAULT_SKEW_TEMP,
    build_candidates_from_scores,
    format_thermo_step,
    select_min_free_energy,
)

SHUFFLE_MBPS = 250.0
MINFLOW_PUT_MS = 12.0
BROADCAST_MBPS = 900.0
DEFAULT_MAP_TASKS = 48
DEFAULT_FACT_MB = 512.0
DEFAULT_DIM_MB = 128.0
ADVERSARIAL_ROWS = 50
HOT_KEY_ROWS = 20
NULL_MODULO = 7
KEY_MODULO = 5
MS_PER_S = 1000.0
SHA_LEN = 12

DIRECT_AGG_SHUF_RATIO = 0.45
BUSHY_SHUF_RATIO = 0.35
SPLITJOIN_SHUF_RATIO = 0.25
RANGE_SHUF_MB = 16.0
RANGE_BC_MB = 8.0
BUSHY_BC_MB = 64.0
SPLITJOIN_BC_MB = 16.0
PUTS_DIRECT_AGG = 24
PUTS_RANGE = 84
PUTS_BUSHY = 72
PUTS_BROADCAST = 96
PUTS_SPLITJOIN = 64

_HINT_RE = re.compile(r'/\*\+.*?\*/')

_DIRECT_CONF = {
    'spark.flashpoint.directAggPushdown': 'true',
    'spark.flashpoint.tightShufflePartitions': '16',
}
_DIRECT_STEPS = [{'rule_id': 'P05_DIRECT_AGG_L3', 'summary': 'V2 L3 direct-array GROUP BY'}]
_RANGE_CONF = {
    'spark.flashpoint.rangePrefixAgg': 'true',
    'spark.flashpoint.eagerRangeAgg': 'true',
}
_RANGE_STEPS = [{'rule_id': 'P01_RANGE_PREFIX_AGG', 'summary': 'FIRAS 0-explode JNI prefix sum'}]
_BUSHY_CONF = {
    'spark.flashpoint.aqoraBushy': 'true',
    'spark.flashpoint.aqoraBroadcastMb': '192',
    'spark.flashpoint.aqoraHashMb': '512',
}
_BUSHY_STEPS = [{'rule_id': 'P03_AQORA_BUSHY_ROTATE', 'summary': 'Mid-flight AQE bushy rotation'}]
_BC_CONF = {'spark.flashpoint.aqoraBroadcastMb': '256', 'spark.flashpoint.runtimeFilter': 'true'}
_BC_STEPS = [{'rule_id': 'P02_BROADCAST_BUILD', 'summary': 'Runtime SMJ -> BroadcastHashJoin'}]
_SPLIT_CONF = {'spark.flashpoint.aqoraHashMb': '256', 'spark.flashpoint.reuseBroadcast': 'true'}


@dataclass(frozen=True, kw_only=True)
class PatchSpec:
    """Candidate physical-plan patch specification before cost scoring."""

    patch_id: str
    strategy: str
    rationale: str
    spark_conf: dict[str, str]
    bespoke_sql: str
    proof_steps: list[dict[str, str]]
    new_shuf_mb: float
    bc_mb: float
    puts_saved: int


@dataclass(frozen=True, kw_only=True)
class PatchCostScore:
    """Track B MinFlow shuffle-flush + broadcast RAM cost evaluation."""

    patch_id: str
    strategy: str
    rationale: str
    spark_conf: dict[str, str]
    bespoke_sql: str
    proof_steps: list[dict[str, str]]
    est_shuffle_saved_mb: float
    est_manifest_puts_saved: int
    est_cost_delta_pct: float
    score_ms: float
    fuzz_ms: float
    fuzz_passed: bool


def _extract_table_cols(tree: exp.Expr) -> dict[str, set[str]]:
    aliases: dict[str, str] = {}
    tables: dict[str, set[str]] = {}
    for tbl in tree.find_all(exp.Table):
        name = tbl.name
        if name and not name.startswith('__fp_'):
            tables.setdefault(name, set())
            aliases[tbl.alias or name] = name
    for col in tree.find_all(exp.Column):
        if col.table in aliases:
            tables[aliases[col.table]].add(col.name)
    return tables


def _seed_adversarial_sqlite(tables: dict[str, set[str]]) -> sqlite3.Connection:
    con = sqlite3.connect(':memory:')
    for tbl, cols in tables.items():
        col_list = sorted(cols) if cols else ['id']
        ddl = ', '.join(f'"{c}" INTEGER' for c in col_list)
        con.execute(f'CREATE TABLE "{tbl}" ({ddl})')
        placeholders = ', '.join('?' for _ in col_list)
        rows: list[list[int | None]] = []
        for i in range(ADVERSARIAL_ROWS):
            row: list[int | None] = []
            for j in range(len(col_list)):
                val: int | None = 1 if i < HOT_KEY_ROWS else (i % KEY_MODULO) - 1
                row.append(None if (i % NULL_MODULO == 0 and j == 0) else val)
            rows.append(row)
        stmt = f'INSERT INTO "{tbl}" VALUES ({placeholders})'  # noqa: S608
        con.executemany(stmt, rows)
    return con


def _run_sqlite_digest(con: sqlite3.Connection, spark_sql: str) -> str:
    cleaned = _HINT_RE.sub('', spark_sql)
    cleaned = re.sub(
        r'LEFT\s+ANTI\s+JOIN\s+(\w+)\s+(\w+)\s+ON\s+([\w\.]+)\s*<=>\s*([\w\.]+)',
        r'WHERE NOT EXISTS (SELECT 1 FROM \1 \2 WHERE \3 IS \4)',
        cleaned,
        flags=re.IGNORECASE,
    )
    sqlite_sql = sqlglot.transpile(cleaned, read='spark', write='sqlite')[0]
    rows = con.execute(sqlite_sql).fetchall()
    lines = sorted(json.dumps([str(v) for v in r], separators=(',', ':')) for r in rows)
    return hashlib.sha256('\n'.join(lines).encode()).hexdigest()[:SHA_LEN]


def _check_sqlite_pair(tables: dict[str, set[str]], orig_sql: str, cand_sql: str) -> bool:
    try:
        con = _seed_adversarial_sqlite(tables)
        same = _run_sqlite_digest(con, orig_sql) == _run_sqlite_digest(con, cand_sql)
        con.close()
        return same
    except Exception:  # code-guard: keep
        return False


def fuzz_sql_equivalence(orig_sql: str, cand_sql: str) -> bool:
    """Verify orig_sql vs cand_sql on 50 adversarial NULL/duplicate rows in <50 ms."""
    if orig_sql.strip() == cand_sql.strip():
        return True
    tree = sqlglot.parse_one(orig_sql, read='spark')
    return _check_sqlite_pair(_extract_table_cols(tree), orig_sql, cand_sql)


def _splitjoin_spec(sql: str) -> list[PatchSpec]:
    rw = ast_rewriter.rewrite_sql_splitjoin(sql)
    if not rw.changed:
        return []
    return [PatchSpec(
        patch_id='SplitJoinSkewPatch', strategy='splitjoin_skew_left_anti',
        rationale='NULL-safe LEFT ANTI SplitJoin isolates hot keys to broadcast branch.',
        spark_conf=_SPLIT_CONF, bespoke_sql=rw.sql, proof_steps=rw.proof_steps,
        new_shuf_mb=DEFAULT_FACT_MB * SPLITJOIN_SHUF_RATIO,
        bc_mb=SPLITJOIN_BC_MB, puts_saved=PUTS_SPLITJOIN,
    )]


def _join_specs(sql: str, explain_text: str) -> list[PatchSpec]:
    specs: list[PatchSpec] = []
    if explain_text.count('SortMergeJoin') + explain_text.count('BroadcastHashJoin') >= 2:
        specs.append(PatchSpec(
            patch_id='BushyJoinOrderPatch', strategy='aqora_bushy_aqe', bespoke_sql=sql,
            rationale='Mid-flight AQORA bushy rotation + broadcast/hash promotion.',
            spark_conf=_BUSHY_CONF, proof_steps=_BUSHY_STEPS,
            new_shuf_mb=DEFAULT_DIM_MB * BUSHY_SHUF_RATIO, bc_mb=BUSHY_BC_MB, puts_saved=PUTS_BUSHY,
        ))
    if 'SortMergeJoin' not in explain_text:
        return specs
    bc = PatchSpec(
        patch_id='BroadcastBuildPatch', strategy='aqora_broadcast_build', bespoke_sql=sql,
        rationale='Promotes projected build stage to BHJ.', spark_conf=_BC_CONF,
        proof_steps=_BC_STEPS, new_shuf_mb=0.0, bc_mb=DEFAULT_DIM_MB, puts_saved=PUTS_BROADCAST,
    )
    return [*specs, bc, *_splitjoin_spec(sql)]


def _candidate_specs(sql: str, explain_text: str) -> list[PatchSpec]:
    specs = [PatchSpec(
        patch_id='DirectAggPatch', strategy='direct_agg_pushdown', bespoke_sql=sql,
        rationale='L3 direct-array GROUP BY pushdown + tightened shuffle partitions.',
        spark_conf=_DIRECT_CONF, proof_steps=_DIRECT_STEPS,
        new_shuf_mb=DEFAULT_FACT_MB * DIRECT_AGG_SHUF_RATIO, bc_mb=0.0, puts_saved=PUTS_DIRECT_AGG,
    )]
    if 'BroadcastNestedLoopJoin' in explain_text or 'BETWEEN' in sql.upper():
        specs.append(PatchSpec(
            patch_id='RangePrefixPatch', strategy='range_prefix_agg_jni', bespoke_sql=sql,
            rationale='FIRAS prefix-sum + sparse table RangePrefixAggExec (0 exploded rows).',
            spark_conf=_RANGE_CONF, proof_steps=_RANGE_STEPS,
            new_shuf_mb=RANGE_SHUF_MB, bc_mb=RANGE_BC_MB, puts_saved=PUTS_RANGE,
        ))
    return specs + _join_specs(sql, explain_text)


def _score_spec(orig_sql: str, spec: PatchSpec) -> PatchCostScore:
    t0 = time.perf_counter()
    passed = fuzz_sql_equivalence(orig_sql, spec.bespoke_sql)
    fuzz_ms = round((time.perf_counter() - t0) * MS_PER_S, 2)
    base_ms = (DEFAULT_FACT_MB / SHUFFLE_MBPS) * MS_PER_S + (DEFAULT_MAP_TASKS * 2 * MINFLOW_PUT_MS)
    rem_puts = max(0, DEFAULT_MAP_TASKS * 2 - spec.puts_saved)
    new_ms = (spec.new_shuf_mb / SHUFFLE_MBPS + spec.bc_mb / BROADCAST_MBPS) * MS_PER_S
    new_ms += rem_puts * MINFLOW_PUT_MS
    delta_pct = round(((new_ms - base_ms) / max(1.0, base_ms)) * 100.0, 1)
    saved_mb = round(max(0.0, DEFAULT_FACT_MB - spec.new_shuf_mb), 1)
    return PatchCostScore(
        patch_id=spec.patch_id, strategy=spec.strategy, rationale=spec.rationale,
        spark_conf=spec.spark_conf, bespoke_sql=spec.bespoke_sql, proof_steps=spec.proof_steps,
        est_shuffle_saved_mb=saved_mb, est_manifest_puts_saved=spec.puts_saved,
        est_cost_delta_pct=delta_pct, score_ms=round(new_ms, 1),
        fuzz_ms=fuzz_ms, fuzz_passed=passed,
    )


def synthesize_best_patch(sql: str, explain_text: str) -> PatchCostScore:
    """Score DBPlanBench patch blueprints with Track B MinFlow + Gibbs Free-Energy gate."""
    scored = [_score_spec(sql, sp) for sp in _candidate_specs(sql, explain_text)]
    verified = [s for s in scored if s.fuzz_passed]
    joins = explain_text.count('SortMergeJoin') + explain_text.count('BroadcastHashJoin')
    cands = build_candidates_from_scores(verified, DEFAULT_FACT_MB, joins)
    verdict = select_min_free_energy(cands, DEFAULT_SKEW_TEMP)
    chosen = next(s for s in verified if s.patch_id == verdict.patch_id)
    return replace(chosen, proof_steps=[*chosen.proof_steps, format_thermo_step(verdict)])
