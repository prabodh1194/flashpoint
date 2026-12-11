"""Cost-, freshness-, and safety-gated Snowflake -> Flashpoint offload router (#75/#76)."""

from dataclasses import dataclass

import sqlglot
from sqlglot import exp

from domain.models import pick
from planner import fdn_ddl, fdn_guard

SF_SMALL_PER_HR = 4.00
SF_MIN_BILL_S = 60.0
FP_SPOT_PER_HR = 0.55
GEAR1_MAX_GB = 50.0
SECS_PER_HR = 3600.0
MS_PER_S = 1000.0
DEFAULT_EST_EXEC_S = 4.0


@dataclass(frozen=True, kw_only=True)
class RouteInput:
    sql: str
    default_db: str = 'PROD'
    default_schema: str = 'PUBLIC'
    max_staleness_s: int = 900
    est_exec_s: float = DEFAULT_EST_EXEC_S
    sf_warehouse_cold: bool = True


@dataclass(frozen=True, kw_only=True)
class RouteDecision:
    target: str
    reason: str
    spark_sql: str = ''
    recommended_gear: str = 'spark_spot'
    matched_mirrors: list[str] | None = None
    est_sf_cost_usd: float = 0.0
    est_fp_cost_usd: float = 0.0
    est_savings_usd: float = 0.0


@dataclass(frozen=True, kw_only=True)
class MirrorMatch:
    mirrors: list[dict]
    error: str = ''


@dataclass(frozen=True, kw_only=True)
class ParsedSql:
    tree: exp.Expr | None = None
    error: str = ''


def _table_fqn(tbl: exp.Table, default_db: str, default_schema: str) -> str:
    parts = [p for p in (tbl.catalog, tbl.db, tbl.name) if p]
    return fdn_ddl.canonical_table_name('.'.join(parts), default_db, default_schema)


def _check_freshness(mirror: dict, now_ms: int, max_staleness_s: int) -> str:
    status = pick(mirror, 'status', 'UNKNOWN')
    if status != 'ACTIVE':
        return f"mirror {mirror['source_table']} status is {status} (not ACTIVE)"
    snap_ms = int(pick(mirror, 'snapshot_ts_ms', 0))
    if snap_ms <= 0 or (now_ms - snap_ms) > max_staleness_s * MS_PER_S:
        return f"mirror {mirror['source_table']} exceeds max_staleness_s={max_staleness_s}"
    fresh_until = int(pick(mirror, 'verified_fresh_until_ms', 0))
    if fresh_until > 0 and now_ms > fresh_until:
        return f"mirror {mirror['source_table']} metadata cache TTL expired"
    return ''


def _check_columns(tree: exp.Select, matched: list[dict]) -> str:
    has_raw_star = any(not isinstance(s.parent, exp.Count) for s in tree.find_all(exp.Star))
    if has_raw_star and not all(bool(pick(m, 'full_columns', False)) for m in matched):
        return 'SELECT * requires full-column mirror (fail-closed)'
    allowed = fdn_guard.collect_mirror_columns(matched)
    out_aliases = {
        fdn_ddl.canonical_ident(e.alias) for e in tree.expressions if isinstance(e, exp.Alias)
    }
    for col in tree.find_all(exp.Column):
        cname = fdn_ddl.canonical_ident(col.name)
        if cname not in allowed and cname not in out_aliases:
            return f'column {cname} is not projected in active mirror(s)'
    return ''


def _resolve_mirrors(
    tree: exp.Select, req: RouteInput, by_fqn: dict[str, dict], now_ms: int
) -> MirrorMatch:
    tables = list(tree.find_all(exp.Table))
    if not tables:
        return MirrorMatch(mirrors=[], error='query references no base tables')
    matched: list[dict] = []
    for tbl in tables:
        fqn = _table_fqn(tbl, req.default_db, req.default_schema)
        if fqn not in by_fqn:
            return MirrorMatch(mirrors=[], error=f'table {fqn} has no active FDN mirror')
        err = _check_freshness(by_fqn[fqn], now_ms, req.max_staleness_s)
        if err:
            return MirrorMatch(mirrors=[], error=err)
        matched.append(by_fqn[fqn])
    return MirrorMatch(mirrors=matched)


def _check_all_gates(
    tree: exp.Select, req: RouteInput, by_fqn: dict[str, dict], now_ms: int
) -> MirrorMatch:
    res = _resolve_mirrors(tree, req, by_fqn, now_ms)
    if res.error:
        return res
    col_err = _check_columns(tree, res.mirrors)
    if col_err:
        return MirrorMatch(mirrors=[], error=col_err)
    for m in res.mirrors:
        ts_col, floor = str(pick(m, 'ts_col', '')), str(pick(m, 'ts_floor_iso', ''))
        pred_err = fdn_guard.check_predicate_containment(tree, ts_col, floor)
        if pred_err:
            return MirrorMatch(mirrors=[], error=pred_err)
    return res


def _rewrite_tables_to_spark(tree: exp.Select, req: RouteInput, by_fqn: dict[str, dict]) -> str:
    rewritten = tree.copy()
    for tbl in list(rewritten.find_all(exp.Table)):
        parts = [p for p in (tbl.catalog, tbl.db, tbl.name) if p]
        fqn = fdn_ddl.canonical_table_name('.'.join(parts), req.default_db, req.default_schema)
        view_name = str(pick(by_fqn[fqn], 'spark_view', '') or by_fqn[fqn]['mirror_name'])
        tbl.set('catalog', None)
        tbl.set('db', None)
        tbl.set('this', exp.to_identifier(view_name))
    return rewritten.sql(dialect='spark')


def _parse_snowflake_sql(sql: str) -> ParsedSql:
    try:
        return ParsedSql(tree=sqlglot.parse_one(sql, read='snowflake'))
    except Exception as exc:  # code-guard: keep
        return ParsedSql(error=f'sqlglot parse failed: {exc}')


def _build_offload_decision(
    tree: exp.Select, req: RouteInput, by_fqn: dict[str, dict], matched: list[dict]
) -> RouteDecision:
    sf_secs = max(SF_MIN_BILL_S, req.est_exec_s) if req.sf_warehouse_cold else req.est_exec_s
    sf_usd = round((sf_secs / SECS_PER_HR) * SF_SMALL_PER_HR, 6)
    fp_usd = round((req.est_exec_s / SECS_PER_HR) * FP_SPOT_PER_HR, 6)
    if sf_usd <= fp_usd:
        return RouteDecision(
            target='snowflake', reason='no cost advantage over Snowflake',
            est_sf_cost_usd=sf_usd, est_fp_cost_usd=fp_usd,
        )
    total_gb = sum(float(pick(m, 'size_gb', 0.0)) for m in matched)
    return RouteDecision(
        target='flashpoint',
        reason='all safety, freshness, projection, containment, and cost gates passed',
        spark_sql=_rewrite_tables_to_spark(tree, req, by_fqn),
        recommended_gear='duckdb' if total_gb < GEAR1_MAX_GB else 'spark_spot',
        matched_mirrors=[str(m['source_table']) for m in matched],
        est_sf_cost_usd=sf_usd, est_fp_cost_usd=fp_usd,
        est_savings_usd=round(sf_usd - fp_usd, 6),
    )


def route_snowflake_query(req: RouteInput, mirrors: list[dict], now_ms: int) -> RouteDecision:
    """Decide whether to offload a Snowflake SQL query to Flashpoint or pass through safely."""
    parsed = _parse_snowflake_sql(req.sql)
    if parsed.error or parsed.tree is None:
        return RouteDecision(target='snowflake', reason=parsed.error or 'empty SQL')
    guard_err = fdn_guard.check_ast_allowlist(req.sql, parsed.tree)
    if guard_err or not isinstance(parsed.tree, exp.Select):
        return RouteDecision(target='snowflake', reason=guard_err or 'non-SELECT query')
    by_fqn = {str(m['source_table']): m for m in mirrors}
    checked = _check_all_gates(parsed.tree, req, by_fqn, now_ms)
    if checked.error:
        return RouteDecision(target='snowflake', reason=checked.error)
    return _build_offload_decision(parsed.tree, req, by_fqn, checked.mirrors)
