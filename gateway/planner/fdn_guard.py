"""Fail-closed Snowflake SQL AST allowlist and V1 predicate containment guard (#75/#76)."""

import re

from sqlglot import exp

from domain.models import pick
from planner import fdn_ddl

BLOCKED_FUNCS = frozenset({
    'PARSE_JSON', 'TRY_PARSE_JSON', 'OBJECT_CONSTRUCT', 'OBJECT_CONSTRUCT_KEEP_NULL',
    'ARRAY_CONSTRUCT', 'FLATTEN', 'DIV0', 'DIV0NULL', 'CONVERT_TIMEZONE',
    'SPLIT_PART', 'EQUAL_NULL', 'GET_PATH', 'CHECK_JSON', 'TO_VARIANT',
    'TO_OBJECT', 'TO_ARRAY', 'STRTOK_TO_ARRAY',
})
BLOCKED_SQL_RE = re.compile(
    r'\b(MATCH_RECOGNIZE|CHANGES\s*\(|TABLESAMPLE|SAMPLE\s*\(|QUALIFY|ILIKE|AT\s*\(|BEFORE\s*\()\b',
    re.IGNORECASE,
)
BLOCKED_NODE_TYPES = (
    exp.JSONExtract, exp.JSONExtractScalar, exp.Bracket, exp.ILike,
    exp.Explode, exp.Lateral, exp.TableSample, exp.Qualify,
)


def _check_blocked_nodes(tree: exp.Select) -> str:
    for node_cls in BLOCKED_NODE_TYPES:
        if tree.find(node_cls) is not None:
            return f'blocked AST construct: {node_cls.__name__}'
    for fn in tree.find_all(exp.Func):
        fname = fn.sql_name().upper()
        if fname in BLOCKED_FUNCS:
            return f'blocked Snowflake function: {fname}'
        if fname == 'DATE_TRUNC' and "'WEEK'" in fn.sql(dialect='snowflake').upper():
            return 'blocked DATE_TRUNC(WEEK) due to WEEK_START semantics drift'
    return ''


def _check_lateral_select_aliases(tree: exp.Select) -> str:
    defined: set[str] = set()
    for expr in tree.expressions:
        body = expr.this if isinstance(expr, exp.Alias) else expr
        for col in body.find_all(exp.Column):
            if not col.table and fdn_ddl.canonical_ident(col.name) in defined:
                return f'blocked lateral SELECT-list alias reuse: {col.name}'
        if isinstance(expr, exp.Alias) and expr.alias:
            defined.add(fdn_ddl.canonical_ident(expr.alias))
    return ''


def check_ast_allowlist(sql: str, tree: exp.Expr) -> str:
    """Return empty string if SQL is a safe read-only Snowflake SELECT, else fail-closed reason."""
    if not isinstance(tree, exp.Select):
        return f'only read-only SELECT is offloadable (got {type(tree).__name__})'
    if BLOCKED_SQL_RE.search(sql):
        return 'blocked Snowflake-specific clause (Time Travel/CHANGES/SAMPLE/QUALIFY/ILIKE)'
    node_err = _check_blocked_nodes(tree)
    if node_err:
        return node_err
    return _check_lateral_select_aliases(tree)


def _flatten_and_conjuncts(node: exp.Expr) -> list[exp.Expr]:
    if isinstance(node, exp.Paren):
        return _flatten_and_conjuncts(node.this)
    if isinstance(node, exp.And):
        return _flatten_and_conjuncts(node.left) + _flatten_and_conjuncts(node.right)
    return [node]


def _extract_iso_literal(node: exp.Expr) -> str:
    cur = node.this if isinstance(node, exp.Cast) else node
    if isinstance(cur, exp.Literal) and cur.is_string:
        val = cur.this.strip()
        if fdn_ddl.ISO_TS_RE.match(val):
            return val
    return ''


def _conjunct_satisfies_floor(conj: exp.Expr, target_col: str, floor_iso: str) -> bool:
    if not isinstance(conj, (exp.GTE, exp.GT)) or not isinstance(conj.left, exp.Column):
        return False
    if fdn_ddl.canonical_ident(conj.left.name) != target_col:
        return False
    lit = _extract_iso_literal(conj.right)
    return bool(lit) and lit >= floor_iso


def check_predicate_containment(tree: exp.Select, ts_col: str, floor_iso: str) -> str:
    """V1 conservative containment: unfiltered mirror OR top-level AND ts_col >= ISO_LITERAL."""
    if not floor_iso:
        return ''
    where_node = tree.find(exp.Where)
    if where_node is None:
        return f'query missing WHERE {ts_col} >= {floor_iso} required by time-bounded mirror'
    target_col = fdn_ddl.canonical_ident(ts_col)
    conjuncts = _flatten_and_conjuncts(where_node.this)
    if any(_conjunct_satisfies_floor(c, target_col, floor_iso) for c in conjuncts):
        return ''
    return f'query WHERE does not prove {target_col} >= {floor_iso} (fail-closed)'


def collect_mirror_columns(mirrors: list[dict]) -> set[str]:
    """Return canonical union of projected column names across matched mirrors."""
    allowed: set[str] = set()
    for m in mirrors:
        for col_name in pick(m, 'columns', []):
            allowed.add(fdn_ddl.canonical_ident(col_name))
    return allowed
