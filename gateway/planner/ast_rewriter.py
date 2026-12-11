"""Schema-agnostic Spark SQL AST rewriter with constructive EquiTrace proof steps (#78)."""

from dataclasses import dataclass

import sqlglot
from sqlglot import exp

DEFAULT_HOT_THRESHOLD = 50_000


@dataclass(frozen=True, kw_only=True)
class JoinSpec:
    matched: bool = False
    fact_sql: str = ''
    fact_alias: str = ''
    dim_sql: str = ''
    dim_alias: str = ''
    fact_key: str = ''
    dim_key: str = ''
    join_count: int = 0


@dataclass(frozen=True, kw_only=True)
class RewriteResult:
    sql: str
    proof_steps: list[dict[str, str]]
    changed: bool


@dataclass(frozen=True, kw_only=True)
class JoinParts:
    ok: bool = False
    fact_tbl: exp.Table | None = None
    dim_tbl: exp.Table | None = None
    on_expr: exp.EQ | None = None
    join_count: int = 0


def _find_join_parts(tree: exp.Select) -> JoinParts:
    if tree.find(exp.With) is not None:
        return JoinParts()
    joins = list(tree.args['joins']) if 'joins' in tree.args else []
    from_node = tree.find(exp.From)
    if not joins or from_node is None or not isinstance(from_node.this, exp.Table):
        return JoinParts()
    first = joins[0]
    if first.side or not isinstance(first.this, exp.Table) or 'on' not in first.args:
        return JoinParts()
    on_expr = first.args['on']
    if not isinstance(on_expr, exp.EQ):
        return JoinParts()
    return JoinParts(
        ok=True, fact_tbl=from_node.this, dim_tbl=first.this,
        on_expr=on_expr, join_count=len(joins),
    )


def _extract_join_spec(tree: exp.Select) -> JoinSpec:
    p = _find_join_parts(tree)
    if not p.ok or p.fact_tbl is None or p.dim_tbl is None or p.on_expr is None:
        return JoinSpec()
    left_c, right_c = p.on_expr.left, p.on_expr.right
    if not isinstance(left_c, exp.Column) or not isinstance(right_c, exp.Column):
        return JoinSpec()
    fa, da = p.fact_tbl.alias or p.fact_tbl.name, p.dim_tbl.alias or p.dim_tbl.name
    if {left_c.table, right_c.table} != {fa, da}:
        return JoinSpec()
    fk = left_c.name if left_c.table == fa else right_c.name
    dk = right_c.name if right_c.table == da else left_c.name
    return JoinSpec(
        matched=True, fact_sql=p.fact_tbl.sql(dialect='spark'), fact_alias=fa,
        dim_sql=p.dim_tbl.sql(dialect='spark'), dim_alias=da,
        fact_key=fk, dim_key=dk, join_count=p.join_count,
    )


def _rewrite_col_refs(node: exp.Select, aliases: set[str], carried: dict[str, str]) -> bool:
    out_aliases = {e.alias for e in node.expressions if isinstance(e, exp.Alias)}
    for col in list(node.find_all(exp.Column)):
        if col.table in aliases:
            flat = f'__fp_{col.table}_{col.name}'
            carried[flat] = f'{col.table}.{col.name} AS {flat}'
            col.set('table', None)
            col.set('this', exp.to_identifier(flat))
        elif not col.table and col.name not in out_aliases:
            return False
    return True


def _build_outer_query(tree: exp.Select, spec: JoinSpec, carried: dict[str, str]) -> str:
    outer = tree.copy()
    rest_joins = list(outer.args['joins'])[1:] if 'joins' in outer.args else []
    outer.set('joins', rest_joins or None)
    outer.set('from_', exp.From(this=exp.to_table('__fp_combined')))
    if not _rewrite_col_refs(outer, {spec.fact_alias, spec.dim_alias}, carried):
        return ''
    if not carried:
        carried['__fp_one'] = '1 AS __fp_one'
    return outer.sql(dialect='spark')


def _elim_tautologies(tree: exp.Expr) -> list[dict[str, str]]:
    before = tree.sql(dialect='spark')
    for eq in list(tree.find_all(exp.EQ)):
        if eq.left == eq.right:
            eq.replace(exp.Boolean(this=True))
    if tree.sql(dialect='spark') != before:
        return [{'rule_id': 'R01_TAUTOLOGY_ELIM', 'summary': 'Removed x = x tautology'}]
    return []


def _elim_double_neg(tree: exp.Expr) -> list[dict[str, str]]:
    before = tree.sql(dialect='spark')
    for outer in list(tree.find_all(exp.Not)):
        if isinstance(outer.this, exp.Not):
            outer.replace(outer.this.this)
    if tree.sql(dialect='spark') != before:
        return [{'rule_id': 'R02_DOUBLE_NEG_ELIM', 'summary': 'Collapsed NOT (NOT p)'}]
    return []


def _splitjoin_rule_id(tree: exp.Expr) -> str:
    if list(tree.find_all(exp.Avg)) or list(tree.find_all(exp.Distinct)):
        return 'R14_SPLITJOIN_AGG_ABOVE_UNION'
    return 'R14_SPLITJOIN_LEFT_ANTI'


def _assemble_splitjoin_sql(
    spec: JoinSpec, carried: dict[str, str], outer_sql: str, threshold: int
) -> str:
    proj, cols = ', '.join(carried.values()), ', '.join(carried.keys())
    join_on = f'{spec.fact_alias}.{spec.fact_key} = {spec.dim_alias}.{spec.dim_key}'
    return (
        f'WITH __fp_hot AS (SELECT {spec.fact_key} AS __k FROM {spec.fact_sql} '  # noqa: S608
        f'WHERE {spec.fact_key} IS NOT NULL GROUP BY {spec.fact_key} '
        f'HAVING COUNT(*) >= {threshold}), '
        f'__fp_heavy AS (SELECT /*+ BROADCAST({spec.dim_alias}) */ {proj} FROM {spec.fact_sql} '
        f'JOIN __fp_hot __h ON {spec.fact_alias}.{spec.fact_key} = __h.__k '
        f'JOIN {spec.dim_sql} ON {join_on}), '
        f'__fp_light AS (SELECT {proj} FROM {spec.fact_sql} '
        f'LEFT ANTI JOIN __fp_hot __h ON {spec.fact_alias}.{spec.fact_key} <=> __h.__k '
        f'JOIN {spec.dim_sql} ON {join_on}), '
        f'__fp_combined AS (SELECT {cols} FROM __fp_heavy UNION ALL SELECT {cols} FROM __fp_light) '
        f'{outer_sql}'
    )


def to_proof_models(raw_steps: list[dict[str, str]], model_cls: type) -> list:
    """Convert proof step dicts into typed ProofStepModel instances."""
    return [model_cls(rule_id=s['rule_id'], summary=s['summary']) for s in raw_steps]


def rewrite_sql_splitjoin(sql: str, threshold: int = DEFAULT_HOT_THRESHOLD) -> RewriteResult:
    """Transform an equi-join SQL AST into NULL-safe SplitJoin with agg above UNION."""
    tree = sqlglot.parse_one(sql, read='spark')
    steps = _elim_tautologies(tree) + _elim_double_neg(tree)
    spec = _extract_join_spec(tree) if isinstance(tree, exp.Select) else JoinSpec()
    if not spec.matched or not isinstance(tree, exp.Select):
        return RewriteResult(sql=tree.sql(dialect='spark'), proof_steps=steps, changed=bool(steps))
    carried: dict[str, str] = {}
    outer_sql = _build_outer_query(tree, spec, carried)
    if not outer_sql:
        return RewriteResult(sql=tree.sql(dialect='spark'), proof_steps=steps, changed=bool(steps))
    rewritten = _assemble_splitjoin_sql(spec, carried, outer_sql, threshold)
    tbl_n = spec.join_count + 1
    summary = f'NULL-safe SplitJoin ({tbl_n}-table) on {spec.fact_alias}.{spec.fact_key}'
    steps.append({'rule_id': _splitjoin_rule_id(tree), 'summary': summary})
    return RewriteResult(sql=rewritten, proof_steps=steps, changed=True)
