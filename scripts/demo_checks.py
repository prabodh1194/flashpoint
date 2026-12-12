"""Platform checks for catalog exploration, query metering, RBAC, and table ACLs."""

import json

from demo_net import die, expect_status, http_json, ok

PREVIEW_LIMIT = 12
SPARK_BINS_COUNT = 5
HTTP_BAD_REQUEST = 400
MAX_FUZZ_MS = 50.0
HTTP_FORBIDDEN = 403
MIN_WAREHOUSES_DAYS = 7
DEMO_MIRROR_SIZE_GB = 1.2  # 10M demo orders slice size in GB for Gear-1 routing check
DEMO_OFFLOAD_SPEC = {
    'source_table': 'orders', 'spark_view': 'orders',
    'ts_col': 'order_date', 'ts_floor_iso': '2024-01-01', 'size_gb': DEMO_MIRROR_SIZE_GB,
}

MIRROR_COLS = [
    {'name': 'customer_id', 'data_type': 'NUMBER(38,0)'},
    {'name': 'amount', 'data_type': 'DECIMAL(10,2)'},
    {'name': 'order_date', 'data_type': 'TIMESTAMP_NTZ'},
]
OFFLOAD_FAIL_CLOSED_SQLS = (
    "SELECT amount + 1 AS b, b * 2 AS c FROM orders WHERE order_date >= '2024-06-01'",
    "SELECT PARSE_JSON(order_date) FROM orders WHERE order_date >= '2024-06-01'",
    "SELECT customer_id FROM orders WHERE order_date >= '2024-06-01' OR customer_id = 1",
    "SELECT customer_id FROM orders WHERE order_date >= '2023-01-01'",
)


def _verify_catalog(base: str) -> None:
    cat = http_json('GET', f'{base}/warehouses/demo/catalog')
    if not cat['databases']:
        die('catalog returned no databases')
    prev = http_json(
        'POST',
        f'{base}/warehouses/demo/catalog/preview',
        json.dumps({'database': 'temp', 'table': 'orders', 'limit': PREVIEW_LIMIT}).encode(),
    )
    bins = prev['stats']['amount']['bins']
    if prev['total_rows'] < 1 or len(bins) != SPARK_BINS_COUNT:
        die('missing table row count or column distribution sparkbars')
    ok(f"catalog preview verified ({prev['total_rows']:,} rows, {len(prev['stats'])} col stats)")


def _verify_metering(base: str, qid: str, query_resp: dict) -> None:
    qmeters = http_json('GET', f'{base}/costs/queries?warehouse=demo')
    if qmeters['count'] < 1 or not any(q['qid'] == qid for q in qmeters['queries']):
        die('per-query metering record missing')
    if query_resp['compute_seconds'] <= 0 or qmeters['total_cost_usd'] <= 0:
        die('invalid metered compute_seconds or cost_usd')
    rollup = http_json('GET', f'{base}/costs?days={MIN_WAREHOUSES_DAYS}')
    if not any(w['name'] == 'demo' and w['today'] > 0 for w in rollup['per_warehouse']):
        die('daily cost rollup missing demo warehouse')
    ok(
        f"per-query metering verified ({query_resp['compute_seconds']}s, "
        f"{query_resp['bytes_scanned']} B scanned)"
    )


RANGE_PREFIX_SQL = (
    'WITH ev AS (SELECT timestamp_seconds(1704067200 + (id % 3600)) AS ev_ts, CAST(id % 100 AS BIGINT) AS val FROM range(50000)), '
    'wins AS (SELECT CAST(id AS INT) AS wid, timestamp_seconds(1704067200 + id * 30) AS wts FROM range(120)) '
    'SELECT /*+ BROADCAST(w) */ w.wid, COUNT(*) AS c, SUM(e.val) AS sv, MIN(e.val) AS mn, MAX(e.val) AS mx '
    'FROM ev e JOIN wins w ON e.ev_ts >= w.wts - INTERVAL 300 SECONDS AND e.ev_ts < w.wts + INTERVAL 300 SECONDS GROUP BY w.wid'
)


def _verify_rbac(base: str) -> None:
    qurl = f'{base}/warehouses/demo/query'
    expect_status('GET', f'{base}/warehouses/demo', HTTP_FORBIDDEN, headers={'x-flashpoint-tenant': 'other', 'x-flashpoint-role': 'warehouse-operator'})
    expect_status('POST', qurl, HTTP_FORBIDDEN, payload=json.dumps({'sql': 'SELECT * FROM tenant_secret.orders'}).encode(), headers={'x-flashpoint-tenant': 'acme', 'x-flashpoint-role': 'warehouse-operator'})
    expect_status('POST', qurl, HTTP_FORBIDDEN, payload=json.dumps({'sql': 'DROP TABLE orders'}).encode(), headers={'x-flashpoint-role': 'data-reader'})


def _verify_range_prefix(base: str) -> None:
    qurl = f'{base}/warehouses/demo/query'
    exp = http_json('POST', qurl, json.dumps({'sql': f'EXPLAIN {RANGE_PREFIX_SQL}'}).encode())
    plan_txt = str(exp['rows'][0][0])
    if 'RangePrefixAgg' not in plan_txt or 'Generate' in plan_txt:
        die(f'expected RangePrefixAgg with 0 Explode in EXPLAIN, got:\n{plan_txt[:400]}')
    res = http_json('POST', qurl, json.dumps({'sql': RANGE_PREFIX_SQL}).encode())
    if res['row_count'] < 1:
        die(f'RangePrefixAgg returned zero rows: {res}')
    ok(f"RangePrefixAgg verified end-to-end via gateway ({res['row_count']} windows, 0 Explode, {res['duration_ms']}ms)")


def _post_acl(base: str, action: str, principal: str, table: str) -> None:
    http_json(
        'POST',
        f'{base}/permissions/{action}',
        json.dumps({'principal': principal, 'table': table}).encode(),
    )


def _verify_table_acl(base: str) -> None:
    _post_acl(base, 'revoke', 'alice', 'orders')
    alice_hdrs = {'x-flashpoint-user': 'alice', 'x-flashpoint-role': 'data-reader'}
    query_url = f'{base}/warehouses/demo/query'
    payload = json.dumps({'sql': 'SELECT count(*) FROM orders'}).encode()
    expect_status('POST', query_url, HTTP_FORBIDDEN, payload=payload, headers=alice_hdrs)
    _post_acl(base, 'grant', 'alice', 'orders')
    res = http_json('POST', query_url, payload, headers=alice_hdrs)
    if int(res['rows'][0][0]) < 1:
        die('alice post-grant read returned zero rows')


def _verify_optimize(base: str, sql: str) -> None:
    opt = http_json('POST', f'{base}/warehouses/demo/query/optimize', json.dumps({'sql': sql}).encode())
    if not opt['verified_sha'] or opt['cold_ms'] < 0 or not opt['patch_id']:
        die(f'optimize response missing #78/#83 audit fields: {opt}')
    if not opt['proof_steps'] or opt['est_shuffle_saved_mb'] < 0 or opt['fuzz_ms'] >= MAX_FUZZ_MS:
        die(f'optimize response failed #78 patch/cost/fuzz gate: {opt}')
    rules = [s['rule_id'] for s in opt['proof_steps']]
    ok(
        f"optimizer verified ({opt['patch_id']} / {opt['strategy']}, "
        f"{opt['baseline_ms']}ms -> {opt['bespoke_ms']}ms, saved={opt['est_shuffle_saved_mb']}MB, "
        f"fuzz={opt['fuzz_ms']}ms, sha={opt['verified_sha']}, proof={rules})"
    )


def _check_offload_guards(base: str, base_mirror: dict) -> None:
    m_url, p_url = f'{base}/warehouses/demo/offload/mirrors', f'{base}/warehouses/demo/offload/plan'
    expect_status('POST', m_url, HTTP_BAD_REQUEST, json.dumps({**base_mirror, 'policy_ref_count': 1}).encode())
    expect_status('POST', m_url, HTTP_BAD_REQUEST, json.dumps({**base_mirror, 'ts_floor_iso': 'CURRENT_DATE - 30'}).encode())
    for bad_sql in OFFLOAD_FAIL_CLOSED_SQLS:
        res = http_json('POST', p_url, json.dumps({'sql': bad_sql}).encode())
        if res['target'] != 'snowflake':
            die(f'expected fail-closed snowflake route for `{bad_sql}`, got {res}')


def _verify_fdn_offload(base: str) -> None:
    m_url, p_url = f'{base}/warehouses/demo/offload/mirrors', f'{base}/warehouses/demo/offload/plan'
    spec = {**DEMO_OFFLOAD_SPEC, 'columns': MIRROR_COLS}
    canary = http_json('POST', m_url, json.dumps(spec).encode())
    if canary['status'] != 'CANARY' or 'REFRESH_MODE = INCREMENTAL' not in canary['diit_ddl'] or 'TIMESTAMP_NTZ(6)' not in canary['diit_ddl']:
        die(f'invalid DIIT canary mirror: {canary}')
    active = http_json('POST', m_url, json.dumps({**spec, 'verified_sha': 'abc123def456'}).encode())
    good_sql = "SELECT customer_id, COUNT(*) AS cnt FROM orders WHERE order_date >= '2024-06-01' GROUP BY customer_id LIMIT 5"
    plan = http_json('POST', p_url, json.dumps({'sql': good_sql}).encode())
    if active['status'] != 'ACTIVE' or plan['target'] != 'flashpoint' or plan['est_savings_usd'] <= 0:
        die(f'expected flashpoint offload after ACTIVE promotion: {plan}')
    exec_res = http_json('POST', f'{base}/warehouses/demo/query', json.dumps({'sql': plan['spark_sql']}).encode())
    if exec_res['row_count'] < 1:
        die('transpiled offload spark_sql returned zero rows')
    _check_offload_guards(base, spec)
    ok(f"FDN offload router verified (CANARY->ACTIVE, spark_sql ran {exec_res['row_count']} rows, 6 fail-closed blocks)")


def verify_platform_features(base: str, qid: str, query_resp: dict, sql: str) -> None:
    """Verify catalog, metering, optimizer, FDN offload router, RBAC, and table ACLs."""
    _verify_catalog(base)
    _verify_metering(base, qid, query_resp)
    _verify_optimize(base, sql)
    _verify_range_prefix(base)
    _verify_fdn_offload(base)
    _verify_rbac(base)
    _verify_table_acl(base)
    ok('RBAC & table-grain grant/revoke verified')
