"""Platform checks for catalog exploration, query metering, RBAC, and table ACLs."""

import json

from demo_net import die, expect_status, http_json, ok

PREVIEW_LIMIT = 12
SPARK_BINS_COUNT = 5
HTTP_FORBIDDEN = 403
MIN_WAREHOUSES_DAYS = 7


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


def _reject_query(base: str, sql: str, headers: dict[str, str]) -> None:
    expect_status(
        'POST',
        f'{base}/warehouses/demo/query',
        HTTP_FORBIDDEN,
        payload=json.dumps({'sql': sql}).encode(),
        headers=headers,
    )


def _verify_rbac(base: str) -> None:
    expect_status(
        'GET',
        f'{base}/warehouses/demo',
        HTTP_FORBIDDEN,
        headers={'x-flashpoint-tenant': 'other', 'x-flashpoint-role': 'warehouse-operator'},
    )
    _reject_query(
        base,
        'SELECT * FROM tenant_secret.orders',
        {'x-flashpoint-tenant': 'acme', 'x-flashpoint-role': 'warehouse-operator'},
    )
    _reject_query(base, 'DROP TABLE orders', {'x-flashpoint-role': 'data-reader'})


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
    if not opt['verified_sha'] or opt['cold_ms'] < 0 or not opt['vcpu_parity']:
        die(f'optimize response missing #83 audit fields: {opt}')
    if not isinstance(opt['proof_steps'], list):
        die('optimize response missing proof_steps list')
    rules = [s['rule_id'] for s in opt['proof_steps']]
    ok(
        f"optimizer verified ({opt['strategy']}, {opt['baseline_ms']}ms -> {opt['bespoke_ms']}ms, "
        f"warm={opt['warm_ms']}ms, sha={opt['verified_sha']}, proof={rules})"
    )


def verify_platform_features(base: str, qid: str, query_resp: dict, sql: str) -> None:
    """Verify catalog, metering, optimizer (#78/#83), RBAC, and table ACLs against local gateway."""
    _verify_catalog(base)
    _verify_metering(base, qid, query_resp)
    _verify_optimize(base, sql)
    _verify_rbac(base)
    _verify_table_acl(base)
    ok('RBAC & table-grain grant/revoke verified')
