"""Cloud Round 2 Mega-Suites 1-3 definitions: 100M Polymarket, 113M ETH, 27.6M StackOverflow 5-Way."""

from __future__ import annotations

from pyspark.sql import SparkSession

SQL_M1A_POLY = (
    'SELECT m.slug AS mkt, COUNT(*) AS trades, COUNT(DISTINCT t.maker) AS makers, '
    'CAST(ROUND(SUM(CAST(t.usd_amount AS DOUBLE)), 2) AS DECIMAL(18,2)) AS vol '
    'FROM poly_trades100m t JOIN poly_markets m ON t.condition_id = m.condition_id '
    'JOIN poly_wallets w ON t.maker = w.wallet WHERE w.trade_cnt >= 50 '
    'GROUP BY m.slug ORDER BY trades DESC, mkt ASC LIMIT 25'
)

SQL_M2A_ETH = (
    'SELECT d_to.addr AS router_addr, COUNT(*) AS tx_cnt, SUM(t.gas) AS total_gas, '
    'MAX(d_to.seen_cnt) AS router_seen FROM eth100m t '
    'JOIN eth100m_addrs d_to ON t.to_address = d_to.addr '
    'JOIN eth100m_addrs d_from ON t.from_address = d_from.addr '
    'WHERE d_to.seen_cnt >= 1000 AND d_from.seen_cnt >= 500 AND t.receipt_status = 1 '
    'GROUP BY d_to.addr ORDER BY tx_cnt DESC, router_addr ASC LIMIT 25'
)

SQL_M2B_RANGE = (
    "SELECT /*+ BROADCAST(w) */ DATE_FORMAT(DATE_TRUNC('DAY', w.center_ts), 'yyyy-MM-dd') AS day_ts, "
    'COUNT(*) AS matched_pairs, CAST(ROUND(AVG(t.gas), 2) AS DECIMAL(18,2)) AS avg_gas, '
    'SUM(t.gas) AS sum_gas FROM eth100m t JOIN eth100m_wins100k w '
    'ON t.block_ts >= w.center_ts - INTERVAL 30 MINUTES AND t.block_ts < w.center_ts + INTERVAL 30 MINUTES '
    "WHERE t.gas > 21000 GROUP BY DATE_TRUNC('DAY', w.center_ts) ORDER BY day_ts LIMIT 50"
)

SQL_M3_5WAY = (
    'SELECT u_ask.owner_id AS asker_id, COUNT(*) AS pairs, SUM(a_acc.score) AS acc_score, '
    'SUM(a_cmp.score) AS cmp_score, MAX(u_ans.post_cnt) AS top_answerer_posts '
    'FROM so_questions q JOIN so_answers a_acc ON q.accepted_id = a_acc.id '
    'JOIN so_answers a_cmp ON q.id = a_cmp.parent_id '
    'JOIN so_users u_ask ON q.owner_id = u_ask.owner_id '
    'JOIN so_users u_ans ON a_acc.owner_id = u_ans.owner_id '
    'WHERE q.score >= 5 AND a_acc.score >= 5 AND a_cmp.score >= 2 AND a_cmp.id <> a_acc.id '
    'AND u_ask.post_cnt >= 50 AND u_ans.post_cnt >= 200 '
    'GROUP BY u_ask.owner_id ORDER BY pairs DESC, asker_id ASC LIMIT 25'
)

AQORA_EXTRA_CONF = {
    'spark.executor.memory': '20g',
    'spark.memory.offHeap.size': '6g',
    'spark.flashpoint.aqoraBushy': 'true',
    'spark.flashpoint.aqoraBroadcastMb': '256',
    'spark.flashpoint.aqoraHashMb': '768',
}

R2_QUERIES = (
    ('m1a_poly100m_3way', SQL_M1A_POLY),
    ('m2a_eth100m_skew3way', SQL_M2A_ETH),
    ('m2b_eth100m_range100k', SQL_M2B_RANGE),
    ('m3_so30m_5way', SQL_M3_5WAY),
)


def register_r2_views(spark: SparkSession, bucket: str) -> None:
    """Register all Cloud Round 2 GCS Parquet tables as temporary views."""
    base = f'gs://{bucket}/bench-round2'
    names = (
        'poly_trades100m', 'poly_markets', 'poly_wallets',
        'eth100m', 'eth100m_addrs', 'eth100m_wins100k',
        'so_questions', 'so_answers', 'so_users',
    )
    for name in names:
        spark.read.parquet(f'{base}/{name}').createOrReplaceTempView(name)
