"""Real Hugging Face public Parquet shard loaders for #81 (ETH Mainnet + StackOverflow, 0 synthetic rows)."""

import os
import urllib.request

import duckdb

HF_CACHE_DIR = '/tmp/flashpoint-hf'
ETH_HF_URL = (
    'https://huggingface.co/datasets/hilbium/ethereum-transactions/resolve/main/'
    'parquet/eth_transactions_2018-05-02_00000.parquet'
)
SO_HF_URL = (
    'https://huggingface.co/datasets/mikex86/stackoverflow-posts/resolve/main/'
    'stackoverflow-posts-00000-of-00058.parquet'
)
ETH_PARQUET = f'{HF_CACHE_DIR}/eth_2018_05_02.parquet'
ETH_SPARK_PQ = f'{HF_CACHE_DIR}/eth_tx_spark.parquet'
ETH_ADDRS_PQ = f'{HF_CACHE_DIR}/eth_addrs.parquet'
ETH_TS_WINDOWS_PQ = f'{HF_CACHE_DIR}/eth_ts_windows.parquet'
SO_PARQUET = f'{HF_CACHE_DIR}/so_posts_00000.parquet'
SO_Q_PQ = f'{HF_CACHE_DIR}/so_questions.parquet'
SO_A_PQ = f'{HF_CACHE_DIR}/so_answers.parquet'


def _download_if_missing(url: str, dest: str) -> None:
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    if os.path.exists(dest) and os.path.getsize(dest) > 0:
        return
    urllib.request.urlretrieve(url, dest)  # noqa: S310


def _write_eth_spark(con: duckdb.DuckDBPyConnection) -> None:
    if os.path.exists(ETH_SPARK_PQ):
        return
    con.execute(
        f"COPY (SELECT hash, from_address, to_address, value, gas, gas_price, "
        f"block_number, receipt_status, CAST(block_timestamp AS TIMESTAMP) AS block_ts "
        f"FROM read_parquet('{ETH_PARQUET}')) TO '{ETH_SPARK_PQ}' (FORMAT PARQUET, COMPRESSION ZSTD)"
    )


def _write_eth_dims(con: duckdb.DuckDBPyConnection) -> None:
    if not os.path.exists(ETH_ADDRS_PQ):
        con.execute(
            f"COPY (SELECT to_address AS addr, COUNT(*) AS seen_cnt, "
            f"CAST(MIN(block_number) AS BIGINT) AS first_blk "
            f"FROM read_parquet('{ETH_PARQUET}') WHERE to_address IS NOT NULL GROUP BY 1) "
            f"TO '{ETH_ADDRS_PQ}' (FORMAT PARQUET, COMPRESSION ZSTD)"
        )
    if not os.path.exists(ETH_TS_WINDOWS_PQ):
        con.execute(
            f"COPY (SELECT date_trunc('hour', CAST(block_timestamp AS TIMESTAMP)) + INTERVAL 30 MINUTE AS center_ts, "
            f"AVG(gas_price) AS avg_hr_gas FROM read_parquet('{ETH_PARQUET}') GROUP BY 1) "
            f"TO '{ETH_TS_WINDOWS_PQ}' (FORMAT PARQUET, COMPRESSION ZSTD)"
        )


def _write_so_graph(con: duckdb.DuckDBPyConnection) -> None:
    if not os.path.exists(SO_Q_PQ):
        con.execute(
            f"COPY (SELECT Id AS qid, OwnerUserId AS owner_id, Score AS q_score, ViewCount AS views "
            f"FROM read_parquet('{SO_PARQUET}') WHERE PostTypeId = 1 AND Score >= 5) "
            f"TO '{SO_Q_PQ}' (FORMAT PARQUET, COMPRESSION ZSTD)"
        )
    if not os.path.exists(SO_A_PQ):
        con.execute(
            f"COPY (SELECT Id AS aid, ParentId AS qid, OwnerUserId AS ans_owner, Score AS a_score "
            f"FROM read_parquet('{SO_PARQUET}') WHERE PostTypeId = 2 AND ParentId IS NOT NULL) "
            f"TO '{SO_A_PQ}' (FORMAT PARQUET, COMPRESSION ZSTD)"
        )


def ensure_real_hf_shards() -> str:
    """Download real Ethereum + StackOverflow Hugging Face Parquet shards and derive views."""
    _download_if_missing(ETH_HF_URL, ETH_PARQUET)
    _download_if_missing(SO_HF_URL, SO_PARQUET)
    con = duckdb.connect(':memory:')
    _write_eth_spark(con)
    _write_eth_dims(con)
    _write_so_graph(con)
    con.close()
    return HF_CACHE_DIR
