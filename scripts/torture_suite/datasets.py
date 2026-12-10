"""Real Hugging Face public Parquet shard loader for #81 (zero synthetic FROM range() rows)."""

import os
import urllib.request

import duckdb

HF_CACHE_DIR = '/tmp/flashpoint-hf'
ETH_HF_URL = (
    'https://huggingface.co/datasets/hilbium/ethereum-transactions/resolve/main/'
    'parquet/eth_transactions_2018-05-02_00000.parquet'
)
ETH_PARQUET = f'{HF_CACHE_DIR}/eth_2018_05_02.parquet'
ETH_SPARK_PQ = f'{HF_CACHE_DIR}/eth_tx_spark.parquet'
ETH_ADDRS_PQ = f'{HF_CACHE_DIR}/eth_addrs.parquet'
ETH_WINDOWS_PQ = f'{HF_CACHE_DIR}/eth_block_windows.parquet'

EXPORT_TABLES = ['eth_tx', 'eth_addrs', 'eth_block_windows']


def _download_if_missing(url: str, dest: str) -> None:
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    if os.path.exists(dest) and os.path.getsize(dest) > 0:
        return
    urllib.request.urlretrieve(url, dest)  # noqa: S310


def _write_eth_spark(con: duckdb.DuckDBPyConnection) -> None:
    con.execute(
        f"COPY (SELECT hash, from_address, to_address, value, gas, gas_price, "
        f"block_number, receipt_status, CAST(block_timestamp AS TIMESTAMP) AS block_ts "
        f"FROM read_parquet('{ETH_PARQUET}')) TO '{ETH_SPARK_PQ}' (FORMAT PARQUET, COMPRESSION ZSTD)"
    )


def _write_eth_dims(con: duckdb.DuckDBPyConnection) -> None:
    con.execute(
        f"COPY (SELECT to_address AS addr, COUNT(*) AS seen_cnt, "
        f"CAST(MIN(block_number) AS BIGINT) AS first_blk "
        f"FROM read_parquet('{ETH_PARQUET}') WHERE to_address IS NOT NULL GROUP BY 1) "
        f"TO '{ETH_ADDRS_PQ}' (FORMAT PARQUET, COMPRESSION ZSTD)"
    )
    con.execute(
        f"COPY (SELECT DISTINCT CAST(FLOOR(block_number / 10) * 10 AS BIGINT) AS blk_start, "
        f"CAST(FLOOR(block_number / 10) * 10 + 9 AS BIGINT) AS blk_end, "
        f"AVG(gas_price) AS avg_epoch_gas "
        f"FROM read_parquet('{ETH_PARQUET}') GROUP BY 1, 2) "
        f"TO '{ETH_WINDOWS_PQ}' (FORMAT PARQUET, COMPRESSION ZSTD)"
    )


def ensure_real_hf_shards() -> str:
    """Download real Ethereum mainnet Hugging Face Parquet shard and derive dimension views."""
    _download_if_missing(ETH_HF_URL, ETH_PARQUET)
    con = duckdb.connect(':memory:')
    _write_eth_spark(con)
    _write_eth_dims(con)
    con.close()
    return HF_CACHE_DIR
