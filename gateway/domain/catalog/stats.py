"""Catalog preview statistics (null count, distinct sample count, 5-bar distributions)."""

import re

PERCENT_SCALE = 100
DEFAULT_SPARK_BINS = 5
_NUM_RE = re.compile(r'^-?\d+(?:\.\d+)?$')
_NULL_LITERALS = frozenset({'', 'None', 'null'})


def _numeric_bins(nums: list[float], bucket_count: int = DEFAULT_SPARK_BINS) -> list[int]:
    lo, hi = min(nums), max(nums)
    if hi <= lo:
        return [PERCENT_SCALE] + [0] * (bucket_count - 1)
    counts = [0] * bucket_count
    span = hi - lo
    for val in nums:
        idx = min(bucket_count - 1, int(((val - lo) / span) * bucket_count))
        counts[idx] += 1
    peak = max(counts) or 1
    return [round(c * PERCENT_SCALE / peak) for c in counts]


def _categorical_bins(vals: list[str], bucket_count: int = DEFAULT_SPARK_BINS) -> list[int]:
    counts: dict[str, int] = {}
    for val in vals:
        counts[val] = counts.get(val, 0) + 1
    top = sorted(counts.values(), reverse=True)[:bucket_count]
    peak = max(top) if top else 1
    padded = top + [0] * (bucket_count - len(top))
    return [round(c * PERCENT_SCALE / peak) for c in padded]


def _parse_floats(non_null: list[str]) -> list[float]:
    if not non_null or not all(_NUM_RE.match(v) for v in non_null):
        return []
    return [float(v) for v in non_null]


def _col_stat(values: list[str]) -> dict:
    non_null = [v for v in values if v not in _NULL_LITERALS]
    nums = _parse_floats(non_null)
    bins = _numeric_bins(nums) if nums else _categorical_bins(non_null)
    return {
        'nulls': len(values) - len(non_null),
        'distinct': len(set(non_null)),
        'sample_size': len(values),
        'bins': bins,
    }


def summarize_preview_stats(columns: list[str], rows: list[list[str]]) -> dict[str, dict]:
    """Compute per-column null count, distinct sample count, and 5-bar distribution sparkbins."""
    return {
        col: _col_stat([row[idx] if idx < len(row) else '' for row in rows])
        for idx, col in enumerate(columns)
    }
