"""Transform Spark UI SQL execution details into {nodes, edges} DAG payloads."""

from domain.dag_metrics import (
    is_nonzero_size,
    metric_total,
    parse_duration_ms,
    parse_task_breakdown,
)
from domain.dag_treatments import parse_column_treatments
from domain.models import TaskBreakdown, pick

TIME_METRIC_KEYS = (
    'duration',
    'scan time',
    'shuffle write time',
    'fetch wait time',
    'sort time',
    'time in aggregation build',
    'time to broadcast',
)


def _extract_timing(metrics: dict[str, str]) -> TaskBreakdown:
    for key in TIME_METRIC_KEYS:
        if key not in metrics:
            continue
        breakdown = parse_task_breakdown(metrics[key])
        if breakdown.matched:
            return breakdown
        dur = parse_duration_ms(metrics[key])
        if dur.matched:
            return TaskBreakdown(matched=True, total_ms=dur.ms)
    return TaskBreakdown(matched=False)


def _summary_metric(metrics: dict[str, str]) -> str:
    if 'number of output rows' in metrics:
        return metric_total(metrics['number of output rows']) + ' rows'
    if 'shuffle bytes written' in metrics:
        return metric_total(metrics['shuffle bytes written']) + ' shuffled'
    return ''


def _build_base_node(node_id: int, name: str, metrics: dict[str, str]) -> dict:
    timing = _extract_timing(metrics)
    is_shuffle = 'Exchange' in name or 'Shuffle' in name or 'shuffle bytes written' in metrics
    has_spill = 'spill size' in metrics and is_nonzero_size(metrics['spill size'])
    return {
        'id': node_id,
        'name': name,
        'duration_ms': timing.total_ms if timing.matched else None,
        'median_task_ms': timing.median_task_ms if timing.matched else None,
        'task_count': timing.task_count if timing.has_task_count else None,
        'metrics': {k: metric_total(v) for k, v in metrics.items()},
        'is_shuffle': is_shuffle,
        'has_skew': False,
        'has_spill': has_spill,
    }


def _build_dag_node(raw: dict, treatments: dict[int, list[dict]]) -> dict:
    metrics = {m['name']: m['value'] for m in pick(raw, 'metrics', [])}
    node_id = raw['nodeId']
    node = _build_base_node(node_id, pick(raw, 'nodeName', ''), metrics)
    summary = _summary_metric(metrics)
    if summary:
        node['summary_metric'] = summary
    node_treatments = pick(treatments, node_id, [])
    if node_treatments:
        node['treatments'] = node_treatments
    return node


def _build_dag_edge(raw: dict, shuffle_ids: set[int]) -> dict:
    return {
        'from': raw['fromId'],
        'to': raw['toId'],
        'is_shuffle': raw['fromId'] in shuffle_ids,
    }


def transform_dag(detail: dict) -> dict:
    """Convert raw Spark UI SQL detail JSON into {nodes, edges} for the UI."""
    plan = pick(detail, 'planDescription', '')
    raw_nodes = pick(detail, 'nodes', [])
    raw_edges = pick(detail, 'edges', [])
    treatments = parse_column_treatments(plan, raw_nodes)
    nodes = [_build_dag_node(raw, treatments) for raw in raw_nodes]
    shuffle_ids = {n['id'] for n in nodes if n['is_shuffle']}
    edges = [_build_dag_edge(raw, shuffle_ids) for raw in raw_edges]
    return {'nodes': nodes, 'edges': edges}


_SCAN_METRIC_KEYS = ('size of files read', 'scan bytes', 'bytes read')
_SIZE_UNIT_BYTES = (
    ('tib', 1024**4),
    ('gib', 1024**3),
    ('mib', 1024**2),
    ('kib', 1024),
    ('tb', 1000**4),
    ('gb', 1000**3),
    ('mb', 1000**2),
    ('kb', 1000),
    ('b', 1),
)


def _node_scan_bytes(node: dict) -> int:
    metrics = pick(node, 'metrics', {})
    raw = next((str(metrics[k]) for k in _SCAN_METRIC_KEYS if k in metrics), '')
    parts = metric_total(raw).lower().replace(',', '').split()
    if len(parts) < 2 or not parts[0].replace('.', '', 1).isdigit():
        return 0
    num = float(parts[0])
    factor = next((f for unit, f in _SIZE_UNIT_BYTES if parts[1] == unit), 0)
    return max(0, int(num * factor))


def extract_bytes_scanned(profile: dict) -> int:
    """Sum scan byte metrics across Spark UI SQL DAG nodes."""
    if not profile:
        return 0
    return sum(_node_scan_bytes(node) for node in pick(profile, 'nodes', []))
