"""Column treatment mapping from Spark physical plans to DAG nodes."""

import re
from dataclasses import dataclass, field

from domain.dag_metrics import NO_CODEGEN_ID, final_plan_numbers, parse_blocks
from domain.models import pick

_CODEGEN_NODE_RE = re.compile(r'^WholeStageCodegen\s*\((\d+)\)')
_STAGE_NAME_RE = re.compile(r'(QueryStage|^Reused|^InputAdapter)')
_TRAIL_SPACE_RE = re.compile(r'\s+')
_MEMBER_SKIP_RE = re.compile(r'(Scan|Exchange|ShuffleRead|InputAdapter|AdaptiveSparkPlan)')
NO_NODE_ID = -1


@dataclass(kw_only=True)
class TreatmentCtx:
    nodes: list[dict]
    clusters: dict[int, int]
    cluster_indexes: list[int]
    plain_nodes: list[int]
    claimed: set[int] = field(default_factory=set)
    treatments: dict[int, list[dict]] = field(default_factory=dict)


def _find_clusters(nodes: list[dict]) -> dict[int, int]:
    clusters: dict[int, int] = {}
    for idx, node in enumerate(nodes):
        match = _CODEGEN_NODE_RE.match(pick(node, 'nodeName', ''))
        if match:
            clusters[int(match.group(1))] = idx
    return clusters


def _plain_node_ids(nodes: list[dict]) -> list[int]:
    return [
        node['nodeId']
        for node in sorted(nodes, key=lambda n: n['nodeId'])
        if not _CODEGEN_NODE_RE.match(pick(node, 'nodeName', ''))
    ]


def _member_node_id(ctx: TreatmentCtx, codegen_id: int, name: str) -> int:
    if codegen_id not in ctx.clusters:
        return NO_NODE_ID
    pos = ctx.clusters[codegen_id]
    start = max((other + 1 for other in ctx.cluster_indexes if other < pos), default=0)
    target = name.split(' ')[0]
    for idx in range(start, pos):
        node = ctx.nodes[idx]
        nid = node['nodeId']
        node_name = pick(node, 'nodeName', '')
        if nid in ctx.claimed or _MEMBER_SKIP_RE.search(node_name):
            continue
        if _TRAIL_SPACE_RE.sub(' ', node_name) == target:
            return nid
    return NO_NODE_ID


def _match_plain_node(ctx: TreatmentCtx, name: str) -> int:
    by_id = {n['nodeId']: n for n in ctx.nodes}
    for nid in ctx.plain_nodes:
        if nid in ctx.claimed or nid not in by_id:
            continue
        raw_name = pick(by_id[nid], 'nodeName', '')
        if _TRAIL_SPACE_RE.sub(' ', raw_name) == name:
            return nid
    return NO_NODE_ID


def _attach_treatment(ctx: TreatmentCtx, node_id: int, block: dict) -> None:
    ctx.treatments.setdefault(node_id, []).append(
        {'operator': block['name'], 'entries': block['entries']}
    )


def _assign_codegen_block(ctx: TreatmentCtx, block: dict) -> None:
    node_id = _member_node_id(ctx, block['codegen_id'], block['name'])
    if node_id != NO_NODE_ID:
        ctx.claimed.add(node_id)
        _attach_treatment(ctx, node_id, block)
        return
    if block['codegen_id'] in ctx.clusters:
        pos = ctx.clusters[block['codegen_id']]
        _attach_treatment(ctx, ctx.nodes[pos]['nodeId'], block)


def _assign_codegen_blocks(
    ctx: TreatmentCtx, blocks: dict[int, dict], final_nums: set[int]
) -> None:
    for num in sorted(blocks):
        block = blocks[num]
        is_codegen = block['codegen_id'] != NO_CODEGEN_ID
        if (
            num in final_nums
            and block['entries']
            and is_codegen
            and not _STAGE_NAME_RE.search(block['name'])
        ):
            _assign_codegen_block(ctx, block)


def _assign_plain_block(ctx: TreatmentCtx, block: dict) -> None:
    node_id = _match_plain_node(ctx, block['name'])
    if node_id != NO_NODE_ID:
        ctx.claimed.add(node_id)
        _attach_treatment(ctx, node_id, block)


def _assign_plain_blocks(ctx: TreatmentCtx, blocks: dict[int, dict], final_nums: set[int]) -> None:
    eligible = [blocks[n] for n in sorted(blocks) if n in final_nums and blocks[n]['entries']]
    for blk in eligible:
        if blk['codegen_id'] == NO_CODEGEN_ID and not _STAGE_NAME_RE.search(blk['name']):
            _assign_plain_block(ctx, blk)


def parse_column_treatments(plan_description: str, nodes: list[dict]) -> dict[int, list[dict]]:
    """Attach operator column treatments from the physical plan to DAG nodes by nodeId."""
    if not plan_description:
        return {}
    blocks = parse_blocks(plan_description)
    if not blocks:
        return {}
    clusters = _find_clusters(nodes)
    ctx = TreatmentCtx(
        nodes=nodes,
        clusters=clusters,
        cluster_indexes=sorted(clusters.values()),
        plain_nodes=_plain_node_ids(nodes),
    )
    final_nums = final_plan_numbers(plan_description)
    _assign_codegen_blocks(ctx, blocks, final_nums)
    _assign_plain_blocks(ctx, blocks, final_nums)
    return ctx.treatments
