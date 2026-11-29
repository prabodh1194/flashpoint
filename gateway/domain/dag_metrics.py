"""Spark SQL metric and physical plan block parsers."""

import re

from domain.models import DurationParse, TaskBreakdown, pick

_DURATION_UNITS_MS = {
    'ms': 1.0,
    's': 1000.0,
    'm': 60_000.0,
    'min': 60_000.0,
    'h': 3_600_000.0,
}
_TASK_TIME_RE = re.compile(
    r'([\d,.]+)\s*(ms|min|s|m|h)\b\s*\(\s*([\d,.]+)\s*ms\s*,\s*([\d,.]+)\s*ms\s*,\s*([\d,.]+)\s*ms'
)
_BLOCK_RE = re.compile(r'^\((\d+)\)\s+([^\n]+)\n(.*?)(?=^\(\d+\)\s|\Z)', re.MULTILINE | re.DOTALL)
_CODEGEN_ID_RE = re.compile(r'codegen id\s*:\s*(\d+)')
_BLOCK_START_RE = re.compile(r'^\(\d+\)\s')
_SECTION_RE = re.compile(r'==\s*([A-Za-z ]+?)\s*==')
_NODE_NUM_RE = re.compile(r'\((\d+)\)')
_ATTR_ID_RE = re.compile(r'#\d+[A-Z]?')
NO_CODEGEN_ID = -1


def metric_total(value: str) -> str:
    lines = value.strip().splitlines()
    if not lines:
        return ''
    return lines[-1].strip()


def parse_duration_ms(value: str) -> DurationParse:
    match = re.match(r'([\d,.]+)\s*(ms|min|s|m|h)\b', metric_total(value))
    if not match:
        return DurationParse(matched=False)
    num = float(match.group(1).replace(',', ''))
    scale = pick(_DURATION_UNITS_MS, match.group(2), 1.0)
    return DurationParse(matched=True, ms=int(num * scale))


def parse_task_breakdown(value: str) -> TaskBreakdown:
    """Extract total, median, and estimated task count from Spark task-time strings."""
    match = _TASK_TIME_RE.search(value.strip().replace('\n', ' '))
    if not match:
        return TaskBreakdown(matched=False)
    total_s = float(match.group(1).replace(',', ''))
    total_ms = int(total_s * pick(_DURATION_UNITS_MS, match.group(2), 1.0))
    med_ms = float(match.group(4).replace(',', ''))
    has_count = med_ms > 0 and total_ms > 0
    return TaskBreakdown(
        matched=True,
        total_ms=total_ms,
        median_task_ms=int(med_ms),
        has_task_count=has_count,
        task_count=max(1, round(total_ms / med_ms)) if has_count else 0,
    )


def is_nonzero_size(value: str) -> bool:
    match = re.match(r'([\d,.]+)', metric_total(value))
    return bool(match) and float(match.group(1).replace(',', '')) > 0


def block_entries(body: str) -> list[list[str]]:
    """Extract key/value lines from a Spark physical plan operator block."""
    entries: list[list[str]] = []
    for raw_line in body.strip().splitlines():
        line = raw_line.strip()
        if not line or line.startswith('Batched:'):
            continue
        key, _, value = line.partition(':')
        key = key.strip()
        if not key:
            continue
        entries.append([key, _ATTR_ID_RE.sub('', value.strip())])
    return entries


def _build_block(header: str, body: str) -> dict:
    codegen = _CODEGEN_ID_RE.search(header)
    return {
        'name': header.split('[', 1)[0].strip(),
        'codegen_id': int(codegen.group(1)) if codegen else NO_CODEGEN_ID,
        'entries': block_entries(body),
    }


def parse_blocks(plan_description: str) -> dict[int, dict]:
    """Parse '(<n>) Operator ...' blocks into {number: {...}}."""
    return {
        int(num_s): _build_block(header, body)
        for num_s, header, body in _BLOCK_RE.findall(plan_description)
    }


def _extract_tree_lines(plan_description: str) -> list[str]:
    tree_lines: list[str] = []
    in_tree = False
    for line in plan_description.splitlines():
        if line.startswith('== Physical Plan =='):
            in_tree = True
            continue
        if not in_tree:
            continue
        if _BLOCK_START_RE.match(line):
            break
        tree_lines.append(line)
    return tree_lines


def _collect_final_numbers(tree_lines: list[str]) -> set[int]:
    numbers: set[int] = set()
    section = ''
    for line in tree_lines:
        sec_match = _SECTION_RE.search(line)
        if sec_match:
            section = sec_match.group(1).strip()
        elif section != 'Initial Plan':
            num_match = _NODE_NUM_RE.search(line)
            if num_match:
                numbers.add(int(num_match.group(1)))
    return numbers


def final_plan_numbers(plan_description: str) -> set[int]:
    """Return block numbers from the Final Plan tree, excluding Initial Plan blocks."""
    return _collect_final_numbers(_extract_tree_lines(plan_description))
