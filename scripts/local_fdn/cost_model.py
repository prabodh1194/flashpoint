"""Snowset/Redset burst replay and PVLDB 2026 spill-cliff cost model (#80)."""

from dataclasses import dataclass

SF_XS_HR_USD = 2.00  # Snowflake X-Small list price ($/hr)
SF_SMALL_HR_USD = 4.00  # Snowflake Small list price ($/hr, 16 threads)
SF_MED_HR_USD = 8.00  # Snowflake Medium upgrade on remote spill ($/hr)
SF_MIN_BILL_S = 60.0  # Snowflake mandatory 60s minimum per warehouse wakeup
FP_GEAR1_HR_USD = 0.169  # Gear-1 single-node n2d-standard-4 (DuckDB/Vortex)
FP_GEAR2_16VCPU_HR_USD = 0.55  # Gear-2 16-vCPU GCP cluster incl. driver/SSD/NVMe/IP (Trap 5)
SECONDS_PER_HOUR = 3600.0
GEAR1_MAX_WORKING_GB = 50.0  # Bauplan Reasonable-Scale single-node cutoff
SF_SMALL_SPILL_CLIFF_GB = 16.0  # PVLDB 2026 per-worker spill-free RAM threshold
SPILL_LATENCY_MULT = 3.4  # Remote spill slowdown multiplier forcing warehouse scale-up
SYNC_PULL_WALL_S = 18.0  # Pruned COPY INTO / DIIT delta refresh duration on XS
PUSH_SCAN_WALL_S = 4.0  # Per-query filtered projection scan on XS
FP_JOIN_WALL_S = 3.5  # Flashpoint join wall time on cached/pulled slice
BI_QUERY_COUNTS = [1, 5, 25, 100]


@dataclass(frozen=True, kw_only=True)
class GearChoice:
    label: str
    rate_hr: float


@dataclass(frozen=True, kw_only=True)
class BurstCostRow:
    queries: int
    working_gb: float
    gear: str
    mode1_fdn_usd: float
    mode2_pushdown_usd: float
    mode3_inbox_usd: float
    savings_x: float


def _sf_billed_usd(exec_s: float, rate_hr: float) -> float:
    return (max(exec_s, SF_MIN_BILL_S) / SECONDS_PER_HOUR) * rate_hr


def _select_gear(working_gb: float) -> GearChoice:
    if working_gb < GEAR1_MAX_WORKING_GB:
        return GearChoice(label='Gear-1 (DuckDB/Vortex)', rate_hr=FP_GEAR1_HR_USD)
    return GearChoice(label='Gear-2 (16-vCPU Spot Spark)', rate_hr=FP_GEAR2_16VCPU_HR_USD)


def _mode1_cost(queries: int, working_gb: float, exec_s: float) -> float:
    if working_gb > SF_SMALL_SPILL_CLIFF_GB:
        return queries * _sf_billed_usd(exec_s * SPILL_LATENCY_MULT, SF_MED_HR_USD)
    return queries * _sf_billed_usd(exec_s, SF_SMALL_HR_USD)


def _build_burst_row(count: int, working_gb: float, exec_s: float, gear: GearChoice) -> BurstCostRow:
    m1 = _mode1_cost(count, working_gb, exec_s)
    fp_per_q = (FP_JOIN_WALL_S / SECONDS_PER_HOUR) * gear.rate_hr
    m2 = count * (_sf_billed_usd(PUSH_SCAN_WALL_S, SF_XS_HR_USD) + fp_per_q)
    m3 = _sf_billed_usd(SYNC_PULL_WALL_S, SF_XS_HR_USD) + count * fp_per_q
    return BurstCostRow(
        queries=count,
        working_gb=working_gb,
        gear=gear.label,
        mode1_fdn_usd=round(m1, 4),
        mode2_pushdown_usd=round(m2, 4),
        mode3_inbox_usd=round(m3, 4),
        savings_x=round(m1 / m3, 1),
    )


def simulate_burst_curve(working_gb: float, fdn_exec_s: float) -> list[BurstCostRow]:
    """Compute Mode 1/2/3 USD totals across Snowset/Redset-style N-query bursts."""
    gear = _select_gear(working_gb)
    return [_build_burst_row(c, working_gb, fdn_exec_s, gear) for c in BI_QUERY_COUNTS]


def format_cost_table(title: str, rows: list[BurstCostRow]) -> list[str]:
    """Render Mode 1/2/3 cost rows as Markdown."""
    header = [
        f'### {title}',
        '',
        '| Queries | Working Set | Router Gear | Mode 1: Native FDN | Mode 2: XS Pushdown | Mode 3: Shadow Inbox | Mode 3 Savings |',
        '|---:|---:|---|---:|---:|---:|---:|',
    ]
    body = [
        f'| {r.queries} | {r.working_gb:.0f} GB | {r.gear} | ${r.mode1_fdn_usd:.4f} | '
        f'${r.mode2_pushdown_usd:.4f} | ${r.mode3_inbox_usd:.4f} | **{r.savings_x}x** |'
        for r in rows
    ]
    return header + body + ['']
