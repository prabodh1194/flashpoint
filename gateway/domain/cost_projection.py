"""Cost Center daily series assembly, monthly projection, and period totals."""

from datetime import date, timedelta

from config import MONTHLY_BUDGET_USD
from domain.models import WarehouseTotals, pick

MIN_COST_DAYS = 7
MAX_COST_DAYS = 90
MONTH_ROLLOVER_DAY = 28
MONTH_ROLLOVER_OFFSET_DAYS = 4
SPIKE_MULTIPLIER = 1.5
USD_SERIES_DIGITS = 4
USD_MONTHLY_DIGITS = 2


def _days_in_current_month() -> int:
    month = date.today()
    next_month = month.replace(day=MONTH_ROLLOVER_DAY) + timedelta(days=MONTH_ROLLOVER_OFFSET_DAYS)
    return (next_month.replace(day=1) - month.replace(day=1)).days


def _empty_projection() -> dict:
    return {
        'monthly_usd': 0.0,
        'daily_avg7': 0.0,
        'budget_usd': MONTHLY_BUDGET_USD,
        'over_budget': False,
        'spike_days': [],
    }


def projection(daily: list[dict]) -> dict:
    """Scale 7-day average spend to the calendar month and flag spike days."""
    if not daily:
        return _empty_projection()
    recent = [d['total_usd'] for d in daily[-MIN_COST_DAYS:]]
    avg7 = sum(recent) / len(recent)
    monthly = round(avg7 * _days_in_current_month(), USD_MONTHLY_DIGITS)
    avg_all = sum(d['total_usd'] for d in daily) / len(daily)
    threshold = SPIKE_MULTIPLIER * avg_all
    spike_days = [d['date'] for d in daily if d['total_usd'] > threshold]
    return {
        'monthly_usd': monthly,
        'daily_avg7': round(avg7, USD_SERIES_DIGITS),
        'budget_usd': MONTHLY_BUDGET_USD,
        'over_budget': monthly > MONTHLY_BUDGET_USD,
        'spike_days': spike_days,
    }


def meter_daily_series(meter_map: dict, days: int) -> list[dict]:
    """Per-day totals from the meters table, one entry per day present."""
    out: dict[str, float] = {}
    for wh_days in meter_map.values():
        for day, metrics in wh_days.items():
            out[day] = pick(out, day, 0.0) + metrics['cost_usd']
    cutoff = (date.today() - timedelta(days=days)).isoformat()
    return [
        {'date': day, 'total_usd': round(val, USD_SERIES_DIGITS)}
        for day, val in sorted(out.items())
        if day >= cutoff
    ]


def merge_series(ce: list[dict], meters_series: list[dict]) -> list[dict]:
    """Use Cost Explorer as authoritative; fill recent gaps from meters."""
    by_date = {d['date']: d['total_usd'] for d in ce}
    for entry in meters_series:
        if entry['date'] not in by_date:
            by_date[entry['date']] = entry['total_usd']
    return [
        {'date': day, 'total_usd': round(val, USD_SERIES_DIGITS)}
        for day, val in sorted(by_date.items())
    ]


def series_total(days_map: dict, days: int) -> WarehouseTotals:
    """Compute (today, d7, d30) totals for one warehouse's day map."""
    today = date.today()
    cutoff = (today - timedelta(days=days)).isoformat()
    t7 = (today - timedelta(days=MIN_COST_DAYS)).isoformat()
    today_iso = today.isoformat()
    eligible = {d: m['cost_usd'] for d, m in days_map.items() if d >= cutoff}
    today_v = pick(eligible, today_iso, 0.0)
    d7 = sum(cost for d, cost in eligible.items() if d >= t7)
    d30 = sum(eligible.values())
    return WarehouseTotals(
        today=round(today_v, USD_SERIES_DIGITS),
        d7=round(d7, USD_SERIES_DIGITS),
        d30=round(d30, USD_SERIES_DIGITS),
    )


def compute_totals(daily: list[dict]) -> dict:
    today = date.today().isoformat()
    return {
        'today': round(sum(d['total_usd'] for d in daily if d['date'] == today), USD_SERIES_DIGITS),
        'd7': round(sum(d['total_usd'] for d in daily[-MIN_COST_DAYS:]), USD_SERIES_DIGITS),
        'd30': round(sum(d['total_usd'] for d in daily), USD_SERIES_DIGITS),
    }
