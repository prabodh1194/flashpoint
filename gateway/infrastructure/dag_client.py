"""Spark driver UI REST client (:4040) for SQL query-profile DAG fetching."""

import json
import logging
import time
import urllib.request

from config import SPARK_UI_PORT
from domain.dag_transform import transform_dag
from domain.models import pick

log = logging.getLogger(__name__)

_FETCH_TIMEOUT_S = 30.0
_POLL_INTERVAL_S = 0.25
_UI_TIMEOUT_S = 2.0


def ui_get(driver_ip: str, path: str, timeout: float = _UI_TIMEOUT_S):
    url = f'http://{driver_ip}:{SPARK_UI_PORT}/api/v1{path}'
    with urllib.request.urlopen(url, timeout=timeout) as resp:
        return json.loads(resp.read().decode())


def _has_open_attempt(app: dict) -> bool:
    attempts = pick(app, 'attempts', [])
    return any(not pick(att, 'completed', False) for att in attempts)


def resolve_app_id(driver_ip: str) -> str:
    apps = ui_get(driver_ip, '/applications')
    if not apps:
        return ''
    running = [app for app in apps if _has_open_attempt(app)]
    chosen = running[0] if running else apps[0]
    return chosen['id']


def _newest_completed_exec(execs: list[dict], needle: str) -> dict:
    best: dict = {}
    best_time = ''
    for ex in execs:
        desc = pick(ex, 'description', '')
        status = pick(ex, 'status', '')
        sub_time = pick(ex, 'submissionTime', '')
        if needle in desc and status == 'COMPLETED' and sub_time >= best_time:
            best = ex
            best_time = sub_time
    return best


def _fetch_completed_detail(driver_ip: str, app_id: str, needle: str) -> dict:
    execs = ui_get(driver_ip, f'/applications/{app_id}/sql?details=false')
    match = _newest_completed_exec(execs, needle)
    if not match:
        return {}
    detail = ui_get(driver_ip, f'/applications/{app_id}/sql/{match["id"]}?details=true')
    return transform_dag(detail) if pick(detail, 'nodes', []) else {}


def _poll_sql_detail(driver_ip: str, app_id: str, session_id: str) -> dict:
    needle = f'session_id: "{session_id}"'
    deadline = time.time() + _FETCH_TIMEOUT_S
    while time.time() < deadline:
        if dag := _fetch_completed_detail(driver_ip, app_id, needle):
            return dag
        time.sleep(_POLL_INTERVAL_S)
    return {}


def _resolve_and_poll(driver_ip: str, session_id: str, app_id: str) -> dict:
    resolved = app_id or resolve_app_id(driver_ip)
    if not resolved:
        return {}
    return _poll_sql_detail(driver_ip, resolved, session_id)


def fetch_query_dag_by_session(driver_ip: str, session_id: str, app_id: str = '') -> dict:
    """Fetch the latest completed SQL DAG for a Spark Connect session, or {} if unavailable."""
    try:
        return _resolve_and_poll(driver_ip, session_id, app_id)
    except Exception as exc:  # code-guard: keep
        log.warning('Query DAG fetch failed for driver %s: %s', driver_ip, exc)
        return {}
