"""In-memory bespoke plan registry adapter for local_dev."""

from domain.models import pick
from infrastructure import store_queries

_plans: dict[str, dict] = {}


def _put_plan(qid: str, record: dict) -> None:
    _plans[qid] = {**record, 'qid': qid}


def _get_plan(qid: str) -> dict:
    return pick(_plans, qid, {})


def _update_plan_status(qid: str, status: str, **extra) -> None:
    if qid in _plans:
        _plans[qid]['status'] = status
        _plans[qid].update(extra)


def _list_plans(warehouse_name: str = '') -> list[dict]:
    items = list(_plans.values())
    if not warehouse_name:
        return items
    return [item for item in items if pick(item, 'warehouse_name', '') == warehouse_name]


def _delete_plan(qid: str) -> None:
    _plans.pop(qid, None)


def plan_patches() -> dict[str, object]:
    return {
        'put_plan': _put_plan,
        'get_plan': _get_plan,
        'update_plan_status': _update_plan_status,
        'list_plans': _list_plans,
        'delete_plan': _delete_plan,
    }


def install_local_plans() -> None:
    for name, fn in plan_patches().items():
        setattr(store_queries, name, fn)
