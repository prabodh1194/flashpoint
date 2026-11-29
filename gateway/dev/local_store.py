"""In-memory warehouse store adapter for local_dev."""

from infrastructure import store_warehouses

_db: dict[str, dict] = {}


def warehouses_db() -> dict[str, dict]:
    return _db


def _get(name: str) -> dict:
    if name not in _db:
        return {}
    return _db[name]


def _put(name: str, item: dict) -> None:
    _db[name] = {**item, 'name': name}


def _put_if_absent(name: str, item: dict) -> bool:
    if name in _db:
        return False
    _db[name] = {**item, 'name': name}
    return True


def _update(name: str, status: str, **extra) -> None:
    if name in _db:
        _db[name]['status'] = status
        _db[name].update(extra)


def _delete(name: str) -> None:
    _db.pop(name, None)


def _list() -> list[dict]:
    return list(_db.values())


def _count_running() -> int:
    return sum(1 for v in _db.values() if 'status' in v and v['status'] == 'running')


def store_patches() -> dict[str, object]:
    return {
        'get_warehouse': _get,
        'put_warehouse': _put,
        'put_warehouse_if_absent': _put_if_absent,
        'update_warehouse_status': _update,
        'delete_warehouse': _delete,
        'list_warehouses': _list,
        'count_running_warehouses': _count_running,
    }


def install_local_store() -> None:
    for name, fn in store_patches().items():
        setattr(store_warehouses, name, fn)
