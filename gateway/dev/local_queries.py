"""In-memory query record store adapter for local_dev."""

from infrastructure import store_queries

_queries: dict[str, dict] = {}


def _put_query(qid: str, record: dict) -> None:
    _queries[qid] = {**record, 'qid': qid}


def _get_query(qid: str) -> dict:
    if qid not in _queries:
        return {}
    return _queries[qid]


def _update_query(qid: str, status: str, **extra) -> None:
    if qid in _queries:
        _queries[qid]['status'] = status
        _queries[qid].update(extra)


def _list_queries() -> list[dict]:
    return list(_queries.values())


def query_patches() -> dict[str, object]:
    return {
        'put_query_record': _put_query,
        'get_query_record': _get_query,
        'update_query_status': _update_query,
        'list_query_records': _list_queries,
    }


def install_local_queries() -> None:
    for name, fn in query_patches().items():
        setattr(store_queries, name, fn)
