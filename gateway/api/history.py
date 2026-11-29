"""Ephemeral query-history routes."""

from fastapi import APIRouter, HTTPException

from domain import state

router = APIRouter(prefix='/history', tags=['history'])


@router.get('')
def list_history():
    return {'history': list(state.query_history), 'count': len(state.query_history)}


@router.delete('', status_code=204)
def clear_history():
    state.query_history.clear()


@router.api_route('/{query_id}', methods=['GET'])
def get_history_entry(query_id: str):
    entry = next((e for e in state.query_history if e['query_id'] == query_id), None)
    if not entry:
        raise HTTPException(status_code=404, detail='query not found')
    return entry
