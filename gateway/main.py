"""Flashpoint gateway — EC2 control plane."""

import asyncio
import logging
import os
from contextlib import asynccontextmanager

import uvicorn
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from api import costs, history, queries, query_results, warehouses
from application import reconcile
from config import CLUSTER, WAREHOUSE_TTL_S, WAREHOUSES_TABLE
from infrastructure import store_warehouses

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
log = logging.getLogger(__name__)
DEFAULT_GATEWAY_PORT = 8080
GATEWAY_PORT = (
    int(os.environ['FLASHPOINT_GATEWAY_PORT'])
    if 'FLASHPOINT_GATEWAY_PORT' in os.environ and os.environ['FLASHPOINT_GATEWAY_PORT'].strip()
    else DEFAULT_GATEWAY_PORT
)


@asynccontextmanager
async def lifespan(fastapi_app: FastAPI):
    log.info('Starting %s (cluster=%s, ttl=%ds)', fastapi_app.title, CLUSTER, WAREHOUSE_TTL_S)
    reconcile.reconcile(CLUSTER)
    reaper = asyncio.create_task(reconcile.reap_idle_warehouses(WAREHOUSE_TTL_S))
    budget_guard = asyncio.create_task(reconcile.guard_budget())
    yield
    reaper.cancel()
    budget_guard.cancel()
    log.info('Flashpoint gateway shutting down')


app = FastAPI(title='Flashpoint Gateway', lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=['*'],
    allow_methods=['*'],
    allow_headers=['*'],
)

app.include_router(warehouses.router)
app.include_router(queries.router)
app.include_router(query_results.router)
app.include_router(history.router)
app.include_router(costs.router)


@app.api_route('/healthz', methods=['GET'])
def health():
    return {
        'status': 'ok',
        'warehouses': store_warehouses.count_running_warehouses(),
        'sessions_table': WAREHOUSES_TABLE,
    }


if __name__ == '__main__':
    uvicorn.run('main:app', host='0.0.0.0', port=GATEWAY_PORT, log_level='info')
