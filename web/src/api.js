const BASE = import.meta.env.VITE_GATEWAY_URL || 'http://localhost:8080'
const DEFAULT_COST_DAYS = 30
const ERR_SNIPPET_LEN = 200
const HTTP_NO_CONTENT = 204

export class GatewayOfflineError extends Error {
  constructor() {
    super('Gateway is offline — sleeping to save cost')
    this.name = 'GatewayOfflineError'
  }
}

async function _request(method, path, body) {
  const opts = { method, headers: { 'Content-Type': 'application/json' } }
  if (body) opts.body = JSON.stringify(body)
  let r
  try {
    r = await fetch(`${BASE}${path}`, opts)
  } catch (e) {
    if (e instanceof TypeError && e.message.includes('fetch')) throw new GatewayOfflineError()
    throw e
  }
  if (!r.ok) throw new Error(`${method} ${path}: ${r.status} ${(await r.text()).slice(0, ERR_SNIPPET_LEN)}`)
  if (r.status === HTTP_NO_CONTENT) return null
  return r.json()
}

export const createWarehouse = (name, size = 'XS') => _request('POST', '/warehouses', { name, size })
export const deleteWarehouse = (name) => _request('DELETE', `/warehouses/${name}`)
export const suspendWarehouse = (name) => _request('POST', `/warehouses/${name}/suspend`)
export const resumeWarehouse = (name) => _request('POST', `/warehouses/${name}/resume`)
export const resizeWarehouse = (name, size) => _request('POST', `/warehouses/${name}/resize`, { size })
export const runQuery = (name, sql) => _request('POST', `/warehouses/${name}/query`, { sql })
export const optimizeQuery = (name, sql) => _request('POST', `/warehouses/${name}/query/optimize`, { sql })
export const planOffload = (name, sql) => _request('POST', `/warehouses/${name}/offload/plan`, { sql })
export const deletePlan = (name, qid) => _request('DELETE', `/warehouses/${name}/plans/${qid}`)
export const listWarehouses = () => _request('GET', '/warehouses')
export const fetchCatalog = (name) => _request('GET', `/warehouses/${name}/catalog`)
export const previewCatalogTable = (name, database, table) =>
  _request('POST', `/warehouses/${name}/catalog/preview`, { database, table, limit: 20 })
export const fetchHistory = () => _request('GET', '/history')
export const fetchResources = () => _request('GET', '/resources')
export const fetchCosts = (days = DEFAULT_COST_DAYS) => _request('GET', `/costs?days=${days}`)
export const fetchQueryById = (queryId) => _request('GET', `/history/${queryId}`)
export const healthz = () => _request('GET', '/healthz')
