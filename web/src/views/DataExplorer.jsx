import { useEffect, useState } from 'react'
import { Database, Table2, ChevronRight, ChevronDown, Hash, Type, Calendar, RefreshCw } from 'lucide-react'

import { fetchCatalog, listWarehouses, previewCatalogTable } from '../api'
import { OfflineBanner } from '../components/OfflineBanner'

function typeIcon(type) {
  if (type.startsWith('BIGINT') || type.startsWith('DECIMAL') || type.startsWith('INT')) {
    return <Hash size={11} style={{ color: 'var(--amber)' }} />
  }
  if (type.startsWith('TIMESTAMP') || type.startsWith('DATE')) {
    return <Calendar size={11} style={{ color: 'var(--text-secondary)' }} />
  }
  return <Type size={11} style={{ color: 'var(--green)' }} />
}

export function DataExplorer({ gatewayOnline }) {
  const [warehouse, setWarehouse] = useState('')
  const [catalog, setCatalog] = useState({})
  const [openDbs, setOpenDbs] = useState({})
  const [selected, setSelected] = useState('')
  const [preview, setPreview] = useState(null)
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState('')

  const loadTablePreview = (whName, key) => {
    if (!whName || !key || !key.includes('.')) return
    const [db, tbl] = key.split('.')
    previewCatalogTable(whName, db, tbl).then(setPreview).catch(() => setPreview(null))
  }

  const refreshCatalog = async () => {
    if (!gatewayOnline) return
    setLoading(true)
    setError('')
    try {
      const whRes = await listWarehouses()
      const running = (whRes.warehouses || []).find((w) => w.status === 'running')
      if (!running) {
        setWarehouse('')
        setCatalog({})
        setPreview(null)
        return
      }
      setWarehouse(running.name)
      const cat = await fetchCatalog(running.name)
      const dbs = cat.databases || {}
      setCatalog(dbs)
      const firstDb = Object.keys(dbs)[0]
      if (firstDb) {
        setOpenDbs({ [firstDb]: true })
        const firstTbl = Object.keys(dbs[firstDb] || {})[0]
        if (firstTbl) {
          const key = `${firstDb}.${firstTbl}`
          setSelected(key)
          loadTablePreview(running.name, key)
        }
      }
    } catch (err) {
      setError(err.message)
    } finally {
      setLoading(false)
    }
  }

  useEffect(() => {
    if (!gatewayOnline) return
    let active = true
    listWarehouses().then(async (whRes) => {
      const running = (whRes.warehouses || []).find((w) => w.status === 'running')
      if (!active || !running) return
      setWarehouse(running.name)
      const cat = await fetchCatalog(running.name)
      const dbs = cat.databases || {}
      if (!active) return
      setCatalog(dbs)
      const firstDb = Object.keys(dbs)[0]
      const firstTbl = firstDb ? Object.keys(dbs[firstDb] || {})[0] : ''
      if (firstDb) setOpenDbs({ [firstDb]: true })
      if (firstTbl) {
        const key = `${firstDb}.${firstTbl}`
        setSelected(key)
        loadTablePreview(running.name, key)
      }
    }).catch((err) => { if (active) setError(err.message) })
    return () => { active = false }
  }, [gatewayOnline])

  const [selDb, selTable] = selected.split('.')
  const cols = catalog[selDb]?.[selTable]

  return (
    <div style={s.root}>
      {!gatewayOnline && <OfflineBanner />}
      <div style={s.tree}>
        <div style={s.treeHeadRow}>
          <span style={s.treeHeader}>Catalog {warehouse ? `· ${warehouse}` : ''}</span>
          <button style={s.refreshBtn} onClick={refreshCatalog} disabled={loading || !gatewayOnline} title="Refresh Spark/Iceberg catalog">
            <RefreshCw size={11} />
          </button>
        </div>
        {Object.entries(catalog).map(([db, tables]) => (
          <div key={db}>
            <button style={s.dbRow} onClick={() => setOpenDbs((o) => ({ ...o, [db]: !o[db] }))}>
              {openDbs[db] ? <ChevronDown size={12} /> : <ChevronRight size={12} />}
              <Database size={13} style={{ color: 'var(--amber)', flexShrink: 0 }} />
              <span style={s.dbName}>{db}</span>
            </button>
            {openDbs[db] && Object.keys(tables).map((tbl) => {
              const key = `${db}.${tbl}`
              return (
                <button
                  key={key}
                  style={{ ...s.colRowBtn, ...(selected === key ? s.tableRowSel : {}) }}
                  onClick={() => { setSelected(key); loadTablePreview(warehouse, key) }}
                >
                  <Table2 size={11} style={{ color: 'var(--text-dim)', flexShrink: 0 }} />
                  <span>{tbl}</span>
                </button>
              )
            })}
          </div>
        ))}
        {!loading && Object.keys(catalog).length === 0 && (
          <div style={s.treeEmpty}>
            {gatewayOnline ? 'Start a warehouse to inspect live Spark/Iceberg tables.' : 'Gateway offline'}
          </div>
        )}
      </div>

      <div style={s.detail}>
        {error && <div style={s.errBox}>{error}</div>}
        {cols ? (
          <TableDetail title={selected} cols={cols} preview={preview} />
        ) : (
          <div style={s.empty}>
            <Database size={24} style={{ color: 'var(--text-dim)', marginBottom: 8 }} />
            <span style={s.emptyText}>
              {warehouse ? 'Select a table to inspect columns and live sample rows' : 'No running warehouse connected'}
            </span>
          </div>
        )}
      </div>
    </div>
  )
}

function Sparkbars({ bins }) {
  if (!bins?.length) return <span style={{ color: 'var(--text-dim)' }}>—</span>
  return (
    <div style={s.sparkWrap} title="Sample value distribution">
      {bins.map((pct, idx) => (
        <span key={idx} style={{ ...s.sparkBar, height: `${Math.max(12, pct)}%` }} />
      ))}
    </div>
  )
}

function TableDetail({ title, cols, preview }) {
  const stats = preview?.stats || {}
  const totalRows = preview?.total_rows
  return (
    <>
      <div style={s.detailHeader}>
        <span style={s.detailTitle}>{title}</span>
        <span style={s.detailCount}>
          {totalRows != null ? `${Number(totalRows).toLocaleString()} rows · ` : ''}
          {cols.length} columns
        </span>
      </div>
      <table style={s.colTable}>
        <thead>
          <tr>{['Column', 'Type', 'Distinct (sample)', 'Nulls', 'Distribution'].map((h) => <th key={h} style={s.th}>{h}</th>)}</tr>
        </thead>
        <tbody>
          {cols.map((col, i) => {
            const st = stats[col.name]
            return (
              <tr key={col.name} style={i % 2 === 0 ? {} : s.altRow}>
                <td style={s.td}>
                  <div style={s.colNameCell}>
                    {typeIcon(col.type)}
                    <span style={s.colNameMain}>{col.name}</span>
                  </div>
                </td>
                <td style={{ ...s.td, fontFamily: 'var(--font-mono)', fontSize: 11, color: 'var(--text-dim)' }}>{col.type}</td>
                <td style={{ ...s.td, fontFamily: 'var(--font-mono)', fontSize: 11 }}>{st ? st.distinct : '—'}</td>
                <td style={{ ...s.td, fontFamily: 'var(--font-mono)', fontSize: 11 }}>{st ? st.nulls : '—'}</td>
                <td style={s.td}><Sparkbars bins={st?.bins} /></td>
              </tr>
            )
          })}
        </tbody>
      </table>
      {preview && preview.rows?.length > 0 && <SampleGrid preview={preview} />}
    </>
  )
}

function SampleGrid({ preview }) {
  return (
    <>
      <div style={s.sampleHeader}>Live sample rows ({preview.rows.length})</div>
      <div style={s.sampleWrap}>
        <table style={s.sampleTable}>
          <thead>
            <tr>{preview.columns.map((k) => <th key={k} style={s.sampleTh}>{k}</th>)}</tr>
          </thead>
          <tbody>
            {preview.rows.map((r, i) => (
              <tr key={i} style={i % 2 === 0 ? {} : s.altRow}>
                {r.map((v, j) => <td key={j} style={s.sampleTd}>{String(v)}</td>)}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </>
  )
}

const s = {
  root: { flex: 1, display: 'flex', overflow: 'hidden' },
  tree: { width: 250, flexShrink: 0, borderRight: '1px solid var(--border-dim)', overflow: 'auto', background: 'var(--bg-surface)' },
  treeHeadRow: { display: 'flex', alignItems: 'center', justifyContent: 'space-between', padding: '10px 14px 8px', borderBottom: '1px solid var(--border-dim)' },
  treeHeader: { fontSize: 10, letterSpacing: '0.08em', textTransform: 'uppercase', color: 'var(--text-dim)', fontWeight: 500 },
  refreshBtn: { background: 'none', border: 'none', color: 'var(--text-dim)', cursor: 'pointer', display: 'flex', padding: 2 },
  treeEmpty: { padding: '14px', fontSize: 11.5, color: 'var(--text-dim)', lineHeight: 1.5 },
  dbRow: { display: 'flex', alignItems: 'center', gap: 6, width: '100%', padding: '7px 14px', background: 'none', border: 'none', cursor: 'pointer', color: 'var(--text-secondary)', fontSize: 12, textAlign: 'left' },
  dbName: { fontWeight: 500, color: 'var(--text-primary)' },
  colRowBtn: { display: 'flex', alignItems: 'center', gap: 6, width: '100%', padding: '5px 14px 5px 32px', background: 'none', border: 'none', cursor: 'pointer', color: 'var(--text-secondary)', fontSize: 12, fontFamily: 'var(--font-mono)', textAlign: 'left' },
  tableRowSel: { background: 'var(--amber-bg)', color: 'var(--amber)' },
  detail: { flex: 1, overflow: 'auto', display: 'flex', flexDirection: 'column' },
  errBox: { margin: 16, padding: '10px 14px', borderRadius: 'var(--radius)', background: 'rgba(240,138,122,0.1)', border: '1px solid rgba(240,138,122,0.3)', color: 'var(--red)', fontSize: 12 },
  detailHeader: { display: 'flex', alignItems: 'center', gap: 12, padding: '14px 20px', borderBottom: '1px solid var(--border-dim)', flexShrink: 0 },
  detailTitle: { fontFamily: 'var(--font-mono)', fontSize: 13, fontWeight: 600, color: 'var(--text-primary)' },
  detailCount: { fontSize: 11, fontFamily: 'var(--font-mono)', color: 'var(--text-dim)', padding: '2px 8px', background: 'var(--bg-raised)', border: '1px solid var(--border)', borderRadius: 100 },
  colTable: { width: '100%', borderCollapse: 'collapse', fontSize: 12 },
  th: { padding: '8px 20px', textAlign: 'left', fontSize: 10, letterSpacing: '0.06em', textTransform: 'uppercase', color: 'var(--text-dim)', fontWeight: 500, borderBottom: '1px solid var(--border)', background: 'var(--bg-surface)', position: 'sticky', top: 0 },
  td: { padding: '8px 20px', borderBottom: '1px solid var(--border-dim)', color: 'var(--text-secondary)' },
  colNameCell: { display: 'flex', alignItems: 'center', gap: 7 },
  colNameMain: { fontFamily: 'var(--font-mono)', fontSize: 12, color: 'var(--text-primary)' },
  altRow: { background: 'color-mix(in srgb, var(--text-primary) 3%, transparent)' },
  sampleHeader: { padding: '12px 20px 6px', fontSize: 10, letterSpacing: '0.06em', textTransform: 'uppercase', color: 'var(--text-dim)', fontWeight: 500 },
  sampleWrap: { overflowX: 'auto', margin: '0 20px 16px', border: '1px solid var(--border-dim)', borderRadius: 'var(--radius)' },
  sampleTable: { width: '100%', borderCollapse: 'collapse', fontSize: 11.5, fontFamily: 'var(--font-mono)' },
  sampleTh: { padding: '6px 12px', textAlign: 'left', fontSize: 10, letterSpacing: '0.04em', textTransform: 'uppercase', color: 'var(--amber)', background: 'var(--bg-surface)', borderBottom: '1px solid var(--border-dim)', whiteSpace: 'nowrap' },
  sampleTd: { padding: '5px 12px', borderBottom: '1px solid var(--border-dim)', color: 'var(--text-mono)', whiteSpace: 'nowrap' },
  empty: { flex: 1, display: 'flex', flexDirection: 'column', alignItems: 'center', justifyContent: 'center', color: 'var(--text-dim)' },
  emptyText: { fontSize: 12, color: 'var(--text-dim)' },
  sparkWrap: { display: 'inline-flex', alignItems: 'flex-end', gap: 2, height: 14, width: 46, padding: '1px 2px', borderRadius: 3, background: 'color-mix(in srgb, var(--text-primary) 6%, transparent)' },
  sparkBar: { flex: 1, minHeight: 2, borderRadius: 1, background: 'linear-gradient(180deg, rgba(243,112,30,0.9), rgba(243,112,30,0.35))' },
}
