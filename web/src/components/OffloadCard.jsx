import { ShieldAlert, Zap } from 'lucide-react'

export function OffloadCard({ plan, onApplySql }) {
  if (!plan) return null
  const isFp = plan.target === 'flashpoint'
  return (
    <div style={oc.root}>
      <div style={oc.head}>
        <div style={oc.titleRow}>
          {isFp
            ? <Zap size={13} style={{ color: 'var(--amber)' }} />
            : <ShieldAlert size={13} style={{ color: 'var(--text-dim)' }} />}
          <span style={oc.title}>
            FDN Offload Route: <strong>{isFp ? 'Flashpoint Compute' : 'Fail-Closed → Snowflake'}</strong>
          </span>
          {plan.recommended_gear && <span style={oc.chip}>{plan.recommended_gear}</span>}
          {plan.est_savings_usd > 0 && (
            <span style={oc.saveChip}>Est. ${plan.est_savings_usd.toFixed(4)} saved</span>
          )}
        </div>
        {isFp && plan.spark_sql && (
          <button style={oc.applyBtn} onClick={() => onApplySql(plan.spark_sql)}>
            Use Transpiled Spark SQL
          </button>
        )}
      </div>
      {plan.reason && <div style={oc.reason}>{plan.reason}</div>}
      {plan.matched_mirrors?.length > 0 && (
        <div style={oc.chips}>
          {plan.matched_mirrors.map((m) => <span key={m} style={oc.chip}>{m}</span>)}
        </div>
      )}
      {plan.spark_sql && <pre style={oc.pre}>{plan.spark_sql}</pre>}
    </div>
  )
}

const oc = {
  root: { padding: 16, display: 'flex', flexDirection: 'column', gap: 10 },
  head: {
    display: 'flex', alignItems: 'center', justifyContent: 'space-between', flexWrap: 'wrap', gap: 10,
    padding: '10px 12px', background: 'var(--bg-surface)', border: '1px solid var(--border-dim)',
    borderRadius: 'var(--radius-sm)',
  },
  titleRow: { display: 'flex', alignItems: 'center', gap: 8, fontSize: 12, fontFamily: 'var(--font-mono)' },
  title: { color: 'var(--text-primary)' },
  chip: {
    padding: '2px 7px', borderRadius: 'var(--radius-sm)', border: '1px solid var(--border)',
    background: 'var(--bg-raised)', color: 'var(--text-secondary)', fontSize: 11, fontFamily: 'var(--font-mono)',
  },
  saveChip: {
    padding: '2px 7px', borderRadius: 'var(--radius-sm)', border: '1px solid var(--amber-border)',
    background: 'var(--amber-bg)', color: 'var(--amber)', fontSize: 11, fontFamily: 'var(--font-mono)',
  },
  applyBtn: {
    padding: '4px 10px', borderRadius: 'var(--radius-sm)', border: '1px solid var(--amber-border)',
    background: 'var(--amber-bg)', color: 'var(--amber)', fontSize: 11, cursor: 'pointer',
  },
  reason: { fontSize: 12, color: 'var(--text-secondary)' },
  chips: { display: 'flex', gap: 6, flexWrap: 'wrap' },
  pre: {
    margin: 0, padding: 10, background: 'var(--bg-surface)', border: '1px solid var(--border-dim)',
    borderRadius: 'var(--radius-sm)', fontSize: 11, fontFamily: 'var(--font-mono)', overflowX: 'auto',
  },
}
