import { CheckCircle2, Sparkles, ArrowRight, RotateCcw } from 'lucide-react'
import { QueryDag } from './QueryDag'

export function PlanDiff({ plan, onApplySql, onUnpin }) {
  const confEntries = Object.entries(plan.spark_conf || {})
  const proofSteps = plan.proof_steps || []
  return (
    <div style={pd.root}>
      <PlanMetricsHeader plan={plan} onUnpin={onUnpin} />
      <ColdWarmParityBar plan={plan} />
      <ShuffleSpillDelta baseline={plan.baseline_profile} bespoke={plan.bespoke_profile} />
      <div style={pd.rationale}>
        <Sparkles size={13} style={{ color: 'var(--amber)', flexShrink: 0 }} />
        <span>{plan.rationale}</span>
      </div>
      {confEntries.length > 0 && <ConfChips entries={confEntries} />}
      {proofSteps.length > 0 && <BlueprintAutopsy steps={proofSteps} />}
      {plan.bespoke_sql && (
        <div style={pd.sqlBox}>
          <div style={pd.sqlHead}>
            <span>Bespoke SQL</span>
            <button style={pd.applyBtn} onClick={() => onApplySql(plan.bespoke_sql)}>
              Use in Worksheet
            </button>
          </div>
          <pre style={pd.pre}>{plan.bespoke_sql}</pre>
        </div>
      )}
      <DagCompare baseline={plan.baseline_profile} bespoke={plan.bespoke_profile} />
    </div>
  )
}

function ColdWarmParityBar({ plan }) {
  const coldMs = plan.cold_ms ?? plan.bespoke_ms
  const warmMs = plan.warm_ms
  const parity = plan.vcpu_parity || '16-vCPU core parity'
  return (
    <div style={pd.parityBar}>
      <span style={pd.parityTag}>Cold rewrite: {coldMs}ms</span>
      {warmMs != null && <span style={pd.parityTag}>Warm cache: {warmMs}ms</span>}
      <span style={pd.parityTag}>{parity}</span>
      <span style={pd.parityTag}>BYOC Data Plane · 0 bytes to Control Plane</span>
    </div>
  )
}

function parseMB(raw) {
  const m = String(raw).match(/([\d,.]+)\s*(GB|MB|KiB|B)\b/)
  if (!m) return null
  const v = parseFloat(m[1].replace(/,/g, ''))
  const f = { GB: 1024, MB: 1, KiB: 1 / 1024, B: 1 / 1048576 }[m[2]] || 1
  return v * f
}

function shuffleSpillTotals(profile) {
  if (!profile?.nodes) return null
  let mb = 0
  let seen = false
  let spill = 0
  for (const n of profile.nodes) {
    const parsed = parseMB(n.metrics?.['shuffle bytes written'] || '')
    if (parsed != null) { mb += parsed; seen = true }
    if (n.has_spill) spill++
  }
  return seen ? { mb, spill } : null
}

function ShuffleSpillDelta({ baseline, bespoke }) {
  const a = shuffleSpillTotals(baseline)
  const b = shuffleSpillTotals(bespoke)
  if (!a || !b) return null
  const fmt = (v) => (v >= 1000 ? `${(v / 1024).toFixed(2)} GB` : `${Math.round(v)} MB`)
  return (
    <div style={pd.parityBar}>
      <span style={pd.parityTag}>Shuffle {fmt(a.mb)} → {fmt(b.mb)}</span>
      <span style={pd.parityTag}>Spill nodes {a.spill} → {b.spill}</span>
    </div>
  )
}

function BlueprintAutopsy({ steps }) {
  return (
    <div style={pd.sqlBox}>
      <div style={pd.sqlHead}>
        <span>AST Patch Blueprint Autopsy ({steps.length} verified step{steps.length === 1 ? '' : 's'})</span>
      </div>
      <div style={pd.stepList}>
        {steps.map((step, idx) => (
          <div key={step.rule_id || idx} style={pd.stepRow}>
            <span style={pd.stepIdx}>{String(idx + 1).padStart(2, '0')}</span>
            <span style={pd.stepRule}>{step.rule_id}</span>
            {step.summary && <span style={pd.stepDesc}>{step.summary}</span>}
          </div>
        ))}
      </div>
    </div>
  )
}

function PlanMetricsHeader({ plan, onUnpin }) {
  return (
    <div style={pd.header}>
      <div style={pd.timing}>
        <span style={pd.baseMs}>{plan.baseline_ms}ms baseline</span>
        <ArrowRight size={13} style={{ color: 'var(--text-dim)' }} />
        <span style={pd.bespokeMs}>{plan.bespoke_ms}ms bespoke</span>
        <span style={pd.speedup}>{plan.speedup}× faster</span>
      </div>
      <div style={pd.badges}>
        <span style={pd.pill}>{plan.strategy}</span>
        <span style={pd.shaPill}>
          <CheckCircle2 size={11} /> sha256:{plan.verified_sha}
        </span>
        {plan.pinned && (
          <button style={pd.unpinBtn} onClick={() => onUnpin(plan.query_id)} title="Unpin plan">
            <RotateCcw size={11} /> Pinned · Rollback
          </button>
        )}
      </div>
    </div>
  )
}

function ConfChips({ entries }) {
  return (
    <div style={pd.chips}>
      {entries.map(([k, v]) => (
        <span key={k} style={pd.chip}>{k}={String(v)}</span>
      ))}
    </div>
  )
}

function DagCompare({ baseline, bespoke }) {
  if (!baseline && !bespoke) return null
  return (
    <div style={pd.dagGrid}>
      <div style={pd.dagCol}>
        <div style={pd.dagLabel}>Baseline Plan DAG</div>
        <QueryDag profile={baseline} />
      </div>
      <div style={pd.dagCol}>
        <div style={pd.dagLabel}>Bespoke Plan DAG</div>
        <QueryDag profile={bespoke} />
      </div>
    </div>
  )
}

const pd = {
  root: { padding: 16, display: 'flex', flexDirection: 'column', gap: 12 },
  header: {
    display: 'flex', alignItems: 'center', justifyContent: 'space-between', flexWrap: 'wrap', gap: 10,
    padding: '10px 12px', background: 'var(--bg-surface)', border: '1px solid var(--border-dim)',
    borderRadius: 'var(--radius-sm)',
  },
  timing: { display: 'flex', alignItems: 'center', gap: 8, fontFamily: 'var(--font-mono)', fontSize: 12 },
  baseMs: { color: 'var(--text-dim)' },
  bespokeMs: { color: 'var(--text-primary)', fontWeight: 600 },
  speedup: {
    padding: '2px 8px', background: 'var(--amber)', color: '#16181D', fontWeight: 700,
    borderRadius: 'var(--radius-sm)', fontSize: 11,
  },
  badges: { display: 'flex', alignItems: 'center', gap: 8, fontFamily: 'var(--font-mono)', fontSize: 11 },
  pill: {
    padding: '2px 8px', borderRadius: 'var(--radius-sm)', border: '1px solid var(--border)',
    background: 'var(--bg-raised)', color: 'var(--text-secondary)',
  },
  shaPill: {
    display: 'flex', alignItems: 'center', gap: 4, padding: '2px 8px', borderRadius: 'var(--radius-sm)',
    border: '1px solid var(--amber-border)', background: 'var(--amber-bg)', color: 'var(--amber)',
  },
  unpinBtn: {
    display: 'flex', alignItems: 'center', gap: 4, padding: '2px 8px', borderRadius: 'var(--radius-sm)',
    border: '1px solid var(--border)', background: 'var(--bg-raised)', color: 'var(--text-primary)',
    cursor: 'pointer', fontFamily: 'var(--font-mono)', fontSize: 11,
  },
  rationale: {
    display: 'flex', alignItems: 'center', gap: 8, fontSize: 12, color: 'var(--text-secondary)',
    padding: '8px 12px', background: 'var(--bg-surface)', border: '1px solid var(--border-dim)',
    borderRadius: 'var(--radius-sm)',
  },
  chips: { display: 'flex', flexWrap: 'wrap', gap: 6 },
  chip: {
    padding: '2px 8px', fontFamily: 'var(--font-mono)', fontSize: 11, color: 'var(--amber)',
    background: 'var(--amber-bg)', border: '1px solid var(--amber-border)', borderRadius: 'var(--radius-sm)',
  },
  sqlBox: {
    border: '1px solid var(--border-dim)', borderRadius: 'var(--radius-sm)',
    background: 'var(--bg-surface)', overflow: 'hidden',
  },
  sqlHead: {
    display: 'flex', justifyContent: 'space-between', alignItems: 'center', padding: '6px 12px',
    borderBottom: '1px solid var(--border-dim)', fontSize: 11, color: 'var(--text-dim)',
  },
  applyBtn: {
    padding: '3px 9px', background: 'var(--bg-raised)', border: '1px solid var(--border)',
    color: 'var(--text-primary)', borderRadius: 'var(--radius-sm)', cursor: 'pointer', fontSize: 11,
  },
  pre: {
    margin: 0, padding: '10px 12px', fontFamily: 'var(--font-mono)', fontSize: 12,
    color: 'var(--text-primary)', overflowX: 'auto',
  },
  dagGrid: { display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(340px, 1fr))', gap: 12 },
  dagCol: {
    border: '1px solid var(--border-dim)', borderRadius: 'var(--radius-sm)',
    background: 'var(--bg-surface)', minHeight: 220, overflow: 'hidden',
  },
  dagLabel: {
    padding: '6px 12px', borderBottom: '1px solid var(--border-dim)', fontSize: 11,
    fontFamily: 'var(--font-mono)', color: 'var(--text-dim)',
  },
  parityBar: { display: 'flex', flexWrap: 'wrap', gap: 6, fontFamily: 'var(--font-mono)', fontSize: 11 },
  parityTag: {
    padding: '2px 8px', borderRadius: 'var(--radius-sm)', border: '1px solid var(--border-dim)',
    background: 'var(--bg-surface)', color: 'var(--text-secondary)',
  },
  stepList: { display: 'flex', flexDirection: 'column', gap: 4, padding: '8px 12px' },
  stepRow: { display: 'flex', alignItems: 'center', gap: 8, fontFamily: 'var(--font-mono)', fontSize: 11 },
  stepIdx: { color: 'var(--text-dim)', minWidth: 20 },
  stepRule: { color: 'var(--amber)', fontWeight: 600 },
  stepDesc: { color: 'var(--text-secondary)' },
}
