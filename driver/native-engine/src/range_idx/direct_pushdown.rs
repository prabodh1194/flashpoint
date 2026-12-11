use std::collections::HashMap;
use std::path::Path;

use crate::kernels::liquid_col::{col_cache_path, ensure_columns_cached, BlkMeta, LiquidColMmap, TAG_F64, TAG_I64};
use crate::kernels::wire_encode::{matching_block_rows, write_null_bitmap};

pub const AGG_COUNT_STAR: u8 = 0;
pub const AGG_COUNT_COL: u8 = 1;
pub const AGG_SUM_I64: u8 = 2;
pub const AGG_SUM_F64: u8 = 3;
pub const AGG_MIN_I64: u8 = 4;
pub const AGG_MAX_I64: u8 = 5;
pub const AGG_MIN_F64: u8 = 6;
pub const AGG_MAX_F64: u8 = 7;

const MAX_DIRECT_SLOTS: usize = 1usize << 22;

pub struct DirectPushdownReq {
    pub pq_path: String,
    pub liquid_dir: String,
    pub group_cols: Vec<String>,
    pub agg_specs: Vec<(u8, String)>,
    pub filter_col: Option<String>,
    pub min_val: Option<i64>,
    pub max_val: Option<i64>,
}

struct ColBundle<'a> {
    gcols: &'a [LiquidColMmap],
    acols: &'a [Option<&'a LiquidColMmap>],
    fcol: Option<&'a LiquidColMmap>,
    req: &'a DirectPushdownReq,
}

#[derive(Clone)]
struct AggCell {
    nn: u64,
    i_val: i64,
    f_val: f64,
}

fn init_cells(specs: &[(u8, String)]) -> Vec<AggCell> {
    specs.iter().map(|&(k, _)| match k {
        AGG_MIN_I64 => AggCell { nn: 0, i_val: i64::MAX, f_val: 0.0 },
        AGG_MAX_I64 => AggCell { nn: 0, i_val: i64::MIN, f_val: 0.0 },
        AGG_MIN_F64 => AggCell { nn: 0, i_val: 0, f_val: f64::INFINITY },
        AGG_MAX_F64 => AggCell { nn: 0, i_val: 0, f_val: f64::NEG_INFINITY },
        _ => AggCell { nn: 0, i_val: 0, f_val: 0.0 },
    }).collect()
}

fn update_cells(cells: &mut [AggCell], ctx: &ColBundle<'_>, a_metas: &[Option<BlkMeta>], idx: usize) {
    for (ci, &(kind, _)) in ctx.req.agg_specs.iter().enumerate() {
        let c = &mut cells[ci];
        if kind == AGG_COUNT_STAR { (c.i_val += 1, c.nn += 1); continue; }
        let (col, m) = (ctx.acols[ci].unwrap(), a_metas[ci].as_ref().unwrap());
        if col.is_null(m, idx) { continue; }
        c.nn += 1;
        let raw = col.unpack_i64(m, idx);
        match kind {
            AGG_COUNT_COL => c.i_val += 1,
            AGG_SUM_I64 => c.i_val = c.i_val.wrapping_add(raw),
            AGG_SUM_F64 => c.f_val += f64::from_bits(raw as u64),
            AGG_MIN_I64 => c.i_val = c.i_val.min(raw),
            AGG_MAX_I64 => c.i_val = c.i_val.max(raw),
            AGG_MIN_F64 => c.f_val = c.f_val.min(f64::from_bits(raw as u64)),
            AGG_MAX_F64 => c.f_val = c.f_val.max(f64::from_bits(raw as u64)),
            _ => (),
        }
    }
}

fn domain_layout(gcols: &[LiquidColMmap]) -> Option<(Vec<(i64, usize, usize)>, usize)> {
    let (mut spans, mut total) = (Vec::with_capacity(gcols.len()), 1usize);
    for col in gcols {
        let (mut lo, mut hi, mut any_n) = (i64::MAX, i64::MIN, false);
        for b in 0..col.n_blks {
            let m = col.blk(b);
            if m.null_cnt > 0 { any_n = true; }
            if (m.null_cnt as usize) < m.rows { (lo = lo.min(m.min_v), hi = hi.max(m.max_v)); }
        }
        let span_u = if lo > hi { 1usize } else { usize::try_from(hi.checked_sub(lo)? + 1 + i64::from(any_n)).ok()? };
        total = total.checked_mul(span_u)?;
        if total > MAX_DIRECT_SLOTS { return None; }
        spans.push((lo, usize::from(any_n), span_u));
    }
    let mut strides = vec![1usize; spans.len()];
    for i in (0..spans.len().saturating_sub(1)).rev() { strides[i] = strides[i + 1] * spans[i + 1].2; }
    Some((spans.into_iter().zip(strides).map(|((lo, n_off, _), st)| (lo, n_off, st)).collect(), total))
}

fn for_each_surviving(ctx: &ColBundle<'_>, mut on_row: impl FnMut(&[BlkMeta], &[Option<BlkMeta>], usize)) {
    let mut rows = Vec::new();
    for b in 0..ctx.gcols[0].n_blks {
        rows.clear();
        matching_block_rows(ctx.fcol, &ctx.gcols[0], b, (ctx.req.min_val, ctx.req.max_val), &mut rows);
        if rows.is_empty() { continue; }
        let g_metas: Vec<BlkMeta> = ctx.gcols.iter().map(|g| g.blk(b)).collect();
        let a_metas: Vec<Option<BlkMeta>> = ctx.acols.iter().map(|a| a.map(|c| c.blk(b))).collect();
        for &i in &rows { on_row(&g_metas, &a_metas, i); }
    }
}

fn encode_agg_result(groups: &[(Vec<Option<i64>>, Vec<AggCell>)], specs: &[(u8, String)], n_g: usize) -> Vec<u8> {
    let mut buf = Vec::new();
    [&(groups.len() as u32).to_le_bytes()[..], &((n_g + specs.len()) as u32).to_le_bytes()].iter().for_each(|s| buf.extend_from_slice(s));
    for gi in 0..n_g {
        let nulls: Vec<bool> = groups.iter().map(|(k, _)| k[gi].is_none()).collect();
        buf.push(TAG_I64);
        write_null_bitmap(&mut buf, &nulls);
        groups.iter().for_each(|(k, _)| buf.extend_from_slice(&k[gi].unwrap_or(0).to_le_bytes()));
    }
    for (ai, &(kind, _)) in specs.iter().enumerate() {
        let is_f = matches!(kind, AGG_SUM_F64 | AGG_MIN_F64 | AGG_MAX_F64);
        let nulls: Vec<bool> = groups.iter().map(|(_, cs)| cs[ai].nn == 0 && !matches!(kind, AGG_COUNT_STAR | AGG_COUNT_COL)).collect();
        buf.push(if is_f { TAG_F64 } else { TAG_I64 });
        write_null_bitmap(&mut buf, &nulls);
        groups.iter().for_each(|(_, cs)| buf.extend_from_slice(&(if is_f { cs[ai].f_val.to_bits() as i64 } else { cs[ai].i_val }).to_le_bytes()));
    }
    buf
}

fn run_direct_fast(ctx: &ColBundle<'_>, layout: &[(i64, usize, usize)], slots: usize) -> Vec<(Vec<Option<i64>>, Vec<AggCell>)> {
    let (mut active, mut keys_out, mut table) = (vec![false; slots], vec![Vec::new(); slots], vec![init_cells(&ctx.req.agg_specs); slots]);
    for_each_surviving(ctx, |gm, am, i| {
        let mut slot = 0usize;
        for (gi, g) in ctx.gcols.iter().enumerate() {
            let (lo, n_off, stride) = layout[gi];
            let d = if g.is_null(&gm[gi], i) { 0 } else { n_off + ((g.unpack_i64(&gm[gi], i) - lo) as usize) };
            slot += d * stride;
        }
        if !active[slot] { active[slot] = true; keys_out[slot] = ctx.gcols.iter().enumerate().map(|(gi, g)| (!g.is_null(&gm[gi], i)).then(|| g.unpack_i64(&gm[gi], i))).collect(); }
        update_cells(&mut table[slot], ctx, am, i);
    });
    active.into_iter().enumerate().filter(|&(_, a)| a).map(|(s, _)| (std::mem::take(&mut keys_out[s]), std::mem::take(&mut table[s]))).collect()
}

fn run_hash_fallback(ctx: &ColBundle<'_>) -> Vec<(Vec<Option<i64>>, Vec<AggCell>)> {
    let mut map: HashMap<Vec<Option<i64>>, Vec<AggCell>> = HashMap::new();
    for_each_surviving(ctx, |gm, am, i| {
        let key: Vec<Option<i64>> = ctx.gcols.iter().enumerate().map(|(gi, g)| (!g.is_null(&gm[gi], i)).then(|| g.unpack_i64(&gm[gi], i))).collect();
        update_cells(map.entry(key).or_insert_with(|| init_cells(&ctx.req.agg_specs)), ctx, am, i);
    });
    map.into_iter().collect()
}

fn open_agg_col(ldir: &Path, pq: &Path, kind: u8, col: &str) -> Result<Option<LiquidColMmap>, String> {
    if kind == AGG_COUNT_STAR { return Ok(None); }
    Ok(Some(LiquidColMmap::open(&col_cache_path(ldir, pq, col)?)?))
}

pub fn eval_direct_agg_pushdown(req: &DirectPushdownReq) -> Result<Vec<u8>, String> {
    if req.group_cols.is_empty() { return Err("group_cols empty".to_string()); }
    let (pq, ldir) = (Path::new(&req.pq_path), Path::new(&req.liquid_dir));
    let mut needed: Vec<String> = req.group_cols.iter().chain(req.agg_specs.iter().filter(|(k, _)| *k != AGG_COUNT_STAR).map(|(_, c)| c)).chain(req.filter_col.iter()).cloned().collect();
    needed.dedup();
    ensure_columns_cached(pq, ldir, &needed)?;
    let gcols: Vec<_> = req.group_cols.iter().map(|c| LiquidColMmap::open(&col_cache_path(ldir, pq, c)?)).collect::<Result<_, _>>()?;
    let a_owned: Vec<_> = req.agg_specs.iter().map(|(k, c)| open_agg_col(ldir, pq, *k, c)).collect::<Result<_, _>>()?;
    let acols: Vec<Option<&LiquidColMmap>> = a_owned.iter().map(|o| o.as_ref()).collect();
    let f_owned = if let (Some(fc), true) = (&req.filter_col, req.min_val.is_some() || req.max_val.is_some()) { Some(LiquidColMmap::open(&col_cache_path(ldir, pq, fc)?)?) } else { None };
    let ctx = ColBundle { gcols: &gcols, acols: &acols, fcol: f_owned.as_ref(), req };
    let groups = match domain_layout(&gcols) {
        Some((layout, slots)) => run_direct_fast(&ctx, &layout, slots),
        None => run_hash_fallback(&ctx),
    };
    Ok(encode_agg_result(&groups, &req.agg_specs, gcols.len()))
}
