use std::collections::HashMap;
use std::path::Path;
use std::time::Instant;

use arrow::array::{Array, Int32Array, Int64Array};

use crate::digest::hash_lines;
use crate::range_idx::bench_prefix::load_projected_batches;

const GAS_SHIFT: u32 = 16;
const GAS_MASK: usize = 0x7F;
const STATUS_BITS: u32 = 2;
const STATUS_MASK: usize = 0x3;
const GAS_BITS: u32 = 7;
const BLOCK_MASK: usize = 0x1FFF;
const MAX_DIRECT_SLOTS: usize = 1usize << 22;
const BYTES_PER_MB: f64 = 1_048_576.0;
const MS_PER_SEC: f64 = 1000.0;
const MIN_DENOM_MS: f64 = 0.001;

fn col_i64_opts(col: &dyn Array) -> Result<Vec<Option<i64>>, String> {
    if let Some(a) = col.as_any().downcast_ref::<Int64Array>() { return Ok(a.iter().collect()); }
    if let Some(a) = col.as_any().downcast_ref::<Int32Array>() { return Ok(a.iter().map(|o| o.map(i64::from)).collect()); }
    Err("expected int column".to_string())
}

fn load_bounded_keys(pq_path: &Path) -> Result<(Vec<usize>, Vec<i64>, usize), String> {
    let (batches, pos) = load_projected_batches(pq_path, &["block_number", "receipt_status", "gas"])?;
    let mut triples = Vec::new();
    for b in &batches {
        let (bs, ss, gs) = (col_i64_opts(b.column(pos[0]).as_ref())?, col_i64_opts(b.column(pos[1]).as_ref())?, col_i64_opts(b.column(pos[2]).as_ref())?);
        triples.extend(bs.into_iter().zip(ss).zip(gs).filter_map(|((bk, st), g)| Some((bk?, st?, g?))));
    }
    let min_b = triples.iter().map(|t| t.0).min().ok_or("empty")?;
    let keys: Vec<usize> = triples.iter().map(|&(bk, st, g)| ((((bk - min_b) as usize) & BLOCK_MASK) << (STATUS_BITS + GAS_BITS)) | (((st as usize) & STATUS_MASK) << GAS_BITS) | (((g as usize) >> GAS_SHIFT) & GAS_MASK)).collect();
    let vals: Vec<i64> = triples.into_iter().map(|t| t.2).collect();
    let max_k = keys.iter().copied().max().unwrap_or(0) + 1;
    Ok((keys, vals, max_k))
}

fn digest_kv_pairs(mut pairs: Vec<(usize, u64, i64)>) -> (String, usize) {
    pairs.sort_unstable_by_key(|&(k, _, _)| k);
    let lines: Vec<String> = pairs.iter().map(|&(k, c, s)| format!("{k}|{c}|{s}")).collect();
    (hash_lines(&lines), lines.len())
}

pub fn run_direct_agg_bench(pq_path: &Path, reps: usize) -> Result<(), String> {
    let (keys, vals, slots) = load_bounded_keys(pq_path)?;
    if slots > MAX_DIRECT_SLOTS { return Err(format!("slots {slots} exceeds L3 cap")); }
    let (t_h, mut hm) = (Instant::now(), HashMap::<usize, (u64, i64)>::new());
    for _ in 0..reps { for i in 0..keys.len() { let e = hm.entry(keys[i]).or_insert((0, 0)); (e.0 += 1, e.1 += vals[i]); } }
    let ((h_sha, h_grps), h_ms) = (digest_kv_pairs(hm.into_iter().map(|(k, (c, s))| (k, c, s)).collect()), t_h.elapsed().as_secs_f64() * MS_PER_SEC);
    let (t_d, mut flat) = (Instant::now(), vec![(0u64, 0i64); slots]);
    for _ in 0..reps { for i in 0..keys.len() { let slot = unsafe { flat.get_unchecked_mut(keys[i]) }; (slot.0 += 1, slot.1 += vals[i]); } }
    let ((d_sha, d_grps), d_ms) = (digest_kv_pairs(flat.into_iter().enumerate().filter(|(_, (c, _))| *c > 0).map(|(k, (c, s))| (k, c, s)).collect()), t_d.elapsed().as_secs_f64() * MS_PER_SEC);
    if h_sha != d_sha || h_grps != d_grps { return Err(format!("DIRECT AGG MISMATCH {h_sha} vs {d_sha}")); }
    let arr_mb = (slots * std::mem::size_of::<(u64, i64)>()) as f64 / BYTES_PER_MB;
    println!("DIRECT_AGG_BENCH rows={} groups={} slots={} array_mb={:.2} hashmap_ms={:.2} direct_ms={:.2} speedup={:.2}x sha={d_sha}", keys.len() * reps, d_grps, slots, arr_mb, h_ms, d_ms, h_ms / d_ms.max(MIN_DENOM_MS));
    Ok(())
}
