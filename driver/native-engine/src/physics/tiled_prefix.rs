//! FlashAttention IO-aware L2-tiled shard-local window-broadcast range prefix kernel.
//!
//! # Physics & AI Principle (IO-Aware SRAM Tiling)
//!
//! Standard temporal range-aggregation shuffles `N = 100M` stream rows by timestamp to
//! pre-aggregate on the driver before broadcasting to window partitions. When the stream
//! has tens of millions of unique timestamps (e.g. Polymarket trades), driver collection
//! trips heap ceilings and forces a `100M`-row distributed `HashAggregate` shuffle.
//!
//! Borrowing **FlashAttention**'s IO-aware tiling principle, we flip the duality:
//! 1. Broadcast the compact window vector (`W <= 250,000` windows, `~800 KB–4 MB`) to workers.
//! 2. Stream each local shard's unsorted `(ts, metrics)` in **L2-cache-resident tiles**
//!    of `TILE_ROWS = 16,384` rows (`~128 KB` timestamps + `~1.9 MB` sparse-table scratch).
//! 3. For each tile, sort locally inside L2 SRAM, skip windows outside `[tile_min, tile_max]`
//!    in $O(1)$, binary-search overlapping windows, and fold exact online monoidal running
//!    accumulators `(matched, is_null, acc_bits)` without ever allocating an $O(N \log N)$
//!    DRAM sparse table.
//!
//! # Admission & Fallback
//! Guarded by [`crate::physics::router::admit_tiled_prefix`]: requires `0 < W <= 250,000`
//! and monoidal aggregates (`COUNT`, `SUM`, `MIN`, `MAX`). Falls back to driver-collected
//! `PrefixBroadcastPayload` or `RangeBucketOptimizerRule` otherwise.
//!
//! # Verified References
//! - Tri Dao, Daniel Y. Fu, Stefano Ermon, Atri Rudra, Christopher Ré,
//!   *"FlashAttention: Fast and Memory-Efficient Exact Attention with IO-Awareness"*,
//!   NeurIPS 2022 (`arXiv:2205.14135`).
//! - Tri Dao, *"FlashAttention-2: Faster Attention with Better Parallelism and Work Partitioning"*,
//!   ICLR 2024 (`arXiv:2307.08691`).
//! - Daichi Amagata, Panagiotis Bouros, Nikos Mamoulis, *"FIRAS"* (PACMMOD / SIGMOD 2026).

use std::panic::{catch_unwind, AssertUnwindSafe};

use jni::objects::{JByteArray, JObject};
use jni::sys::jbyteArray;
use jni::JNIEnv;

use crate::kernels::jni_bridge::return_bytes_or_throw;
use crate::range_idx::prefix_agg::{
    build_metric, parse_prefix_wire, parse_windows_wire, query_metric, MetricIdx, RawPrefixWire,
    RawWindowsWire, KIND_MAX_F64, KIND_MAX_I64, KIND_MIN_F64, KIND_MIN_I64, KIND_SUM_F64,
    KIND_SUM_I64,
};

pub const TILE_ROWS: usize = 16_384;
const FLAG_LO_INC: u8 = 1;
const FLAG_HI_INC: u8 = 2;
const BITS_PER_BYTE: usize = 8;
const U32_BYTES: usize = 4;

struct WindowAccum {
    matched: Vec<bool>,
    acc_null: Vec<bool>,
    acc_val: Vec<i64>,
    n_metrics: usize,
}

fn bit_set(bm: &[u8], i: usize) -> bool {
    (bm[i / BITS_PER_BYTE] & (1u8 << (i % BITS_PER_BYTE))) != 0
}

fn fold_monoid(kind: u8, cur_null: bool, cur_val: i64, tile_null: u8, tile_val: i64) -> (bool, i64) {
    if tile_null != 0 {
        return (cur_null, cur_val);
    }
    if cur_null {
        return (false, tile_val);
    }
    let merged = match kind {
        KIND_SUM_I64 => cur_val.wrapping_add(tile_val),
        KIND_SUM_F64 => (f64::from_bits(cur_val as u64) + f64::from_bits(tile_val as u64)).to_bits() as i64,
        KIND_MIN_I64 => cur_val.min(tile_val),
        KIND_MAX_I64 => cur_val.max(tile_val),
        KIND_MIN_F64 => f64::from_bits(cur_val as u64).min(f64::from_bits(tile_val as u64)).to_bits() as i64,
        KIND_MAX_F64 => f64::from_bits(cur_val as u64).max(f64::from_bits(tile_val as u64)).to_bits() as i64,
        _ => cur_val,
    };
    (false, merged)
}

fn build_tile_metrics(shard: &RawPrefixWire, order: &[usize]) -> Result<Vec<MetricIdx>, String> {
    let tlen = order.len();
    let bm_len = tlen.div_ceil(BITS_PER_BYTE);
    let mut built = Vec::with_capacity(shard.kinds.len());
    for m in 0..shard.kinds.len() {
        let mut tvals = vec![0i64; tlen];
        let mut tnulls = vec![0u8; bm_len];
        for (dst, &src) in order.iter().enumerate() {
            if bit_set(&shard.nulls[m], src) {
                tnulls[dst / BITS_PER_BYTE] |= 1u8 << (dst % BITS_PER_BYTE);
            } else {
                tvals[dst] = shard.vals[m][src];
            }
        }
        built.push(build_metric(shard.kinds[m], &tvals, &tnulls)?);
    }
    Ok(built)
}

fn eval_one_tile(
    shard: &RawPrefixWire,
    wins: &RawWindowsWire,
    start: usize,
    end: usize,
    acc: &mut WindowAccum,
) -> Result<(), String> {
    let mut order: Vec<usize> = (start..end).collect();
    order.sort_unstable_by_key(|&i| shard.ts[i]);
    let sorted_ts: Vec<i64> = order.iter().map(|&i| shard.ts[i]).collect();
    let (tile_min, tile_max) = (sorted_ts[0], sorted_ts[sorted_ts.len() - 1]);
    let metrics = build_tile_metrics(shard, &order)?;
    let (lo_inc, hi_inc) = ((shard.flags & FLAG_LO_INC) != 0, (shard.flags & FLAG_HI_INC) != 0);
    for wi in (0..wins.n_wins).filter(|&i| bit_set(&wins.w_valid, i)) {
        if wins.w_hi[wi] < tile_min || wins.w_lo[wi] > tile_max { continue; }
        let l = if lo_inc { sorted_ts.partition_point(|&t| t < wins.w_lo[wi]) } else { sorted_ts.partition_point(|&t| t <= wins.w_lo[wi]) };
        let r = if hi_inc { sorted_ts.partition_point(|&t| t <= wins.w_hi[wi]) } else { sorted_ts.partition_point(|&t| t < wins.w_hi[wi]) };
        if r <= l { continue; }
        acc.matched[wi] = true;
        for (m, midx) in metrics.iter().enumerate() {
            let slot = wi * acc.n_metrics + m;
            let (tn, tv) = query_metric(midx, l, r);
            let (nn, nv) = fold_monoid(shard.kinds[m], acc.acc_null[slot], acc.acc_val[slot], tn, tv);
            (acc.acc_null[slot] = nn, acc.acc_val[slot] = nv);
        }
    }
    Ok(())
}

fn encode_accum_wire(acc: &WindowAccum) -> Vec<u8> {
    let mut out = vec![0u8; U32_BYTES];
    let mut matched = 0u32;
    for (wi, &hit) in acc.matched.iter().enumerate() {
        if !hit { continue; }
        matched += 1;
        out.extend_from_slice(&(wi as u32).to_le_bytes());
        for m in 0..acc.n_metrics {
            let slot = wi * acc.n_metrics + m;
            out.push(u8::from(acc.acc_null[slot]));
            out.extend_from_slice(&acc.acc_val[slot].to_le_bytes());
        }
    }
    out[0..U32_BYTES].copy_from_slice(&matched.to_le_bytes());
    out
}

/// Evaluates broadcast windows against an unsorted shard via L2-resident `16,384`-row tiles.
///
/// Output wire format matches [`crate::range_idx::prefix_agg::query_prefix_windows`] exactly:
/// `[matched: u32]([win_idx: u32]([is_null: u8][val_bits: i64]) * n_metrics)...`.
pub fn eval_shard_windows_tiled(shard_wire: &[u8], win_wire: &[u8]) -> Result<Vec<u8>, String> {
    let (shard, wins) = (parse_prefix_wire(shard_wire)?, parse_windows_wire(win_wire)?);
    let nm = shard.kinds.len();
    let mut acc = WindowAccum { matched: vec![false; wins.n_wins], acc_null: vec![true; wins.n_wins * nm], acc_val: vec![0i64; wins.n_wins * nm], n_metrics: nm };
    let mut start = 0usize;
    while start < shard.ts.len() {
        let end = (start + TILE_ROWS).min(shard.ts.len());
        eval_one_tile(&shard, &wins, start, end, &mut acc)?;
        start = end;
    }
    Ok(encode_accum_wire(&acc))
}

/// JNI entrypoint for Spark 4.0.2 `RangePrefixAggExec` Window-Broadcast Shard-Local mode.
///
/// Wrapped in `catch_unwind` so a Rust panic never aborts the executor JVM.
#[no_mangle]
pub extern "system" fn Java_io_flashpoint_liquid_FlashpointNativeBridge_evalShardWindowsTiled(
    mut env: JNIEnv<'_>,
    _this: JObject<'_>,
    jshard: JByteArray<'_>,
    jwins: JByteArray<'_>,
) -> jbyteArray {
    let guarded = catch_unwind(AssertUnwindSafe(|| -> Result<Vec<u8>, String> {
        let shard = env.convert_byte_array(&jshard).map_err(|e| e.to_string())?;
        let wins = env.convert_byte_array(&jwins).map_err(|e| e.to_string())?;
        eval_shard_windows_tiled(&shard, &wins)
    }));
    return_bytes_or_throw(&mut env, guarded, "evalShardWindowsTiled")
}
