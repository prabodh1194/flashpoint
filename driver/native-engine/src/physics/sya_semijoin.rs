//! Landauer Zero-Entropy Semi-Join Reduction: Shredded Yannakakis (SYA) + Diamond Lookup & Expand.
//!
//! # Physics & Systems Principle
//!
//! Landauer's principle observes that erasing information dissipates irreversible energy.
//! In analytical query engines, materializing and shuffling `113M` fact tuples across TCP
//! only to discard `98%` of them at a selective dimension join is irreversible computational
//! entropy production.
//!
//! Following **Shredded Yannakakis (SYA)** (Bekkers et al., PVLDB 2025) and **Diamond Hardened
//! Joins — Lookup & Expand** (Birler et al., PVLDB 2024), we split execution into:
//! 1. **Lookup (Semi-Join Bitset Pushdown):** Probe each Parquet row-group's unique
//!    `DictionaryArray<Int32Type>` dictionary entries (`~4,096` strings) once against the
//!    dimension key set, producing a compact L2-resident `u64` bitset over dictionary IDs.
//! 2. **Expand (Payload Materialization):** Decode and aggregate payload columns (`gas`, etc.)
//!    ONLY for rows whose dictionary code passes the bitset, slashing hash probes by orders
//!    of magnitude.
//! 3. **Hybrid Plain-Page Fallback:** If a Parquet chunk falls back from dictionary encoding
//!    to plain `StringArray` (`DataType::Utf8`), [`crate::physics::router::admit_sya_semijoin`]
//!    routes that chunk to an exact per-row lookup against the same `HashSet<String>` so zero
//!    matching rows are ever missed.
//!
//! # Verified References
//! - Rolf Landauer, *"Irreversibility and Heat Generation in the Computing Process"*,
//!   IBM Journal of Research and Development 5(3):183–191, 1961 (`doi:10.1147/rd.53.0183`).
//! - Mihalis Yannakakis, *"Algorithms for Acyclic Database Schemes"*, VLDB 1981, pp. 82–94.
//! - Liese Bekkers, Frank Neven, Stijn Vansummeren, Yisu Remy Wang,
//!   *"Instance-Optimal Acyclic Join Processing Without Regret: Engineering the Yannakakis Algorithm in Column Stores"*
//!   (**Shredded Yannakakis / SYA**), PVLDB 18(8):2413–2426, 2025 (`arXiv:2411.04042`).
//! - Altan Birler, Alfons Kemper, Thomas Neumann,
//!   *"Robust Join Processing with Diamond Hardened Joins"*, PVLDB 17(11):3215–3228, 2024.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::time::Instant;

use arrow::array::{Array, DictionaryArray, Int64Array, StringArray};
use arrow::datatypes::Int32Type;
use arrow::record_batch::RecordBatch;

use crate::digest::{col_i64, hash_group_totals, open_projected_reader};
use crate::physics::router::admit_sya_semijoin;

const BATCH_SIZE: usize = 16_384;
const WORD_BITS: usize = 64;
const MS_PER_SEC: f64 = 1000.0;

/// Result of comparing Eager Expand-then-Join vs SYA Lookup-then-Expand semi-join.
pub struct SyaBenchReport {
    pub matched_rows: usize,
    pub total_rows: usize,
    pub eager_probes: usize,
    pub sya_probes: usize,
    pub eager_ms: f64,
    pub sya_ms: f64,
    pub sha: String,
    pub plain_fallback_admitted: bool,
}

struct SyaState {
    probes: usize,
    matched: usize,
    cached_ptr: usize,
    bits: Vec<u64>,
    totals: HashMap<String, (u64, f64)>,
}

fn tally_survival(totals: &mut HashMap<String, (u64, f64)>, key: &str, payload: i64, matched: &mut usize) {
    let slot = totals.entry(key.to_string()).or_insert((0, 0.0));
    slot.0 += 1;
    slot.1 += payload as f64;
    *matched += 1;
}

fn build_dict_bitset(vals: &StringArray, dim_keys: &HashSet<String>, probes: &mut usize) -> Vec<u64> {
    let mut bits = vec![0u64; vals.len().div_ceil(WORD_BITS)];
    for i in 0..vals.len() {
        *probes += 1;
        if dim_keys.contains(vals.value(i)) { bits[i / WORD_BITS] |= 1u64 << (i % WORD_BITS); }
    }
    bits
}

fn expand_surviving_dict(dict: &DictionaryArray<Int32Type>, vals: &Int64Array, dim_keys: &HashSet<String>, st: &mut SyaState) -> Result<(), String> {
    let dvals = dict.values().as_any().downcast_ref::<StringArray>().ok_or("dict utf8")?;
    let ptr = dvals.values().as_ptr() as usize;
    if ptr != st.cached_ptr { (st.cached_ptr = ptr, st.bits = build_dict_bitset(dvals, dim_keys, &mut st.probes)); }
    for r in 0..dict.len() {
        if !dict.keys().is_null(r) && !vals.is_null(r) {
            let id = dict.keys().value(r) as usize;
            if (st.bits[id / WORD_BITS] & (1u64 << (id % WORD_BITS))) != 0 {
                tally_survival(&mut st.totals, dvals.value(id), vals.value(r), &mut st.matched);
            }
        }
    }
    Ok(())
}

fn expand_plain_utf8(keys: &StringArray, vals: &Int64Array, dim_keys: &HashSet<String>, st: &mut SyaState) {
    for r in 0..keys.len() {
        if !keys.is_null(r) && !vals.is_null(r) {
            st.probes += 1;
            let k = keys.value(r);
            if dim_keys.contains(k) { tally_survival(&mut st.totals, k, vals.value(r), &mut st.matched); }
        }
    }
}

/// Runs SYA Lookup-then-Expand semi-join across batches, automatically falling back per-batch
/// when a Parquet chunk is plain `Utf8` instead of `DictionaryArray<Int32Type>`.
pub fn run_sya_hybrid_semijoin(
    batches: &[RecordBatch],
    k_idx: usize,
    v_idx: usize,
    dim_keys: &HashSet<String>,
    est_selectivity: f64,
) -> Result<(usize, usize, f64, String), String> {
    let t0 = Instant::now();
    let mut st = SyaState { probes: 0, matched: 0, cached_ptr: 0, bits: Vec::new(), totals: HashMap::new() };
    for b in batches {
        let vals = col_i64(b, v_idx)?;
        let dict_opt = b.column(k_idx).as_any().downcast_ref::<DictionaryArray<Int32Type>>();
        if admit_sya_semijoin(dim_keys.len(), est_selectivity, dict_opt.is_some()).admitted {
            expand_surviving_dict(dict_opt.unwrap(), vals, dim_keys, &mut st)?;
        } else if let Some(sa) = b.column(k_idx).as_any().downcast_ref::<StringArray>() {
            expand_plain_utf8(sa, vals, dim_keys, &mut st);
        } else {
            return Err("unexpected key array type in SYA hybrid semijoin".to_string());
        }
    }
    let sha = hash_group_totals(st.totals.into_iter().map(|(k, (c, s))| (k, c, s)).collect());
    Ok((st.probes, st.matched, t0.elapsed().as_secs_f64() * MS_PER_SEC, sha))
}

/// Benchmarks SYA dictionary-bitset semi-join pushdown vs eager UTF-8 join on real Parquet data.
pub fn bench_sya_semijoin(fact_path: &Path, key_col: &str, val_col: &str, dim_keys: &HashSet<String>) -> Result<SyaBenchReport, String> {
    let (r_utf8, uk, uv) = open_projected_reader(fact_path, None, [key_col, val_col], BATCH_SIZE, None)?;
    let utf8_batches: Vec<RecordBatch> = r_utf8.collect::<Result<_, _>>().map_err(|e| e.to_string())?;
    let total_rows: usize = utf8_batches.iter().map(RecordBatch::num_rows).sum();
    let (r_dict, dk, dv) = open_projected_reader(fact_path, Some(key_col), [key_col, val_col], BATCH_SIZE, None)?;
    let dict_batches: Vec<RecordBatch> = r_dict.collect::<Result<_, _>>().map_err(|e| e.to_string())?;
    let (e_probes, e_match, e_ms, e_sha) = run_sya_hybrid_semijoin(&utf8_batches, uk, uv, dim_keys, 1.0)?;
    let est_sel = (e_match as f64) / (total_rows.max(1) as f64);
    let (s_probes, s_match, s_ms, s_sha) = run_sya_hybrid_semijoin(&dict_batches, dk, dv, dim_keys, est_sel)?;
    if e_sha != s_sha || e_match != s_match { return Err(format!("SYA SHA mismatch eager={e_sha} sya={s_sha}")); }
    let plain_fb = admit_sya_semijoin(dim_keys.len(), est_sel, false).admitted;
    Ok(SyaBenchReport {
        matched_rows: s_match, total_rows, eager_probes: e_probes, sya_probes: s_probes,
        eager_ms: e_ms, sya_ms: s_ms, sha: s_sha, plain_fallback_admitted: plain_fb,
    })
}
