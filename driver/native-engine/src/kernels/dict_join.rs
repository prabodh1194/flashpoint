use std::collections::HashMap;
use std::path::Path;
use std::time::Instant;

use arrow::array::{Array, StringArray};
use arrow::record_batch::RecordBatch;

use crate::digest::{col_dict, col_i64, col_utf8, hash_group_totals, open_projected_reader, scan_parquet_triples};

const BATCH_SIZE: usize = 16_384;
const BUCKET_MOD: i64 = 64;
const NO_MATCH: u32 = u32::MAX;
const MS_PER_SEC: f64 = 1000.0;
const MIN_DENOM_MS: f64 = 0.01;
const REMAP_ENTRY_BYTES: usize = 4;
const HASH_ENTRY_OVERHEAD: usize = 32;

struct DimTable {
    map: HashMap<String, u32>,
    buckets: Vec<usize>,
    seen: Vec<i64>,
    build_bytes: usize,
}

fn load_dim_table(dim_path: &Path) -> Result<DimTable, String> {
    let (mut map, mut buckets, mut seen, mut str_bytes) = (HashMap::new(), Vec::new(), Vec::new(), 0usize);
    scan_parquet_triples(dim_path, ["seen_cnt", "addr", "first_blk"], |s_cnt, addr, f_blk| {
        str_bytes += addr.len() + HASH_ENTRY_OVERHEAD;
        map.insert(addr.to_string(), buckets.len() as u32);
        buckets.push((f_blk.rem_euclid(BUCKET_MOD)) as usize);
        seen.push(s_cnt);
    })?;
    Ok(DimTable { map, buckets, seen, build_bytes: str_bytes })
}

fn read_fact_batches(fact_path: &Path, dict_col: Option<&str>) -> Result<(Vec<RecordBatch>, usize, usize), String> {
    let (reader, ok, ov) = open_projected_reader(fact_path, dict_col, ["to_address", "gas"], BATCH_SIZE, None)?;
    let batches: Result<Vec<_>, _> = reader.collect();
    Ok((batches.map_err(|e| e.to_string())?, ok, ov))
}

fn digest_buckets(agg: Vec<(u64, f64)>) -> String {
    let pairs = agg.into_iter().enumerate().filter(|(_, (c, _))| *c > 0).map(|(b, (c, s))| (format!("b{b:02}"), c, s)).collect();
    hash_group_totals(pairs)
}

fn probe_flat_batches(batches: &[RecordBatch], out_k: usize, out_v: usize, dim: &DimTable) -> Result<(f64, usize, usize, String), String> {
    let t0 = Instant::now();
    let (mut agg, mut probes, mut matches) = (vec![(0u64, 0.0f64); BUCKET_MOD as usize], 0usize, 0usize);
    for b in batches {
        let (ka, va) = (col_utf8(b, out_k)?, col_i64(b, out_v)?);
        for row in 0..b.num_rows() {
            if !ka.is_null(row) && !va.is_null(row) {
                probes += 1;
                if let Some(&d_idx) = dim.map.get(ka.value(row)) {
                    let bkt = dim.buckets[d_idx as usize];
                    (agg[bkt].0 += 1, agg[bkt].1 += (va.value(row) + dim.seen[d_idx as usize]) as f64, matches += 1);
                }
            }
        }
    }
    Ok((t0.elapsed().as_secs_f64() * MS_PER_SEC, probes, matches, digest_buckets(agg)))
}

fn probe_dict_batches(batches: &[RecordBatch], out_k: usize, out_v: usize, dim: &DimTable) -> Result<(f64, usize, usize, usize, String), String> {
    let t0 = Instant::now();
    let (mut agg, mut probes, mut matches, mut max_remap, mut cached_ptr) = (vec![(0u64, 0.0f64); BUCKET_MOD as usize], 0usize, 0usize, 0usize, 0usize);
    let mut remap: Vec<u32> = Vec::new();
    for b in batches {
        let (dict, va) = (col_dict(b, out_k)?, col_i64(b, out_v)?);
        let vals = dict.values().as_any().downcast_ref::<StringArray>().ok_or("dict vals")?;
        if (vals.values().as_ptr() as usize) != cached_ptr {
            cached_ptr = vals.values().as_ptr() as usize;
            remap = (0..vals.len()).map(|i| { probes += 1; dim.map.get(vals.value(i)).copied().unwrap_or(NO_MATCH) }).collect();
            max_remap = max_remap.max(remap.len() * REMAP_ENTRY_BYTES);
        }
        for row in 0..b.num_rows() {
            if !dict.keys().is_null(row) && !va.is_null(row) {
                let d_idx = remap[dict.keys().value(row) as usize];
                if d_idx != NO_MATCH {
                    let bkt = dim.buckets[d_idx as usize];
                    (agg[bkt].0 += 1, agg[bkt].1 += (va.value(row) + dim.seen[d_idx as usize]) as f64, matches += 1);
                }
            }
        }
    }
    Ok((t0.elapsed().as_secs_f64() * MS_PER_SEC, probes, matches, max_remap, digest_buckets(agg)))
}

pub fn run_dict_join_bench(fact_path: &Path, dim_path: &Path) -> Result<(), String> {
    let dim = load_dim_table(dim_path)?;
    let ((fb, fk, fv), (db, dk, dv)) = (read_fact_batches(fact_path, None)?, read_fact_batches(fact_path, Some("to_address"))?);
    let (flat_ms, flat_p, flat_m, flat_sha) = probe_flat_batches(&fb, fk, fv, &dim)?;
    let (dict_ms, dict_p, dict_m, remap_b, dict_sha) = probe_dict_batches(&db, dk, dv, &dim)?;
    if flat_sha != dict_sha || flat_m != dict_m {
        return Err(format!("Join SHA mismatch flat={flat_sha}({flat_m}) dict={dict_sha}({dict_m})"));
    }
    println!(
        "DICT_JOIN_RESULT matches={dict_m} flat_probe_ms={flat_ms:.2} flat_probes={flat_p} dict_probe_ms={dict_ms:.2} dict_probes={dict_p} probe_reduction_x={:.2} probe_speedup_x={:.2} dim_build_bytes={} l1_remap_bytes={remap_b} sha={dict_sha}",
        (flat_p as f64) / (dict_p.max(1) as f64), flat_ms / dict_ms.max(MIN_DENOM_MS), dim.build_bytes
    );
    Ok(())
}
