use std::collections::HashMap;
use std::path::Path;
use std::time::Instant;

use arrow::array::{Array, BooleanArray, Int64Array, StringArray};
use arrow::compute::{and, kernels::cmp};
use parquet::arrow::arrow_reader::{ArrowPredicateFn, RowFilter};
use parquet::arrow::ProjectionMask;
use parquet::file::metadata::PageIndexPolicy;

use crate::digest::{col_dict, col_i64, hash_group_totals, open_parquet_builder, open_projected_reader, scan_parquet_triples};

const BATCH_SIZE: usize = 8_192;
const MS_PER_SEC: f64 = 1000.0;
const MIN_DENOM_MS: f64 = 0.01;

pub struct ScanSpec<'a> {
    pub path: &'a Path,
    pub filter_col: &'a str,
    pub group_col: &'a str,
    pub val_col: &'a str,
    pub lo: i64,
    pub hi: i64,
}

fn finalize_agg(agg: HashMap<String, (u64, f64)>, started: Instant, matched: usize) -> (f64, usize, String) {
    let pairs = agg.into_iter().map(|(k, (c, s))| (k, c, s)).collect();
    (started.elapsed().as_secs_f64() * MS_PER_SEC, matched, hash_group_totals(pairs))
}

fn run_naive_utf8_scan(spec: &ScanSpec<'_>) -> Result<(f64, usize, String), String> {
    let t0 = Instant::now();
    let (mut agg, mut matched) = (HashMap::<String, (u64, f64)>::new(), 0usize);
    scan_parquet_triples(spec.path, [spec.filter_col, spec.group_col, spec.val_col], |fv, gv, vv| {
        if fv >= spec.lo && fv <= spec.hi {
            let e = agg.entry(gv.to_string()).or_insert((0, 0.0));
            (e.0 += 1, e.1 += vv as f64, matched += 1);
        }
    })?;
    Ok(finalize_agg(agg, t0, matched))
}

fn build_range_filter(spec: &ScanSpec<'_>) -> Result<RowFilter, String> {
    let bld = open_parquet_builder(spec.path, None, PageIndexPolicy::Required)?;
    let fi = bld.schema().index_of(spec.filter_col).map_err(|e| e.to_string())?;
    let (lo, hi) = (spec.lo, spec.hi);
    let predicate = ArrowPredicateFn::new(ProjectionMask::roots(bld.parquet_schema(), [fi]), move |batch| {
        let col = batch.column(0);
        let res: BooleanArray = and(&cmp::gt_eq(col, &Int64Array::new_scalar(lo))?, &cmp::lt_eq(col, &Int64Array::new_scalar(hi))?)?;
        Ok(res)
    });
    Ok(RowFilter::new(vec![Box::new(predicate)]))
}

fn run_late_mat_dict_scan(spec: &ScanSpec<'_>) -> Result<(f64, usize, String), String> {
    let t0 = Instant::now();
    let rf = build_range_filter(spec)?;
    let (reader, out_gi, out_vi) = open_projected_reader(
        spec.path, Some(spec.group_col), [spec.group_col, spec.val_col], BATCH_SIZE, Some((PageIndexPolicy::Required, rf)),
    )?;
    let (mut agg, mut matched) = (HashMap::<String, (u64, f64)>::new(), 0usize);
    for b in reader.flatten() {
        let (dict, va) = (col_dict(&b, out_gi)?, col_i64(&b, out_vi)?);
        let vals = dict.values().as_any().downcast_ref::<StringArray>().ok_or("dict utf8")?;
        let mut local = vec![(0u64, 0.0f64); vals.len()];
        for i in 0..b.num_rows() {
            if !dict.keys().is_null(i) && !va.is_null(i) {
                let s = &mut local[dict.keys().value(i) as usize];
                (s.0 += 1, s.1 += va.value(i) as f64, matched += 1);
            }
        }
        for (k, (c, s)) in local.into_iter().enumerate().filter(|(_, (c, _))| *c > 0) {
            let e = agg.entry(vals.value(k).to_string()).or_insert((0, 0.0));
            (e.0 += c, e.1 += s);
        }
    }
    Ok(finalize_agg(agg, t0, matched))
}

pub fn run_bench(spec: &ScanSpec<'_>) -> Result<(), String> {
    let (naive_ms, naive_rows, naive_sha) = run_naive_utf8_scan(spec)?;
    let (fast_ms, fast_rows, fast_sha) = run_late_mat_dict_scan(spec)?;
    if naive_sha != fast_sha || naive_rows != fast_rows {
        return Err(format!("Parquet scan SHA mismatch naive={naive_sha}({naive_rows}) fast={fast_sha}({fast_rows})"));
    }
    let speedup = naive_ms / fast_ms.max(MIN_DENOM_MS);
    println!("PARQUET_SCAN_RESULT matched_rows={fast_rows} naive_utf8_ms={naive_ms:.2} late_mat_dict_ms={fast_ms:.2} speedup_x={speedup:.2} sha={fast_sha}");
    Ok(())
}
