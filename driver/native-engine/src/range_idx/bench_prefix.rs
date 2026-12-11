use std::collections::BTreeMap;
use std::path::Path;
use std::time::Instant;

use arrow::array::{Array, Int64Array, TimestampMicrosecondArray};
use arrow::datatypes::DataType;
use arrow::record_batch::RecordBatch;
use parquet::arrow::ProjectionMask;
use parquet::file::metadata::PageIndexPolicy;

use crate::digest::{hash_lines, open_parquet_builder};
use crate::range_idx::prefix_agg::{build_metric, query_metric, KIND_MAX_I64, KIND_MIN_I64, KIND_SUM_I64};

const BITS_PER_BYTE: usize = 8;
const MICROS_PER_SEC: i64 = 1_000_000;
const MS_PER_SEC: f64 = 1000.0;
const MIN_DENOM_MS: f64 = 0.001;
const TWO_SIDES: i64 = 2;

pub fn load_projected_batches(pq_path: &Path, names: &[&str]) -> Result<(Vec<RecordBatch>, Vec<usize>), String> {
    let bld = open_parquet_builder(pq_path, None, PageIndexPolicy::Skip)?;
    let raw: Vec<usize> = names.iter().map(|n| bld.schema().index_of(n).map_err(|e| e.to_string())).collect::<Result<_, _>>()?;
    let mut sorted = raw.clone();
    sorted.sort_unstable();
    let proj = ProjectionMask::roots(bld.parquet_schema(), sorted.clone());
    let batches = bld.with_projection(proj).build().map_err(|e| e.to_string())?.collect::<Result<Vec<_>, _>>().map_err(|e| e.to_string())?;
    let positions = raw.iter().map(|r| sorted.iter().position(|x| x == r).unwrap()).collect();
    Ok((batches, positions))
}

pub fn load_eth_ts_gas(pq_path: &Path) -> Result<(Vec<i64>, Vec<i64>), String> {
    let (batches, pos) = load_projected_batches(pq_path, &["block_timestamp", "gas"])
        .or_else(|_| load_projected_batches(pq_path, &["block_ts", "gas"]))?;
    let (mut ts_v, mut gas_v) = (Vec::new(), Vec::new());
    for b in &batches {
        let (tc, g) = (b.column(pos[0]), b.column(pos[1]).as_any().downcast_ref::<Int64Array>().ok_or("gas i64")?);
        let (ts_a, i64_a, is_ts) = (tc.as_any().downcast_ref::<TimestampMicrosecondArray>(), tc.as_any().downcast_ref::<Int64Array>(), matches!(tc.data_type(), DataType::Timestamp(_, _)));
        (0..b.num_rows()).filter(|&i| !tc.is_null(i) && !g.is_null(i)).for_each(|i| {
            ts_v.push(if is_ts { ts_a.unwrap().value(i) } else { i64_a.unwrap().value(i) * MICROS_PER_SEC });
            gas_v.push(g.value(i));
        });
    }
    Ok((ts_v, gas_v))
}

pub fn scan_1d_bins(ts: &[i64], gas: &[i64], wins: &[(i64, i64)], bkt_us: i64, mut on_hit: impl FnMut(usize, i64)) -> (u64, f64) {
    let (t0, mut bmap) = (Instant::now(), BTreeMap::<i64, Vec<(i64, i64)>>::new());
    for (&t, &g) in ts.iter().zip(gas.iter()) { bmap.entry(t.div_euclid(bkt_us)).or_default().push((t, g)); }
    let mut cmps = 0u64;
    for (wi, &(lo, hi)) in wins.iter().enumerate() {
        for (_, vs) in bmap.range(lo.div_euclid(bkt_us)..=hi.div_euclid(bkt_us)) {
            cmps += vs.len() as u64;
            for &(t, g) in vs { if t >= lo && t < hi { on_hit(wi, g); } }
        }
    }
    (cmps, t0.elapsed().as_secs_f64() * MS_PER_SEC)
}

fn eval_1d_bin_prefix(ts_all: &[i64], gas_all: &[i64], wins: &[(i64, i64)], half_us: i64) -> (Vec<String>, u64, f64) {
    let mut st = vec![(0i64, 0i64, i64::MAX, i64::MIN); wins.len()];
    let (pairs, ms) = scan_1d_bins(ts_all, gas_all, wins, (half_us * TWO_SIDES).max(MICROS_PER_SEC), |wi, g| {
        let e = &mut st[wi];
        (e.0 += 1, e.1 += g, e.2 = e.2.min(g), e.3 = e.3.max(g));
    });
    let lines = st.into_iter().enumerate().filter(|(_, s)| s.0 > 0).map(|(wi, s)| format!("{wi}|{}|{}|{}|{}", s.0, s.1, s.2, s.3)).collect();
    (lines, pairs, ms)
}

fn eval_firas_prefix(ts_all: &[i64], gas_all: &[i64], wins: &[(i64, i64)]) -> Result<(Vec<String>, usize, f64), String> {
    let (t0, mut grp) = (Instant::now(), BTreeMap::<i64, [i64; 4]>::new());
    for (&t, &g) in ts_all.iter().zip(gas_all.iter()) {
        let e = grp.entry(t).or_insert([0, 0, i64::MAX, i64::MIN]);
        (e[0] += 1, e[1] += g, e[2] = e[2].min(g), e[3] = e[3].max(g));
    }
    let ts: Vec<i64> = grp.keys().copied().collect();
    let cols: Vec<[i64; 4]> = grp.into_values().collect();
    let no_n = vec![0u8; ts.len().div_ceil(BITS_PER_BYTE)];
    let m_c = build_metric(KIND_SUM_I64, &cols.iter().map(|c| c[0]).collect::<Vec<_>>(), &no_n)?;
    let m_s = build_metric(KIND_SUM_I64, &cols.iter().map(|c| c[1]).collect::<Vec<_>>(), &no_n)?;
    let m_mn = build_metric(KIND_MIN_I64, &cols.iter().map(|c| c[2]).collect::<Vec<_>>(), &no_n)?;
    let m_mx = build_metric(KIND_MAX_I64, &cols.iter().map(|c| c[3]).collect::<Vec<_>>(), &no_n)?;
    let lines: Vec<String> = wins.iter().enumerate().filter_map(|(wi, &(lo, hi))| {
        let (l, r) = (ts.partition_point(|&t| t < lo), ts.partition_point(|&t| t < hi));
        (r > l).then(|| format!("{wi}|{}|{}|{}|{}", query_metric(&m_c, l, r).1, query_metric(&m_s, l, r).1, query_metric(&m_mn, l, r).1, query_metric(&m_mx, l, r).1))
    }).collect();
    Ok((lines, ts.len(), t0.elapsed().as_secs_f64() * MS_PER_SEC))
}

pub fn run_prefix_bench(pq_path: &Path, n_wins: usize, half_sec: i64) -> Result<(), String> {
    let (ts_all, gas_all) = load_eth_ts_gas(pq_path)?;
    let (min_t, max_t) = (*ts_all.iter().min().ok_or("empty")?, *ts_all.iter().max().ok_or("empty")?);
    let (half_us, span) = (half_sec * MICROS_PER_SEC, (max_t - min_t).max(1));
    let wins: Vec<(i64, i64)> = (0..n_wins).map(|i| { let c = min_t + (span * (i as i64)) / (n_wins.max(1) as i64); (c - half_us, c + half_us) }).collect();
    let (b_lines, pairs, b_ms) = eval_1d_bin_prefix(&ts_all, &gas_all, &wins, half_us);
    let (p_lines, dist_ts, p_ms) = eval_firas_prefix(&ts_all, &gas_all, &wins)?;
    let (b_sha, p_sha) = (hash_lines(&b_lines), hash_lines(&p_lines));
    if b_sha != p_sha { return Err(format!("PREFIX SHA MISMATCH {b_sha} vs {p_sha}")); }
    println!("PREFIX_BENCH rows={} distinct_ts={} windows={} half_sec={} bin_pairs={} prefix_pairs=0 bin_ms={:.2} prefix_ms={:.2} speedup={:.2}x sha={p_sha}", ts_all.len(), dist_ts, n_wins, half_sec, pairs, b_ms, p_ms, b_ms / p_ms.max(MIN_DENOM_MS));
    Ok(())
}
