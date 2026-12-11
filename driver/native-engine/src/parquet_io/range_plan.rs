use std::collections::HashSet;
use std::fs::File;
use std::path::Path;
use std::time::Instant;

use crate::parquet_io::pread::{aligned_slab_bytes_for, bloom_matching_rgs, read_byte_ranges, PreadQuery};
use crate::parquet_io::sidecar::{load_sidecar_mmap, SidecarData};

const COALESCE_GAP_BYTES: u64 = 65_536;
const MAX_COALESCED_BYTES: u64 = 4 * 1024 * 1024;
const STRIPED_STREAMS: usize = 16;
const MS_PER_SEC: f64 = 1000.0;
const MIN_DENOM_MS: f64 = 0.001;

pub struct SidecarPlan {
    pub kept_rgs: Vec<i32>,
    pub total_rgs: u32,
    pub coalesced: Vec<(u64, u64)>,
    pub exact_bytes: u64,
    pub slab_bytes: u64,
}

fn coalesce_ranges(mut raw: Vec<(u64, u64)>) -> Vec<(u64, u64)> {
    raw.sort_unstable_by_key(|&(o, _)| o);
    let mut out: Vec<(u64, u64)> = Vec::new();
    for (off, len) in raw {
        let end = off + len;
        if let Some(last) = out.last_mut() {
            let last_end = last.0 + last.1;
            if off <= last_end + COALESCE_GAP_BYTES && end.saturating_sub(last.0) <= MAX_COALESCED_BYTES {
                last.1 = last_end.max(end) - last.0;
                continue;
            }
        }
        out.push((off, len));
    }
    out
}

fn filter_matching_rgs(sc: &SidecarData, fcol: &str, lo: Option<i64>, hi: Option<i64>) -> (HashSet<u32>, HashSet<(u32, u64)>) {
    let (mut rgs, mut rows, mut saw_col) = (HashSet::new(), HashSet::new(), false);
    for p in &sc.pages {
        if p.col == fcol {
            saw_col = true;
            if !p.has_i64 || (lo.is_none_or(|l| p.max_i64 >= l) && hi.is_none_or(|h| p.min_i64 <= h)) {
                (rgs.insert(p.rg), rows.insert((p.rg, p.first_row)));
            }
        }
    }
    if !saw_col { (0..sc.num_row_groups).for_each(|rg| { rgs.insert(rg); }); }
    (rgs, rows)
}

pub fn plan_sidecar_ranges(
    sc_path: &Path,
    fcol: Option<&str>,
    bounds: (Option<i64>, Option<i64>),
    bloom: Option<(&str, &str)>,
    proj_cols: &[&str],
) -> Result<SidecarPlan, String> {
    let sc = load_sidecar_mmap(sc_path)?;
    let mut kept: HashSet<u32> = (0..sc.num_row_groups).collect();
    if let Some((bc, needle)) = bloom { kept = kept.intersection(&bloom_matching_rgs(&sc, bc, needle)?).copied().collect(); }
    let mut row_filter: Option<HashSet<(u32, u64)>> = None;
    if let (Some(fc), true) = (fcol, bounds.0.is_some() || bounds.1.is_some()) {
        let (f_rgs, f_rows) = filter_matching_rgs(&sc, fc, bounds.0, bounds.1);
        kept = kept.intersection(&f_rgs).copied().collect();
        row_filter = Some(f_rows);
    }
    let mut kept_rgs: Vec<i32> = kept.iter().map(|&r| r as i32).collect();
    kept_rgs.sort_unstable();
    let raw: Vec<(u64, u64)> = sc.pages.iter().filter(|p| {
        kept.contains(&p.rg) && (proj_cols.is_empty() || proj_cols.contains(&p.col.as_str())) && row_filter.as_ref().is_none_or(|s| s.contains(&(p.rg, p.first_row)))
    }).map(|p| (p.offset, u64::from(p.compressed_size))).collect();
    let coalesced = coalesce_ranges(raw);
    let exact_bytes: u64 = coalesced.iter().map(|&(_, l)| l).sum();
    Ok(SidecarPlan { kept_rgs, total_rgs: sc.num_row_groups, slab_bytes: aligned_slab_bytes_for(&coalesced), coalesced, exact_bytes })
}

pub fn striped_pread_ranges(pq_path: &Path, ranges: &[(u64, u64)], streams: usize) -> Result<(usize, f64), String> {
    let (file, t0) = (File::open(pq_path).map_err(|e| e.to_string())?, Instant::now());
    if ranges.is_empty() { return Ok((0, 0.0)); }
    let chunk = ranges.len().div_ceil(streams.max(1).min(ranges.len()));
    let total: usize = std::thread::scope(|s| -> Result<usize, String> {
        let hs: Vec<_> = ranges.chunks(chunk).map(|sl| { let f = &file; s.spawn(move || read_byte_ranges(f, sl)) }).collect();
        hs.into_iter().try_fold(0usize, |acc, h| Ok(acc + h.join().map_err(|_| "thread panic".to_string())??))
    })?;
    Ok((total, t0.elapsed().as_secs_f64() * MS_PER_SEC))
}

pub fn run_sidecar_plan_bench(q: &PreadQuery<'_>) -> Result<(), String> {
    let t_p = Instant::now();
    let plan = plan_sidecar_ranges(q.sidecar_path, Some(q.filter_col), (Some(q.lo), Some(q.hi)), None, &[q.filter_col, q.bloom_col, q.val_col])?;
    let plan_us = t_p.elapsed().as_micros();
    let (bytes_1, ms_1) = striped_pread_ranges(q.parquet_path, &plan.coalesced, 1)?;
    let (bytes_16, ms_16) = striped_pread_ranges(q.parquet_path, &plan.coalesced, STRIPED_STREAMS)?;
    let t_neg = Instant::now();
    let neg = plan_sidecar_ranges(q.sidecar_path, None, (None, None), Some((q.bloom_col, q.rare_needle)), &[q.filter_col, q.bloom_col, q.val_col])?;
    let neg_us = t_neg.elapsed().as_micros();
    println!("SIDECAR_PLAN_BENCH plan_us={plan_us} rgs={}/{} coalesced_ranges={} exact_bytes={} slab_4mb_bytes={} io_x={:.2} seq_ms={:.3} striped16_ms={:.3} stripe_x={:.2} neg_bloom_rgs={}/{} neg_plan_us={neg_us} bytes_eq={}", plan.kept_rgs.len(), plan.total_rgs, plan.coalesced.len(), plan.exact_bytes, plan.slab_bytes, (plan.slab_bytes as f64) / (plan.exact_bytes.max(1) as f64), ms_1, ms_16, ms_1 / ms_16.max(MIN_DENOM_MS), neg.kept_rgs.len(), neg.total_rgs, bytes_1 == bytes_16);
    Ok(())
}
