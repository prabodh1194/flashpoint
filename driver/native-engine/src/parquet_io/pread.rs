use std::collections::HashSet;
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::time::Instant;

use crate::parquet_io::sidecar::{load_sidecar_mmap, sbbf_check, PageEntry, SidecarData};

const SLAB_BYTES: u64 = 4 * 1024 * 1024;
const MS_PER_SEC: f64 = 1000.0;

pub struct PreadQuery<'a> {
    pub parquet_path: &'a Path,
    pub sidecar_path: &'a Path,
    pub filter_col: &'a str,
    pub val_col: &'a str,
    pub lo: i64,
    pub hi: i64,
    pub bloom_col: &'a str,
    pub rare_needle: &'a str,
}

pub fn bloom_matching_rgs(sidecar: &SidecarData, col: &str, needle: &str) -> Result<HashSet<u32>, String> {
    let mut hits = HashSet::new();
    for rg in 0..sidecar.num_row_groups {
        match sidecar.blooms.get(&(rg, col.to_string())) {
            Some(raw) if !sbbf_check(raw, needle.as_bytes()) => (),
            _ => {
                hits.insert(rg);
            }
        }
    }
    Ok(hits)
}

fn select_surviving_pages<'a>(
    sidecar: &'a SidecarData,
    q: &PreadQuery<'_>,
) -> (Vec<&'a PageEntry>, usize) {
    let mut surviving_rows: HashSet<(u32, u64)> = HashSet::new();
    let mut filter_pages_total = 0usize;
    for p in &sidecar.pages {
        if p.col == q.filter_col {
            filter_pages_total += 1;
            if !p.has_i64 || (p.max_i64 >= q.lo && p.min_i64 <= q.hi) {
                surviving_rows.insert((p.rg, p.first_row));
            }
        }
    }
    let proj_set: HashSet<&str> = [q.filter_col, q.bloom_col, q.val_col].into_iter().collect();
    let ranges = sidecar
        .pages
        .iter()
        .filter(|p| proj_set.contains(p.col.as_str()) && surviving_rows.contains(&(p.rg, p.first_row)))
        .collect();
    (ranges, filter_pages_total)
}

pub fn read_byte_ranges(file: &File, ranges: &[(u64, u64)]) -> Result<usize, String> {
    let (mut total_bytes, mut buf) = (0usize, Vec::new());
    for &(off, len) in ranges {
        buf.resize(len as usize, 0);
        file.read_exact_at(&mut buf, off).map_err(|e| e.to_string())?;
        total_bytes += len as usize;
    }
    Ok(total_bytes)
}

fn pread_exact_ranges(file: &File, pages: &[&PageEntry]) -> Result<(usize, f64), String> {
    let t0 = Instant::now();
    let ranges: Vec<(u64, u64)> = pages.iter().map(|p| (p.offset, u64::from(p.compressed_size))).collect();
    let total_bytes = read_byte_ranges(file, &ranges)?;
    Ok((total_bytes, t0.elapsed().as_secs_f64() * MS_PER_SEC))
}

pub fn aligned_slab_bytes_for(ranges: &[(u64, u64)]) -> u64 {
    let mut slabs: HashSet<u64> = HashSet::new();
    for &(off, len) in ranges {
        for s in (off / SLAB_BYTES)..=((off + len) / SLAB_BYTES) {
            slabs.insert(s);
        }
    }
    (slabs.len() as u64) * SLAB_BYTES
}

fn aligned_slab_bytes(file_len: u64, pages: &[&PageEntry]) -> u64 {
    let ranges: Vec<(u64, u64)> = pages.iter().map(|p| (p.offset, u64::from(p.compressed_size))).collect();
    aligned_slab_bytes_for(&ranges).min(file_len)
}

pub fn bench_sidecar_pread(q: &PreadQuery<'_>) -> Result<(), String> {
    let t_sc = Instant::now();
    let sidecar = load_sidecar_mmap(q.sidecar_path)?;
    let (mmap_us, t_bl) = (t_sc.elapsed().as_micros(), Instant::now());
    let bloom_hits = bloom_matching_rgs(&sidecar, q.bloom_col, q.rare_needle)?;
    let bloom_us = t_bl.elapsed().as_micros();
    let (ranges, total_fp) = select_surviving_pages(&sidecar, q);
    let file = File::open(q.parquet_path).map_err(|e| e.to_string())?;
    let (exact_b, pread_ms) = pread_exact_ranges(&file, &ranges)?;
    let slab_b = aligned_slab_bytes(file.metadata().map_err(|e| e.to_string())?.len(), &ranges);
    let (lo_b, hi_b) = sidecar.int_bounds.get(q.filter_col).copied().unwrap_or((0, 0));
    println!(
        "SIDECAR_PREAD_RESULT sidecar_mmap_us={mmap_us} footer_bytes={} rgs={} int_bounds={lo_b}..{hi_b} bloom_us={bloom_us} bloom_rgs_kept={}/{} filter_pages_total={total_fp} kept_page_ranges={} exact_pread_bytes={exact_b} slab_4mb_bytes={slab_b} io_reduction_x={:.2} direct_pread_ms={pread_ms:.2}",
        sidecar.footer_len, sidecar.num_row_groups, bloom_hits.len(), sidecar.num_row_groups, ranges.len(), (slab_b as f64) / (exact_b.max(1) as f64)
    );
    Ok(())
}
