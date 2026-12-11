use std::path::Path;
use std::time::Instant;

use crate::digest::hash_lines;
use crate::range_idx::bench_prefix::{load_eth_ts_gas, scan_1d_bins};

const HINT_BITS: usize = 12;
const MICROS_PER_SEC: i64 = 1_000_000;
const MS_PER_SEC: f64 = 1000.0;
const MIN_DENOM_MS: f64 = 0.001;
const GROUP_MOD: i64 = 64;
const TWO_SIDES: i64 = 2;

struct HintIndex {
    min_t: i64,
    span: i64,
    interior: Vec<Vec<Vec<u32>>>,
    boundary: Vec<Vec<Vec<(u32, i64, i64)>>>,
}

impl HintIndex {
    fn quant(&self, t: i64) -> usize {
        let max_q = (1usize << HINT_BITS) - 1;
        if t <= self.min_t { return 0; }
        let rel = (t - self.min_t) as i128;
        let scaled = (rel * (max_q as i128)) / (self.span as i128);
        (scaled as usize).min(max_q)
    }

    fn build(wins: &[(i64, i64)], min_t: i64, max_t: i64) -> Self {
        let mut idx = Self {
            min_t,
            span: (max_t - min_t).max(1),
            interior: (0..=HINT_BITS).map(|l| vec![Vec::new(); 1usize << (HINT_BITS - l)]).collect(),
            boundary: (0..=HINT_BITS).map(|l| vec![Vec::new(); 1usize << (HINT_BITS - l)]).collect(),
        };
        for (wi, &(lo, hi)) in wins.iter().enumerate() {
            idx.insert_interval(wi as u32, lo, hi);
        }
        idx
    }

    fn insert_interval(&mut self, wi: u32, lo: i64, hi: i64) {
        let (mut a, mut b) = (self.quant(lo), self.quant(hi));
        if a == b { self.boundary[0][a].push((wi, lo, hi)); return; }
        self.boundary[0][a].push((wi, lo, hi));
        self.boundary[0][b].push((wi, lo, hi));
        if b > a + 1 {
            let (mut l, mut r, mut lvl) = (a + 1, b - 1, 0usize);
            while l <= r && lvl <= HINT_BITS {
                if (l & 1) == 1 { self.interior[lvl][l].push(wi); l += 1; }
                if l <= r && (r & 1) == 0 { self.interior[lvl][r].push(wi); if r == 0 { break; } r -= 1; }
                if l > r { break; }
                (l >>= 1, r >>= 1, lvl += 1);
            }
        }
        let _ = (&mut a, &mut b);
    }

    fn probe_point(&self, t: i64, gas: i64, acc: &mut [(u64, i64)], cmps: &mut u64, skipped: &mut u64) {
        let mut p = self.quant(t);
        for &(wi, lo, hi) in &self.boundary[0][p] {
            *cmps += 1;
            if t >= lo && t < hi { let e = &mut acc[(wi as usize) % (GROUP_MOD as usize)]; (e.0 += 1, e.1 += gas); }
        }
        for lvl in 0..=HINT_BITS {
            for &wi in &self.interior[lvl][p] {
                *skipped += 1;
                let e = &mut acc[(wi as usize) % (GROUP_MOD as usize)];
                (e.0 += 1, e.1 += gas);
            }
            p >>= 1;
        }
    }
}

pub fn run_hint_bench(pq_path: &Path, n_wins: usize, half_sec: i64) -> Result<(), String> {
    let (ts, gas) = load_eth_ts_gas(pq_path)?;
    let (min_t, max_t) = (*ts.iter().min().ok_or("empty")?, *ts.iter().max().ok_or("empty")?);
    let (half_us, span) = (half_sec * MICROS_PER_SEC, (max_t - min_t).max(1));
    let wins: Vec<(i64, i64)> = (0..n_wins).map(|i| { let c = min_t + (span * (i as i64)) / (n_wins.max(1) as i64); (c - half_us, c + half_us) }).collect();
    let mut b_acc = vec![(0u64, 0i64); GROUP_MOD as usize];
    let (b_cmps, b_ms) = scan_1d_bins(&ts, &gas, &wins, (half_us * TWO_SIDES).max(MICROS_PER_SEC), |wi, g| { let e = &mut b_acc[wi % (GROUP_MOD as usize)]; (e.0 += 1, e.1 += g); });
    let (t_h0, hint) = (Instant::now(), HintIndex::build(&wins, min_t, max_t));
    let (mut h_acc, mut h_cmps, mut h_skip) = (vec![(0u64, 0i64); GROUP_MOD as usize], 0u64, 0u64);
    ts.iter().zip(gas.iter()).for_each(|(&t, &g)| hint.probe_point(t, g, &mut h_acc, &mut h_cmps, &mut h_skip));
    let h_ms = t_h0.elapsed().as_secs_f64() * MS_PER_SEC;
    let fmt = |v: &[(u64, i64)]| hash_lines(&v.iter().enumerate().map(|(i, (c, s))| format!("{i}|{c}|{s}")).collect::<Vec<_>>());
    let (b_sha, h_sha) = (fmt(&b_acc), fmt(&h_acc));
    if b_sha != h_sha { return Err(format!("HINT SHA MISMATCH {b_sha} vs {h_sha}")); }
    println!("HINT_BENCH rows={} windows={} half_sec={} bin_cmps={} hint_cmps={} interior_no_cmp={} bin_ms={:.2} hint_ms={:.2} speedup={:.2}x sha={h_sha}", ts.len(), n_wins, half_sec, b_cmps, h_cmps, h_skip, b_ms, h_ms, b_ms / h_ms.max(MIN_DENOM_MS));
    Ok(())
}
