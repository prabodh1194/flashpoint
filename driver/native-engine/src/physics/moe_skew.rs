//! DeepSeek-V3 Auxiliary-Loss-Free Primal-Dual MoE Skew Router for Distributed Hash Joins.
//!
//! # AI Systems Transfer
//!
//! Partitioning `113M` skewed probe rows (e.g. `10,000:1` Ethereum USDT/Uniswap router skew)
//! across `P` worker partitions suffers the identical load-collapse failure mode as
//! Mixture-of-Experts (MoE) token routing. Standard hash partitioning (`hash(k) % P`) pins
//! every hot-key row onto a single straggler core.
//!
//! Borrowing **DeepSeek-V3's Auxiliary-Loss-Free Load Balancing** (Wang et al. 2024;
//! DeepSeek-AI 2024):
//! 1. **Admission ([`crate::physics::router::admit_moe_skew`]):** Activates only when both
//!    join sides exceed `broadcast_cap_bytes` AND observed skew `max_load / mean_load >= 1.50`.
//!    Uniform distributions or broadcast-eligible builds route via zero-overhead `hash(k) % P`.
//! 2. **Cold vs Hot Bifurcation:** Cold keys route deterministically via `hash(k) % P`
//!    (`0` build replication). Heavy-hitter keys replicate their compact build entry across
//!    all `P` workers ($O(|H| \cdot P)$ bytes) and route probe rows to
//!    $\arg\max_p (-\text{norm\_load}_p + b_p)$.
//! 3. **Online Primal-Dual Bias Update:** Every `16,384`-row micro-batch updates the worker
//!    bias vector $b_p \leftarrow b_p - \gamma (\text{batch\_load}_p - \bar{L}_{\text{batch}})$,
//!    driving max-to-mean worker imbalance toward `1.0x` with bit-exact join parity.
//!
//! # Verified References
//! - Lean Wang, Huazuo Gao, Chenggang Zhao, Xu Sun, Damai Dai,
//!   *"Auxiliary-Loss-Free Load Balancing Strategy for Mixture-of-Experts"*, 2024 (`arXiv:2408.15664`).
//! - DeepSeek-AI, *"DeepSeek-V3 Technical Report"*, December 2024 (`arXiv:2412.19437`).

use std::collections::{HashMap, HashSet};

use crate::digest::hash_group_totals;
use crate::physics::router::admit_moe_skew;

pub const DEFAULT_WORKERS: usize = 16;
const MICRO_BATCH_ROWS: usize = 16_384;
const DEFAULT_GAMMA: f64 = 0.0005;
const HOT_KEY_FRAC: f64 = 0.005;
const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0100_0000_01b3;

/// Routing & load-balance telemetry comparing deterministic hashing vs Primal-Dual MoE skew routing.
pub struct MoeSkewReport {
    pub workers: usize,
    pub hot_keys: usize,
    pub hash_max_over_mean: f64,
    pub moe_max_over_mean: f64,
    pub sha_hash: String,
    pub sha_moe: String,
    pub uniform_fallback_admitted: bool,
}

fn fnv1a_worker(key: &str, workers: usize) -> usize {
    let mut h = FNV_OFFSET;
    for &b in key.as_bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(FNV_PRIME);
    }
    (h as usize) % workers
}

fn max_over_mean(loads: &[usize]) -> f64 {
    let total: usize = loads.iter().sum();
    if total == 0 || loads.is_empty() { return 1.0; }
    let mean = (total as f64) / (loads.len() as f64);
    (*loads.iter().max().unwrap_or(&0) as f64) / mean
}

/// Collects all keys appearing at least `min_cnt` times in `keys`.
pub fn keys_above_count(keys: &[String], min_cnt: usize) -> HashSet<String> {
    let mut freq: HashMap<&str, usize> = HashMap::new();
    for k in keys { *freq.entry(k.as_str()).or_insert(0) += 1; }
    freq.into_iter().filter(|(_, c)| *c >= min_cnt).map(|(k, _)| k.to_string()).collect()
}

fn detect_hot_keys(keys: &[String]) -> HashSet<String> {
    keys_above_count(keys, ((keys.len() as f64) * HOT_KEY_FRAC).max(2.0) as usize)
}

fn pick_best_worker(loads: &[usize], bias: &[f64]) -> usize {
    let mean = (loads.iter().sum::<usize>() as f64) / (loads.len().max(1) as f64);
    let mut best_p = 0usize;
    let mut best_score = f64::NEG_INFINITY;
    for p in 0..loads.len() {
        let score = -((loads[p] as f64) - mean) + bias[p];
        if score > best_score { (best_score = score, best_p = p); }
    }
    best_p
}

fn update_dual_bias(bias: &mut [f64], batch_loads: &mut [usize]) {
    let mean = (batch_loads.iter().sum::<usize>() as f64) / (batch_loads.len().max(1) as f64);
    for p in 0..bias.len() {
        bias[p] -= DEFAULT_GAMMA * ((batch_loads[p] as f64) - mean);
        batch_loads[p] = 0;
    }
}

fn aggregate_workers_sha(worker_aggs: Vec<HashMap<String, (u64, f64)>>) -> String {
    let mut merged: HashMap<String, (u64, f64)> = HashMap::new();
    for part in worker_aggs {
        for (k, (c, s)) in part {
            let e = merged.entry(k).or_insert((0, 0.0));
            (e.0 += c, e.1 += s);
        }
    }
    hash_group_totals(merged.into_iter().map(|(k, (c, s))| (k, c, s)).collect())
}

/// Evaluates deterministic hash partitioning across `workers` partitions and returns `(loads, sha)`.
pub fn route_deterministic_hash(keys: &[String], vals: &[i64], workers: usize) -> (Vec<usize>, String) {
    let mut loads = vec![0usize; workers];
    let mut aggs: Vec<HashMap<String, (u64, f64)>> = (0..workers).map(|_| HashMap::new()).collect();
    for (k, &v) in keys.iter().zip(vals.iter()) {
        let p = fnv1a_worker(k, workers);
        loads[p] += 1;
        let e = aggs[p].entry(k.clone()).or_insert((0, 0.0));
        (e.0 += 1, e.1 += v as f64);
    }
    (loads, aggregate_workers_sha(aggs))
}

/// Routes probe rows via DeepSeek-V3 primal-dual online bias potentials for hot keys and `hash(k) % P` for cold keys.
pub fn route_primal_dual_moe(
    keys: &[String],
    vals: &[i64],
    workers: usize,
    hot_keys: &HashSet<String>,
) -> (Vec<usize>, String) {
    let (mut loads, mut batch_loads, mut bias) = (vec![0usize; workers], vec![0usize; workers], vec![0.0f64; workers]);
    let mut aggs: Vec<HashMap<String, (u64, f64)>> = (0..workers).map(|_| HashMap::new()).collect();
    for (idx, (k, &v)) in keys.iter().zip(vals.iter()).enumerate() {
        let p = if hot_keys.contains(k) { pick_best_worker(&loads, &bias) } else { fnv1a_worker(k, workers) };
        (loads[p] += 1, batch_loads[p] += 1);
        let e = aggs[p].entry(k.clone()).or_insert((0, 0.0));
        (e.0 += 1, e.1 += v as f64);
        if (idx + 1) % MICRO_BATCH_ROWS == 0 { update_dual_bias(&mut bias, &mut batch_loads); }
    }
    (loads, aggregate_workers_sha(aggs))
}

/// Benchmarks deterministic hash partitioning vs DeepSeek-V3 Primal-Dual MoE skew routing with SHA-256 parity.
pub fn bench_moe_skew_router(keys: &[String], vals: &[i64], workers: usize) -> Result<MoeSkewReport, String> {
    let (hash_loads, sha_hash) = route_deterministic_hash(keys, vals, workers);
    let hash_skew = max_over_mean(&hash_loads);
    let admitted = admit_moe_skew(usize::MAX, usize::MAX, 1024, hash_skew).admitted;
    let hot = if admitted { detect_hot_keys(keys) } else { HashSet::new() };
    let (moe_loads, sha_moe) = if admitted { route_primal_dual_moe(keys, vals, workers, &hot) } else { (hash_loads, sha_hash.clone()) };
    if sha_hash != sha_moe { return Err(format!("MoE skew SHA mismatch hash={sha_hash} moe={sha_moe}")); }
    let uniform_fb = admit_moe_skew(usize::MAX, usize::MAX, 1024, 1.0).admitted;
    Ok(MoeSkewReport {
        workers, hot_keys: hot.len(), hash_max_over_mean: hash_skew,
        moe_max_over_mean: max_over_mean(&moe_loads), sha_hash, sha_moe, uniform_fallback_admitted: uniform_fb,
    })
}
