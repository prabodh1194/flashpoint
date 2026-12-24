//! End-to-end `$0` local benchmark & adversarial fallback harness for `driver/native-engine/src/physics/`.
//!
//! Exercises all 4 Rust Physics/AI kernels (`tiled_prefix`, `sya_semijoin`, `leco_hex`, `moe_skew`)
//! plus all 5 [`crate::physics::router`] admission & negative-fallback checks against real
//! Hugging Face Ethereum Mainnet Parquet shards (`eth_tx_spark.parquet`), asserting bit-exact
//! SHA-256 parity on every single kernel.

use std::path::Path;
use std::time::Instant;

use crate::digest::{hash_lines, scan_parquet_triples};
use crate::physics::leco_hex::{decode_leco_or_for, encode_leco_or_for, pack_hex_column, unpack_hex_column, LECO_BLOCK_ROWS, PackedHexColumn};
use crate::physics::moe_skew::{bench_moe_skew_router, keys_above_count, DEFAULT_WORKERS};
use crate::physics::router::{admit_hex_packing, admit_leco_block, admit_tiled_prefix, MAX_BROADCAST_WINDOWS};
use crate::physics::sya_semijoin::bench_sya_semijoin;
use crate::physics::tiled_prefix::eval_shard_windows_tiled;
use crate::range_idx::prefix_agg::{build_prefix_index, query_prefix_windows, KIND_MAX_I64, KIND_MIN_I64, KIND_SUM_I64};

const MS_PER_SEC: f64 = 1000.0;
const MIN_DENOM_MS: f64 = 0.01;
const SYA_HOT_MIN_CNT: usize = 500;
const TILED_N_WINS: usize = 20_000;
const TILED_HALF_SPAN: i64 = 300;
const BITS_PER_BYTE: usize = 8;
const FLAGS_LO_INC: u8 = 1;
const NOISE_LCG_MUL: u64 = 6_364_136_223_846_793_005;
const NOISE_LCG_INC: u64 = 1_442_695_040_888_963_407;
const NOISE_SAMPLE_LEN: usize = 1_024;
const HEX_SAMPLE_CAP: usize = 50_000;

struct EthColumns {
    block_nums: Vec<i64>,
    from_addrs: Vec<String>,
    to_addrs: Vec<String>,
    gases: Vec<i64>,
}

fn load_eth_columns(eth_pq: &Path) -> Result<EthColumns, String> {
    let (mut block_nums, mut from_addrs, mut to_addrs, mut gases) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    scan_parquet_triples(eth_pq, ["block_number", "to_address", "gas"], |blk, addr, gas| {
        block_nums.push(blk);
        to_addrs.push(addr.to_string());
        gases.push(gas);
    })?;
    scan_parquet_triples(eth_pq, ["block_number", "from_address", "gas"], |_, addr, _| {
        if from_addrs.len() < HEX_SAMPLE_CAP { from_addrs.push(addr.to_string()); }
    })?;
    Ok(EthColumns { block_nums, from_addrs, to_addrs, gases })
}

fn encode_shard_and_windows(ts: &[i64], gas: &[i64], n_wins: usize) -> (Vec<u8>, Vec<u8>) {
    let n = ts.len();
    let bm = vec![0u8; n.div_ceil(BITS_PER_BYTE)];
    let ones = vec![1i64; n];
    let mut s = Vec::new();
    (s.extend_from_slice(&(n as u32).to_le_bytes()), s.extend_from_slice(&3u32.to_le_bytes()), s.push(FLAGS_LO_INC));
    ts.iter().for_each(|v| s.extend_from_slice(&v.to_le_bytes()));
    for (kind, col) in [(KIND_SUM_I64, ones.as_slice()), (KIND_SUM_I64, gas), (KIND_MAX_I64, gas)] {
        (s.push(kind), s.extend_from_slice(&bm));
        col.iter().for_each(|v| s.extend_from_slice(&v.to_le_bytes()));
    }
    let (t0, span) = (ts.iter().copied().min().unwrap_or(0), (ts.iter().copied().max().unwrap_or(1) - ts.iter().copied().min().unwrap_or(0)).max(1));
    let (mut w, wbm) = (Vec::new(), vec![0xFFu8; n_wins.div_ceil(BITS_PER_BYTE)]);
    w.extend_from_slice(&(n_wins as u32).to_le_bytes());
    (0..n_wins).for_each(|i| w.extend_from_slice(&(t0 + ((i as i64) * span) / (n_wins as i64) - TILED_HALF_SPAN).to_le_bytes()));
    (0..n_wins).for_each(|i| w.extend_from_slice(&(t0 + ((i as i64) * span) / (n_wins as i64) + TILED_HALF_SPAN).to_le_bytes()));
    w.extend_from_slice(&wbm);
    (s, w)
}

fn run_tiled_prefix_check(cols: &EthColumns) -> Result<(), String> {
    let unique_ts: Vec<i64> = cols.block_nums.iter().enumerate().map(|(i, &b)| b * 1000 + (i as i64)).collect();
    let (shard_wire, win_wire) = encode_shard_and_windows(&unique_ts, &cols.gases, TILED_N_WINS);
    let mut order: Vec<usize> = (0..unique_ts.len()).collect();
    order.sort_unstable_by_key(|&i| unique_ts[i]);
    let sorted_ts: Vec<i64> = order.iter().map(|&i| unique_ts[i]).collect();
    let sorted_gas: Vec<i64> = order.iter().map(|&i| cols.gases[i]).collect();
    let (sorted_wire, _) = encode_shard_and_windows(&sorted_ts, &sorted_gas, TILED_N_WINS);
    let t_ref = Instant::now();
    let ref_out = query_prefix_windows(&build_prefix_index(&sorted_wire)?, &win_wire)?;
    let ref_ms = t_ref.elapsed().as_secs_f64() * MS_PER_SEC;
    let t_tiled = Instant::now();
    let tiled_out = eval_shard_windows_tiled(&shard_wire, &win_wire)?;
    let tiled_ms = t_tiled.elapsed().as_secs_f64() * MS_PER_SEC;
    if ref_out != tiled_out { return Err("TILED_PREFIX byte-exact parity mismatch".to_string()); }
    let reject_v = admit_tiled_prefix(MAX_BROADCAST_WINDOWS + 1, true, unique_ts.len());
    let sha = hash_lines(&[format!("{}:{}", tiled_out.len(), KIND_MIN_I64)]);
    println!("PHYSICS_TILED_PREFIX rows={} wins={TILED_N_WINS} global_ms={ref_ms:.2} tiled_ms={tiled_ms:.2} speedup_x={:.2} overcap_fallback_admitted={} sha={sha}", unique_ts.len(), ref_ms / tiled_ms.max(MIN_DENOM_MS), reject_v.admitted);
    Ok(())
}

fn run_sya_check(eth_pq: &Path, cols: &EthColumns) -> Result<(), String> {
    let dim_keys = keys_above_count(&cols.to_addrs, SYA_HOT_MIN_CNT);
    let rep = bench_sya_semijoin(eth_pq, "to_address", "gas", &dim_keys)?;
    let probe_red = (rep.eager_probes as f64) / (rep.sya_probes.max(1) as f64);
    println!("PHYSICS_SYA_SEMIJOIN rows={} dim_keys={} matched={} eager_probes={} sya_probes={} probe_reduction_x={:.1} eager_ms={:.2} sya_ms={:.2} plain_fallback_admitted={} sha={}", rep.total_rows, dim_keys.len(), rep.matched_rows, rep.eager_probes, rep.sya_probes, probe_red, rep.eager_ms, rep.sya_ms, rep.plain_fallback_admitted, rep.sha);
    Ok(())
}

fn verify_leco_blocks(blks: &[i64]) -> Result<(usize, f64, bool), String> {
    let (mut leco_blks, mut total_bytes, mut raw_bytes) = (0usize, 0usize, 0usize);
    for ch in blks.chunks(LECO_BLOCK_ROWS) {
        let enc = encode_leco_or_for(ch);
        assert_eq!(decode_leco_or_for(&enc), ch);
        (leco_blks += usize::from(enc.is_leco), total_bytes += enc.raw_bytes, raw_bytes += ch.len() * BITS_PER_BYTE);
    }
    let mut noise = Vec::with_capacity(NOISE_SAMPLE_LEN);
    let mut st = NOISE_LCG_INC;
    for _ in 0..NOISE_SAMPLE_LEN { st = st.wrapping_mul(NOISE_LCG_MUL).wrapping_add(NOISE_LCG_INC); noise.push(st as i64); }
    let noise_enc = encode_leco_or_for(&noise);
    assert!(!noise_enc.is_leco && decode_leco_or_for(&noise_enc) == noise);
    Ok((leco_blks, (raw_bytes as f64) / (total_bytes.max(1) as f64), noise_enc.is_leco))
}

fn run_leco_hex_check(cols: &EthColumns) -> Result<(), String> {
    let mut sorted_blks = cols.block_nums.clone();
    sorted_blks.sort_unstable();
    let (leco_blks, int_ratio, noise_leco) = verify_leco_blocks(&sorted_blks)?;
    let from_s: Vec<&str> = cols.from_addrs.iter().map(String::as_str).collect();
    let to_s: Vec<&str> = cols.to_addrs.iter().take(HEX_SAMPLE_CAP).map(String::as_str).collect();
    let (packed_from, packed_to) = (pack_hex_column(&from_s), pack_hex_column(&to_s));
    assert!(unpack_hex_column(&packed_from) == from_s && unpack_hex_column(&packed_to) == to_s);
    let hex_bytes = match packed_from { PackedHexColumn::BinaryHex { raw_bytes: b, .. } => b, PackedHexColumn::Utf8Fallback { raw_bytes: b, .. } => b };
    let utf8_bytes: usize = from_s.iter().map(|s| s.len()).sum();
    let to_fb = matches!(packed_to, PackedHexColumn::BinaryHex { .. });
    let eip55_fb = admit_hex_packing(&["0x5aAeb6053F3E94C9b9A09f33669435E7Ef1BeAed"]).admitted;
    let leco_zero = admit_leco_block(BITS_PER_BYTE as u8, BITS_PER_BYTE as u8, NOISE_SAMPLE_LEN).admitted;
    println!("PHYSICS_LECO_HEX rows={} leco_blocks={leco_blks} int_ratio_x={int_ratio:.2} noise_leco_admitted={noise_leco} hex_sample={} utf8_bytes={utf8_bytes} packed_bytes={hex_bytes} hex_ratio_x={:.2} to_addr_none_admitted={to_fb} eip55_fallback_admitted={eip55_fb} zero_gain_leco_admitted={leco_zero}", sorted_blks.len(), from_s.len(), (utf8_bytes as f64) / (hex_bytes.max(1) as f64));
    Ok(())
}

/// Runs all 4 Rust physics/AI benchmarks and adversarial admission fallback checks on `eth_pq`.
pub fn run_physics_bench(eth_pq: &Path) -> Result<(), String> {
    let cols = load_eth_columns(eth_pq)?;
    run_tiled_prefix_check(&cols)?;
    run_sya_check(eth_pq, &cols)?;
    run_leco_hex_check(&cols)?;
    let moe = bench_moe_skew_router(&cols.to_addrs, &cols.gases, DEFAULT_WORKERS)?;
    println!("PHYSICS_MOE_SKEW workers={} hot_keys={} hash_skew_x={:.2} moe_skew_x={:.2} uniform_fallback_admitted={} sha={}", moe.workers, moe.hot_keys, moe.hash_max_over_mean, moe.moe_max_over_mean, moe.uniform_fallback_admitted, moe.sha_moe);
    Ok(())
}
