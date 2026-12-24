//! Explicit incoming-data admission router (`PhysicsAdmissionRouter`) for all 5 adaptive gears.
//!
//! Every specialized physics/AI kernel in [`crate::physics`] requires explicit mathematical
//! preconditions on the incoming data distribution, encoding, or query shape. This module
//! evaluates those preconditions in $O(1)$ time (or $O(|S|)$ over a bounded column sample)
//! and returns a typed [`AdmissionVerdict`] naming both the admitted fast-path gear and
//! the exact zero-regression fallback path.
//!
//! # References
//! - Tri Dao et al., *"FlashAttention"*, NeurIPS 2022 (`arXiv:2205.14135`).
//! - Liese Bekkers et al., *"Shredded Yannakakis (SYA)"*, PVLDB 18(8):2413–2426, 2025.
//! - Yihao Liu, Xinyu Zeng, Huanchen Zhang, *"LeCo"*, PACMMOD / SIGMOD 2024 (`doi:10.1145/3639320`).
//! - Lean Wang et al., *"Auxiliary-Loss-Free Load Balancing Strategy for MoE"*, `arXiv:2408.15664`.

pub const MAX_BROADCAST_WINDOWS: usize = 250_000;
pub const MAX_SYA_DIM_KEYS: usize = 1_000_000;
pub const MAX_SYA_SELECTIVITY: f64 = 0.50;
pub const MIN_LECO_ROWS: usize = 32;
pub const MIN_LECO_BIT_SAVINGS: usize = 2;
pub const MIN_MOE_SKEW_RATIO: f64 = 1.50;
pub const HEX20_STR_LEN: usize = 42;
pub const HEX32_STR_LEN: usize = 66;
const HEX_PREFIX_LEN: usize = 2;

/// Typed routing outcome produced by [`PhysicsAdmissionRouter`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdmissionVerdict {
    pub admitted: bool,
    pub gear: &'static str,
    pub fallback: &'static str,
    pub reason: &'static str,
}

fn verdict(admitted: bool, gear: &'static str, fallback: &'static str, reason: &'static str) -> AdmissionVerdict {
    AdmissionVerdict { admitted, gear, fallback, reason }
}

/// Checks whether a UTF-8 string is canonical lowercase `0x` + fixed-length hex (`[0-9a-f]`).
///
/// Rejects mixed-case EIP-55 checksum addresses so lossless round-trip encoding is never violated.
pub fn is_canonical_lower_hex(s: &str, expected_len: usize) -> bool {
    let bytes = s.as_bytes();
    if bytes.len() != expected_len || bytes[0] != b'0' || bytes[1] != b'x' {
        return false;
    }
    bytes[HEX_PREFIX_LEN..].iter().all(|&b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Gear 1 admission: FlashAttention IO-aware L2-tiled window-broadcast prefix aggregation.
///
/// Admitted iff `0 < num_windows <= 250_000`, all aggregate metrics are associative/commutative
/// monoids (`COUNT`, `SUM`, `MIN`, `MAX`), and `est_stream_rows >= num_windows`.
/// Otherwise falls back to driver-collected `RangePrefixAggExec` or `RangeBucketOptimizerRule`.
pub fn admit_tiled_prefix(num_windows: usize, all_monoidal: bool, est_stream_rows: usize) -> AdmissionVerdict {
    let (gear, fb) = ("window_broadcast_l2_tiled_prefix", "driver_prefix_or_range_bucket");
    if num_windows == 0 || num_windows > MAX_BROADCAST_WINDOWS {
        return verdict(false, gear, fb, "window_count_out_of_broadcast_cap");
    }
    if !all_monoidal {
        return verdict(false, gear, fb, "non_monoidal_aggregate_metric");
    }
    if est_stream_rows < num_windows {
        return verdict(false, gear, fb, "stream_smaller_than_windows");
    }
    verdict(true, gear, fb, "bounded_monoidal_windows_admitted")
}

/// Gear 2 admission: Shredded Yannakakis / Diamond Lookup & Expand dictionary-bitset semi-join.
///
/// Admitted iff `0 < dim_keys <= 1_000_000`, estimated join selectivity `<= 0.50`, and the
/// Parquet column chunk uses `DictionaryPage` encoding. Falls back to `plain_hash_probe`
/// when dictionary encoding overflows to plain `BYTE_ARRAY` or selectivity is high.
pub fn admit_sya_semijoin(dim_keys: usize, est_selectivity: f64, has_dict_encoding: bool) -> AdmissionVerdict {
    let (gear, fb) = ("sya_dict_bitset_semijoin", "plain_hash_probe");
    if dim_keys == 0 || dim_keys > MAX_SYA_DIM_KEYS {
        return verdict(false, gear, fb, "dim_key_cardinality_out_of_l2_cap");
    }
    if est_selectivity > MAX_SYA_SELECTIVITY {
        return verdict(false, gear, fb, "join_selectivity_above_half");
    }
    if !has_dict_encoding {
        return verdict(false, gear, fb, "column_chunk_plain_utf8_fallback");
    }
    verdict(true, gear, fb, "selective_dict_semijoin_admitted")
}

/// Gear 3a admission: `LeCo` piecewise-linear residual coding per `1,024`-row integer block.
///
/// Admitted iff `valid_rows >= 32` and linear-model residual bit-width beats standard
/// Frame-of-Reference (`FoR`) by at least `2` bits/value (`>= 256` bytes saved per block,
/// amortizing the linear-model header). Random or noisy blocks fall back to `for_bitpack_fplqcol1`.
pub fn admit_leco_block(for_bw: u8, leco_bw: u8, valid_rows: usize) -> AdmissionVerdict {
    let (gear, fb) = ("leco_linear_residual", "for_bitpack_fplqcol1");
    if valid_rows < MIN_LECO_ROWS {
        return verdict(false, gear, fb, "too_few_valid_rows_for_model");
    }
    if (leco_bw as usize) + MIN_LECO_BIT_SAVINGS > (for_bw as usize) {
        return verdict(false, gear, fb, "insufficient_residual_bit_savings");
    }
    verdict(true, gear, fb, "serial_correlation_residual_admitted")
}

/// Gear 3b admission: lossless fixed-width binary hex packing (`[u8; 20]` or `[u8; 32]`).
///
/// Admitted iff `sample` is non-empty and `100%` of sampled strings are canonical lowercase
/// `0x` + 40 hex (`42B -> 20B`) or `0x` + 64 hex (`66B -> 32B`). Any EIP-55 mixed-case
/// checksum or non-hex string falls back losslessly to `tag_dict_utf8`.
pub fn admit_hex_packing(sample: &[&str]) -> AdmissionVerdict {
    let fb = "tag_dict_utf8";
    if sample.is_empty() {
        return verdict(false, "hex_binary_20b", fb, "empty_string_sample");
    }
    let len0 = sample[0].len();
    if len0 == HEX20_STR_LEN && sample.iter().all(|s| is_canonical_lower_hex(s, HEX20_STR_LEN)) {
        return verdict(true, "hex_binary_20b", fb, "canonical_lowercase_hex20_admitted");
    }
    if len0 == HEX32_STR_LEN && sample.iter().all(|s| is_canonical_lower_hex(s, HEX32_STR_LEN)) {
        return verdict(true, "hex_binary_32b", fb, "canonical_lowercase_hex32_admitted");
    }
    verdict(false, "hex_binary_20b", fb, "mixed_case_or_non_hex_utf8_fallback")
}

/// Gear 4 admission: DeepSeek-V3 auxiliary-loss-free primal-dual MoE skew router.
///
/// Admitted iff both join inputs exceed `broadcast_cap_bytes` (forcing a distributed shuffle)
/// and observed partition load skew `max_load / mean_load >= 1.50`. Uniform keys or
/// broadcast-eligible builds fall back to deterministic `hash(k) % P` with zero replication.
pub fn admit_moe_skew(
    left_bytes: usize,
    right_bytes: usize,
    broadcast_cap_bytes: usize,
    max_over_mean_skew: f64,
) -> AdmissionVerdict {
    let (gear, fb) = ("deepseek_primal_dual_moe_skew", "deterministic_murmur_mod_p");
    if left_bytes <= broadcast_cap_bytes || right_bytes <= broadcast_cap_bytes {
        return verdict(false, gear, fb, "build_side_fits_broadcast_cap");
    }
    if max_over_mean_skew < MIN_MOE_SKEW_RATIO {
        return verdict(false, gear, fb, "uniform_key_distribution_no_skew");
    }
    verdict(true, gear, fb, "symmetric_heavy_skew_admitted")
}
