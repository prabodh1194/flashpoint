//! Conditional Shannon Entropy Codecs: `LeCo` Piecewise-Linear Residuals & Lossless `20B`/`32B` Binary Hex Packing.
//!
//! # Physics & Information-Theoretic Principle
//!
//! By Shannon's source coding theorem, a stationary source with serial correlation has
//! conditional entropy $H(X_t \mid X_{t-1}) \ll H(X_t)$. Standard Frame-of-Reference (`FoR`)
//! and ZSTD ignore algebraic drift across sorted timestamps or monotonic block numbers,
//! while ASCII-hex storage of blockchain addresses (`42` bytes for `20` bytes of entropy)
//! and hashes (`66` bytes for `32` bytes of entropy) wastes $>2\times$ memory bandwidth.
//!
//! ## Part A: `LeCo` Adaptive Linear Residual Coding (per `1,024`-row block)
//! Fits a lightweight linear predictor $\hat{x}_i = b_0 + \lfloor a \cdot i \rfloor$ over
//! each `1,024`-row block and bitpacks only shifted residuals $\epsilon_i = x_i - \hat{x}_i$,
//! retaining exact `(min_v, max_v)` block headers for $O(1)$ range-predicate skipping.
//! Guarded by [`crate::physics::router::admit_leco_block`]: noisy/random blocks where
//! `leco_bw + 2 > for_bw` automatically fall back per-block to standard `FoR`.
//!
//! ## Part B: Lossless Fixed-Width Hex Packing (`[u8; 20]` / `[u8; 32]`)
//! Guarded by [`crate::physics::router::admit_hex_packing`]: canonical lowercase `0x`
//! 40-hex (`42B -> 20B`, `2.10x`) and 64-hex (`66B -> 32B`, `2.06x`) columns pack directly
//! into contiguous binary slabs (`0` UTF-8 offset arrays). Any EIP-55 mixed-case checksum
//! or non-hex string falls back losslessly to UTF-8 storage.
//!
//! # Verified References
//! - Claude E. Shannon, *"A Mathematical Theory of Communication"*,
//!   Bell System Technical Journal 27(3):379–423, 1948.
//! - Yihao Liu, Xinyu Zeng, Huanchen Zhang,
//!   *"LeCo: Lightweight Compression via Learning Serial Correlations"*,
//!   Proc. ACM Manag. Data (PACMMOD / SIGMOD) 2(1), Article 65, 2024
//!   (`doi:10.1145/3639320`, `arXiv:2310.10169`).
//! - Xiangpeng Hao et al., *"LiquidCache: Pushdown-Friendly Caching for Cloud Data Warehouses"*,
//!   PVLDB 18:5662, 2025.

use crate::physics::router::{admit_hex_packing, admit_leco_block, HEX20_STR_LEN, HEX32_STR_LEN};

pub const LECO_BLOCK_ROWS: usize = 1_024;
const WORD_BITS: usize = 64;
const NIBBLE_BITS: u8 = 4;
const HEX_PREFIX_BYTES: usize = 2;
const HEX20_RAW_BYTES: usize = 20;
const HEX32_RAW_BYTES: usize = 32;
const LECO_HDR_BYTES: usize = 24;
const FOR_HDR_BYTES: usize = 16;
const HEX_DIGITS: &[u8; 16] = b"0123456789abcdef";

/// Encoded representation of one `1,024`-row integer/timestamp block (`LeCo` or `FoR` fallback).
pub struct AdaptiveIntBlock {
    pub is_leco: bool,
    pub min_v: i64,
    pub max_v: i64,
    pub intercept: i64,
    pub slope: f64,
    pub min_res: i64,
    pub bw: u8,
    pub rows: usize,
    pub words: Vec<u64>,
    pub raw_bytes: usize,
}

/// Encoded string column using either lossless fixed-width binary hex or UTF-8 fallback.
pub enum PackedHexColumn {
    BinaryHex { width: usize, blob: Vec<u8>, raw_bytes: usize },
    Utf8Fallback { strings: Vec<String>, raw_bytes: usize },
}

fn bit_width(span: u64) -> u8 {
    if span == 0 { 0 } else { (WORD_BITS - span.leading_zeros() as usize) as u8 }
}

fn pack_u64_deltas(deltas: &[u64], bw: u8) -> Vec<u64> {
    if bw == 0 { return Vec::new(); }
    let mut words = vec![0u64; (deltas.len() * (bw as usize)).div_ceil(WORD_BITS)];
    for (i, &d) in deltas.iter().enumerate() {
        let (wi, sh) = ((i * (bw as usize)) / WORD_BITS, (i * (bw as usize)) % WORD_BITS);
        words[wi] |= d << sh;
        if sh + (bw as usize) > WORD_BITS { words[wi + 1] |= d >> (WORD_BITS - sh); }
    }
    words
}

fn unpack_u64_delta(words: &[u64], idx: usize, bw: u8) -> u64 {
    if bw == 0 { return 0; }
    let mask = if bw as usize == WORD_BITS { u64::MAX } else { (1u64 << bw) - 1 };
    let (bp, bwu) = (idx * (bw as usize), bw as usize);
    let (wi, sh) = (bp / WORD_BITS, bp % WORD_BITS);
    let mut v = words[wi] >> sh;
    if sh + bwu > WORD_BITS && wi + 1 < words.len() { v |= words[wi + 1] << (WORD_BITS - sh); }
    v & mask
}

fn fit_linear_params(vals: &[i64]) -> (i64, f64, i64, i64) {
    let (lo, hi) = (vals.iter().copied().min().unwrap_or(0), vals.iter().copied().max().unwrap_or(0));
    let n = vals.len();
    let slope = if n <= 1 { 0.0 } else { ((vals[n - 1] as f64) - (vals[0] as f64)) / ((n - 1) as f64) };
    (vals[0], slope, lo, hi)
}

/// Encodes an integer/timestamp block using `LeCo` linear residuals when admitted, or `FoR` otherwise.
pub fn encode_leco_or_for(vals: &[i64]) -> AdaptiveIntBlock {
    if vals.is_empty() { return AdaptiveIntBlock { is_leco: false, min_v: 0, max_v: 0, intercept: 0, slope: 0.0, min_res: 0, bw: 0, rows: 0, words: Vec::new(), raw_bytes: FOR_HDR_BYTES }; }
    let ((b0, slope, lo, hi), mut res) = (fit_linear_params(vals), Vec::with_capacity(vals.len()));
    let for_bw = bit_width(hi.wrapping_sub(lo) as u64);
    vals.iter().enumerate().for_each(|(i, &v)| res.push(v.wrapping_sub(b0.wrapping_add((slope * (i as f64)).floor() as i64))));
    let (r_lo, r_hi) = (res.iter().copied().min().unwrap_or(0), res.iter().copied().max().unwrap_or(0));
    let leco_bw = bit_width(r_hi.wrapping_sub(r_lo) as u64);
    if admit_leco_block(for_bw, leco_bw, vals.len()).admitted {
        let words = pack_u64_deltas(&res.iter().map(|&r| r.wrapping_sub(r_lo) as u64).collect::<Vec<_>>(), leco_bw);
        let raw_bytes = LECO_HDR_BYTES + words.len() * (WORD_BITS / 8usize);
        return AdaptiveIntBlock { is_leco: true, min_v: lo, max_v: hi, intercept: b0, slope, min_res: r_lo, bw: leco_bw, rows: vals.len(), words, raw_bytes };
    }
    let words = pack_u64_deltas(&vals.iter().map(|&v| v.wrapping_sub(lo) as u64).collect::<Vec<_>>(), for_bw);
    let raw_bytes = FOR_HDR_BYTES + words.len() * (WORD_BITS / 8usize);
    AdaptiveIntBlock { is_leco: false, min_v: lo, max_v: hi, intercept: lo, slope: 0.0, min_res: 0, bw: for_bw, rows: vals.len(), words, raw_bytes }
}

/// Decodes an [`AdaptiveIntBlock`] (`LeCo` or `FoR`) back to exact bit-for-bit `i64` values.
pub fn decode_leco_or_for(blk: &AdaptiveIntBlock) -> Vec<i64> {
    (0..blk.rows)
        .map(|i| {
            let d = unpack_u64_delta(&blk.words, i, blk.bw) as i64;
            if blk.is_leco {
                blk.intercept.wrapping_add((blk.slope * (i as f64)).floor() as i64).wrapping_add(blk.min_res).wrapping_add(d)
            } else {
                blk.min_v.wrapping_add(d)
            }
        })
        .collect()
}

fn hex_nibble(b: u8) -> u8 {
    if b.is_ascii_digit() { b - b'0' } else { b - b'a' + 10u8 }
}

/// Packs canonical `0x` lowercase 40/64-hex strings into `[u8; 20]` / `[u8; 32]`, or falls back to UTF-8.
pub fn pack_hex_column(strings: &[&str]) -> PackedHexColumn {
    if !admit_hex_packing(strings).admitted {
        let owned: Vec<String> = strings.iter().map(|s| (*s).to_string()).collect();
        let raw_bytes = owned.iter().map(String::len).sum();
        return PackedHexColumn::Utf8Fallback { strings: owned, raw_bytes };
    }
    let width = if strings[0].len() == HEX32_STR_LEN { HEX32_RAW_BYTES } else { HEX20_RAW_BYTES };
    let mut blob = Vec::with_capacity(strings.len() * width);
    for s in strings {
        for p in s.as_bytes()[HEX_PREFIX_BYTES..].chunks_exact(2) {
            blob.push((hex_nibble(p[0]) << NIBBLE_BITS) | hex_nibble(p[1]));
        }
    }
    let raw_bytes = blob.len();
    PackedHexColumn::BinaryHex { width, blob, raw_bytes }
}

/// Losslessly unpacks a [`PackedHexColumn`] back to exact original UTF-8 strings.
pub fn unpack_hex_column(col: &PackedHexColumn) -> Vec<String> {
    match col {
        PackedHexColumn::Utf8Fallback { strings, .. } => strings.clone(),
        PackedHexColumn::BinaryHex { width, blob, .. } => {
            let cap = if *width == HEX32_RAW_BYTES { HEX32_STR_LEN } else { HEX20_STR_LEN };
            blob.chunks_exact(*width).map(|chunk| {
                let mut out = Vec::with_capacity(cap);
                (out.push(b'0'), out.push(b'x'));
                for &byte in chunk {
                    out.push(HEX_DIGITS[(byte >> NIBBLE_BITS) as usize]);
                    out.push(HEX_DIGITS[(byte & 0x0Fu8) as usize]);
                }
                String::from_utf8(out).unwrap_or_default()
            }).collect()
        }
    }
}
