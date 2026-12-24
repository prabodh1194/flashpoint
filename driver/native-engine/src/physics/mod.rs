//! Admission-routed Physics & AI adaptive query execution kernels for Flashpoint.
//!
//! # Why Admission Routing Is Mandatory
//!
//! Specialized algorithmic kernels derived from statistical thermodynamics, Shannon
//! information theory, and frontier AI systems do **not** unconditionally dominate
//! generic Spark/Arrow operators on arbitrary tables. Each kernel exploits a concrete
//! structural invariant of incoming data (bounded window counts, dictionary-encoded
//! selective joins, serial-correlated integer/timestamp blocks, canonical lowercase
//! hexadecimal identifiers, or heavy-hitter partition skew).
//!
//! Every kernel in this module is therefore gated behind [`router`] (`PhysicsAdmissionRouter`),
//! which inspects incoming metadata or sample statistics in $O(1)$ / microseconds and
//! falls back cleanly to generic Spark/Comet/Arrow operators whenever any precondition
//! is violated.
//!
//! # The Three Physical Bottlenecks Targeted
//!
//! 1. **SRAM / DRAM Cache-Miss Energy ([`tiled_prefix`]):**
//!    Applies FlashAttention IO-aware tiling to temporal range aggregation. Instead of
//!    shuffling `N = 100M` stream rows to pre-aggregate timestamps on the driver, broadcasts
//!    `W <= 250,000` windows to workers and streams shard rows through L2-resident
//!    `16,384`-row tiles, folding online monoidal window accumulators with zero DRAM
//!    sparse-table explosion.
//! 2. **Landauer Irreversible Entropy Production ([`sya_semijoin`]):**
//!    Allocating and shuffling doomed intermediate tuples violates Landauer's principle
//!    in spirit by erasing information after paying full allocation/decode energy.
//!    Separates **Lookup** (probing Parquet dictionary pages once per row group via a
//!    compact `u64` bitset) from **Expand** (materializing payload columns only for
//!    surviving rows), with automatic plain-UTF8 fallback on dictionary-overflow pages.
//! 3. **Conditional Shannon Entropy ([`leco_hex`]):**
//!    Standard ZSTD/FoR ignores serial correlation $H(X_t \mid X_{t-1})$ and ASCII hex
//!    redundancy (`4` bits/char stored in `8` bits). `LeCo` fits per-block linear models
//!    $\hat{x}_i = \lfloor a \cdot i + b \rfloor$ and bitpacks only residuals $\epsilon_i$
//!    (falling back per-block to `FoR` on noisy data), while lossless fixed-width binary
//!    hex packing collapses canonical `0x` 42B/66B strings to `[u8; 20]` / `[u8; 32]`
//!    (falling back losslessly to UTF-8 dictionaries on EIP-55 mixed-case or non-hex).
//! 4. **Primal-Dual Load Balancing ([`moe_skew`]):**
//!    Maps skewed distributed hash-join routing (`10,000:1` hot-key collapse) to
//!    DeepSeek-V3 auxiliary-loss-free Mixture-of-Experts routing: cold keys route
//!    deterministically via `hash(k) % P`, while replicated heavy hitters route micro-batches
//!    via online dual bias potentials $b_p \leftarrow b_p - \gamma(\text{load}_p - \bar{L})$.
//!
//! # Verified Literature References
//!
//! - Tri Dao, Daniel Y. Fu, Stefano Ermon, Atri Rudra, Christopher Ré,
//!   *"FlashAttention: Fast and Memory-Efficient Exact Attention with IO-Awareness"*,
//!   NeurIPS 2022 (`arXiv:2205.14135`).
//! - Tri Dao, *"FlashAttention-2: Faster Attention with Better Parallelism and Work Partitioning"*,
//!   ICLR 2024 (`arXiv:2307.08691`).
//! - Weipeng Yan, Per-Åke Larson, *"Eager Aggregation and Lazy Aggregation"*, VLDB 1995.
//! - Daichi Amagata, Panagiotis Bouros, Nikos Mamoulis, *"FIRAS"* (PACMMOD / SIGMOD 2026).
//! - Rolf Landauer, *"Irreversibility and Heat Generation in the Computing Process"*,
//!   IBM Journal of Research and Development 5(3):183–191, 1961 (`doi:10.1147/rd.53.0183`).
//! - Mihalis Yannakakis, *"Algorithms for Acyclic Database Schemes"*, VLDB 1981, pp. 82–94.
//! - Liese Bekkers, Frank Neven, Stijn Vansummeren, Yisu Remy Wang,
//!   *"Instance-Optimal Acyclic Join Processing Without Regret: Engineering the Yannakakis Algorithm in Column Stores"*
//!   (**Shredded Yannakakis / SYA**), PVLDB 18(8):2413–2426, 2025 (`arXiv:2411.04042`).
//! - Altan Birler, Alfons Kemper, Thomas Neumann,
//!   *"Robust Join Processing with Diamond Hardened Joins"*, PVLDB 17(11):3215–3228, 2024.
//! - Claude E. Shannon, *"A Mathematical Theory of Communication"*,
//!   Bell System Technical Journal 27(3):379–423, 1948.
//! - Yihao Liu, Xinyu Zeng, Huanchen Zhang,
//!   *"LeCo: Lightweight Compression via Learning Serial Correlations"*,
//!   Proc. ACM Manag. Data (PACMMOD / SIGMOD) 2(1), Article 65, 2024 (`doi:10.1145/3639320`, `arXiv:2310.10169`).
//! - Xiangpeng Hao et al., *"LiquidCache: Pushdown-Friendly Caching for Cloud Data Warehouses"*,
//!   PVLDB 18:5662, 2025.
//! - Lean Wang, Huazuo Gao, Chenggang Zhao, Xu Sun, Damai Dai,
//!   *"Auxiliary-Loss-Free Load Balancing Strategy for Mixture-of-Experts"*, 2024 (`arXiv:2408.15664`).
//! - DeepSeek-AI, *"DeepSeek-V3 Technical Report"*, December 2024 (`arXiv:2412.19437`).

pub mod bench;
pub mod leco_hex;
pub mod moe_skew;
pub mod router;
pub mod sya_semijoin;
pub mod tiled_prefix;
