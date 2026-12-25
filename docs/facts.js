/* Generated from docs/facts.json by scripts/sync_facts.py — single source of truth for static charts and data-fact elements. */
window.FP_FACTS = {
  "version": "2026-12-12",
  "rates": {
    "aws_xs": {
      "label": "AWS Fargate XS",
      "layout": "6 vCPU (4-vCPU driver + 1 Spot 2-vCPU executor)",
      "spot_hr": "$0.21/hr",
      "ondemand_hr": "$0.2797/hr",
      "ondemand_short": "$0.28/hr",
      "source": "gateway/config.py"
    },
    "gcp_16": {
      "label": "GCP 16-vCPU Spot",
      "layout": "4x n2d-standard-4 (1 driver + 3 Spot workers)",
      "hr_num": 0.33,
      "hr": "$0.33/hr"
    },
    "gcp_28": {
      "label": "GCP 28-vCPU Spot",
      "layout": "1x n2d-standard-4 driver + 3x n2d-standard-8 Spot workers",
      "hr_num": 0.49,
      "hr": "$0.49/hr"
    },
    "sf_xsmall": {
      "label": "Snowflake Standard X-Small",
      "hr_num": 2.0,
      "hr": "$2.00/hr",
      "min_start_sec": 60,
      "min_charge": "$0.033"
    },
    "sf_small": {
      "label": "Snowflake Standard Small",
      "hr_num": 4.0,
      "hr": "$4.00/hr",
      "min_start_sec": 60,
      "min_charge": "$0.067"
    }
  },
  "methodology": {
    "short": "Methodology: 1 cold run (USE_CACHED_RESULT=FALSE + warehouse suspend), 1 warm run, and 8-client burst per engine; GCP Spot compute estimates vs Snowflake us-central1 Standard list ($2.00 X-Small / $4.00 Small, 60s resume min on <60s warm starts). AWS Fargate XS control default is $0.21/hr Spot."
  },
  "workloads": {
    "taxi280m": {
      "name": "280.64M Corridor Join",
      "cluster_meta": "4x n2d-standard-4 · $0.33/hr",
      "cost_meta": "4x n2d-s-4 $0.33 vs SF $4/hr",
      "warm_meta": "97.2% SSD vs Comet RAM",
      "fp_cold_s": 40.5,
      "fp_warm_s": 34.5,
      "fp_cold_cents": 0.37,
      "sf_xs_cold_s": 189.7,
      "sf_xs_warm_s": 32.0,
      "sf_xs_cold_cents": 10.54,
      "sf_sm_cold_s": 112.6,
      "sf_sm_warm_s": 25.0,
      "sf_sm_cold_cents": 12.51,
      "speedup_vs_sm_cold": "2.78x faster",
      "cost_vs_sm_cold": "34x cheaper",
      "detail_cold": "Flashpoint + Comet 40.5s (232 MB shuf, $0.0037) vs Snowflake Small 112.6s (22.6 GB scan, $0.1251)",
      "detail_cost": "Flashpoint $0.0037 (0.37c) vs Snowflake Small $0.1251 (12.51c) · X-Small $0.1054",
      "detail_warm": "Snowflake Small local NVMe cache 25.0s leads Flashpoint Comet RAM 34.5s on single warm repeats"
    },
    "taxi560m": {
      "name": "560M Taxi Corridor",
      "cluster_meta": "28 vCPU GCE Spot · $0.49/hr",
      "cost_meta": "28 vCPU $0.49 vs SF $4/hr",
      "warm_meta": "98.7% SSD vs NVMe+Comet",
      "fp_cold_s": 38.6,
      "fp_warm_s": 31.6,
      "fp_cold_cents": 0.53,
      "sf_xs_cold_s": 198.8,
      "sf_xs_warm_s": 39.4,
      "sf_xs_cold_cents": 11.05,
      "sf_sm_cold_s": 122.1,
      "sf_sm_warm_s": 30.6,
      "sf_sm_cold_cents": 13.56,
      "speedup_vs_sm_cold": "3.16x faster",
      "cost_vs_sm_cold": "26x cheaper",
      "detail_cold": "Flashpoint Comet 1.2.0 38.6s (510 MB shuf, $0.0053) vs Snowflake Small 122.1s (0.0% cache, $0.1356)",
      "detail_cost": "Flashpoint $0.0053 (0.53c) vs Snowflake Small $0.1356 (13.56c) · X-Small $0.1105",
      "detail_warm": "Flashpoint NVMe warm 31.6s beats SF X-Small 39.4s (1.25x) and sits within 1s of SF Small 30.6s at 8.2x lower rate ($0.49 vs $4.00/hr)"
    },
    "clickbench": {
      "name": "ClickBench 100M x 105",
      "cluster_meta": "28 vCPU GCE Spot · $0.49/hr",
      "cost_meta": "28 vCPU $0.49 vs SF $4/hr",
      "warm_meta": "96.5% SSD vs NVMe+Comet",
      "fp_cold_s": 26.9,
      "fp_warm_s": 17.9,
      "fp_cold_cents": 0.37,
      "sf_xs_cold_s": 252.7,
      "sf_xs_warm_s": 22.6,
      "sf_xs_cold_cents": 14.04,
      "sf_sm_cold_s": 164.6,
      "sf_sm_warm_s": 31.7,
      "sf_sm_cold_cents": 18.29,
      "speedup_vs_sm_cold": "6.12x faster",
      "cost_vs_sm_cold": "50x cheaper",
      "detail_cold": "Flashpoint Comet 1.2.0 26.9s ($0.0037) vs Snowflake Small 164.6s (33.7 GB scan, $0.1829)",
      "detail_cost": "Flashpoint $0.0037 (0.37c) vs Snowflake Small $0.1829 (18.29c) · X-Small $0.1404",
      "detail_warm": "Flashpoint NVMe warm 17.9s beats BOTH Snowflake Small 31.7s (1.77x) and X-Small 22.6s (1.26x)"
    },
    "range41m": {
      "name": "41.17M Taxi x Weather",
      "cluster_meta": "4x n2d-standard-4 · $0.33/hr",
      "cost_meta": "4x n2d-s-4 $0.33 vs SF $4/hr",
      "warm_meta": "87.1% SSD vs RangeBucket",
      "fp_cold_s": 3.1,
      "fp_warm_s": 3.1,
      "fp_cold_cents": 0.03,
      "sf_xs_cold_s": 145.6,
      "sf_xs_warm_s": 492.5,
      "sf_xs_cold_cents": 8.09,
      "sf_sm_cold_s": 62.6,
      "sf_sm_warm_s": 42.3,
      "sf_sm_cold_cents": 6.96,
      "speedup_vs_sm_cold": "19.9x faster",
      "cost_vs_sm_cold": "240x cheaper",
      "detail_cold": "RangeBucketOptimizerRule 3.1s (0.05 MB shuf, $0.0003) vs Snowflake Small 62.6s ($0.0696)",
      "detail_cost": "Flashpoint $0.00029 (0.03c) vs Snowflake Small $0.0696 (6.96c)",
      "detail_warm": "Snowflake Small warm 42.3s (X-Small 492.5s at 100% SSD) vs RangeBucketOptimizerRule 3.1s"
    },
    "flights14m": {
      "name": "14.06M Flights x Weather",
      "cluster_meta": "28 vCPU GCE Spot · $0.49/hr",
      "cost_meta": "28 vCPU $0.49 vs SF $4/hr",
      "fp_cold_s": 10.3,
      "fp_cold_cents": 0.14,
      "sf_sm_cold_s": 333.0,
      "sf_sm_cold_cents": 37.0,
      "speedup_vs_sm_cold": "32.3x faster",
      "cost_vs_sm_cold": "264x cheaper",
      "detail_cold": "RangeBucket + InSet pushdown 10.3s (0.11 MB shuf, $0.0014) vs Snowflake Small 333.0s ($0.3700)",
      "detail_cost": "Flashpoint $0.0014 (0.14c) vs Snowflake Small $0.3700 (37.00c)"
    },
    "burst8": {
      "name": "8-Client BI Burst",
      "warm_meta": "95.3% SSD vs RAM broadcast",
      "fp_wall_s": 53.3,
      "fp_p50_s": 52.7,
      "fp_shuf_mb": 203.93,
      "sf_xs_wall_s": 89.4,
      "sf_xs_p50_s": 84.3,
      "sf_xs_spill_mb": 1949.97,
      "sf_sm_wall_s": 52.3,
      "sf_sm_p50_s": 51.0,
      "sf_sm_spill_mb": 0.0,
      "stock_shuf_mb": 3860.06,
      "detail_warm": "Snowflake Small warm 52.3s ($0.067) vs Flashpoint 53.3s ($0.0049, 203.9 MB shuf); SF X-Small 89.4s spilled 1.95 GB"
    },
    "native_fdn_eth8m": {
      "name": "8.12M ETH x 14,300 Min Windows (116B Pairs)",
      "cluster_meta": "4x n2d-standard-4 · $0.33/hr vs Native SF FDN SMALL $4/hr",
      "fp_diit_cold_s": 1.12,
      "fp_diit_warm_s": 1.13,
      "sf_sm_cold_s": 3.55,
      "sf_sm_warm_s": 2.01,
      "speedup_vs_sm_cold": "3.16x faster",
      "speedup_vs_sm_warm": "1.78x faster",
      "sha": "8aa3eeb9bdbb",
      "sf_qid": "01c8fd24-000e-428e-0003-5ad6000834a2"
    },
    "public_260m_16vcpu": {
      "name": "260M+ Public Rows on 16-vCPU Spot (100M Polymarket, 113M ETH, 27.6M StackOverflow 5-Way)",
      "cluster_meta": "16-vCPU Highmem Spot ($0.44/hr) vs Stock Spark AQE=true & Native SF FDN",
      "poly100m_stock_s": 30.68,
      "poly100m_fp_warm_s": 13.19,
      "poly100m_sf_sm_cold_s": 4.66,
      "poly100m_sha": "f92feac56090",
      "eth113m_skew_stock_s": 41.0,
      "eth113m_skew_fp_warm_s": 17.69,
      "eth113m_range100k_fp_warm_s": 4.6,
      "eth113m_skew_sha": "56cc4f384dc1",
      "so27m_5way_stock_s": 9.59,
      "so27m_5way_fp_warm_s": 4.62,
      "so27m_5way_sha": "4e332dbccb79"
    },
    "public_360m_32vcpu": {
      "name": "360M+ Public Rows on 32-vCPU Spot ($0.82/hr) & Native Rust Kernels",
      "cluster_meta": "4x n2-highmem-8 (32 vCPU / 3 TB RAID-0 NVMe, $0.82/hr Spot) vs Stock Spark 32-vCPU & Native SF FDN",
      "poly100m_win50k_preagg16_warm_s": 27.52,
      "poly100m_win50k_winbc16_warm_s": 4.46,
      "poly100m_win50k_winbc32_warm_s": 2.79,
      "poly100m_win50k_sha": "dd3c74d4362a",
      "eth113m_win100k_winbc32_warm_s": 3.98,
      "eth113m_win100k_sha": "aabe22285441",
      "eth113m_skew_stock32_s": 23.89,
      "eth113m_skew_fp32_warm_s": 11.54,
      "so27m_5way_stock32_s": 7.88,
      "so27m_5way_fp32_warm_s": 3.77,
      "cb_q17_stock32_s": 7.12,
      "cb_q17_fp32_warm_s": 2.62,
      "native_10m_tiled_speedup": "2.17x",
      "native_10m_leco_ratio": "27.41x",
      "native_10m_moe_skew": "1.57x -> 1.00x"
    }
  }
};
(function () {
  function lookup(path) {
    return path.split('.').reduce(function (o, k) { return o && o[k]; }, window.FP_FACTS);
  }
  function hydrate() {
    document.querySelectorAll('[data-fact]').forEach(function (el) {
      var val = lookup(el.getAttribute('data-fact'));
      if (val !== undefined && val !== null) el.textContent = String(val);
    });
  }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', hydrate);
  else hydrate();
})();
