use std::env;
use std::path::Path;
use std::process;

use flashpoint_native::{adbc_ffi, kernels, parquet_io, physics, range_idx, shuffle_ipc};

fn dispatch(args: &[String]) -> Result<(), String> {
    match args.get(1).map(String::as_str) {
        Some("bench-shuffle") => shuffle_ipc::run_bench(Path::new(args.get(2).ok_or("parquet")?), Path::new(args.get(3).ok_or("dir")?)),
        Some("build-v2-sidecar") => {
            let (src, dst, col) = (Path::new(args.get(2).ok_or("src")?), Path::new(args.get(3).ok_or("dst")?), args.get(4).ok_or("col")?);
            let rows = parquet_io::sidecar::rewrite_v2_indexed(src, dst, col)?;
            let (sc_path, sc_len) = parquet_io::sidecar::build_sidecar(dst, col)?;
            println!("SIDECAR_BUILT rows={rows} v2_parquet={} sidecar={sc_path} sidecar_bytes={sc_len}", dst.display());
            Ok(())
        }
        Some("bench-parquet") => {
            let (pq, sc) = (Path::new(args.get(2).ok_or("pq")?), Path::new(args.get(3).ok_or("sc")?));
            let (fcol, gcol, vcol) = (args.get(4).ok_or("fcol")?, args.get(5).ok_or("gcol")?, args.get(6).ok_or("vcol")?);
            let (lo, hi) = (args.get(7).ok_or("lo")?.parse().map_err(|_| "lo")?, args.get(8).ok_or("hi")?.parse().map_err(|_| "hi")?);
            let rare = args.get(9).ok_or("rare")?;
            parquet_io::pread::bench_sidecar_pread(&parquet_io::pread::PreadQuery {
                parquet_path: pq, sidecar_path: sc, filter_col: fcol, val_col: vcol, lo, hi, bloom_col: gcol, rare_needle: rare,
            })?;
            parquet_io::scan::run_bench(&parquet_io::scan::ScanSpec { path: pq, filter_col: fcol, group_col: gcol, val_col: vcol, lo, hi })
        }
        Some("bench-adbc") => adbc_ffi::run_adbc_ffi_bench(args.get(2).ok_or("lib")?, args.get(3).ok_or("entry")?, args.get(4).ok_or("db")?, args.get(5).ok_or("sql")?),
        Some("bench-liquid") => {
            let (pq, liq) = (Path::new(args.get(2).ok_or("pq")?), Path::new(args.get(3).ok_or("liq")?));
            let (fcol, gcol, vcol) = (args.get(4).ok_or("fcol")?, args.get(5).ok_or("gcol")?, args.get(6).ok_or("vcol")?);
            let (lo, hi) = (args.get(7).ok_or("lo")?.parse().map_err(|_| "lo")?, args.get(8).ok_or("hi")?.parse().map_err(|_| "hi")?);
            let (rows, bytes, ms) = kernels::liquid_cache::transcode_to_liquid(pq, liq, fcol, gcol, vcol)?;
            println!("LIQUID_TRANSCODE rows={rows} liquid_bytes={bytes} transcode_ms={ms:.2}");
            kernels::liquid_cache::run_liquid_cascading_bench(liq, lo, hi)
        }
        Some("bench-dict-join") => kernels::dict_join::run_dict_join_bench(Path::new(args.get(2).ok_or("fact")?), Path::new(args.get(3).ok_or("dim")?)),
        Some("bench-range-prefix") => range_idx::bench_prefix::run_prefix_bench(Path::new(args.get(2).ok_or("pq")?), args.get(3).ok_or("n_wins")?.parse().map_err(|_| "n_wins")?, args.get(4).ok_or("half_sec")?.parse().map_err(|_| "half_sec")?),
        Some("bench-hint") => range_idx::hint_join::run_hint_bench(Path::new(args.get(2).ok_or("pq")?), args.get(3).ok_or("n_wins")?.parse().map_err(|_| "n_wins")?, args.get(4).ok_or("half_sec")?.parse().map_err(|_| "half_sec")?),
        Some("bench-direct-agg") => range_idx::direct_agg::run_direct_agg_bench(Path::new(args.get(2).ok_or("pq")?), args.get(3).ok_or("reps")?.parse().map_err(|_| "reps")?),
        Some("bench-sidecar-plan") => {
            let (pq, sc) = (Path::new(args.get(2).ok_or("pq")?), Path::new(args.get(3).ok_or("sc")?));
            let (fcol, bcol, needle) = (args.get(4).ok_or("fcol")?, args.get(7).ok_or("bcol")?, args.get(8).ok_or("needle")?);
            let lo = args.get(5).ok_or("lo")?.parse().map_err(|_| "lo")?;
            let hi = args.get(6).ok_or("hi")?.parse().map_err(|_| "hi")?;
            parquet_io::range_plan::run_sidecar_plan_bench(&parquet_io::pread::PreadQuery {
                parquet_path: pq, sidecar_path: sc, filter_col: fcol, val_col: "gas", lo, hi, bloom_col: bcol, rare_needle: needle,
            })
        }
        Some("bench-physics") => physics::bench::run_physics_bench(Path::new(args.get(2).ok_or("eth_pq")?)),
        _ => Err("usage: flashpoint-native-engine <bench-shuffle|build-v2-sidecar|bench-parquet|bench-adbc|bench-liquid|bench-dict-join|bench-range-prefix|bench-hint|bench-direct-agg|bench-sidecar-plan|bench-physics> ...".to_string()),
    }
}

fn main() {
    let args: Vec<String> = env::args().collect();
    if let Err(err) = dispatch(&args) {
        eprintln!("error: {err}");
        process::exit(1);
    }
}
