mod adbc_ffi;
mod digest;
mod kernels;
mod parquet_pread;
mod parquet_scan;
mod parquet_sidecar;
mod shuffle_ipc;

use std::env;
use std::path::Path;
use std::process;

fn dispatch(args: &[String]) -> Result<(), String> {
    match args.get(1).map(String::as_str) {
        Some("bench-shuffle") => {
            let pq = Path::new(args.get(2).ok_or("missing parquet_path")?);
            let dir = Path::new(args.get(3).ok_or("missing work_dir")?);
            shuffle_ipc::run_bench(pq, dir)
        }
        Some("build-v2-sidecar") => {
            let src = Path::new(args.get(2).ok_or("missing src_parquet")?);
            let dst = Path::new(args.get(3).ok_or("missing dst_v2_parquet")?);
            let bloom_col = args.get(4).ok_or("missing bloom_col")?;
            let rows = parquet_sidecar::rewrite_v2_indexed(src, dst, bloom_col)?;
            let (sc_path, sc_len) = parquet_sidecar::build_sidecar(dst, bloom_col)?;
            println!("SIDECAR_BUILT rows={rows} v2_parquet={} sidecar={sc_path} sidecar_bytes={sc_len}", dst.display());
            Ok(())
        }
        Some("bench-parquet") => {
            let pq = Path::new(args.get(2).ok_or("missing v2_parquet")?);
            let sc = Path::new(args.get(3).ok_or("missing sidecar_path")?);
            let fcol = args.get(4).ok_or("missing filter_col")?;
            let gcol = args.get(5).ok_or("missing group_col")?;
            let vcol = args.get(6).ok_or("missing val_col")?;
            let lo: i64 = args.get(7).ok_or("missing lo")?.parse().map_err(|_| "bad lo")?;
            let hi: i64 = args.get(8).ok_or("missing hi")?.parse().map_err(|_| "bad hi")?;
            let rare = args.get(9).ok_or("missing rare_bloom_needle")?;
            let pq = parquet_pread::PreadQuery {
                parquet_path: pq,
                sidecar_path: sc,
                filter_col: fcol,
                val_col: vcol,
                lo,
                hi,
                bloom_col: gcol,
                rare_needle: rare,
            };
            parquet_pread::bench_sidecar_pread(&pq)?;
            let scan = parquet_scan::ScanSpec {
                path: pq.parquet_path,
                filter_col: fcol,
                group_col: gcol,
                val_col: vcol,
                lo,
                hi,
            };
            parquet_scan::run_bench(&scan)
        }
        Some("bench-adbc") => {
            let lib = args.get(2).ok_or("missing driver_lib")?;
            let entry = args.get(3).ok_or("missing entrypoint")?;
            let db = args.get(4).ok_or("missing db_path")?;
            let sql = args.get(5).ok_or("missing sql")?;
            adbc_ffi::run_adbc_ffi_bench(lib, entry, db, sql)
        }
        Some("bench-liquid") => {
            let pq = Path::new(args.get(2).ok_or("missing parquet_path")?);
            let liq = Path::new(args.get(3).ok_or("missing liquid_path")?);
            let fcol = args.get(4).ok_or("missing filter_col")?;
            let gcol = args.get(5).ok_or("missing group_col")?;
            let vcol = args.get(6).ok_or("missing val_col")?;
            let lo: i64 = args.get(7).ok_or("missing lo")?.parse().map_err(|_| "bad lo")?;
            let hi: i64 = args.get(8).ok_or("missing hi")?.parse().map_err(|_| "bad hi")?;
            let (rows, bytes, t_ms) = kernels::liquid_cache::transcode_to_liquid(pq, liq, fcol, gcol, vcol)?;
            println!("LIQUID_TRANSCODE rows={rows} liquid_bytes={bytes} transcode_ms={t_ms:.2}");
            kernels::liquid_cache::run_liquid_cascading_bench(liq, lo, hi)
        }
        Some("bench-dict-join") => {
            let fact = Path::new(args.get(2).ok_or("missing fact_parquet")?);
            let dim = Path::new(args.get(3).ok_or("missing dim_parquet")?);
            kernels::dict_join::run_dict_join_bench(fact, dim)
        }
        _ => Err("usage: flashpoint-native-engine <bench-shuffle|build-v2-sidecar|bench-parquet|bench-adbc|bench-liquid|bench-dict-join> ...".to_string()),
    }
}

fn main() {
    let args: Vec<String> = env::args().collect();
    if let Err(err) = dispatch(&args) {
        eprintln!("error: {err}");
        process::exit(1);
    }
}
