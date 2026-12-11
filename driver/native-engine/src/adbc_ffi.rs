use std::time::Instant;

use adbc_core::options::{AdbcVersion, OptionDatabase};
use adbc_core::{Connection, Database, Driver, Statement};
use adbc_driver_manager::ManagedDriver;
use arrow::array::RecordBatchReader;

use crate::digest::{hash_lines, sum_i64_array, sum_numeric_array};

const MS_PER_SEC: f64 = 1000.0;
const AMOUNT_COL_IDX: usize = 2;

fn open_adbc_driver(driver_lib: &str, entrypoint: &str) -> Result<ManagedDriver, String> {
    ManagedDriver::load_dynamic_from_filename(
        driver_lib,
        Some(entrypoint.as_bytes()),
        AdbcVersion::V100,
    )
    .map_err(|e| format!("ADBC load failed ({driver_lib}): {e}"))
}

fn drain_ffi_stream<R: RecordBatchReader>(reader: R) -> Result<(usize, usize, i128, f64), String> {
    let (mut rows, mut batches, mut id_sum, mut amt_sum) = (0usize, 0usize, 0i128, 0.0f64);
    for item in reader {
        let batch = item.map_err(|e| e.to_string())?;
        rows += batch.num_rows();
        batches += 1;
        id_sum += sum_i64_array(batch.column(0).as_ref());
        if batch.num_columns() > AMOUNT_COL_IDX {
            amt_sum += sum_numeric_array(batch.column(AMOUNT_COL_IDX).as_ref());
        }
    }
    Ok((rows, batches, id_sum, amt_sum))
}

pub fn run_adbc_ffi_bench(driver_lib: &str, entrypoint: &str, db_path: &str, sql: &str) -> Result<(), String> {
    let mut driver = open_adbc_driver(driver_lib, entrypoint)?;
    let opts = [(OptionDatabase::Other("path".to_string()), db_path.into())];
    let db = driver.new_database_with_opts(opts).map_err(|e| e.to_string())?;
    let mut conn = db.new_connection().map_err(|e| e.to_string())?;
    let t0 = Instant::now();
    let mut stmt = conn.new_statement().map_err(|e| e.to_string())?;
    stmt.set_sql_query(sql).map_err(|e| e.to_string())?;
    let reader = stmt.execute().map_err(|e| e.to_string())?;
    let (rows, batches, id_sum, amt_sum) = drain_ffi_stream(reader)?;
    let ms = t0.elapsed().as_secs_f64() * MS_PER_SEC;
    let sha = hash_lines(&[format!("{rows}|{id_sum}|{amt_sum:.2}")]);
    println!("ADBC_FFI_RESULT rows={rows} batches={batches} zero_copy_ms={ms:.2} amount_sum={amt_sum:.2} sha={sha}");
    Ok(())
}
