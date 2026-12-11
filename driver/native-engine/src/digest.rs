use std::collections::HashMap;
use std::fs::{self, File};
use std::io::Write;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use arrow::array::{
    Array, BooleanArray, Decimal128Array, DictionaryArray, Float64Array, Int32Array, Int64Array, Scalar, StringArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray,
};
use arrow::compute::{and, kernels::cmp};
use arrow::datatypes::{DataType, Field, Int32Type, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use parquet::arrow::arrow_reader::{
    ArrowPredicateFn, ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReader,
    ParquetRecordBatchReaderBuilder, RowFilter,
};
use parquet::arrow::ProjectionMask;
use parquet::file::metadata::PageIndexPolicy;
use sha2::{Digest, Sha256};

const HEX_LEN: usize = 12;
const DECIMAL_SCALE_BASE: f64 = 10.0;
const MICROS_PER_SEC: i64 = 1_000_000;
const MICROS_PER_MILLI: i64 = 1_000;
const NANOS_PER_MICRO: i64 = 1_000;
static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

pub fn hash_lines(lines: &[String]) -> String {
    let mut hasher = Sha256::new();
    for line in lines {
        hasher.update(line.as_bytes());
        hasher.update(b"\n");
    }
    let hex: String = hasher.finalize().iter().map(|b| format!("{:02x}", b)).collect();
    hex[..HEX_LEN].to_string()
}

pub fn hash_group_totals(mut pairs: Vec<(String, u64, f64)>) -> String {
    pairs.sort_by(|a, b| a.0.cmp(&b.0));
    let lines: Vec<String> = pairs.into_iter().map(|(k, c, s)| format!("{k}|{c}|{s:.2}")).collect();
    hash_lines(&lines)
}

pub fn atomic_write_file(dest: &Path, bytes: &[u8]) {
    let _ = dest.parent().map(fs::create_dir_all);
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = dest.with_extension(format!("tmp.{}.{seq}", std::process::id()));
    if File::create(&tmp).and_then(|mut f| f.write_all(bytes)).is_ok() {
        let _ = fs::rename(&tmp, dest);
    }
}

pub fn sum_i64_array(col: &dyn Array) -> i128 {
    col.as_any().downcast_ref::<Int64Array>().map_or(0, |a| a.iter().flatten().map(|v| v as i128).sum())
}

pub fn sum_numeric_array(col: &dyn Array) -> f64 {
    if let Some(arr) = col.as_any().downcast_ref::<Float64Array>() {
        return arr.iter().flatten().sum();
    }
    if let Some(arr) = col.as_any().downcast_ref::<Decimal128Array>() {
        let scale = DECIMAL_SCALE_BASE.powi(arr.scale() as i32);
        return arr.iter().flatten().map(|v| (v as f64) / scale).sum();
    }
    0.0
}

pub fn open_parquet_builder(
    path: &Path,
    dict_col: Option<&str>,
    policy: PageIndexPolicy,
) -> Result<ParquetRecordBatchReaderBuilder<File>, String> {
    let f = File::open(path).map_err(|e| e.to_string())?;
    let mut opts = ArrowReaderOptions::new().with_page_index_policy(policy);
    if let Some(col_name) = dict_col {
        let arm = ArrowReaderMetadata::load(&f, ArrowReaderOptions::new().with_page_index_policy(policy)).map_err(|e| e.to_string())?;
        let fields: Vec<Field> = arm.schema().fields().iter().map(|fld| {
            if fld.name() == col_name && *fld.data_type() == DataType::Utf8 {
                Field::new(fld.name(), DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)), fld.is_nullable())
            } else {
                (**fld).clone()
            }
        }).collect();
        opts = opts.with_schema(Arc::new(Schema::new(fields)));
    }
    ParquetRecordBatchReaderBuilder::try_new_with_options(f, opts).map_err(|e| e.to_string())
}

pub fn col_i64(b: &RecordBatch, idx: usize) -> Result<&Int64Array, String> {
    b.column(idx).as_any().downcast_ref::<Int64Array>().ok_or_else(|| "expected i64 col".to_string())
}

pub fn col_utf8(b: &RecordBatch, idx: usize) -> Result<&StringArray, String> {
    b.column(idx).as_any().downcast_ref::<StringArray>().ok_or_else(|| "expected utf8 col".to_string())
}

pub fn col_dict(b: &RecordBatch, idx: usize) -> Result<&DictionaryArray<Int32Type>, String> {
    b.column(idx).as_any().downcast_ref::<DictionaryArray<Int32Type>>().ok_or_else(|| "expected dict col".to_string())
}

pub fn open_projected_reader(
    path: &Path,
    dict_col: Option<&str>,
    cols: [&str; 2],
    batch_size: usize,
    filter: Option<(PageIndexPolicy, RowFilter)>,
) -> Result<(ParquetRecordBatchReader, usize, usize), String> {
    let policy = filter.as_ref().map_or(PageIndexPolicy::Skip, |(p, _)| *p);
    let bld = open_parquet_builder(path, dict_col, policy)?;
    let (c0, c1) = (
        bld.schema().index_of(cols[0]).map_err(|e| e.to_string())?,
        bld.schema().index_of(cols[1]).map_err(|e| e.to_string())?,
    );
    let proj = ProjectionMask::roots(bld.parquet_schema(), [c0, c1]);
    let mut bld = bld.with_projection(proj).with_batch_size(batch_size);
    if let Some((_, rf)) = filter {
        bld = bld.with_row_filter(rf);
    }
    Ok((bld.build().map_err(|e| e.to_string())?, usize::from(c0 > c1), usize::from(c1 > c0)))
}

pub fn intern_str(dmap: &mut HashMap<String, i32>, dvals: &mut Vec<String>, s: &str) -> i32 {
    if let Some(&id) = dmap.get(s) {
        return id;
    }
    let id = dvals.len() as i32;
    dvals.push(s.to_string());
    dmap.insert(s.to_string(), id);
    id
}

fn typed_scalar_for(dt: &DataType, val: i64, is_upper: bool) -> Arc<dyn Array> {
    match dt {
        DataType::Int32 => Arc::new(Int32Array::from(vec![val.clamp(i32::MIN as i64, i32::MAX as i64) as i32])),
        DataType::Timestamp(TimeUnit::Second, tz) => {
            let scaled = if is_upper { val.div_euclid(MICROS_PER_SEC) } else { (val + MICROS_PER_SEC - 1).div_euclid(MICROS_PER_SEC) };
            Arc::new(TimestampSecondArray::from(vec![scaled]).with_timezone_opt(tz.clone()))
        }
        DataType::Timestamp(TimeUnit::Millisecond, tz) => {
            let scaled = if is_upper { val.div_euclid(MICROS_PER_MILLI) } else { (val + MICROS_PER_MILLI - 1).div_euclid(MICROS_PER_MILLI) };
            Arc::new(TimestampMillisecondArray::from(vec![scaled]).with_timezone_opt(tz.clone()))
        }
        DataType::Timestamp(TimeUnit::Microsecond, tz) => {
            Arc::new(TimestampMicrosecondArray::from(vec![val]).with_timezone_opt(tz.clone()))
        }
        DataType::Timestamp(TimeUnit::Nanosecond, tz) => {
            Arc::new(TimestampNanosecondArray::from(vec![val.saturating_mul(NANOS_PER_MICRO)]).with_timezone_opt(tz.clone()))
        }
        _ => Arc::new(Int64Array::from(vec![val])),
    }
}

pub fn make_i64_row_filter(
    pq_schema: &parquet::schema::types::SchemaDescriptor,
    fi: usize,
    bounds: (Option<i64>, Option<i64>),
    filter_dt: DataType,
) -> RowFilter {
    let (lo, hi) = bounds;
    let pred = ArrowPredicateFn::new(ProjectionMask::roots(pq_schema, [fi]), move |batch| {
        let col = batch.column(0);
        let mut mask: Option<BooleanArray> = lo.map(|l| cmp::gt_eq(col, &Scalar::new(typed_scalar_for(&filter_dt, l, false)))).transpose()?;
        if let Some(h) = hi {
            let le = cmp::lt_eq(col, &Scalar::new(typed_scalar_for(&filter_dt, h, true)))?;
            mask = Some(match mask { Some(m) => and(&m, &le)?, None => le });
        }
        Ok(mask.unwrap_or_else(|| BooleanArray::from(vec![true; batch.num_rows()])))
    });
    RowFilter::new(vec![Box::new(pred)])
}

pub fn write_dict_section(buf: &mut Vec<u8>, dict_vals: &[String]) {
    buf.extend_from_slice(&(dict_vals.len() as u32).to_le_bytes());
    let mut off = 0u32;
    buf.extend_from_slice(&off.to_le_bytes());
    dict_vals.iter().for_each(|s| {
        off += s.len() as u32;
        buf.extend_from_slice(&off.to_le_bytes());
    });
    dict_vals.iter().for_each(|s| buf.extend_from_slice(s.as_bytes()));
}

pub fn scan_parquet_triples<F>(path: &Path, cols: [&str; 3], mut on_row: F) -> Result<(), String>
where
    F: FnMut(i64, &str, i64),
{
    let bld = open_parquet_builder(path, None, PageIndexPolicy::Skip)?;
    let raw = [
        bld.schema().index_of(cols[0]).map_err(|e| e.to_string())?,
        bld.schema().index_of(cols[1]).map_err(|e| e.to_string())?,
        bld.schema().index_of(cols[2]).map_err(|e| e.to_string())?,
    ];
    let mut sorted = raw.to_vec();
    (sorted.sort_unstable(), sorted.dedup());
    let pos = |r: usize| sorted.iter().position(|&x| x == r).unwrap();
    let (p0, p1, p2) = (pos(raw[0]), pos(raw[1]), pos(raw[2]));
    let proj = ProjectionMask::roots(bld.parquet_schema(), sorted);
    for b in bld.with_projection(proj).build().map_err(|e| e.to_string())?.flatten() {
        let (a0, a1, a2) = (col_i64(&b, p0)?, col_utf8(&b, p1)?, col_i64(&b, p2)?);
        for row in 0..b.num_rows() {
            if !a0.is_null(row) && !a1.is_null(row) && !a2.is_null(row) {
                on_row(a0.value(row), a1.value(row), a2.value(row));
            }
        }
    }
    Ok(())
}
