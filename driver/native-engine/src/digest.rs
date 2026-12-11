use std::collections::HashMap;
use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use arrow::array::{Array, BooleanArray, Decimal128Array, DictionaryArray, Float64Array, Int64Array, StringArray, TimestampMicrosecondArray};
use arrow::compute::{and, kernels::cmp};
use arrow::datatypes::{DataType, Field, Int32Type, Schema};
use arrow::record_batch::RecordBatch;
use parquet::arrow::arrow_reader::{
    ArrowPredicateFn, ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder, RowFilter,
};
use parquet::arrow::ProjectionMask;
use parquet::file::metadata::PageIndexPolicy;
use sha2::{Digest, Sha256};

const HEX_LEN: usize = 12;
const DECIMAL_SCALE_BASE: f64 = 10.0;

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

pub fn make_i64_row_filter(
    pq_schema: &parquet::schema::types::SchemaDescriptor,
    fi: usize,
    bounds: (Option<i64>, Option<i64>),
    is_ts: bool,
) -> RowFilter {
    let (lo, hi) = bounds;
    let pred = ArrowPredicateFn::new(ProjectionMask::roots(pq_schema, [fi]), move |batch| {
        let col = batch.column(0);
        let mk = |v: i64| -> Arc<dyn Array> {
            if is_ts { Arc::new(TimestampMicrosecondArray::from(vec![v])) } else { Arc::new(Int64Array::from(vec![v])) }
        };
        let mut mask: Option<BooleanArray> = lo.map(|l| cmp::gt_eq(col, &arrow::array::Scalar::new(mk(l)))).transpose()?;
        if let Some(h) = hi {
            let le = cmp::lt_eq(col, &arrow::array::Scalar::new(mk(h)))?;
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
    let (i0, i1, i2) = (
        bld.schema().index_of(cols[0]).map_err(|e| e.to_string())?,
        bld.schema().index_of(cols[1]).map_err(|e| e.to_string())?,
        bld.schema().index_of(cols[2]).map_err(|e| e.to_string())?,
    );
    for b in bld.build().map_err(|e| e.to_string())?.flatten() {
        let (a0, a1, a2) = (col_i64(&b, i0)?, col_utf8(&b, i1)?, col_i64(&b, i2)?);
        for row in 0..b.num_rows() {
            if !a0.is_null(row) && !a1.is_null(row) && !a2.is_null(row) {
                on_row(a0.value(row), a1.value(row), a2.value(row));
            }
        }
    }
    Ok(())
}
