use std::collections::HashMap;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow::array::{Array, DictionaryArray, Float64Array, Int32Array, Int64Array, StringArray, TimestampMicrosecondArray};
use arrow::datatypes::{DataType, Field, Int32Type, Schema};
use arrow::record_batch::RecordBatch;
use memmap2::Mmap;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
use parquet::arrow::ProjectionMask;
use parquet::file::metadata::PageIndexPolicy;

use crate::digest::{hash_lines, intern_str, make_i64_row_filter, write_dict_section};

const BATCH_SIZE: usize = 16_384;
const TAG_I64: u8 = 0;
const TAG_F64: u8 = 1;
const TAG_DICT_UTF8: u8 = 3;
const BITS_PER_BYTE: usize = 8;

pub struct WireScanReq {
    pub path: String,
    pub cols: Vec<String>,
    pub filter_col: Option<String>,
    pub min_val: Option<i64>,
    pub max_val: Option<i64>,
    pub liquid_dir: Option<String>,
}

fn dict_all_utf8_schema(base: &Schema) -> Arc<Schema> {
    let fields: Vec<Field> = base.fields().iter().map(|f| {
        if *f.data_type() == DataType::Utf8 {
            Field::new(f.name(), DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)), f.is_nullable())
        } else {
            (**f).clone()
        }
    }).collect();
    Arc::new(Schema::new(fields))
}

fn write_null_bitmap(buf: &mut Vec<u8>, nulls: &[bool]) {
    let null_cnt = nulls.iter().filter(|&&b| b).count() as u32;
    buf.extend_from_slice(&null_cnt.to_le_bytes());
    if null_cnt == 0 {
        return;
    }
    let mut bits = vec![0u8; nulls.len().div_ceil(BITS_PER_BYTE)];
    nulls.iter().enumerate().filter(|(_, &n)| n).for_each(|(i, _)| bits[i / BITS_PER_BYTE] |= 1u8 << (i % BITS_PER_BYTE));
    buf.extend_from_slice(&bits);
}

fn append_num_chunk(c: &dyn Array, is_f64: bool, raw: &mut Vec<[u8; 8]>, nulls: &mut Vec<bool>) -> Result<(), String> {
    if is_f64 {
        let a = c.as_any().downcast_ref::<Float64Array>().ok_or("f64")?;
        a.iter().for_each(|o| { nulls.push(o.is_none()); raw.push(o.unwrap_or(0.0).to_le_bytes()); });
    } else if let Some(a) = c.as_any().downcast_ref::<Int64Array>() {
        a.iter().for_each(|o| { nulls.push(o.is_none()); raw.push(o.unwrap_or(0).to_le_bytes()); });
    } else if let Some(a) = c.as_any().downcast_ref::<TimestampMicrosecondArray>() {
        a.iter().for_each(|o| { nulls.push(o.is_none()); raw.push(o.unwrap_or(0).to_le_bytes()); });
    } else if let Some(a) = c.as_any().downcast_ref::<Int32Array>() {
        a.iter().for_each(|o| { nulls.push(o.is_none()); raw.push((o.unwrap_or(0) as i64).to_le_bytes()); });
    } else {
        return Err(format!("unsupported num col {:?}", c.data_type()));
    }
    Ok(())
}

fn encode_dict_utf8_col(buf: &mut Vec<u8>, batches: &[RecordBatch], ci: usize) -> Result<(), String> {
    buf.push(TAG_DICT_UTF8);
    let (mut dmap, mut dvals, mut ids, mut nulls) = (HashMap::new(), Vec::new(), Vec::new(), Vec::new());
    for b in batches {
        let c = b.column(ci);
        if let Some(d) = c.as_any().downcast_ref::<DictionaryArray<Int32Type>>() {
            let v = d.values().as_any().downcast_ref::<StringArray>().ok_or("dict utf8")?;
            let remap: Vec<i32> = (0..v.len()).map(|i| intern_str(&mut dmap, &mut dvals, v.value(i))).collect();
            d.keys().iter().for_each(|o| { nulls.push(o.is_none()); ids.push(o.map_or(0, |k| remap[k as usize])); });
        } else if let Some(a) = c.as_any().downcast_ref::<StringArray>() {
            a.iter().for_each(|o| { nulls.push(o.is_none()); ids.push(o.map_or(0, |s| intern_str(&mut dmap, &mut dvals, s))); });
        } else { return Err(format!("expected utf8 col {:?}", c.data_type())); }
    }
    write_null_bitmap(buf, &nulls);
    write_dict_section(buf, &dvals);
    ids.iter().for_each(|id| buf.extend_from_slice(&id.to_le_bytes()));
    Ok(())
}

fn encode_batches_wire(batches: &[RecordBatch], req_cols: &[String], proj_names: &[String]) -> Result<Vec<u8>, String> {
    let total: usize = batches.iter().map(|b| b.num_rows()).sum();
    let mut buf = Vec::new();
    [&(total as u32).to_le_bytes()[..], &(req_cols.len() as u32).to_le_bytes()].iter().for_each(|s| buf.extend_from_slice(s));
    if total == 0 {
        return Ok(buf);
    }
    for name in req_cols {
        let ci = proj_names.iter().position(|p| p == name).ok_or_else(|| format!("missing col {name}"))?;
        match batches[0].column(ci).data_type() {
            DataType::Int64 | DataType::Int32 | DataType::Timestamp(_, _) | DataType::Float64 => {
                let is_f64 = matches!(batches[0].column(ci).data_type(), DataType::Float64);
                buf.push(if is_f64 { TAG_F64 } else { TAG_I64 });
                let (mut raw, mut nulls) = (Vec::with_capacity(total), Vec::with_capacity(total));
                for b in batches { append_num_chunk(b.column(ci).as_ref(), is_f64, &mut raw, &mut nulls)?; }
                write_null_bitmap(&mut buf, &nulls);
                raw.iter().for_each(|bytes| buf.extend_from_slice(bytes));
            }
            DataType::Utf8 | DataType::Dictionary(_, _) => encode_dict_utf8_col(&mut buf, batches, ci)?,
            dt => return Err(format!("unsupported wire col {name}: {dt:?}")),
        }
    }
    Ok(buf)
}

fn read_parquet_filtered(req: &WireScanReq) -> Result<(Vec<RecordBatch>, Vec<String>), String> {
    let f = File::open(Path::new(&req.path)).map_err(|e| e.to_string())?;
    let arm = ArrowReaderMetadata::load(&f, ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Optional)).map_err(|e| e.to_string())?;
    let opts = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Optional).with_schema(dict_all_utf8_schema(arm.schema()));
    let mut bld = ParquetRecordBatchReaderBuilder::try_new_with_options(f, opts).map_err(|e| e.to_string())?;
    let mut idxs: Vec<usize> = req.cols.iter().map(|c| bld.schema().index_of(c).map_err(|e| e.to_string())).collect::<Result<_, _>>()?;
    (idxs.sort_unstable(), idxs.dedup());
    let proj_names: Vec<String> = idxs.iter().map(|&i| bld.schema().field(i).name().clone()).collect();
    if let (Some(fc), true) = (&req.filter_col, req.min_val.is_some() || req.max_val.is_some()) {
        let fi = bld.schema().index_of(fc).map_err(|e| e.to_string())?;
        let is_ts = matches!(bld.schema().field(fi).data_type(), DataType::Timestamp(_, _));
        let rf = make_i64_row_filter(bld.parquet_schema(), fi, (req.min_val, req.max_val), is_ts);
        bld = bld.with_row_filter(rf);
    }
    let proj = ProjectionMask::roots(bld.parquet_schema(), idxs);
    let batches: Result<Vec<_>, _> = bld.with_projection(proj).with_batch_size(BATCH_SIZE).build().map_err(|e| e.to_string())?.collect();
    Ok((batches.map_err(|e| e.to_string())?, proj_names))
}

pub fn scan_parquet_to_wire(req: &WireScanReq) -> Result<Vec<u8>, String> {
    let cache_opt = req.liquid_dir.as_ref().filter(|d| !d.is_empty()).map(|dir| {
        let k = hash_lines(&[format!("{}|{}|{:?}|{:?}|{:?}", req.path, req.cols.join(","), req.filter_col, req.min_val, req.max_val)]);
        PathBuf::from(dir).join(format!("{k}.fpcol"))
    });
    if let Some(cp) = cache_opt.as_ref().filter(|p| p.is_file()) {
        return Ok(unsafe { Mmap::map(&File::open(cp).map_err(|e| e.to_string())?) }.map_err(|e| e.to_string())?.to_vec());
    }
    let (batches, proj_names) = read_parquet_filtered(req)?;
    let wire = encode_batches_wire(&batches, &req.cols, &proj_names)?;
    if let Some(cp) = cache_opt {
        let _ = cp.parent().map(fs::create_dir_all);
        if File::create(cp.with_extension("tmp")).and_then(|mut o| o.write_all(&wire)).is_ok() { let _ = fs::rename(cp.with_extension("tmp"), &cp); }
    }
    Ok(wire)
}
