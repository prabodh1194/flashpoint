use std::collections::HashMap;
use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use arrow::array::Array;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder};
use parquet::arrow::ProjectionMask;
use parquet::file::metadata::PageIndexPolicy;

use crate::digest::{intern_str, make_i64_row_filter, write_dict_section};
use crate::kernels::liquid_col::{
    append_arrow_col, col_cache_path, ensure_columns_cached, LiquidColMmap, BLOCK_ROWS, TAG_DICT_UTF8,
};

const BATCH_SIZE: usize = 16_384;
const BLOCKS_PER_BATCH: usize = 16;
const BITS_PER_BYTE: usize = 8;

pub struct WireScanReq {
    pub path: String,
    pub cols: Vec<String>,
    pub filter_col: Option<String>,
    pub min_val: Option<i64>,
    pub max_val: Option<i64>,
    pub liquid_dir: Option<String>,
    pub row_groups: Option<Vec<usize>>,
}

pub enum NativeScanCursor {
    Liquid(LiquidCursor),
    Parquet(ParquetCursor),
}

pub struct LiquidCursor {
    proj: Vec<LiquidColMmap>,
    filter: Option<LiquidColMmap>,
    lo: Option<i64>,
    hi: Option<i64>,
    blk_list: Vec<usize>,
    cur_pos: usize,
}

pub struct ParquetCursor {
    reader: ParquetRecordBatchReader,
    req_cols: Vec<String>,
    proj_names: Vec<String>,
}

pub fn write_null_bitmap(buf: &mut Vec<u8>, nulls: &[bool]) {
    let null_cnt = nulls.iter().filter(|&&b| b).count() as u32;
    buf.extend_from_slice(&null_cnt.to_le_bytes());
    if null_cnt == 0 { return; }
    let mut bits = vec![0u8; nulls.len().div_ceil(BITS_PER_BYTE)];
    nulls.iter().enumerate().filter(|(_, &n)| n).for_each(|(i, _)| bits[i / BITS_PER_BYTE] |= 1u8 << (i % BITS_PER_BYTE));
    buf.extend_from_slice(&bits);
}

fn encode_arrow_col(buf: &mut Vec<u8>, c: &dyn Array) -> Result<(), String> {
    let (mut vals, mut nulls, mut dmap, mut dvals) = (Vec::with_capacity(c.len()), Vec::with_capacity(c.len()), HashMap::new(), Vec::new());
    let tag = append_arrow_col(c, &mut vals, &mut nulls, &mut dmap, &mut dvals)?;
    buf.push(tag);
    write_null_bitmap(buf, &nulls);
    if tag == TAG_DICT_UTF8 {
        write_dict_section(buf, &dvals);
        vals.iter().for_each(|&id| buf.extend_from_slice(&(id as i32).to_le_bytes()));
    } else {
        vals.iter().for_each(|v| buf.extend_from_slice(&v.to_le_bytes()));
    }
    Ok(())
}

fn encode_single_batch(b: &RecordBatch, req_cols: &[String], proj_names: &[String]) -> Result<Vec<u8>, String> {
    let mut buf = Vec::new();
    [&(b.num_rows() as u32).to_le_bytes()[..], &(req_cols.len() as u32).to_le_bytes()].iter().for_each(|s| buf.extend_from_slice(s));
    for name in req_cols {
        let ci = proj_names.iter().position(|p| p == name).ok_or_else(|| format!("missing col {name}"))?;
        encode_arrow_col(&mut buf, b.column(ci).as_ref())?;
    }
    Ok(buf)
}

fn encode_liquid_col_slice(buf: &mut Vec<u8>, col: &LiquidColMmap, sel: &[(usize, usize)]) {
    buf.push(col.tag);
    let mut nulls = Vec::with_capacity(sel.len());
    if col.tag == TAG_DICT_UTF8 {
        let (mut dmap, mut dvals, mut ids) = (HashMap::new(), Vec::new(), Vec::with_capacity(sel.len()));
        for &(b, i) in sel {
            let m = col.blk(b);
            let is_n = col.is_null(&m, i);
            nulls.push(is_n);
            ids.push(if is_n { 0 } else { intern_str(&mut dmap, &mut dvals, col.dict_str(col.unpack_i64(&m, i) as usize)) });
        }
        write_null_bitmap(buf, &nulls);
        write_dict_section(buf, &dvals);
        ids.iter().for_each(|id| buf.extend_from_slice(&id.to_le_bytes()));
    } else {
        let mut vals = Vec::with_capacity(sel.len());
        for &(b, i) in sel {
            let m = col.blk(b);
            let is_n = col.is_null(&m, i);
            (nulls.push(is_n), vals.push(if is_n { 0 } else { col.unpack_i64(&m, i) }));
        }
        write_null_bitmap(buf, &nulls);
        vals.iter().for_each(|v| buf.extend_from_slice(&v.to_le_bytes()));
    }
}

pub fn matching_block_rows(fcol: Option<&LiquidColMmap>, ref_col: &LiquidColMmap, b: usize, bounds: (Option<i64>, Option<i64>), out: &mut Vec<usize>) {
    if let Some(fc) = fcol {
        let m = fc.blk(b);
        if (m.null_cnt as usize) == m.rows || bounds.0.is_some_and(|l| m.max_v < l) || bounds.1.is_some_and(|h| m.min_v > h) { return; }
        for i in 0..m.rows {
            if !fc.is_null(&m, i) {
                let v = fc.unpack_i64(&m, i);
                if bounds.0.is_none_or(|l| v >= l) && bounds.1.is_none_or(|h| v <= h) { out.push(i); }
            }
        }
    } else {
        out.extend(0..ref_col.blk(b).rows);
    }
}

fn next_liquid_wire(cur: &mut LiquidCursor) -> Result<Option<Vec<u8>>, String> {
    let (mut sel, mut rows) = (Vec::<(usize, usize)>::new(), Vec::new());
    while cur.cur_pos < cur.blk_list.len() && sel.is_empty() {
        let end = (cur.cur_pos + BLOCKS_PER_BATCH).min(cur.blk_list.len());
        for &b in &cur.blk_list[cur.cur_pos..end] {
            rows.clear();
            matching_block_rows(cur.filter.as_ref(), &cur.proj[0], b, (cur.lo, cur.hi), &mut rows);
            rows.iter().for_each(|&i| sel.push((b, i)));
        }
        cur.cur_pos = end;
    }
    if sel.is_empty() { return Ok(None); }
    let mut buf = Vec::new();
    [&(sel.len() as u32).to_le_bytes()[..], &(cur.proj.len() as u32).to_le_bytes()].iter().for_each(|s| buf.extend_from_slice(s));
    cur.proj.iter().for_each(|col| encode_liquid_col_slice(&mut buf, col, &sel));
    Ok(Some(buf))
}

fn open_parquet_cursor(req: &WireScanReq) -> Result<ParquetCursor, String> {
    let f = File::open(Path::new(&req.path)).map_err(|e| e.to_string())?;
    let arm = ArrowReaderMetadata::load(&f, ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Optional)).map_err(|e| e.to_string())?;
    let fields: Vec<Field> = arm.schema().fields().iter().map(|fld| {
        if *fld.data_type() == DataType::Utf8 { Field::new(fld.name(), DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)), fld.is_nullable()) } else { (**fld).clone() }
    }).collect();
    let opts = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Optional).with_schema(Arc::new(Schema::new(fields)));
    let mut bld = ParquetRecordBatchReaderBuilder::try_new_with_options(f, opts).map_err(|e| e.to_string())?;
    let mut idxs: Vec<usize> = req.cols.iter().map(|c| bld.schema().index_of(c).map_err(|e| e.to_string())).collect::<Result<_, _>>()?;
    (idxs.sort_unstable(), idxs.dedup());
    let proj_names: Vec<String> = idxs.iter().map(|&i| bld.schema().field(i).name().clone()).collect();
    if let (Some(fc), true) = (&req.filter_col, req.min_val.is_some() || req.max_val.is_some()) {
        let fi = bld.schema().index_of(fc).map_err(|e| e.to_string())?;
        let fdt = bld.schema().field(fi).data_type().clone();
        let rf = make_i64_row_filter(bld.parquet_schema(), fi, (req.min_val, req.max_val), fdt);
        bld = bld.with_row_filter(rf);
    }
    let proj = ProjectionMask::roots(bld.parquet_schema(), idxs);
    if let Some(rgs) = &req.row_groups { bld = bld.with_row_groups(rgs.clone()); }
    let reader = bld.with_projection(proj).with_batch_size(BATCH_SIZE).build().map_err(|e| e.to_string())?;
    Ok(ParquetCursor { reader, req_cols: req.cols.clone(), proj_names })
}

fn rg_blocks_for(pq_path: &Path, rgs: &[usize], n_blks: usize) -> Result<Vec<usize>, String> {
    let f = File::open(pq_path).map_err(|e| e.to_string())?;
    let arm = ArrowReaderMetadata::load(&f, ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Skip)).map_err(|e| e.to_string())?;
    let (mut row_off, mut blks) = (0usize, Vec::new());
    for (rg_i, rg) in arm.metadata().row_groups().iter().enumerate() {
        let rows = rg.num_rows().max(0) as usize;
        if rgs.contains(&rg_i) && rows > 0 {
            let (b0, b1) = (row_off / BLOCK_ROWS, (row_off + rows).div_ceil(BLOCK_ROWS).min(n_blks));
            blks.extend(b0..b1);
        }
        row_off += rows;
    }
    (blks.sort_unstable(), blks.dedup());
    Ok(blks)
}

pub fn open_scan_cursor(req: &WireScanReq) -> Result<NativeScanCursor, String> {
    let Some(dir) = req.liquid_dir.as_ref().filter(|d| !d.is_empty() && !req.cols.is_empty()) else {
        return Ok(NativeScanCursor::Parquet(open_parquet_cursor(req)?));
    };
    let (pq_path, ldir) = (Path::new(&req.path), Path::new(dir));
    let mut needed = req.cols.clone();
    if let Some(fc) = &req.filter_col { needed.push(fc.clone()); }
    ensure_columns_cached(pq_path, ldir, &needed)?;
    let proj: Vec<_> = req.cols.iter().map(|c| LiquidColMmap::open(&col_cache_path(ldir, pq_path, c)?)).collect::<Result<_, _>>()?;
    let filter = match (&req.filter_col, req.min_val.is_some() || req.max_val.is_some()) {
        (Some(fc), true) => Some(LiquidColMmap::open(&col_cache_path(ldir, pq_path, fc)?)?),
        _ => None,
    };
    let blk_list = match &req.row_groups { Some(rgs) => rg_blocks_for(pq_path, rgs, proj[0].n_blks)?, None => (0..proj[0].n_blks).collect() };
    Ok(NativeScanCursor::Liquid(LiquidCursor { proj, filter, lo: req.min_val, hi: req.max_val, blk_list, cur_pos: 0 }))
}

pub fn next_cursor_batch(cursor: &mut NativeScanCursor) -> Result<Option<Vec<u8>>, String> {
    match cursor {
        NativeScanCursor::Liquid(cur) => next_liquid_wire(cur),
        NativeScanCursor::Parquet(cur) => {
            for item in cur.reader.by_ref() {
                let b = item.map_err(|e| e.to_string())?;
                if b.num_rows() > 0 { return Ok(Some(encode_single_batch(&b, &cur.req_cols, &cur.proj_names)?)); }
            }
            Ok(None)
        }
    }
}
