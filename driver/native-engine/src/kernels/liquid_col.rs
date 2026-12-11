use std::collections::HashMap;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

use arrow::array::{
    Array, DictionaryArray, Float64Array, Int32Array, Int64Array, StringArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray,
};
use arrow::datatypes::{DataType, Int32Type, TimeUnit};
use arrow::record_batch::RecordBatch;
use memmap2::Mmap;
use parquet::arrow::ProjectionMask;
use parquet::file::metadata::PageIndexPolicy;

use crate::digest::{atomic_write_file, hash_lines, intern_str, open_parquet_builder, write_dict_section};

pub const BLOCK_ROWS: usize = 1_024;
pub const TAG_I64: u8 = 0;
pub const TAG_F64: u8 = 1;
pub const TAG_DICT_UTF8: u8 = 3;
const COL_MAGIC: &[u8; 8] = b"FPLQCOL1";
const WORD_BITS: usize = 64;
const WORD_BYTES: usize = 8;
const U32_BYTES: usize = 4;
const BITS_PER_BYTE: usize = 8;
const OFF_MAX: usize = 8;
const OFF_WOFF: usize = 16;
const OFF_NOFF: usize = 20;
const OFF_NCNT: usize = 24;
const OFF_BW: usize = 26;
const OFF_ROWS: usize = 27;
const BLOCK_HDR_BYTES: usize = 29;
const FILE_HDR_BYTES: usize = 21;
const NO_NULLS_OFF: u32 = u32::MAX;
const MICROS_PER_SEC: i64 = 1_000_000;
const MICROS_PER_MILLI: i64 = 1_000;
const NANOS_PER_MICRO: i64 = 1_000;

pub struct BlkMeta {
    pub min_v: i64,
    pub max_v: i64,
    pub word_off: usize,
    pub null_off: u32,
    pub null_cnt: u16,
    pub bw: u8,
    pub rows: usize,
}

pub struct LiquidColMmap {
    pub mmap: Mmap,
    pub tag: u8,
    pub n_blks: usize,
    words_start: usize,
    words_count: usize,
    nulls_start: usize,
    dict_offs_start: usize,
    dict_blob_start: usize,
}

pub fn col_cache_path(liquid_dir: &Path, pq_path: &Path, col_name: &str) -> Result<PathBuf, String> {
    let canon = fs::canonicalize(pq_path).unwrap_or_else(|_| pq_path.to_path_buf());
    let meta = fs::metadata(&canon).map_err(|e| e.to_string())?;
    let mtime = meta.modified().ok().and_then(|t| t.duration_since(UNIX_EPOCH).ok()).map_or(0, |d| d.as_nanos());
    let key = hash_lines(&[format!("{}|{}|{mtime}|{col_name}", canon.display(), meta.len())]);
    Ok(liquid_dir.join(format!("{key}.fplqcol")))
}

pub fn pack_block_bits(vals: &[i64], nulls: &[bool], raw_u64: bool, words: &mut Vec<u64>) -> (i64, i64, u8) {
    let (mut lo, mut hi, mut any) = (i64::MAX, i64::MIN, false);
    for (&v, &n) in vals.iter().zip(nulls.iter()) { if !n { (lo = lo.min(v), hi = hi.max(v), any = true); } }
    if !any { return (0, 0, 0); }
    let sp = hi.wrapping_sub(lo) as u64;
    let bw = if raw_u64 { WORD_BITS as u8 } else { (WORD_BITS - sp.leading_zeros() as usize) as u8 };
    if bw == 0 { return (lo, hi, 0); }
    let base = words.len();
    words.resize(base + (vals.len() * (bw as usize)).div_ceil(WORD_BITS), 0u64);
    for (i, &v) in vals.iter().enumerate() {
        let delta = if raw_u64 { v as u64 } else { v.wrapping_sub(lo) as u64 * u64::from(!nulls[i]) };
        let (wi, sh) = (base + (i * (bw as usize)) / WORD_BITS, (i * (bw as usize)) % WORD_BITS);
        words[wi] |= delta << sh;
        if sh + (bw as usize) > WORD_BITS { words[wi + 1] |= delta >> (WORD_BITS - sh); }
    }
    (lo, hi, bw)
}

pub fn encode_col_bytes(tag: u8, vals: &[i64], nulls: &[bool], dict: Option<&[String]>) -> Vec<u8> {
    let (mut hdrs, mut words, mut nbits, mut out) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    for (vc, nc) in vals.chunks(BLOCK_ROWS).zip(nulls.chunks(BLOCK_ROWS)) {
        let (woff, ncnt, (lo, hi, bw)) = (words.len() as u32, nc.iter().filter(|&&b| b).count() as u16, pack_block_bits(vc, nc, tag == TAG_F64, &mut words));
        let noff = if ncnt == 0 { NO_NULLS_OFF } else { nbits.len() as u32 };
        if ncnt > 0 { let base = nbits.len(); nbits.resize(base + vc.len().div_ceil(BITS_PER_BYTE), 0u8); nc.iter().enumerate().filter(|(_, &n)| n).for_each(|(i, _)| nbits[base + i / BITS_PER_BYTE] |= 1u8 << (i % BITS_PER_BYTE)); }
        hdrs.push((lo, hi, woff, noff, ncnt, bw, vc.len() as u16));
    }
    [&COL_MAGIC[..], &(vals.len() as u64).to_le_bytes(), &[tag], &(hdrs.len() as u32).to_le_bytes()].iter().for_each(|s| out.extend_from_slice(s));
    hdrs.iter().for_each(|(lo, hi, wo, no, nc, bw, rc)| [&lo.to_le_bytes()[..], &hi.to_le_bytes(), &wo.to_le_bytes(), &no.to_le_bytes(), &nc.to_le_bytes(), &[*bw], &rc.to_le_bytes()].iter().for_each(|s| out.extend_from_slice(s)));
    out.extend_from_slice(&(words.len() as u32).to_le_bytes());
    words.iter().for_each(|w| out.extend_from_slice(&w.to_le_bytes()));
    [&(nbits.len() as u32).to_le_bytes()[..], &nbits].iter().for_each(|s| out.extend_from_slice(s));
    if let Some(d) = dict { write_dict_section(&mut out, d); }
    out
}

fn append_ts_col(c: &dyn Array, unit: &TimeUnit, vals: &mut Vec<i64>, nulls: &mut Vec<bool>) {
    match unit {
        TimeUnit::Microsecond => c.as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap().iter().for_each(|o| { nulls.push(o.is_none()); vals.push(o.unwrap_or(0)); }),
        TimeUnit::Millisecond => c.as_any().downcast_ref::<TimestampMillisecondArray>().unwrap().iter().for_each(|o| { nulls.push(o.is_none()); vals.push(o.unwrap_or(0).saturating_mul(MICROS_PER_MILLI)); }),
        TimeUnit::Second => c.as_any().downcast_ref::<TimestampSecondArray>().unwrap().iter().for_each(|o| { nulls.push(o.is_none()); vals.push(o.unwrap_or(0).saturating_mul(MICROS_PER_SEC)); }),
        TimeUnit::Nanosecond => c.as_any().downcast_ref::<TimestampNanosecondArray>().unwrap().iter().for_each(|o| { nulls.push(o.is_none()); vals.push(o.unwrap_or(0).div_euclid(NANOS_PER_MICRO)); }),
    }
}

pub fn append_arrow_col(c: &dyn Array, vals: &mut Vec<i64>, nulls: &mut Vec<bool>, dmap: &mut HashMap<String, i32>, dvals: &mut Vec<String>) -> Result<u8, String> {
    match c.data_type() {
        DataType::Int64 => { c.as_any().downcast_ref::<Int64Array>().unwrap().iter().for_each(|o| { nulls.push(o.is_none()); vals.push(o.unwrap_or(0)); }); Ok(TAG_I64) }
        DataType::Int32 => { c.as_any().downcast_ref::<Int32Array>().unwrap().iter().for_each(|o| { nulls.push(o.is_none()); vals.push(o.unwrap_or(0) as i64); }); Ok(TAG_I64) }
        DataType::Float64 => { c.as_any().downcast_ref::<Float64Array>().unwrap().iter().for_each(|o| { nulls.push(o.is_none()); vals.push(o.unwrap_or(0.0).to_bits() as i64); }); Ok(TAG_F64) }
        DataType::Timestamp(u, _) => { append_ts_col(c, u, vals, nulls); Ok(TAG_I64) }
        DataType::Utf8 => { c.as_any().downcast_ref::<StringArray>().unwrap().iter().for_each(|o| { nulls.push(o.is_none()); vals.push(o.map_or(0, |s| intern_str(dmap, dvals, s) as i64)); }); Ok(TAG_DICT_UTF8) }
        DataType::Dictionary(_, _) => {
            let d = c.as_any().downcast_ref::<DictionaryArray<Int32Type>>().ok_or("dict")?;
            let v = d.values().as_any().downcast_ref::<StringArray>().ok_or("dict utf8")?;
            let rm: Vec<i64> = (0..v.len()).map(|i| intern_str(dmap, dvals, v.value(i)) as i64).collect();
            d.keys().iter().for_each(|o| { nulls.push(o.is_none()); vals.push(o.map_or(0, |k| rm[k as usize])); });
            Ok(TAG_DICT_UTF8)
        }
        dt => Err(format!("unsupported liquid col {dt:?}")),
    }
}

pub fn ensure_columns_cached(pq_path: &Path, liquid_dir: &Path, cols: &[String]) -> Result<(), String> {
    let mut missing: Vec<(String, PathBuf)> = Vec::new();
    for c in cols {
        let cp = col_cache_path(liquid_dir, pq_path, c)?;
        if !cp.is_file() && !missing.iter().any(|(n, _)| n == c) { missing.push((c.clone(), cp)); }
    }
    if missing.is_empty() { return Ok(()); }
    let bld = open_parquet_builder(pq_path, None, PageIndexPolicy::Skip)?;
    let mut idxs: Vec<usize> = missing.iter().map(|(c, _)| bld.schema().index_of(c).map_err(|e| e.to_string())).collect::<Result<_, _>>()?;
    (idxs.sort_unstable(), idxs.dedup());
    let proj_names: Vec<String> = idxs.iter().map(|&i| bld.schema().field(i).name().clone()).collect();
    let proj = ProjectionMask::roots(bld.parquet_schema(), idxs);
    let batches: Vec<RecordBatch> = bld.with_projection(proj).build().map_err(|e| e.to_string())?.collect::<Result<_, _>>().map_err(|e| e.to_string())?;
    persist_missing_cols(&batches, &proj_names, &missing)
}

fn persist_missing_cols(batches: &[RecordBatch], proj_names: &[String], missing: &[(String, PathBuf)]) -> Result<(), String> {
    for (name, dest) in missing {
        let ci = proj_names.iter().position(|n| n == name).ok_or("col")?;
        let (mut vals, mut nulls, mut dmap, mut dvals, mut tag) = (Vec::new(), Vec::new(), HashMap::new(), Vec::new(), TAG_I64);
        for b in batches { tag = append_arrow_col(b.column(ci).as_ref(), &mut vals, &mut nulls, &mut dmap, &mut dvals)?; }
        atomic_write_file(dest, &encode_col_bytes(tag, &vals, &nulls, (tag == TAG_DICT_UTF8).then_some(dvals.as_slice())));
    }
    Ok(())
}

impl LiquidColMmap {
    pub fn open(path: &Path) -> Result<Self, String> {
        let mmap = unsafe { Mmap::map(&File::open(path).map_err(|e| e.to_string())?) }.map_err(|e| e.to_string())?;
        if mmap.len() < FILE_HDR_BYTES || &mmap[0..WORD_BYTES] != COL_MAGIC { return Err("bad fplqcol".to_string()); }
        let u32_at = |off: usize| u32::from_le_bytes(mmap[off..off + U32_BYTES].try_into().unwrap()) as usize;
        let (tag, n_blks) = (mmap[OFF_WOFF], u32_at(FILE_HDR_BYTES - U32_BYTES));
        let w_hdr = FILE_HDR_BYTES + n_blks * BLOCK_HDR_BYTES;
        let (words_count, words_start) = (u32_at(w_hdr), w_hdr + U32_BYTES);
        let n_hdr = words_start + words_count * WORD_BYTES;
        let (nulls_start, d_hdr) = (n_hdr + U32_BYTES, n_hdr + U32_BYTES + u32_at(n_hdr));
        let (dict_offs_start, dict_blob_start) = if tag == TAG_DICT_UTF8 {
            (d_hdr + U32_BYTES, d_hdr + U32_BYTES + (u32_at(d_hdr) + 1) * U32_BYTES)
        } else { (0, 0) };
        Ok(Self { mmap, tag, n_blks, words_start, words_count, nulls_start, dict_offs_start, dict_blob_start })
    }

    pub fn blk(&self, b: usize) -> BlkMeta {
        let h = &self.mmap[FILE_HDR_BYTES + b * BLOCK_HDR_BYTES..FILE_HDR_BYTES + (b + 1) * BLOCK_HDR_BYTES];
        BlkMeta {
            min_v: i64::from_le_bytes(h[0..OFF_MAX].try_into().unwrap()),
            max_v: i64::from_le_bytes(h[OFF_MAX..OFF_WOFF].try_into().unwrap()),
            word_off: u32::from_le_bytes(h[OFF_WOFF..OFF_NOFF].try_into().unwrap()) as usize,
            null_off: u32::from_le_bytes(h[OFF_NOFF..OFF_NCNT].try_into().unwrap()),
            null_cnt: u16::from_le_bytes(h[OFF_NCNT..OFF_BW].try_into().unwrap()),
            bw: h[OFF_BW],
            rows: u16::from_le_bytes(h[OFF_ROWS..BLOCK_HDR_BYTES].try_into().unwrap()) as usize,
        }
    }

    pub fn is_null(&self, m: &BlkMeta, idx: usize) -> bool {
        m.null_off != NO_NULLS_OFF && (self.mmap[self.nulls_start + (m.null_off as usize) + idx / BITS_PER_BYTE] & (1u8 << (idx % BITS_PER_BYTE))) != 0
    }

    pub fn unpack_i64(&self, m: &BlkMeta, idx: usize) -> i64 {
        if m.bw == 0 { return m.min_v; }
        let mask = if m.bw as usize == WORD_BITS { u64::MAX } else { (1u64 << m.bw) - 1 };
        let bp = idx * (m.bw as usize);
        let (wi, sh) = (m.word_off + bp / WORD_BITS, bp % WORD_BITS);
        let w0 = u64::from_le_bytes(self.mmap[self.words_start + wi * WORD_BYTES..self.words_start + (wi + 1) * WORD_BYTES].try_into().unwrap());
        let mut v = w0 >> sh;
        if sh + (m.bw as usize) > WORD_BITS && wi + 1 < self.words_count {
            let w1 = u64::from_le_bytes(self.mmap[self.words_start + (wi + 1) * WORD_BYTES..self.words_start + (wi + 2) * WORD_BYTES].try_into().unwrap());
            v |= w1 << (WORD_BITS - sh);
        }
        if self.tag == TAG_F64 { (v & mask) as i64 } else { m.min_v.wrapping_add((v & mask) as i64) }
    }

    pub fn dict_str(&self, id: usize) -> &str {
        let s0 = u32::from_le_bytes(self.mmap[self.dict_offs_start + id * U32_BYTES..self.dict_offs_start + (id + 1) * U32_BYTES].try_into().unwrap()) as usize;
        let s1 = u32::from_le_bytes(self.mmap[self.dict_offs_start + (id + 1) * U32_BYTES..self.dict_offs_start + (id + 2) * U32_BYTES].try_into().unwrap()) as usize;
        std::str::from_utf8(&self.mmap[self.dict_blob_start + s0..self.dict_blob_start + s1]).unwrap_or("")
    }
}
