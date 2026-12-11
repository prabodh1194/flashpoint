use std::collections::HashMap;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;

use arrow::array::{Int64Array, StringArray};
use memmap2::Mmap;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData};
use parquet::file::page_index::column_index::ColumnIndexMetaData;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::file::statistics::Statistics;
use parquet::schema::types::ColumnPath;
use twox_hash::XxHash64;

const SIDECAR_MAGIC: &[u8; 8] = b"FPSIDEC1";
const FOOTER_TRAILER_BYTES: u64 = 8;
const PAGE_ROW_LIMIT: usize = 8_192;
const ROW_GROUP_LIMIT: usize = 65_536;
const SBBF_BLOCKS_PER_RG: usize = 4_096;
const SBBF_BLOCK_BYTES: usize = 32;
const HALF_HASH_SHIFT: u32 = 32;
const SBBF_LANE_SHIFT: u32 = 27;
const ZSTD_LEVEL: i32 = 3;
const SBBF_SALT: [u32; 8] = [
    0x47b6_137b, 0x4497_4d91, 0x8824_ad5b, 0xa2b7_289d,
    0x7054_95c7, 0x2df1_424b, 0x9efc_4947, 0x5c6b_fb31,
];

#[derive(Clone, Debug)]
pub struct PageEntry {
    pub rg: u32,
    pub col: String,
    pub offset: u64,
    pub compressed_size: u32,
    pub first_row: u64,
    pub row_count: u64,
    pub has_i64: bool,
    pub min_i64: i64,
    pub max_i64: i64,
}

pub struct SidecarData {
    pub int_bounds: HashMap<String, (i64, i64)>,
    pub blooms: HashMap<(u32, String), Vec<u8>>,
    pub pages: Vec<PageEntry>,
    pub footer_len: usize,
    pub num_row_groups: u32,
}

fn sbbf_block_key(bitset_len: usize, val: &[u8]) -> (usize, u32) {
    let h = XxHash64::oneshot(0, val);
    let num_blocks = (bitset_len / SBBF_BLOCK_BYTES) as u64;
    let blk = (((h >> HALF_HASH_SHIFT).wrapping_mul(num_blocks)) >> HALF_HASH_SHIFT) as usize;
    (blk * SBBF_BLOCK_BYTES, h as u32)
}

fn sbbf_insert(bitset: &mut [u8], val: &[u8]) {
    let (base, key) = sbbf_block_key(bitset.len(), val);
    for (i, &salt) in SBBF_SALT.iter().enumerate() {
        let off = base + i * 4;
        let bit = 1u32 << (key.wrapping_mul(salt) >> SBBF_LANE_SHIFT);
        let cur = u32::from_le_bytes([bitset[off], bitset[off + 1], bitset[off + 2], bitset[off + 3]]);
        bitset[off..off + 4].copy_from_slice(&(cur | bit).to_le_bytes());
    }
}

pub fn sbbf_check(bitset: &[u8], val: &[u8]) -> bool {
    if bitset.len() < SBBF_BLOCK_BYTES {
        return true;
    }
    let (base, key) = sbbf_block_key(bitset.len(), val);
    SBBF_SALT.iter().enumerate().all(|(i, &salt)| {
        let off = base + i * 4;
        let bit = 1u32 << (key.wrapping_mul(salt) >> SBBF_LANE_SHIFT);
        let cur = u32::from_le_bytes([bitset[off], bitset[off + 1], bitset[off + 2], bitset[off + 3]]);
        (cur & bit) != 0
    })
}

fn make_v2_props(bloom_col: &str) -> Result<WriterProperties, String> {
    let lvl = ZstdLevel::try_new(ZSTD_LEVEL).map_err(|e| e.to_string())?;
    Ok(WriterProperties::builder()
        .set_compression(Compression::ZSTD(lvl))
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_data_page_row_count_limit(PAGE_ROW_LIMIT)
        .set_max_row_group_row_count(Some(ROW_GROUP_LIMIT))
        .set_column_bloom_filter_enabled(ColumnPath::from(bloom_col), true)
        .set_dictionary_enabled(true)
        .build())
}

pub fn rewrite_v2_indexed(src_path: &Path, dst_path: &Path, bloom_col: &str) -> Result<usize, String> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(src_path).map_err(|e| e.to_string())?).map_err(|e| e.to_string())?;
    let (schema, props) = (builder.schema().clone(), make_v2_props(bloom_col)?);
    let reader = builder.with_batch_size(PAGE_ROW_LIMIT).build().map_err(|e| e.to_string())?;
    let mut writer = ArrowWriter::try_new(File::create(dst_path).map_err(|e| e.to_string())?, schema, Some(props)).map_err(|e| e.to_string())?;
    let mut total_rows = 0usize;
    for batch in reader {
        let b = batch.map_err(|e| e.to_string())?;
        total_rows += b.num_rows();
        writer.write(&b).map_err(|e| e.to_string())?;
    }
    writer.close().map_err(|e| e.to_string())?;
    Ok(total_rows)
}

fn extract_bounds_and_pages(meta: &ParquetMetaData) -> (Vec<(String, i64, i64)>, Vec<PageEntry>) {
    let (mut bmap, mut pages) = (HashMap::<String, (i64, i64)>::new(), Vec::new());
    for (rg_i, rg) in meta.row_groups().iter().enumerate() {
        let (rg_rows, rg_pi) = (rg.num_rows() as u64, meta.page_index_for_row_group(rg_i));
        for (c_i, col) in rg.columns().iter().enumerate() {
            let name = col.column_descr().name().to_string();
            if let Some(Statistics::Int64(st)) = col.statistics() {
                if let (Some(&lo), Some(&hi)) = (st.min_opt(), st.max_opt()) {
                    bmap.entry(name.clone()).and_modify(|e| { e.0 = e.0.min(lo); e.1 = e.1.max(hi); }).or_insert((lo, hi));
                }
            }
            if let Some(off_idx) = rg_pi.offset_index(c_i) {
                let (ci_opt, locs) = (rg_pi.column_index(c_i), off_idx.page_locations());
                for (p_i, loc) in locs.iter().enumerate() {
                    let next = locs.get(p_i + 1).map(|n| n.first_row_index as u64).unwrap_or(rg_rows);
                    let (has_i64, min_i64, max_i64) = match ci_opt {
                        Some(ColumnIndexMetaData::INT64(idx)) => match (idx.min_value(p_i), idx.max_value(p_i)) {
                            (Some(&lo), Some(&hi)) => (true, lo, hi),
                            _ => (false, 0, 0),
                        },
                        _ => (false, 0, 0),
                    };
                    pages.push(PageEntry { rg: rg_i as u32, col: name.clone(), offset: loc.offset as u64, compressed_size: loc.compressed_page_size as u32, first_row: loc.first_row_index as u64, row_count: next.saturating_sub(loc.first_row_index as u64), has_i64, min_i64, max_i64 });
                }
            }
        }
    }
    let mut bounds: Vec<_> = bmap.into_iter().map(|(k, (lo, hi))| (k, lo, hi)).collect();
    bounds.sort_by(|a, b| a.0.cmp(&b.0));
    (bounds, pages)
}

fn build_rg_blooms(path: &Path, num_rgs: usize, bloom_col: &str) -> Result<Vec<(u32, String, Vec<u8>)>, String> {
    let bld = ParquetRecordBatchReaderBuilder::try_new(File::open(path).map_err(|e| e.to_string())?).map_err(|e| e.to_string())?;
    let col_idx = bld.schema().index_of(bloom_col).map_err(|e| e.to_string())?;
    let mut blooms = Vec::with_capacity(num_rgs);
    for rg in 0..num_rgs {
        let r = ParquetRecordBatchReaderBuilder::try_new(File::open(path).map_err(|e| e.to_string())?).map_err(|e| e.to_string())?.with_row_groups(vec![rg]).build().map_err(|e| e.to_string())?;
        let mut bitset = vec![0u8; SBBF_BLOCKS_PER_RG * SBBF_BLOCK_BYTES];
        for batch in r.flatten() {
            if let Some(sa) = batch.column(col_idx).as_any().downcast_ref::<StringArray>() {
                sa.iter().flatten().for_each(|v| sbbf_insert(&mut bitset, v.as_bytes()));
            } else if let Some(ia) = batch.column(col_idx).as_any().downcast_ref::<Int64Array>() {
                ia.iter().flatten().for_each(|v| sbbf_insert(&mut bitset, &v.to_le_bytes()));
            }
        }
        blooms.push((rg as u32, bloom_col.to_string(), bitset));
    }
    Ok(blooms)
}

fn read_raw_footer(path: &Path) -> Result<(u64, Vec<u8>), String> {
    let mut f = File::open(path).map_err(|e| e.to_string())?;
    let flen = f.metadata().map_err(|e| e.to_string())?.len();
    let mut tail = [0u8; 8];
    f.seek(SeekFrom::End(-(FOOTER_TRAILER_BYTES as i64))).map_err(|e| e.to_string())?;
    f.read_exact(&mut tail).map_err(|e| e.to_string())?;
    let foot_len = u32::from_le_bytes([tail[0], tail[1], tail[2], tail[3]]) as usize;
    f.seek(SeekFrom::End(-((FOOTER_TRAILER_BYTES + foot_len as u64) as i64))).map_err(|e| e.to_string())?;
    let mut bytes = vec![0u8; foot_len];
    f.read_exact(&mut bytes).map_err(|e| e.to_string())?;
    Ok((flen, bytes))
}

fn encode_sidecar_sections(buf: &mut Vec<u8>, bounds: &[(String, i64, i64)], blooms: &[(u32, String, Vec<u8>)], pages: &[PageEntry]) {
    buf.extend_from_slice(&(bounds.len() as u32).to_le_bytes());
    for (n, lo, hi) in bounds {
        buf.extend_from_slice(&(n.len() as u16).to_le_bytes());
        buf.extend_from_slice(n.as_bytes());
        buf.extend_from_slice(&lo.to_le_bytes());
        buf.extend_from_slice(&hi.to_le_bytes());
    }
    buf.extend_from_slice(&(blooms.len() as u32).to_le_bytes());
    for (rg, n, bs) in blooms {
        buf.extend_from_slice(&rg.to_le_bytes());
        buf.extend_from_slice(&(n.len() as u16).to_le_bytes());
        buf.extend_from_slice(n.as_bytes());
        buf.extend_from_slice(&(bs.len() as u32).to_le_bytes());
        buf.extend_from_slice(bs);
    }
    buf.extend_from_slice(&(pages.len() as u32).to_le_bytes());
    for (idx, p) in pages.iter().enumerate() {
        buf.extend_from_slice(&p.rg.to_le_bytes());
        buf.extend_from_slice(&(p.col.len() as u16).to_le_bytes());
        buf.extend_from_slice(p.col.as_bytes());
        buf.extend_from_slice(&(idx as u32).to_le_bytes());
        buf.extend_from_slice(&p.offset.to_le_bytes());
        buf.extend_from_slice(&p.compressed_size.to_le_bytes());
        buf.extend_from_slice(&p.first_row.to_le_bytes());
        buf.extend_from_slice(&p.row_count.to_le_bytes());
        buf.push(u8::from(p.has_i64));
        buf.extend_from_slice(&p.min_i64.to_le_bytes());
        buf.extend_from_slice(&p.max_i64.to_le_bytes());
    }
}

pub fn build_sidecar(parquet_path: &Path, bloom_col: &str) -> Result<(String, usize), String> {
    let opts = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Required);
    let arm = ArrowReaderMetadata::load(&File::open(parquet_path).map_err(|e| e.to_string())?, opts).map_err(|e| e.to_string())?;
    let (bounds, pages) = extract_bounds_and_pages(arm.metadata());
    let blooms = build_rg_blooms(parquet_path, arm.metadata().num_row_groups(), bloom_col)?;
    let (flen, footer) = read_raw_footer(parquet_path)?;
    let mut buf = Vec::new();
    [&SIDECAR_MAGIC[..], &flen.to_le_bytes(), &0u64.to_le_bytes(), &(arm.metadata().num_row_groups() as u32).to_le_bytes()].iter().for_each(|s| buf.extend_from_slice(s));
    encode_sidecar_sections(&mut buf, &bounds, &blooms, &pages);
    buf.extend_from_slice(&(footer.len() as u32).to_le_bytes());
    buf.extend_from_slice(&footer);
    let sc_path = format!("{}.fpsidecar", parquet_path.display());
    File::create(&sc_path).map_err(|e| e.to_string())?.write_all(&buf).map_err(|e| e.to_string())?;
    Ok((sc_path, buf.len()))
}

struct CursorReader<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> CursorReader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], String> {
        let end = self.pos + n;
        if end > self.data.len() {
            return Err("sidecar truncated".to_string());
        }
        let s = &self.data[self.pos..end];
        self.pos = end;
        Ok(s)
    }
    fn u32_le(&mut self) -> Result<u32, String> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn u64_le(&mut self) -> Result<u64, String> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
    fn str_u16(&mut self) -> Result<String, String> {
        let nl = u16::from_le_bytes(self.take(2)?.try_into().unwrap()) as usize;
        Ok(String::from_utf8_lossy(self.take(nl)?).to_string())
    }
}

fn decode_pages(cur: &mut CursorReader<'_>) -> Result<Vec<PageEntry>, String> {
    let n = cur.u32_le()? as usize;
    let mut pages = Vec::with_capacity(n);
    for _ in 0..n {
        let (rg, col, _pi) = (cur.u32_le()?, cur.str_u16()?, cur.u32_le()?);
        let (offset, compressed_size) = (cur.u64_le()?, cur.u32_le()?);
        let (first_row, row_count, has_i64) = (cur.u64_le()?, cur.u64_le()?, cur.take(1)?[0] != 0);
        let (min_i64, max_i64) = (cur.u64_le()? as i64, cur.u64_le()? as i64);
        pages.push(PageEntry { rg, col, offset, compressed_size, first_row, row_count, has_i64, min_i64, max_i64 });
    }
    Ok(pages)
}

pub fn load_sidecar_mmap(sidecar_path: &Path) -> Result<SidecarData, String> {
    let mmap = unsafe { Mmap::map(&File::open(sidecar_path).map_err(|e| e.to_string())?) }.map_err(|e| e.to_string())?;
    let mut cur = CursorReader { data: &mmap, pos: 0 };
    if cur.take(8)? != SIDECAR_MAGIC {
        return Err("invalid sidecar magic".to_string());
    }
    let (_, _, num_row_groups) = (cur.u64_le()?, cur.u64_le()?, cur.u32_le()?);
    let (mut int_bounds, mut blooms) = (HashMap::new(), HashMap::new());
    for _ in 0..cur.u32_le()? {
        int_bounds.insert(cur.str_u16()?, (cur.u64_le()? as i64, cur.u64_le()? as i64));
    }
    for _ in 0..cur.u32_le()? {
        let (rg, name, bl) = (cur.u32_le()?, cur.str_u16()?, cur.u32_le()? as usize);
        blooms.insert((rg, name), cur.take(bl)?.to_vec());
    }
    Ok(SidecarData { int_bounds, blooms, pages: decode_pages(&mut cur)?, footer_len: cur.u32_le()? as usize, num_row_groups })
}
