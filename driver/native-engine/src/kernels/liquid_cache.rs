use std::collections::HashMap;
use std::fs::File;
use std::io::Write;
use std::path::Path;
use std::time::Instant;

use memmap2::Mmap;

use crate::digest::{hash_group_totals, intern_str, scan_parquet_triples, write_dict_section};
use crate::kernels::liquid_col::pack_block_bits;

const LIQUID_MAGIC: &[u8; 8] = b"FPLIQ002";
const BLOCK_ROWS: usize = 1_024;
const WORD_BITS: usize = 64;
const MAX_BIT_WIDTH: u8 = 64;
const MS_PER_SEC: f64 = 1000.0;
const BLOCK_HDR_BYTES: usize = 21;
const WORD_BYTES: usize = 8;
const U32_BYTES: usize = 4;
const HDR_MAX_OFF: usize = 8;
const HDR_WOFF_OFF: usize = 16;
const HDR_WIDTH_OFF: usize = 20;
const FILE_DATA_OFF: usize = 16;

struct PackedColView<'a> {
    n_blks: usize,
    n_words: usize,
    hdrs: &'a [u8],
    words: &'a [u8],
}

struct LiquidViews<'a> {
    f: PackedColView<'a>,
    g: PackedColView<'a>,
    v: PackedColView<'a>,
    total_rows: usize,
}

fn read_triples(pq_path: &Path, fcol: &str, gcol: &str, vcol: &str) -> Result<(Vec<i64>, Vec<i64>, Vec<i64>, Vec<String>), String> {
    let (mut fv, mut gc, mut vv, mut dmap, mut dvals) = (Vec::new(), Vec::new(), Vec::new(), HashMap::<String, i32>::new(), Vec::new());
    scan_parquet_triples(pq_path, [fcol, gcol, vcol], |f_v, g_s, v_v| {
        let code = intern_str(&mut dmap, &mut dvals, g_s) as i64;
        (fv.push(f_v), gc.push(code), vv.push(v_v));
    })?;
    Ok((fv, gc, vv, dvals))
}

pub fn transcode_to_liquid(pq_path: &Path, out_path: &Path, fcol: &str, gcol: &str, vcol: &str) -> Result<(usize, usize, f64), String> {
    let (t0, (fv, gc, vv, dvals)) = (Instant::now(), read_triples(pq_path, fcol, gcol, vcol)?);
    let (mut buf, no_nulls) = (Vec::new(), [false; BLOCK_ROWS]);
    [&LIQUID_MAGIC[..], &(fv.len() as u64).to_le_bytes()].iter().for_each(|s| buf.extend_from_slice(s));
    for col in [&fv, &gc, &vv] {
        let (mut meta, mut data) = (Vec::new(), Vec::new());
        col.chunks(BLOCK_ROWS).for_each(|ch| { let (wo, (lo, hi, bw)) = (data.len() as u32, pack_block_bits(ch, &no_nulls[..ch.len()], false, &mut data)); meta.push((lo, hi, wo, bw)); });
        [&(meta.len() as u32).to_le_bytes()[..], &(data.len() as u32).to_le_bytes()].iter().for_each(|s| buf.extend_from_slice(s));
        meta.iter().for_each(|(lo, hi, wo, bw)| [&lo.to_le_bytes()[..], &hi.to_le_bytes(), &wo.to_le_bytes(), &[*bw]].iter().for_each(|s| buf.extend_from_slice(s)));
        data.iter().for_each(|w| buf.extend_from_slice(&w.to_le_bytes()));
    }
    write_dict_section(&mut buf, &dvals);
    File::create(out_path).and_then(|mut f| f.write_all(&buf)).map_err(|e| e.to_string())?;
    Ok((fv.len(), buf.len(), t0.elapsed().as_secs_f64() * MS_PER_SEC))
}

impl<'a> PackedColView<'a> {
    fn slice_from(data: &'a [u8], pos: &mut usize) -> Self {
        let n_blks = u32::from_le_bytes(data[*pos..*pos + U32_BYTES].try_into().unwrap()) as usize;
        let n_words = u32::from_le_bytes(data[*pos + U32_BYTES..*pos + WORD_BYTES].try_into().unwrap()) as usize;
        *pos += WORD_BYTES;
        let hdr_end = *pos + n_blks * BLOCK_HDR_BYTES;
        let words_end = hdr_end + n_words * WORD_BYTES;
        let view = Self { n_blks, n_words, hdrs: &data[*pos..hdr_end], words: &data[hdr_end..words_end] };
        *pos = words_end;
        view
    }

    fn blk_meta(&self, b: usize) -> (i64, i64, usize, u8) {
        let h = &self.hdrs[b * BLOCK_HDR_BYTES..(b + 1) * BLOCK_HDR_BYTES];
        let lo = i64::from_le_bytes(h[0..HDR_MAX_OFF].try_into().unwrap());
        let hi = i64::from_le_bytes(h[HDR_MAX_OFF..HDR_WOFF_OFF].try_into().unwrap());
        let woff = u32::from_le_bytes(h[HDR_WOFF_OFF..HDR_WIDTH_OFF].try_into().unwrap()) as usize;
        (lo, hi, woff, h[HDR_WIDTH_OFF])
    }

    fn unpack_at(&self, woff: usize, bw: u8, idx: usize) -> u64 {
        if bw == 0 {
            return 0;
        }
        let mask = if bw == MAX_BIT_WIDTH { u64::MAX } else { (1u64 << bw) - 1 };
        let bp = idx * (bw as usize);
        let (wi, sh) = (woff + bp / WORD_BITS, bp % WORD_BITS);
        let w0 = u64::from_le_bytes(self.words[wi * WORD_BYTES..(wi + 1) * WORD_BYTES].try_into().unwrap());
        let mut v = w0 >> sh;
        if sh + (bw as usize) > WORD_BITS && wi + 1 < self.n_words {
            let w1 = u64::from_le_bytes(self.words[(wi + 1) * WORD_BYTES..(wi + 2) * WORD_BYTES].try_into().unwrap());
            v |= w1 << (WORD_BITS - sh);
        }
        v & mask
    }
}

fn eval_cascading_blocks(views: &LiquidViews<'_>, lo: i64, hi: i64) -> (HashMap<usize, (u64, f64)>, usize, usize) {
    let (mut agg, mut matched, mut skipped, mut sel) = (HashMap::<usize, (u64, f64)>::new(), 0usize, 0usize, Vec::with_capacity(BLOCK_ROWS));
    for b in 0..views.f.n_blks {
        let (f_lo, f_hi, f_wo, f_bw) = views.f.blk_meta(b);
        if f_hi < lo || f_lo > hi {
            skipped += 1;
            continue;
        }
        sel.clear();
        for i in 0..(views.total_rows - b * BLOCK_ROWS).min(BLOCK_ROWS) {
            let fv = f_lo.wrapping_add(views.f.unpack_at(f_wo, f_bw, i) as i64);
            if fv >= lo && fv <= hi {
                sel.push(i);
            }
        }
        let ((g_lo, _, g_wo, g_bw), (v_lo, _, v_wo, v_bw)) = (views.g.blk_meta(b), views.v.blk_meta(b));
        for &idx in &sel {
            let code = g_lo.wrapping_add(views.g.unpack_at(g_wo, g_bw, idx) as i64) as usize;
            let vv = v_lo.wrapping_add(views.v.unpack_at(v_wo, v_bw, idx) as i64);
            let e = agg.entry(code).or_insert((0, 0.0));
            (e.0 += 1, e.1 += vv as f64, matched += 1);
        }
    }
    (agg, matched, skipped)
}

pub fn run_liquid_cascading_bench(liquid_path: &Path, lo: i64, hi: i64) -> Result<(), String> {
    let t0 = Instant::now();
    let mmap = unsafe { Mmap::map(&File::open(liquid_path).map_err(|e| e.to_string())?) }.map_err(|e| e.to_string())?;
    if &mmap[0..WORD_BYTES] != LIQUID_MAGIC {
        return Err("invalid liquid magic".to_string());
    }
    let (total_rows, mut pos) = (u64::from_le_bytes(mmap[WORD_BYTES..FILE_DATA_OFF].try_into().unwrap()) as usize, FILE_DATA_OFF);
    let views = LiquidViews { f: PackedColView::slice_from(&mmap, &mut pos), g: PackedColView::slice_from(&mmap, &mut pos), v: PackedColView::slice_from(&mmap, &mut pos), total_rows };
    let n_dict = u32::from_le_bytes(mmap[pos..pos + U32_BYTES].try_into().unwrap()) as usize;
    let (offs_st, blob_st) = (pos + U32_BYTES, pos + U32_BYTES + (n_dict + 1) * U32_BYTES);
    let (agg, matched, skipped) = eval_cascading_blocks(&views, lo, hi);
    let read_off = |idx: usize| u32::from_le_bytes(mmap[offs_st + idx * U32_BYTES..offs_st + (idx + 1) * U32_BYTES].try_into().unwrap()) as usize;
    let pairs: Vec<_> = agg.into_iter().map(|(k, (c, s))| (String::from_utf8_lossy(&mmap[blob_st + read_off(k)..blob_st + read_off(k + 1)]).to_string(), c, s)).collect();
    println!("LIQUID_CACHE_RESULT rows={matched} skipped_blocks={skipped}/{} liquid_bytes={} cascading_ms={:.2} sha={}", views.f.n_blks, mmap.len(), t0.elapsed().as_secs_f64() * MS_PER_SEC, hash_group_totals(pairs));
    Ok(())
}
