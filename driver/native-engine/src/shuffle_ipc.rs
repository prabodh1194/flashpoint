use std::fs::{self, File, OpenOptions};
use std::io::{Cursor, Write};
use std::path::{Path, PathBuf};
use std::time::Instant;

use arrow::ipc::reader::StreamReader;
use arrow::ipc::writer::StreamWriter;
use arrow::record_batch::RecordBatch;
use memmap2::Mmap;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use crate::digest::{hash_lines, sum_i64_array, sum_numeric_array};

const FRAME_MAGIC: &[u8; 4] = b"FPFR";
const HEADER_LEN: usize = 20;
const MAPPER_COUNT: usize = 4;
const BATCH_ROWS: usize = 16_384;
const FAULT_MAPPER: usize = 2;
const CORRUPT_CUT_DIVISOR: u64 = 2;
const MS_PER_SEC: f64 = 1000.0;

fn write_framed_batch(out: &mut File, map_idx: u32, seq: u32, batch: &RecordBatch) -> Result<usize, String> {
    let mut payload = Vec::new();
    let mut writer = StreamWriter::try_new(&mut payload, &batch.schema()).map_err(|e| e.to_string())?;
    writer.write(batch).map_err(|e| e.to_string())?;
    writer.finish().map_err(|e| e.to_string())?;
    let crc = crc32fast::hash(&payload);
    let len = payload.len() as u32;
    for chunk in [&FRAME_MAGIC[..], &map_idx.to_le_bytes(), &seq.to_le_bytes(), &len.to_le_bytes(), &crc.to_le_bytes(), &payload] {
        out.write_all(chunk).map_err(|e| e.to_string())?;
    }
    Ok(HEADER_LEN + payload.len())
}

fn parse_frame_header(hdr: &[u8]) -> Result<(u32, u32, usize, u32), String> {
    if hdr.len() < HEADER_LEN || &hdr[0..4] != FRAME_MAGIC {
        return Err("corrupt frame magic".to_string());
    }
    let map_idx = u32::from_le_bytes([hdr[4], hdr[5], hdr[6], hdr[7]]);
    let seq = u32::from_le_bytes([hdr[8], hdr[9], hdr[10], hdr[11]]);
    let len = u32::from_le_bytes([hdr[12], hdr[13], hdr[14], hdr[15]]) as usize;
    let crc = u32::from_le_bytes([hdr[16], hdr[17], hdr[18], hdr[19]]);
    Ok((map_idx, seq, len, crc))
}

fn decode_ipc_frame(payload: &[u8]) -> Result<RecordBatch, String> {
    let mut reader = StreamReader::try_new(Cursor::new(payload), None).map_err(|e| e.to_string())?;
    let first = reader.next().ok_or_else(|| "empty Arrow IPC frame".to_string())?;
    first.map_err(|e| e.to_string())
}

fn read_mmap_frames(path: &Path, start_seq: u32) -> Result<Vec<RecordBatch>, (Vec<RecordBatch>, u32, String)> {
    let file = File::open(path).map_err(|e| (Vec::new(), start_seq, e.to_string()))?;
    let mmap = unsafe { Mmap::map(&file) }.map_err(|e| (Vec::new(), start_seq, e.to_string()))?;
    let (mut off, mut out, mut expected) = (0usize, Vec::new(), 0u32);
    while off < mmap.len() {
        let end_hdr = off + HEADER_LEN;
        if end_hdr > mmap.len() {
            return Err((out, expected, "truncated frame header".to_string()));
        }
        let (_m, seq, len, crc) = parse_frame_header(&mmap[off..end_hdr]).map_err(|e| (out.clone(), expected, e))?;
        let end_body = end_hdr + len;
        if end_body > mmap.len() || crc32fast::hash(&mmap[end_hdr..end_body]) != crc {
            return Err((out, seq, "truncated or CRC-corrupt Arrow IPC frame".to_string()));
        }
        if seq >= start_seq {
            out.push(decode_ipc_frame(&mmap[end_hdr..end_body]).map_err(|e| (out.clone(), seq, e))?);
        }
        (off, expected) = (end_body, seq + 1);
    }
    Ok(out)
}

fn materialize_mappers(parquet_path: &Path, work_dir: &Path) -> Result<(Vec<PathBuf>, Vec<PathBuf>, usize), String> {
    fs::create_dir_all(work_dir).map_err(|e| e.to_string())?;
    let src = File::open(parquet_path).map_err(|e| e.to_string())?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(src).map_err(|e| e.to_string())?.with_batch_size(BATCH_ROWS).build().map_err(|e| e.to_string())?;
    let (mut primaries, mut replicas, mut pfiles, mut rfiles, mut seqs) = (Vec::new(), Vec::new(), Vec::new(), Vec::new(), [0u32; MAPPER_COUNT]);
    for m in 0..MAPPER_COUNT {
        let (pp, rp) = (work_dir.join(format!("map_{m}.arrow")), work_dir.join(format!("replica_map_{m}.arrow")));
        pfiles.push(File::create(&pp).map_err(|e| e.to_string())?);
        rfiles.push(File::create(&rp).map_err(|e| e.to_string())?);
        (primaries.push(pp), replicas.push(rp));
    }
    let mut total_bytes = 0usize;
    for (idx, item) in reader.enumerate() {
        let (batch, m) = (item.map_err(|e| e.to_string())?, idx % MAPPER_COUNT);
        total_bytes += write_framed_batch(&mut pfiles[m], m as u32, seqs[m], &batch)?;
        write_framed_batch(&mut rfiles[m], m as u32, seqs[m], &batch)?;
        seqs[m] += 1;
    }
    Ok((primaries, replicas, total_bytes))
}

fn corrupt_mid_frame(path: &Path) -> Result<u64, String> {
    let cut = fs::metadata(path).map_err(|e| e.to_string())?.len() / CORRUPT_CUT_DIVISOR;
    OpenOptions::new().write(true).open(path).map_err(|e| e.to_string())?.set_len(cut).map_err(|e| e.to_string())?;
    Ok(cut)
}

fn batch_checksum(batches: &[RecordBatch]) -> (usize, String) {
    let (mut rows, mut i64_sum, mut f64_sum) = (0usize, 0i128, 0.0f64);
    for b in batches {
        rows += b.num_rows();
        for col in b.columns() {
            i64_sum += sum_i64_array(col.as_ref());
            f64_sum += sum_numeric_array(col.as_ref());
        }
    }
    (rows, hash_lines(&[format!("{rows}|{i64_sum}|{f64_sum:.4}")]))
}

fn read_with_frame_rewind(primaries: &[PathBuf], replicas: &[PathBuf]) -> Result<(f64, usize, String, u32, usize), String> {
    let t0 = Instant::now();
    let (mut all, mut rewind_seq, mut recovered) = (Vec::new(), 0u32, 0usize);
    for (m, p) in primaries.iter().enumerate() {
        match read_mmap_frames(p, 0) {
            Ok(mut good) => all.append(&mut good),
            Err((mut prefix, failed_seq, _)) => {
                (rewind_seq, _) = (failed_seq, all.append(&mut prefix));
                let mut tail = read_mmap_frames(&replicas[m], failed_seq).map_err(|(_, _, e)| e)?;
                recovered = tail.len();
                all.append(&mut tail);
            }
        }
    }
    let ms = t0.elapsed().as_secs_f64() * MS_PER_SEC;
    let (rows, sha) = batch_checksum(&all);
    Ok((ms, rows, sha, rewind_seq, recovered))
}

pub fn run_bench(parquet_path: &Path, work_dir: &Path) -> Result<(), String> {
    let t_w = Instant::now();
    let (primaries, replicas, total_bytes) = materialize_mappers(parquet_path, work_dir)?;
    let write_ms = t_w.elapsed().as_secs_f64() * MS_PER_SEC;
    let (clean_ms, clean_rows, clean_sha, _, _) = read_with_frame_rewind(&primaries, &replicas)?;
    let cut_at = corrupt_mid_frame(&primaries[FAULT_MAPPER])?;
    let (rec_ms, rec_rows, rec_sha, rewind_seq, rec_n) = read_with_frame_rewind(&primaries, &replicas)?;
    if clean_sha != rec_sha || clean_rows != rec_rows {
        return Err(format!("SHA mismatch clean={clean_sha} rec={rec_sha}"));
    }
    println!(
        "SHUFFLE_IPC_RESULT rows={rec_rows} bytes={total_bytes} write_ms={write_ms:.2} \
         clean_mmap_ms={clean_ms:.2} fault_cut_bytes={cut_at} rewind_seq={rewind_seq} \
         recovered_frames={rec_n} recovery_mmap_ms={rec_ms:.2} sha={rec_sha}"
    );
    Ok(())
}
