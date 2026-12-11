pub const KIND_SUM_I64: u8 = 0;
pub const KIND_SUM_F64: u8 = 1;
pub const KIND_MIN_I64: u8 = 2;
pub const KIND_MAX_I64: u8 = 3;
pub const KIND_MIN_F64: u8 = 4;
pub const KIND_MAX_F64: u8 = 5;
const FLAG_LO_INC: u8 = 1;
const FLAG_HI_INC: u8 = 2;
const BITS_PER_BYTE: usize = 8;
const U32_BYTES: usize = 4;
const WORD_BYTES: usize = 8;
const HDR_BYTES: usize = 13;

pub enum MetricIdx {
    SumI64(Vec<i64>, Vec<i64>),
    SumF64(Vec<f64>, Vec<i64>),
    SparseI64(Vec<Vec<i64>>, Vec<i64>, bool),
    SparseF64(Vec<Vec<f64>>, Vec<i64>, bool),
}

fn bit_set(bm: &[u8], i: usize) -> bool { (bm[i / BITS_PER_BYTE] & (1u8 << (i % BITS_PER_BYTE))) != 0 }

fn build_sparse<T: Copy>(n: usize, sent: T, init: impl Fn(usize) -> T, comb: impl Fn(T, T) -> T) -> Vec<Vec<T>> {
    let levels = if n == 0 { 1 } else { (n.ilog2() as usize) + 1 };
    let mut st = vec![vec![sent; n]; levels];
    (0..n).for_each(|i| st[0][i] = init(i));
    for k in 1..levels {
        let half = 1usize << (k - 1);
        for i in 0..=n.saturating_sub(1usize << k) {
            st[k][i] = comb(st[k - 1][i], st[k - 1][i + half]);
        }
    }
    st
}

fn build_sparse_metric(vals: &[i64], nulls: &[u8], p_nn: Vec<i64>, kind: u8) -> MetricIdx {
    let mx = kind == KIND_MAX_I64 || kind == KIND_MAX_F64;
    if kind == KIND_MIN_I64 || kind == KIND_MAX_I64 {
        let sent = if mx { i64::MIN } else { i64::MAX };
        let val_at = |i: usize| if bit_set(nulls, i) { sent } else { vals[i] };
        let merge = |a: i64, b: i64| if mx { a.max(b) } else { a.min(b) };
        return MetricIdx::SparseI64(build_sparse(vals.len(), sent, val_at, merge), p_nn, mx);
    }
    let sent = if mx { f64::NEG_INFINITY } else { f64::INFINITY };
    let val_at = |i: usize| if bit_set(nulls, i) { sent } else { f64::from_bits(vals[i] as u64) };
    let merge = |a: f64, b: f64| if mx { a.max(b) } else { a.min(b) };
    MetricIdx::SparseF64(build_sparse(vals.len(), sent, val_at, merge), p_nn, mx)
}

pub fn build_metric(kind: u8, vals: &[i64], nulls: &[u8]) -> Result<MetricIdx, String> {
    let mut p_nn = vec![0i64; vals.len() + 1];
    (0..vals.len()).for_each(|i| p_nn[i + 1] = p_nn[i] + i64::from(!bit_set(nulls, i)));
    match kind {
        KIND_SUM_I64 => { let mut p = vec![0i64; vals.len() + 1]; (0..vals.len()).for_each(|i| p[i + 1] = p[i].wrapping_add(if bit_set(nulls, i) { 0 } else { vals[i] })); Ok(MetricIdx::SumI64(p, p_nn)) }
        KIND_SUM_F64 => { let mut p = vec![0.0f64; vals.len() + 1]; (0..vals.len()).for_each(|i| p[i + 1] = p[i] + if bit_set(nulls, i) { 0.0 } else { f64::from_bits(vals[i] as u64) }); Ok(MetricIdx::SumF64(p, p_nn)) }
        KIND_MIN_I64 | KIND_MAX_I64 | KIND_MIN_F64 | KIND_MAX_F64 => Ok(build_sparse_metric(vals, nulls, p_nn, kind)),
        other => Err(format!("unknown metric kind {other}")),
    }
}

pub fn query_metric(m: &MetricIdx, l: usize, r: usize) -> (u8, i64) {
    match m {
        MetricIdx::SumI64(p, nn) => if nn[r] == nn[l] { (1, 0) } else { (0, p[r].wrapping_sub(p[l])) },
        MetricIdx::SumF64(p, nn) => if nn[r] == nn[l] { (1, 0) } else { (0, (p[r] - p[l]).to_bits() as i64) },
        MetricIdx::SparseI64(st, nn, mx) => if nn[r] == nn[l] { (1, 0) } else {
            let k = (r - l).ilog2() as usize;
            let (a, b) = (st[k][l], st[k][r - (1usize << k)]);
            (0, if *mx { a.max(b) } else { a.min(b) })
        },
        MetricIdx::SparseF64(st, nn, mx) => if nn[r] == nn[l] { (1, 0) } else {
            let k = (r - l).ilog2() as usize;
            let (a, b) = (st[k][l], st[k][r - (1usize << k)]);
            (0, (if *mx { a.max(b) } else { a.min(b) }).to_bits() as i64)
        },
    }
}

fn read_i64_vec(data: &[u8], pos: &mut usize, n: usize) -> Result<Vec<i64>, String> {
    let end = *pos + n * WORD_BYTES;
    if end > data.len() { return Err("truncated i64 vec".to_string()); }
    let out = (0..n).map(|i| i64::from_le_bytes(data[*pos + i * WORD_BYTES..*pos + (i + 1) * WORD_BYTES].try_into().unwrap())).collect();
    *pos = end;
    Ok(out)
}

pub fn eval_prefix_wire(data: &[u8]) -> Result<Vec<u8>, String> {
    if data.len() < HDR_BYTES { return Err("short prefix hdr".to_string()); }
    let u32_at = |o: usize| u32::from_le_bytes(data[o..o + U32_BYTES].try_into().unwrap()) as usize;
    let (n_ts, n_metrics, n_wins, flags) = (u32_at(0), u32_at(U32_BYTES), u32_at(WORD_BYTES), data[HDR_BYTES - 1]);
    let (mut pos, bm_len) = (HDR_BYTES, n_ts.div_ceil(BITS_PER_BYTE));
    let ts = read_i64_vec(data, &mut pos, n_ts)?;
    let mut metrics = Vec::with_capacity(n_metrics);
    for _ in 0..n_metrics {
        let kind = *data.get(pos).ok_or("kind")?;
        let nulls = data.get(pos + 1..pos + 1 + bm_len).ok_or("nulls")?;
        pos += 1 + bm_len;
        metrics.push(build_metric(kind, &read_i64_vec(data, &mut pos, n_ts)?, nulls)?);
    }
    let (w_lo, w_hi) = (read_i64_vec(data, &mut pos, n_wins)?, read_i64_vec(data, &mut pos, n_wins)?);
    let w_val = data.get(pos..pos + n_wins.div_ceil(BITS_PER_BYTE)).ok_or("wval")?;
    Ok(emit_matched_windows(&ts, &metrics, (&w_lo, &w_hi, w_val), flags))
}

fn emit_matched_windows(ts: &[i64], metrics: &[MetricIdx], wins: (&[i64], &[i64], &[u8]), flags: u8) -> Vec<u8> {
    let (lo_inc, hi_inc) = ((flags & FLAG_LO_INC) != 0, (flags & FLAG_HI_INC) != 0);
    let (mut out, mut matched) = (vec![0u8; U32_BYTES], 0u32);
    for wi in 0..wins.0.len() {
        if !bit_set(wins.2, wi) { continue; }
        let l = if lo_inc { ts.partition_point(|&t| t < wins.0[wi]) } else { ts.partition_point(|&t| t <= wins.0[wi]) };
        let r = if hi_inc { ts.partition_point(|&t| t <= wins.1[wi]) } else { ts.partition_point(|&t| t < wins.1[wi]) };
        if r <= l { continue; }
        matched += 1;
        out.extend_from_slice(&(wi as u32).to_le_bytes());
        for m in metrics {
            let (is_n, v) = query_metric(m, l, r);
            (out.push(is_n), out.extend_from_slice(&v.to_le_bytes()));
        }
    }
    out[0..U32_BYTES].copy_from_slice(&matched.to_le_bytes());
    out
}
