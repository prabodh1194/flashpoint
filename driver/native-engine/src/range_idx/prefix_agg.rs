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
const IDX_HDR_BYTES: usize = 9;

pub enum MetricIdx {
    SumI64(Vec<i64>, Vec<i64>),
    SumF64(Vec<f64>, Vec<i64>, Vec<u32>, Vec<Option<f64>>),
    SparseI64(Vec<Vec<i64>>, Vec<i64>, bool),
    SparseF64(Vec<Vec<f64>>, Vec<i64>, bool),
}

pub struct BuiltPrefixIndex {
    ts: Vec<i64>,
    metrics: Vec<MetricIdx>,
    flags: u8,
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

fn build_sum_f64_metric(vals: &[i64], nulls: &[u8], p_nn: Vec<i64>) -> MetricIdx {
    let (mut p, mut p_nf, mut raw) = (vec![0.0f64; vals.len() + 1], vec![0u32; vals.len() + 1], Vec::with_capacity(vals.len()));
    for (i, &bits) in vals.iter().enumerate() {
        let opt = (!bit_set(nulls, i)).then(|| f64::from_bits(bits as u64));
        raw.push(opt);
        let finite = opt.filter(|v| v.is_finite());
        p[i + 1] = p[i] + finite.unwrap_or(0.0);
        p_nf[i + 1] = p_nf[i] + u32::from(opt.is_some() && finite.is_none());
    }
    MetricIdx::SumF64(p, p_nn, p_nf, raw)
}

pub fn build_metric(kind: u8, vals: &[i64], nulls: &[u8]) -> Result<MetricIdx, String> {
    let mut p_nn = vec![0i64; vals.len() + 1];
    (0..vals.len()).for_each(|i| p_nn[i + 1] = p_nn[i] + i64::from(!bit_set(nulls, i)));
    match kind {
        KIND_SUM_I64 => { let mut p = vec![0i64; vals.len() + 1]; (0..vals.len()).for_each(|i| p[i + 1] = p[i].wrapping_add(if bit_set(nulls, i) { 0 } else { vals[i] })); Ok(MetricIdx::SumI64(p, p_nn)) }
        KIND_SUM_F64 => Ok(build_sum_f64_metric(vals, nulls, p_nn)),
        KIND_MIN_I64 | KIND_MAX_I64 | KIND_MIN_F64 | KIND_MAX_F64 => Ok(build_sparse_metric(vals, nulls, p_nn, kind)),
        other => Err(format!("unknown metric kind {other}")),
    }
}

fn query_sparse<T: Copy>(st: &[Vec<T>], l: usize, r: usize, comb: impl Fn(T, T) -> T) -> T {
    let k = (r - l).ilog2() as usize;
    comb(st[k][l], st[k][r - (1usize << k)])
}

pub fn query_metric(m: &MetricIdx, l: usize, r: usize) -> (u8, i64) {
    match m {
        MetricIdx::SumI64(p, nn) => if nn[r] == nn[l] { (1, 0) } else { (0, p[r].wrapping_sub(p[l])) },
        MetricIdx::SumF64(p, nn, nf, raw) if nn[r] == nn[l] => { let _ = (p, nf, raw); (1, 0) }
        MetricIdx::SumF64(p, _, nf, raw) => (0, (if nf[r] == nf[l] { p[r] - p[l] } else { raw[l..r].iter().flatten().copied().sum::<f64>() }).to_bits() as i64),
        MetricIdx::SparseI64(_, nn, _) | MetricIdx::SparseF64(_, nn, _) if nn[r] == nn[l] => (1, 0),
        MetricIdx::SparseI64(st, _, mx) => (0, query_sparse(st, l, r, |a, b| if *mx { a.max(b) } else { a.min(b) })),
        MetricIdx::SparseF64(st, _, mx) => (0, query_sparse(st, l, r, |a, b| if *mx { a.max(b) } else { a.min(b) }).to_bits() as i64),
    }
}

pub fn read_i64_vec(data: &[u8], pos: &mut usize, n: usize) -> Result<Vec<i64>, String> {
    let end = *pos + n * WORD_BYTES;
    if end > data.len() { return Err("truncated i64 vec".to_string()); }
    let out = (0..n).map(|i| i64::from_le_bytes(data[*pos + i * WORD_BYTES..*pos + (i + 1) * WORD_BYTES].try_into().unwrap())).collect();
    *pos = end;
    Ok(out)
}

pub struct RawPrefixWire {
    pub ts: Vec<i64>,
    pub flags: u8,
    pub kinds: Vec<u8>,
    pub nulls: Vec<Vec<u8>>,
    pub vals: Vec<Vec<i64>>,
}

pub struct RawWindowsWire {
    pub w_lo: Vec<i64>,
    pub w_hi: Vec<i64>,
    pub w_valid: Vec<u8>,
    pub n_wins: usize,
}

pub fn parse_prefix_wire(data: &[u8]) -> Result<RawPrefixWire, String> {
    if data.len() < IDX_HDR_BYTES { return Err("short idx hdr".to_string()); }
    let u32_at = |o: usize| u32::from_le_bytes(data[o..o + U32_BYTES].try_into().unwrap()) as usize;
    let (n_ts, n_metrics, flags) = (u32_at(0), u32_at(U32_BYTES), data[IDX_HDR_BYTES - 1]);
    let (mut pos, bm_len) = (IDX_HDR_BYTES, n_ts.div_ceil(BITS_PER_BYTE));
    let ts = read_i64_vec(data, &mut pos, n_ts)?;
    let (mut kinds, mut nulls, mut vals) = (Vec::with_capacity(n_metrics), Vec::with_capacity(n_metrics), Vec::with_capacity(n_metrics));
    for _ in 0..n_metrics {
        kinds.push(*data.get(pos).ok_or("kind")?);
        nulls.push(data.get(pos + 1..pos + 1 + bm_len).ok_or("nulls")?.to_vec());
        pos += 1 + bm_len;
        vals.push(read_i64_vec(data, &mut pos, n_ts)?);
    }
    Ok(RawPrefixWire { ts, flags, kinds, nulls, vals })
}

pub fn parse_windows_wire(win_data: &[u8]) -> Result<RawWindowsWire, String> {
    if win_data.len() < U32_BYTES { return Err("short win hdr".to_string()); }
    let (n_wins, mut pos) = (u32::from_le_bytes(win_data[0..U32_BYTES].try_into().unwrap()) as usize, U32_BYTES);
    let (w_lo, w_hi) = (read_i64_vec(win_data, &mut pos, n_wins)?, read_i64_vec(win_data, &mut pos, n_wins)?);
    let w_valid = win_data.get(pos..pos + n_wins.div_ceil(BITS_PER_BYTE)).ok_or("wval")?.to_vec();
    Ok(RawWindowsWire { w_lo, w_hi, w_valid, n_wins })
}

pub fn build_prefix_index(data: &[u8]) -> Result<BuiltPrefixIndex, String> {
    let raw = parse_prefix_wire(data)?;
    let mut metrics = Vec::with_capacity(raw.kinds.len());
    for m in 0..raw.kinds.len() { metrics.push(build_metric(raw.kinds[m], &raw.vals[m], &raw.nulls[m])?); }
    Ok(BuiltPrefixIndex { ts: raw.ts, metrics, flags: raw.flags })
}

pub fn query_prefix_windows(idx: &BuiltPrefixIndex, win_data: &[u8]) -> Result<Vec<u8>, String> {
    let w = parse_windows_wire(win_data)?;
    let (lo_inc, hi_inc, mut out, mut matched) = ((idx.flags & FLAG_LO_INC) != 0, (idx.flags & FLAG_HI_INC) != 0, vec![0u8; U32_BYTES], 0u32);
    for wi in (0..w.n_wins).filter(|&i| bit_set(&w.w_valid, i)) {
        let l = if lo_inc { idx.ts.partition_point(|&t| t < w.w_lo[wi]) } else { idx.ts.partition_point(|&t| t <= w.w_lo[wi]) };
        let r = if hi_inc { idx.ts.partition_point(|&t| t <= w.w_hi[wi]) } else { idx.ts.partition_point(|&t| t < w.w_hi[wi]) };
        if r <= l { continue; }
        (matched += 1, out.extend_from_slice(&(wi as u32).to_le_bytes()));
        idx.metrics.iter().for_each(|m| { let (is_n, v) = query_metric(m, l, r); (out.push(is_n), out.extend_from_slice(&v.to_le_bytes())); });
    }
    out[0..U32_BYTES].copy_from_slice(&matched.to_le_bytes());
    Ok(out)
}
