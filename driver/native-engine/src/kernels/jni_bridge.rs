use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::Path;

use jni::objects::{JByteArray, JIntArray, JObject, JObjectArray, JString};
use jni::sys::{jboolean, jbyteArray, jintArray, jlong, JNI_TRUE};
use jni::JNIEnv;

use crate::kernels::wire_encode::{next_cursor_batch, open_scan_cursor, NativeScanCursor, WireScanReq};
use crate::parquet_io::range_plan::plan_sidecar_ranges;
use crate::range_idx::direct_pushdown::{eval_direct_agg_pushdown, DirectPushdownReq};
use crate::range_idx::prefix_agg::eval_prefix_wire;

fn read_jstring_opt(env: &mut JNIEnv<'_>, s: JString<'_>) -> Result<Option<String>, String> {
    if s.is_null() { return Ok(None); }
    let txt: String = env.get_string(&s).map_err(|e| e.to_string())?.into();
    Ok((!txt.is_empty()).then_some(txt))
}

fn read_jstring_array(env: &mut JNIEnv<'_>, arr: JObjectArray<'_>) -> Result<Vec<String>, String> {
    let len = env.get_array_length(&arr).map_err(|e| e.to_string())?;
    let mut out = Vec::with_capacity(len as usize);
    for i in 0..len {
        let obj = env.get_object_array_element(&arr, i).map_err(|e| e.to_string())?;
        out.push(env.get_string(&JString::from(obj)).map_err(|e| e.to_string())?.into());
    }
    Ok(out)
}

fn read_jint_opt(env: &mut JNIEnv<'_>, arr: JIntArray<'_>) -> Result<Option<Vec<usize>>, String> {
    if arr.is_null() { return Ok(None); }
    let len = env.get_array_length(&arr).map_err(|e| e.to_string())? as usize;
    let mut buf = vec![0i32; len];
    env.get_int_array_region(&arr, 0, &mut buf).map_err(|e| e.to_string())?;
    Ok(Some(buf.into_iter().map(|x| x as usize).collect()))
}

fn return_bytes_or_throw(env: &mut JNIEnv<'_>, res: Result<Result<Vec<u8>, String>, Box<dyn std::any::Any + Send>>, tag: &str) -> jbyteArray {
    match res {
        Ok(Ok(bytes)) => env.byte_array_from_slice(&bytes).map(|a| a.into_raw()).unwrap_or(std::ptr::null_mut()),
        Ok(Err(e)) => { let _ = env.throw_new("java/lang/RuntimeException", e); std::ptr::null_mut() }
        Err(_) => { let _ = env.throw_new("java/lang/RuntimeException", format!("Rust panic inside {tag}")); std::ptr::null_mut() }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_flashpoint_liquid_FlashpointNativeBridge_openScan(
    mut env: JNIEnv<'_>,
    _this: JObject<'_>,
    jpath: JString<'_>,
    jcols: JObjectArray<'_>,
    jfilter_col: JString<'_>,
    has_min: jboolean,
    min_val: jlong,
    has_max: jboolean,
    max_val: jlong,
    jliquid_dir: JString<'_>,
    jrow_groups: JIntArray<'_>,
) -> jlong {
    let guarded = catch_unwind(AssertUnwindSafe(|| -> Result<jlong, String> {
        let req = WireScanReq {
            path: read_jstring_opt(&mut env, jpath)?.ok_or("null path")?,
            cols: read_jstring_array(&mut env, jcols)?,
            filter_col: read_jstring_opt(&mut env, jfilter_col)?,
            min_val: (has_min == JNI_TRUE).then_some(min_val),
            max_val: (has_max == JNI_TRUE).then_some(max_val),
            liquid_dir: read_jstring_opt(&mut env, jliquid_dir)?,
            row_groups: read_jint_opt(&mut env, jrow_groups)?,
        };
        Ok(Box::into_raw(Box::new(open_scan_cursor(&req)?)) as jlong)
    }));
    match guarded {
        Ok(Ok(handle)) => handle,
        Ok(Err(e)) => { let _ = env.throw_new("java/lang/RuntimeException", e); 0 }
        Err(_) => { let _ = env.throw_new("java/lang/RuntimeException", "Rust panic inside openScan"); 0 }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_flashpoint_liquid_FlashpointNativeBridge_nextBatch(mut env: JNIEnv<'_>, _this: JObject<'_>, handle: jlong) -> jbyteArray {
    if handle == 0 { return std::ptr::null_mut(); }
    let guarded = catch_unwind(AssertUnwindSafe(|| -> Result<Option<Vec<u8>>, String> { next_cursor_batch(unsafe { &mut *(handle as *mut NativeScanCursor) }) }));
    match guarded {
        Ok(Ok(Some(bytes))) => env.byte_array_from_slice(&bytes).map(|a| a.into_raw()).unwrap_or(std::ptr::null_mut()),
        Ok(Ok(None)) => std::ptr::null_mut(),
        Ok(Err(e)) => { let _ = env.throw_new("java/lang/RuntimeException", e); std::ptr::null_mut() }
        Err(_) => { let _ = env.throw_new("java/lang/RuntimeException", "Rust panic inside nextBatch"); std::ptr::null_mut() }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_flashpoint_liquid_FlashpointNativeBridge_closeScan(mut env: JNIEnv<'_>, _this: JObject<'_>, handle: jlong) {
    if handle == 0 { return; }
    if catch_unwind(AssertUnwindSafe(|| unsafe { drop(Box::from_raw(handle as *mut NativeScanCursor)); })).is_err() {
        let _ = env.throw_new("java/lang/RuntimeException", "Rust panic inside closeScan");
    }
}

#[no_mangle]
pub extern "system" fn Java_io_flashpoint_liquid_FlashpointNativeBridge_evalRangePrefixAgg(mut env: JNIEnv<'_>, _this: JObject<'_>, jreq: JByteArray<'_>) -> jbyteArray {
    let res = catch_unwind(AssertUnwindSafe(|| -> Result<Vec<u8>, String> { eval_prefix_wire(&env.convert_byte_array(&jreq).map_err(|e| e.to_string())?) }));
    return_bytes_or_throw(&mut env, res, "evalRangePrefixAgg")
}

#[no_mangle]
pub extern "system" fn Java_io_flashpoint_liquid_FlashpointNativeBridge_planSidecarRgs(
    mut env: JNIEnv<'_>,
    _this: JObject<'_>,
    jsc_path: JString<'_>,
    jfcol: JString<'_>,
    has_min: jboolean,
    min_val: jlong,
    has_max: jboolean,
    max_val: jlong,
    jbcol: JString<'_>,
    jbval: JString<'_>,
) -> jintArray {
    let guarded = catch_unwind(AssertUnwindSafe(|| -> Result<Vec<i32>, String> {
        let sc = read_jstring_opt(&mut env, jsc_path)?.ok_or("null sidecar")?;
        let (fc, bc, bv) = (read_jstring_opt(&mut env, jfcol)?, read_jstring_opt(&mut env, jbcol)?, read_jstring_opt(&mut env, jbval)?);
        let bl = bc.as_deref().zip(bv.as_deref());
        let bnd = ((has_min == JNI_TRUE).then_some(min_val), (has_max == JNI_TRUE).then_some(max_val));
        Ok(plan_sidecar_ranges(Path::new(&sc), fc.as_deref(), bnd, bl, &[])?.kept_rgs)
    }));
    match guarded {
        Ok(Ok(rgs)) => env.new_int_array(rgs.len() as i32).and_then(|a| { env.set_int_array_region(&a, 0, &rgs)?; Ok(a.into_raw()) }).unwrap_or(std::ptr::null_mut()),
        Ok(Err(e)) => { let _ = env.throw_new("java/lang/RuntimeException", e); std::ptr::null_mut() }
        Err(_) => { let _ = env.throw_new("java/lang/RuntimeException", "Rust panic inside planSidecarRgs"); std::ptr::null_mut() }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_flashpoint_liquid_FlashpointNativeBridge_evalDirectAgg(
    mut env: JNIEnv<'_>,
    _this: JObject<'_>,
    jpath: JString<'_>,
    jldir: JString<'_>,
    jgcols: JObjectArray<'_>,
    jakinds: JByteArray<'_>,
    jacols: JObjectArray<'_>,
    jfcol: JString<'_>,
    has_min: jboolean,
    min_val: jlong,
    has_max: jboolean,
    max_val: jlong,
) -> jbyteArray {
    let res = catch_unwind(AssertUnwindSafe(|| -> Result<Vec<u8>, String> {
        let kinds = env.convert_byte_array(&jakinds).map_err(|e| e.to_string())?;
        let acols = read_jstring_array(&mut env, jacols)?;
        let req = DirectPushdownReq {
            pq_path: read_jstring_opt(&mut env, jpath)?.ok_or("null path")?,
            liquid_dir: read_jstring_opt(&mut env, jldir)?.ok_or("null liquid_dir")?,
            group_cols: read_jstring_array(&mut env, jgcols)?,
            agg_specs: kinds.into_iter().zip(acols).collect(),
            filter_col: read_jstring_opt(&mut env, jfcol)?,
            min_val: (has_min == JNI_TRUE).then_some(min_val),
            max_val: (has_max == JNI_TRUE).then_some(max_val),
        };
        eval_direct_agg_pushdown(&req)
    }));
    return_bytes_or_throw(&mut env, res, "evalDirectAgg")
}
