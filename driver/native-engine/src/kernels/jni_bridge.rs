use std::panic::{catch_unwind, AssertUnwindSafe};

use jni::objects::{JByteArray, JObject, JObjectArray, JString};
use jni::sys::{jboolean, jbyteArray, jlong, JNI_TRUE};
use jni::JNIEnv;

use crate::kernels::wire_encode::{next_cursor_batch, open_scan_cursor, NativeScanCursor, WireScanReq};
use crate::range_idx::prefix_agg::eval_prefix_wire;

fn read_jstring_opt(env: &mut JNIEnv<'_>, s: JString<'_>) -> Result<Option<String>, String> {
    if s.is_null() {
        return Ok(None);
    }
    let txt: String = env.get_string(&s).map_err(|e| e.to_string())?.into();
    Ok(if txt.is_empty() { None } else { Some(txt) })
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

fn throw_jni_err(env: &mut JNIEnv<'_>, msg: String) {
    let _ = env.throw_new("java/lang/RuntimeException", msg);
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
) -> jlong {
    let guarded = catch_unwind(AssertUnwindSafe(|| -> Result<jlong, String> {
        let req = WireScanReq {
            path: read_jstring_opt(&mut env, jpath)?.ok_or("null path")?,
            cols: read_jstring_array(&mut env, jcols)?,
            filter_col: read_jstring_opt(&mut env, jfilter_col)?,
            min_val: (has_min == JNI_TRUE).then_some(min_val),
            max_val: (has_max == JNI_TRUE).then_some(max_val),
            liquid_dir: read_jstring_opt(&mut env, jliquid_dir)?,
        };
        Ok(Box::into_raw(Box::new(open_scan_cursor(&req)?)) as jlong)
    }));
    match guarded {
        Ok(Ok(handle)) => handle,
        Ok(Err(e)) => { throw_jni_err(&mut env, e); 0 }
        Err(_) => { throw_jni_err(&mut env, "Rust panic inside openScan".to_string()); 0 }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_flashpoint_liquid_FlashpointNativeBridge_nextBatch(
    mut env: JNIEnv<'_>,
    _this: JObject<'_>,
    handle: jlong,
) -> jbyteArray {
    if handle == 0 { return std::ptr::null_mut(); }
    let guarded = catch_unwind(AssertUnwindSafe(|| -> Result<Option<Vec<u8>>, String> {
        let cur = unsafe { &mut *(handle as *mut NativeScanCursor) };
        next_cursor_batch(cur)
    }));
    match guarded {
        Ok(Ok(Some(bytes))) => env.byte_array_from_slice(&bytes).map(|a| a.into_raw()).unwrap_or(std::ptr::null_mut()),
        Ok(Ok(None)) => std::ptr::null_mut(),
        Ok(Err(e)) => { throw_jni_err(&mut env, e); std::ptr::null_mut() }
        Err(_) => { throw_jni_err(&mut env, "Rust panic inside nextBatch".to_string()); std::ptr::null_mut() }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_flashpoint_liquid_FlashpointNativeBridge_closeScan(
    mut env: JNIEnv<'_>,
    _this: JObject<'_>,
    handle: jlong,
) {
    if handle == 0 { return; }
    if catch_unwind(AssertUnwindSafe(|| unsafe { drop(Box::from_raw(handle as *mut NativeScanCursor)); })).is_err() {
        throw_jni_err(&mut env, "Rust panic inside closeScan".to_string());
    }
}

#[no_mangle]
pub extern "system" fn Java_io_flashpoint_liquid_FlashpointNativeBridge_evalRangePrefixAgg(
    mut env: JNIEnv<'_>,
    _this: JObject<'_>,
    jreq: JByteArray<'_>,
) -> jbyteArray {
    let guarded = catch_unwind(AssertUnwindSafe(|| -> Result<Vec<u8>, String> {
        let req = env.convert_byte_array(&jreq).map_err(|e| e.to_string())?;
        eval_prefix_wire(&req)
    }));
    match guarded {
        Ok(Ok(bytes)) => env.byte_array_from_slice(&bytes).map(|a| a.into_raw()).unwrap_or(std::ptr::null_mut()),
        Ok(Err(e)) => { throw_jni_err(&mut env, e); std::ptr::null_mut() }
        Err(_) => { throw_jni_err(&mut env, "Rust panic inside evalRangePrefixAgg".to_string()); std::ptr::null_mut() }
    }
}
