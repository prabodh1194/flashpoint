use std::panic::{catch_unwind, AssertUnwindSafe};

use jni::objects::{JByteArray, JObject};
use jni::sys::{jbyteArray, jlong};
use jni::JNIEnv;

use crate::range_idx::prefix_agg::{build_prefix_index, query_prefix_windows, BuiltPrefixIndex};

#[no_mangle]
pub extern "system" fn Java_io_flashpoint_liquid_FlashpointNativeBridge_buildPrefixIndex(
    mut env: JNIEnv<'_>,
    _this: JObject<'_>,
    jidx: JByteArray<'_>,
) -> jlong {
    let res = catch_unwind(AssertUnwindSafe(|| -> Result<jlong, String> {
        let bytes = env.convert_byte_array(&jidx).map_err(|e| e.to_string())?;
        Ok(Box::into_raw(Box::new(build_prefix_index(&bytes)?)) as jlong)
    }));
    match res {
        Ok(Ok(handle)) => handle,
        Ok(Err(e)) => { let _ = env.throw_new("java/lang/RuntimeException", e); 0 }
        Err(_) => { let _ = env.throw_new("java/lang/RuntimeException", "Rust panic inside buildPrefixIndex"); 0 }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_flashpoint_liquid_FlashpointNativeBridge_queryPrefixIndex(
    mut env: JNIEnv<'_>,
    _this: JObject<'_>,
    handle: jlong,
    jwins: JByteArray<'_>,
) -> jbyteArray {
    if handle == 0 { return std::ptr::null_mut(); }
    let res = catch_unwind(AssertUnwindSafe(|| -> Result<Vec<u8>, String> {
        let idx = unsafe { &*(handle as *const BuiltPrefixIndex) };
        let bytes = env.convert_byte_array(&jwins).map_err(|e| e.to_string())?;
        query_prefix_windows(idx, &bytes)
    }));
    match res {
        Ok(Ok(out)) => env.byte_array_from_slice(&out).map(|a| a.into_raw()).unwrap_or(std::ptr::null_mut()),
        Ok(Err(e)) => { let _ = env.throw_new("java/lang/RuntimeException", e); std::ptr::null_mut() }
        Err(_) => { let _ = env.throw_new("java/lang/RuntimeException", "Rust panic inside queryPrefixIndex"); std::ptr::null_mut() }
    }
}

#[no_mangle]
pub extern "system" fn Java_io_flashpoint_liquid_FlashpointNativeBridge_freePrefixIndex(
    mut env: JNIEnv<'_>,
    _this: JObject<'_>,
    handle: jlong,
) {
    if handle == 0 { return; }
    if catch_unwind(AssertUnwindSafe(|| unsafe { drop(Box::from_raw(handle as *mut BuiltPrefixIndex)); })).is_err() {
        let _ = env.throw_new("java/lang/RuntimeException", "Rust panic inside freePrefixIndex");
    }
}
