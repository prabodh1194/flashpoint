use jni::objects::{JObject, JObjectArray, JString};
use jni::sys::{jboolean, jbyteArray, jlong, JNI_TRUE};
use jni::JNIEnv;

use crate::kernels::wire_encode::{scan_parquet_to_wire, WireScanReq};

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
        let jstr = JString::from(obj);
        out.push(env.get_string(&jstr).map_err(|e| e.to_string())?.into());
    }
    Ok(out)
}

#[no_mangle]
pub extern "system" fn Java_io_flashpoint_liquid_FlashpointNativeBridge_scanParquetColumnar(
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
) -> jbyteArray {
    let res = (|| -> Result<Vec<u8>, String> {
        let path = read_jstring_opt(&mut env, jpath)?.ok_or("null path")?;
        let cols = read_jstring_array(&mut env, jcols)?;
        let filter_col = read_jstring_opt(&mut env, jfilter_col)?;
        let liquid_dir = read_jstring_opt(&mut env, jliquid_dir)?;
        let req = WireScanReq {
            path,
            cols,
            filter_col,
            min_val: (has_min == JNI_TRUE).then_some(min_val),
            max_val: (has_max == JNI_TRUE).then_some(max_val),
            liquid_dir,
        };
        scan_parquet_to_wire(&req)
    })();
    match res {
        Ok(bytes) => env.byte_array_from_slice(&bytes).map(|a| a.into_raw()).unwrap_or(std::ptr::null_mut()),
        Err(err) => {
            let _ = env.throw_new("java/lang/RuntimeException", err);
            std::ptr::null_mut()
        }
    }
}
