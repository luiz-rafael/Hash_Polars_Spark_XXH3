use xxhash_rust::xxh3::xxh3_64_with_seed;
use jni::JNIEnv;
use jni::objects::{JClass, JByteArray, JIntArray, ReleaseMode};
use jni::sys::{jint, jlong, jlongArray};

#[no_mangle]
pub extern "system" fn Java_com_example_XXH3Native_xxh3_1hash63_1batch(
    mut env: JNIEnv, // Agora mutavel
    _class: JClass,
    data_j: JByteArray,
    offsets_j: JIntArray,
    count: jint,
    seed: jlong,
) -> jlongArray {
    let data = env.convert_byte_array(data_j).unwrap_or(vec![]);
    
    let lengths_auto = unsafe {
        env.get_array_elements(&offsets_j, ReleaseMode::NoCopyBack).unwrap()
    };
    
    let mut results = Vec::with_capacity(count as usize);
    let mut cursor = 0;
    
    for i in 0..count {
        let len = lengths_auto[i as usize] as usize;
        
        if cursor + len <= data.len() {
            let chunk = &data[cursor..cursor+len];
            let hash = xxh3_64_with_seed(chunk, seed as u64);
            results.push((hash & 0x7FFF_FFFF_FFFF_FFFF) as i64);
        } else {
            results.push(0);
        }
        cursor += len;
    }
    
    let output = env.new_long_array(count).unwrap();
    env.set_long_array_region(&output, 0, &results).unwrap();
    
    output.into_raw()
}
