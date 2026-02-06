use xxhash_rust::xxh3::xxh3_64_with_seed;

fn main() {
    let val = "12345678000199";
    let seed = 42;
    let hash = xxh3_64_with_seed(val.as_bytes(), seed);
    println!("Rust Pure XXH3: {}", hash);
}
