//! The key-to-partition placement every backend uses.

/// Java-compatible murmur2 placement of a key.
///
/// Matches the Java client's default partitioner and librdkafka's
/// `murmur2_random` for non-empty keys: `(murmur2(key) & 0x7fffffff) % partitions`.
///
/// # Panics
///
/// If `partitions` is not positive.
pub fn partition_for(key: &str, partitions: i32) -> i32 {
    assert!(partitions > 0, "partition count must be positive");
    (murmur2(key.as_bytes()) & 0x7fff_ffff) % partitions
}

/// The Java client's `Utils.murmur2`.
fn murmur2(data: &[u8]) -> i32 {
    const SEED: u32 = 0x9747_b28c;
    const M: u32 = 0x5bd1_e995;
    const R: u32 = 24;

    // The Java client mixes the length in as a 32-bit int.
    let mut h = SEED ^ (data.len() as u32);
    let (blocks, tail) = data.as_chunks::<4>();
    for block in blocks {
        let mut k = u32::from_le_bytes(*block);
        k = k.wrapping_mul(M);
        k ^= k >> R;
        k = k.wrapping_mul(M);
        h = h.wrapping_mul(M) ^ k;
    }
    if !tail.is_empty() {
        for (i, b) in tail.iter().enumerate() {
            h ^= u32::from(*b) << (8 * i);
        }
        h = h.wrapping_mul(M);
    }
    h ^= h >> 13;
    h = h.wrapping_mul(M);
    h ^= h >> 15;
    h as i32
}
