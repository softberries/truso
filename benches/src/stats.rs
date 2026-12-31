//! Percentiles.

use std::time::Duration;

/// The `p`-th percentile of `sorted` (nearest rank), in milliseconds.
///
/// # Panics
///
/// If `sorted` is empty.
pub fn percentile_ms(sorted: &[Duration], p: usize) -> f64 {
    let rank = (sorted.len() * p).div_ceil(100).max(1);
    sorted[rank - 1].as_secs_f64() * 1_000.0
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn ms(values: impl IntoIterator<Item = u64>) -> Vec<Duration> {
        values.into_iter().map(Duration::from_millis).collect()
    }

    #[test]
    fn percentile_of_one_two_and_a_hundred_samples() {
        let one = ms([7]);
        assert_eq!(percentile_ms(&one, 50), 7.0);
        assert_eq!(percentile_ms(&one, 99), 7.0);
        let two = ms([1, 9]);
        assert_eq!(percentile_ms(&two, 50), 1.0);
        assert_eq!(percentile_ms(&two, 99), 9.0);
        let hundred = ms(1..=100);
        assert_eq!(percentile_ms(&hundred, 50), 50.0);
        assert_eq!(percentile_ms(&hundred, 99), 99.0);
    }
}
