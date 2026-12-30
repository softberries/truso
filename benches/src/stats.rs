//! Percentiles and run summaries.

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

/// The middle and the range of one metric over several runs.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Summary {
    /// The median; the mean of the middle two for an even count.
    pub median: f64,
    /// The smallest value.
    pub min: f64,
    /// The largest value.
    pub max: f64,
}

/// Summarizes `values`; `None` if there are none.
pub fn summarize(values: &[f64]) -> Option<Summary> {
    let mut sorted = values.to_vec();
    sorted.sort_unstable_by(f64::total_cmp);
    let (&min, &max) = (sorted.first()?, sorted.last()?);
    let middle = sorted.len() / 2;
    let median = if sorted.len().is_multiple_of(2) {
        f64::midpoint(sorted[middle - 1], sorted[middle])
    } else {
        sorted[middle]
    };
    Some(Summary { median, min, max })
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

    #[test]
    fn summary_of_nothing_is_none() {
        assert_eq!(summarize(&[]), None);
    }

    #[test]
    fn summary_of_an_odd_count() {
        let s = summarize(&[3.0, 1.0, 2.0]);
        assert_eq!(
            s,
            Some(Summary {
                median: 2.0,
                min: 1.0,
                max: 3.0
            })
        );
    }

    #[test]
    fn median_of_an_even_count_is_the_mean_of_the_middle_two() {
        let s = summarize(&[10.0, 1.0, 4.0, 2.0]);
        assert_eq!(s.map(|s| s.median), Some(3.0));
    }
}
