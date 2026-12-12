//! A seeded PRNG shared by the chaos tests that make random choices, apart
//! from `common` because not every test file uses it.

use std::time::{SystemTime, UNIX_EPOCH};

/// A small seeded PRNG (xorshift64*), so a failing run can be replayed.
pub struct Rng {
    state: u64,
    /// The seed this generator started from.
    pub seed: u64,
}

impl Rng {
    /// Seeded from `TRUSO_CHAOS_SEED`, else from the clock; prints the seed.
    pub fn new(test: &str) -> Rng {
        let seed = std::env::var("TRUSO_CHAOS_SEED")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or_else(|| {
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_nanos() as u64
            });
        eprintln!("{test}: TRUSO_CHAOS_SEED={seed}");
        Rng::from_seed(seed)
    }

    /// A generator started from `seed`.
    pub fn from_seed(seed: u64) -> Rng {
        Rng {
            state: seed | 1,
            seed,
        }
    }

    /// The next 64 random bits.
    pub fn next(&mut self) -> u64 {
        self.state ^= self.state >> 12;
        self.state ^= self.state << 25;
        self.state ^= self.state >> 27;
        self.state.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    /// Uniform in `lo..hi`.
    pub fn range(&mut self, lo: u64, hi: u64) -> u64 {
        lo + self.next() % (hi - lo)
    }
}
