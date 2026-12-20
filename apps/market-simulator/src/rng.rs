//! Small deterministic PRNG for synthetic prices and bot timing jitter.

/// xorshift64* PRNG seeded from config or OS randomness.
#[derive(Clone, Debug)]
pub struct Rng {
    state: u64,
}

impl Rng {
    /// Creates a deterministic generator; zero seeds are remapped.
    pub fn new(seed: u64) -> Self {
        Self {
            state: if seed == 0 {
                0x9e37_79b9_7f4a_7c15
            } else {
                seed
            },
        }
    }

    /// Next 64-bit pseudorandom value.
    pub fn next_u64(&mut self) -> u64 {
        let mut x = self.state;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.state = x;
        x.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    /// Uniform value in `[0, upper)`; returns 0 for `upper <= 1`.
    pub fn below(&mut self, upper: u64) -> u64 {
        if upper <= 1 {
            0
        } else {
            self.next_u64() % upper
        }
    }

    /// Uniform boolean.
    pub fn bool(&mut self) -> bool {
        self.next_u64() & 1 == 1
    }

    /// Picks a random slice index; returns `None` for an empty slice.
    pub fn index(&mut self, len: usize) -> Option<usize> {
        if len == 0 {
            None
        } else {
            Some(self.below(len as u64) as usize)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deterministic_sequence_and_ranges() {
        let mut first = Rng::new(42);
        let mut second = Rng::new(42);
        for _ in 0..10 {
            assert_eq!(first.next_u64(), second.next_u64());
        }
        let mut rng = Rng::new(7);
        for _ in 0..100 {
            assert!(rng.below(5) < 5);
        }
    }
}
