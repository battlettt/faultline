//! Deterministic pseudo-random numbers: xoshiro256** seeded through SplitMix64.
//!
//! Every consumer in the simulator gets its own stream via [`Rng::fork`], derived from the
//! *seed* rather than from the parent's current position. That makes a child stream
//! independent of how much the parent has been used, so removing one fault during shrinking
//! does not reshuffle every other random decision in the run.

/// SplitMix64 step. Used to expand seeds and to derive fork seeds.
#[inline]
pub fn splitmix64(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

#[derive(Clone, Debug)]
pub struct Rng {
    seed: u64,
    s: [u64; 4],
}

impl Rng {
    pub fn new(seed: u64) -> Rng {
        let mut sm = seed;
        let s = [
            splitmix64(&mut sm),
            splitmix64(&mut sm),
            splitmix64(&mut sm),
            splitmix64(&mut sm),
        ];
        Rng { seed, s }
    }

    /// A child stream identified by `label`. Depends only on this stream's seed and the label.
    pub fn fork(&self, label: u64) -> Rng {
        let mut sm = self.seed ^ label.wrapping_mul(0xD6E8_FEB8_6659_FD93);
        let a = splitmix64(&mut sm);
        let b = splitmix64(&mut sm);
        Rng::new(a ^ b.rotate_left(17))
    }

    #[inline]
    pub fn next_u64(&mut self) -> u64 {
        let result = self.s[1].wrapping_mul(5).rotate_left(7).wrapping_mul(9);
        let t = self.s[1] << 17;
        self.s[2] ^= self.s[0];
        self.s[3] ^= self.s[1];
        self.s[1] ^= self.s[2];
        self.s[0] ^= self.s[3];
        self.s[2] ^= t;
        self.s[3] = self.s[3].rotate_left(45);
        result
    }

    /// Uniform in `0..n` without modulo bias (Lemire's method). `n == 0` returns 0.
    pub fn below(&mut self, n: u64) -> u64 {
        if n == 0 {
            return 0;
        }
        loop {
            let x = self.next_u64();
            let m = (x as u128) * (n as u128);
            let low = m as u64;
            if low >= n || low >= n.wrapping_neg() % n {
                return (m >> 64) as u64;
            }
        }
    }

    /// Uniform in `lo..hi`. Returns `lo` when the range is empty.
    pub fn range(&mut self, lo: u64, hi: u64) -> u64 {
        if hi <= lo {
            return lo;
        }
        lo + self.below(hi - lo)
    }

    /// True with probability `ppm / 1_000_000`.
    pub fn chance_ppm(&mut self, ppm: u32) -> bool {
        if ppm == 0 {
            return false;
        }
        if ppm >= 1_000_000 {
            return true;
        }
        self.below(1_000_000) < ppm as u64
    }

    pub fn pick<'a, T>(&mut self, items: &'a [T]) -> Option<&'a T> {
        if items.is_empty() {
            None
        } else {
            Some(&items[self.below(items.len() as u64) as usize])
        }
    }

    pub fn shuffle<T>(&mut self, items: &mut [T]) {
        for i in (1..items.len()).rev() {
            let j = self.below(i as u64 + 1) as usize;
            items.swap(i, j);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rng_reference_values() {
        // Pinned so any accidental change to the generator (and so to every recorded seed) fails.
        let mut r = Rng::new(0);
        let got = [r.next_u64(), r.next_u64(), r.next_u64()];
        assert_eq!(got, REFERENCE);
    }

    const REFERENCE: [u64; 3] = [0x99EC5F36CB75F2B4, 0xBF6E1F784956452A, 0x1A5F849D4933E6E0];

    #[test]
    fn fork_is_independent_of_parent_consumption() {
        let a = Rng::new(42);
        let mut b = Rng::new(42);
        for _ in 0..100 {
            b.next_u64();
        }
        let mut ca = a.fork(7);
        let mut cb = b.fork(7);
        for _ in 0..10 {
            assert_eq!(ca.next_u64(), cb.next_u64());
        }
        let mut other = a.fork(8);
        assert_ne!(a.fork(7).next_u64(), other.next_u64());
    }

    #[test]
    fn below_stays_in_range_and_covers_it() {
        let mut r = Rng::new(9);
        let mut seen = [false; 7];
        for _ in 0..1000 {
            let x = r.below(7) as usize;
            assert!(x < 7);
            seen[x] = true;
        }
        assert!(seen.iter().all(|&s| s));
    }
}

#[cfg(test)]
mod reference {
    #[test]
    fn splitmix_reference() {
        // First output of SplitMix64 from state 0 (published reference value).
        let mut s = 0u64;
        assert_eq!(super::splitmix64(&mut s), 0xE220A8397B1DCDAF);
    }
}
