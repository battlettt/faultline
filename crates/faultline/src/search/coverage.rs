//! A coverage signal for the simulator: which abstract transitions a run exercised.
//!
//! Each node step is reduced to a small tuple (what arrived, role before and after, whether the
//! term and commit index moved, how many nodes are up and leading, whether the network is split)
//! and hashed into a 65,536-bit map, the way AFL buckets edges. Two runs that take the protocol
//! through the same transitions set the same bits, however different their timings.

/// 65,536 bits.
#[derive(Clone, PartialEq, Eq)]
pub struct Bitmap(Box<[u64; 1024]>);

impl Default for Bitmap {
    fn default() -> Self {
        Bitmap(Box::new([0; 1024]))
    }
}

impl std::fmt::Debug for Bitmap {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Bitmap({} bits)", self.count())
    }
}

impl Bitmap {
    pub fn set(&mut self, bit: u32) {
        let b = (bit & 0xFFFF) as usize;
        self.0[b >> 6] |= 1 << (b & 63);
    }

    pub fn get(&self, bit: u32) -> bool {
        let b = (bit & 0xFFFF) as usize;
        self.0[b >> 6] & (1 << (b & 63)) != 0
    }

    pub fn count(&self) -> u32 {
        self.0.iter().map(|w| w.count_ones()).sum()
    }

    /// Indices of the set bits.
    pub fn ones(&self) -> Vec<u16> {
        let mut v = Vec::new();
        for (w, &word) in self.0.iter().enumerate() {
            let mut x = word;
            while x != 0 {
                let b = x.trailing_zeros();
                v.push((w * 64 + b as usize) as u16);
                x &= x - 1;
            }
        }
        v
    }

    /// Set every bit of `other` here; returns how many were new.
    pub fn merge_new(&mut self, other: &Bitmap) -> u32 {
        let mut new = 0;
        for (a, b) in self.0.iter_mut().zip(other.0.iter()) {
            new += (b & !*a).count_ones();
            *a |= b;
        }
        new
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merge_counts_only_new_bits() {
        let mut a = Bitmap::default();
        let mut b = Bitmap::default();
        a.set(1);
        b.set(1);
        b.set(70_000); // wraps to 4464
        assert_eq!(a.merge_new(&b), 1);
        assert_eq!(a.merge_new(&b), 0);
        assert_eq!(a.count(), 2);
        assert!(a.get(4464));
    }
}
