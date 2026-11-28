//! Per-node local clocks. A clock runs at `1 + ppm/1e6` times real (virtual) time. Changing the
//! drift re-anchors the clock so local time never jumps or runs backwards.

#[derive(Clone, Copy, Debug)]
pub struct Clock {
    anchor_global: u64,
    anchor_local: u64,
    ppm: i64,
}

impl Clock {
    pub fn new() -> Clock {
        Clock {
            anchor_global: 0,
            anchor_local: 0,
            ppm: 0,
        }
    }

    pub fn ppm(&self) -> i64 {
        self.ppm
    }

    pub fn local(&self, global: u64) -> u64 {
        let dt = global.saturating_sub(self.anchor_global) as i128;
        let skew = dt * self.ppm as i128 / 1_000_000;
        (self.anchor_local as i128 + dt + skew).max(self.anchor_local as i128) as u64
    }

    /// Earliest global time at which the local clock reads at least `local`.
    pub fn global(&self, local: u64) -> u64 {
        if local <= self.anchor_local {
            return self.anchor_global;
        }
        let dl = (local - self.anchor_local) as i128;
        let rate = 1_000_000 + self.ppm as i128;
        // ceil(dl * 1e6 / rate)
        let dg = (dl * 1_000_000 + rate - 1) / rate;
        let mut g = self.anchor_global + dg as u64;
        // Integer rounding in `local` can leave us one tick short; step forward until it reads.
        while self.local(g) < local {
            g += 1;
        }
        while g > self.anchor_global && self.local(g - 1) >= local {
            g -= 1;
        }
        g
    }

    /// Change the drift from `global` onwards. `ppm` is clamped to [-500_000, 500_000].
    pub fn set_drift(&mut self, global: u64, ppm: i64) {
        let l = self.local(global);
        self.anchor_global = global;
        self.anchor_local = l;
        self.ppm = ppm.clamp(-500_000, 500_000);
    }
}

impl Default for Clock {
    fn default() -> Self {
        Clock::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn drift_is_monotonic_and_invertible() {
        let mut c = Clock::new();
        assert_eq!(c.local(1000), 1000);
        c.set_drift(1000, 100_000); // 10% fast
        assert_eq!(c.local(2000), 2100);
        c.set_drift(2000, -200_000); // 20% slow
        assert_eq!(c.local(2000), 2100);
        assert_eq!(c.local(3000), 2900);
        for l in [2100u64, 2101, 2500, 2899, 2900, 5000] {
            let g = c.global(l);
            assert!(c.local(g) >= l);
            assert!(g == 0 || c.local(g - 1) < l || g == 2000);
        }
    }
}
