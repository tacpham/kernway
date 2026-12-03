//! A one-multiply hasher for the runtime's own integer keys.
//!
//! The reactor's token map and the timer map are looked up on every park, every
//! event and every timer, and the default SipHash showed up in profiles of the
//! request path. Its DoS resistance buys nothing for these keys: they are
//! sequential numbers the runtime hands out itself, never input. Multiplying by
//! the golden-ratio constant (Fibonacci hashing) spreads them into the high
//! bits the table probes with.

use std::hash::{BuildHasherDefault, Hasher};

const PHI: u64 = 0x9E37_79B9_7F4A_7C15;

#[derive(Default, Clone, Copy)]
pub(crate) struct IdHasher(u64);

impl Hasher for IdHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        // Not reached for integer keys; kept correct for any other.
        for &b in bytes {
            self.0 = (self.0.rotate_left(8) ^ u64::from(b)).wrapping_mul(PHI);
        }
    }

    fn write_u64(&mut self, n: u64) {
        self.0 = n.wrapping_mul(PHI);
    }

    fn write_usize(&mut self, n: usize) {
        self.0 = (n as u64).wrapping_mul(PHI);
    }
}

/// `HashMap<K, V, BuildIdHasher>` for runtime-assigned integer ids.
pub(crate) type BuildIdHasher = BuildHasherDefault<IdHasher>;
