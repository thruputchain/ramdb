//! Keyed SipHash-2-4 implementation (zero dependencies).

#[cfg(test)]
thread_local! {
    static TEST_SEED_RNG: std::cell::RefCell<Option<crate::crash_sim::Rng>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(crate) struct TestHashSeedGuard {
    prev: Option<crate::crash_sim::Rng>,
}

#[cfg(test)]
impl TestHashSeedGuard {
    pub(crate) fn install(seed: u64) -> Self {
        let prev = TEST_SEED_RNG.with(|cell| {
            cell.borrow_mut()
                .replace(crate::crash_sim::Rng::new(seed ^ 0x5194_A540_5EED_0001))
        });
        Self { prev }
    }
}

#[cfg(test)]
impl Drop for TestHashSeedGuard {
    fn drop(&mut self) {
        TEST_SEED_RNG.with(|cell| {
            *cell.borrow_mut() = self.prev.take();
        });
    }
}

#[derive(Clone, Copy, Debug)]
pub struct SipHasher24 {
    k0: u64,
    k1: u64,
}

impl SipHasher24 {
    #[cfg(test)]
    #[inline]
    pub const fn new(k0: u64, k1: u64) -> Self {
        Self { k0, k1 }
    }

    pub fn new_random() -> crate::error::Result<Self> {
        #[cfg(test)]
        if let Some((k0, k1)) = TEST_SEED_RNG.with(|cell| {
            cell.borrow_mut()
                .as_mut()
                .map(|rng| (rng.next_u64(), rng.next_u64()))
        }) {
            return Ok(Self { k0, k1 });
        }
        let (k0, k1) = crate::os::random_u64_pair()?;
        Ok(Self { k0, k1 })
    }

    #[inline]
    pub fn hash(&self, bytes: &[u8]) -> u64 {
        let mut v0 = self.k0 ^ 0x736f_6d65_7073_6575;
        let mut v1 = self.k1 ^ 0x646f_7261_6e64_6f6d;
        let mut v2 = self.k0 ^ 0x6c79_6765_6e65_7261;
        let mut v3 = self.k1 ^ 0x7465_6462_7974_6573;

        let (chunks, rem) = bytes.as_chunks::<8>();
        for chunk in chunks {
            let m = u64::from_le_bytes(*chunk);
            v3 ^= m;
            sip_round(&mut v0, &mut v1, &mut v2, &mut v3);
            sip_round(&mut v0, &mut v1, &mut v2, &mut v3);
            v0 ^= m;
        }

        let mut b = ((bytes.len() as u64) & 0xFF) << 56;
        for (i, &byte) in rem.iter().enumerate() {
            b |= (byte as u64) << (i * 8);
        }

        v3 ^= b;
        sip_round(&mut v0, &mut v1, &mut v2, &mut v3);
        sip_round(&mut v0, &mut v1, &mut v2, &mut v3);
        v0 ^= b;

        v2 ^= 0xFF;
        sip_round(&mut v0, &mut v1, &mut v2, &mut v3);
        sip_round(&mut v0, &mut v1, &mut v2, &mut v3);
        sip_round(&mut v0, &mut v1, &mut v2, &mut v3);
        sip_round(&mut v0, &mut v1, &mut v2, &mut v3);

        v0 ^ v1 ^ v2 ^ v3
    }
}

#[inline(always)]
fn sip_round(v0: &mut u64, v1: &mut u64, v2: &mut u64, v3: &mut u64) {
    *v0 = v0.wrapping_add(*v1);
    *v1 = v1.rotate_left(13);
    *v1 ^= *v0;
    *v0 = v0.rotate_left(32);

    *v2 = v2.wrapping_add(*v3);
    *v3 = v3.rotate_left(16);
    *v3 ^= *v2;

    *v0 = v0.wrapping_add(*v3);
    *v3 = v3.rotate_left(21);
    *v3 ^= *v0;

    *v2 = v2.wrapping_add(*v1);
    *v1 = v1.rotate_left(17);
    *v1 ^= *v2;
    *v2 = v2.rotate_left(32);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::hash::Hasher;

    #[test]
    fn reference_vectors_and_std_equivalence() {
        // Standard SipHash-2-4 test vectors (Aumasson & Bernstein) with key 00 01 .. 0f.
        let k0 = u64::from_le_bytes([0, 1, 2, 3, 4, 5, 6, 7]);
        let k1 = u64::from_le_bytes([8, 9, 10, 11, 12, 13, 14, 15]);
        let h = SipHasher24::new(k0, k1);

        let expected: &[(usize, u64)] = &[
            (0, 0x726f_db47_dd0e_0e31),
            (1, 0x74f8_39c5_93dc_67fd),
            (2, 0x0d6c_8009_d9a9_4f5a),
            (3, 0x8567_6696_d7fb_7e2d),
            (4, 0xcf27_94e0_2771_87b7),
            (15, 0xa129_ca61_49be_45e5),
        ];
        let msg: Vec<u8> = (0u8..128).collect();
        for &(len, want) in expected {
            assert_eq!(h.hash(&msg[..len]), want, "vector len={len}");
        }

        // Cross-check every length 0..=128 against std's SipHash-2-4 implementation.
        #[allow(deprecated)]
        for len in 0..=128 {
            let mut std_h = std::hash::SipHasher::new_with_keys(k0, k1);
            std_h.write(&msg[..len]);
            assert_eq!(
                h.hash(&msg[..len]),
                std_h.finish(),
                "std mismatch len={len}"
            );
        }
    }
}
