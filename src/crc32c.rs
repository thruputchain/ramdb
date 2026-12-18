//! Hardware-accelerated CRC32C (Castagnoli) with slice-by-8 software fallback.

const POLY: u32 = 0x82F6_3B78;

/// Compute CRC32C of `data` from initial value 0.
#[inline]
pub fn crc32c(data: &[u8]) -> u32 {
    crc32c_append(0, data)
}

/// Extend an existing CRC32C checksum `crc` with `data`.
#[inline]
pub fn crc32c_append(crc: u32, data: &[u8]) -> u32 {
    #[cfg(all(target_arch = "aarch64", not(miri)))]
    {
        if std::arch::is_aarch64_feature_detected!("crc") {
            // SAFETY: Runtime feature check confirmed ARMv8 CRC instructions are available.
            return unsafe { crc32c_aarch64(crc, data) };
        }
    }
    #[cfg(all(target_arch = "x86_64", not(miri)))]
    {
        if std::arch::is_x86_feature_detected!("sse4.2") {
            // SAFETY: Runtime feature check confirmed SSE4.2 CRC32 instructions are available.
            return unsafe { crc32c_x86_64(crc, data) };
        }
    }
    crc32c_sw(crc, data)
}

/// # Safety
/// Caller must verify the ARMv8 `crc` target feature is enabled at runtime.
#[cfg(all(target_arch = "aarch64", not(miri)))]
#[target_feature(enable = "crc")]
unsafe fn crc32c_aarch64(crc: u32, mut data: &[u8]) -> u32 {
    use std::arch::aarch64::{__crc32cb, __crc32cd, __crc32ch, __crc32cw};

    let mut c = !crc;
    // Advance to an 8-byte boundary so the aligned `u64::read` calls below are sound.
    while !data.is_empty() && (data.as_ptr() as usize & 7) != 0 {
        c = __crc32cb(c, data[0]);
        data = &data[1..];
    }

    while data.len() >= 32 {
        let p = data.as_ptr();
        // SAFETY: `data.len() >= 32` and `p` is 8-byte aligned.
        unsafe {
            let v0 = u64::from_le(p.cast::<u64>().read());
            let v1 = u64::from_le(p.add(8).cast::<u64>().read());
            let v2 = u64::from_le(p.add(16).cast::<u64>().read());
            let v3 = u64::from_le(p.add(24).cast::<u64>().read());
            c = __crc32cd(c, v0);
            c = __crc32cd(c, v1);
            c = __crc32cd(c, v2);
            c = __crc32cd(c, v3);
        }
        data = &data[32..];
    }

    while data.len() >= 8 {
        // SAFETY: `data.len() >= 8` and 8-byte aligned.
        let v = unsafe { u64::from_le(data.as_ptr().cast::<u64>().read()) };
        c = __crc32cd(c, v);
        data = &data[8..];
    }
    if data.len() >= 4 {
        let v = u32::from_le_bytes(data[0..4].try_into().unwrap());
        c = __crc32cw(c, v);
        data = &data[4..];
    }
    if data.len() >= 2 {
        let v = u16::from_le_bytes(data[0..2].try_into().unwrap());
        c = __crc32ch(c, v);
        data = &data[2..];
    }
    if !data.is_empty() {
        c = __crc32cb(c, data[0]);
    }
    !c
}

/// # Safety
/// Caller must verify the x86_64 `sse4.2` target feature is enabled at runtime.
#[cfg(all(target_arch = "x86_64", not(miri)))]
#[target_feature(enable = "sse4.2")]
unsafe fn crc32c_x86_64(crc: u32, mut data: &[u8]) -> u32 {
    use std::arch::x86_64::{_mm_crc32_u8, _mm_crc32_u64};

    let mut c = (!crc) as u64;
    // Advance to an 8-byte boundary so the aligned `u64::read` calls below are sound.
    while !data.is_empty() && (data.as_ptr() as usize & 7) != 0 {
        c = _mm_crc32_u8(c as u32, data[0]) as u64;
        data = &data[1..];
    }
    while data.len() >= 32 {
        let p = data.as_ptr();
        // SAFETY: `data.len() >= 32` and `p` is 8-byte aligned.
        unsafe {
            c = _mm_crc32_u64(c, u64::from_le(p.cast::<u64>().read()));
            c = _mm_crc32_u64(c, u64::from_le(p.add(8).cast::<u64>().read()));
            c = _mm_crc32_u64(c, u64::from_le(p.add(16).cast::<u64>().read()));
            c = _mm_crc32_u64(c, u64::from_le(p.add(24).cast::<u64>().read()));
        }
        data = &data[32..];
    }
    while data.len() >= 8 {
        // SAFETY: `data.len() >= 8` and 8-byte aligned.
        let v = unsafe { u64::from_le(data.as_ptr().cast::<u64>().read()) };
        c = _mm_crc32_u64(c, v);
        data = &data[8..];
    }
    for &b in data {
        c = _mm_crc32_u8(c as u32, b) as u64;
    }
    !(c as u32)
}

const fn make_tables() -> [[u32; 256]; 8] {
    let mut tables = [[0u32; 256]; 8];
    let mut i = 0;
    while i < 256 {
        let mut crc = i as u32;
        let mut k = 0;
        while k < 8 {
            crc = if (crc & 1) != 0 {
                (crc >> 1) ^ POLY
            } else {
                crc >> 1
            };
            k += 1;
        }
        tables[0][i] = crc;
        i += 1;
    }
    let mut t = 1;
    while t < 8 {
        let mut i = 0;
        while i < 256 {
            let prev = tables[t - 1][i];
            tables[t][i] = (prev >> 8) ^ tables[0][(prev & 0xFF) as usize];
            i += 1;
        }
        t += 1;
    }
    tables
}

static TABLES: [[u32; 256]; 8] = make_tables();

pub(crate) fn crc32c_sw(crc: u32, mut data: &[u8]) -> u32 {
    let mut c = !crc;
    while data.len() >= 8 {
        let lo = u32::from_le_bytes(data[0..4].try_into().unwrap()) ^ c;
        let hi = u32::from_le_bytes(data[4..8].try_into().unwrap());
        c = TABLES[7][(lo & 0xFF) as usize]
            ^ TABLES[6][((lo >> 8) & 0xFF) as usize]
            ^ TABLES[5][((lo >> 16) & 0xFF) as usize]
            ^ TABLES[4][((lo >> 24) & 0xFF) as usize]
            ^ TABLES[3][(hi & 0xFF) as usize]
            ^ TABLES[2][((hi >> 8) & 0xFF) as usize]
            ^ TABLES[1][((hi >> 16) & 0xFF) as usize]
            ^ TABLES[0][((hi >> 24) & 0xFF) as usize];
        data = &data[8..];
    }
    for &b in data {
        c = TABLES[0][((c ^ b as u32) & 0xFF) as usize] ^ (c >> 8);
    }
    !c
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc3720_vectors() {
        assert_eq!(crc32c(b""), 0);
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
        assert_eq!(crc32c(&[0u8; 32]), 0x8A91_36AA);
        assert_eq!(crc32c(&[0xFFu8; 32]), 0x62A8_AB43);
        let inc: Vec<u8> = (0u8..32).collect();
        assert_eq!(crc32c(&inc), 0x46DD_794E);
        let dec: Vec<u8> = (0u8..32).rev().collect();
        assert_eq!(crc32c(&dec), 0x113F_DB5C);
    }

    #[test]
    fn hw_matches_sw_and_incremental() {
        let data: Vec<u8> = (0..4099).map(|i| ((i * 131 + 17) & 0xFF) as u8).collect();
        for start in 0..16 {
            let slice = &data[start..];
            let hw = crc32c(slice);
            let sw = crc32c_sw(0, slice);
            assert_eq!(hw, sw, "mismatch at unaligned offset {start}");
        }
        let split = 1337;
        let combined = crc32c_append(crc32c(&data[..split]), &data[split..]);
        assert_eq!(combined, crc32c(&data));
    }
}
