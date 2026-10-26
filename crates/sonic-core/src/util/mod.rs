//! Utility functions for checksums, hashing, and byte manipulation.
//!
//! These are used across the storage engine for data integrity verification,
//! page checksums, and WAL record validation.

use crate::{SonicError, SonicResult};

/// Compute a CRC32C checksum of the given byte slice.
///
/// CRC32C (Castagnoli) is chosen over CRC32 because modern CPUs have hardware
/// acceleration for it (SSE4.2 on x86, ARMv8 CRC extensions on ARM).
#[inline]
pub fn crc32c(data: &[u8]) -> u32 {
    crc32c::crc32c(data)
}

/// Compute an xxHash3 64-bit hash of the given byte slice.
///
/// Used for non-cryptographic hashing in hash indexes, hash joins, and
/// Bloom filters. xxHash3 achieves ~50GB/s on modern CPUs.
#[inline]
pub fn xxhash64(data: &[u8]) -> u64 {
    xxhash_rust::xxh3::xxh3_64(data)
}

/// Compute an xxHash3 128-bit hash of the given byte slice.
///
/// Used for Bloom filters where a higher bit-width reduces false positive rate.
#[inline]
pub fn xxhash128(data: &[u8]) -> u128 {
    xxhash_rust::xxh3::xxh3_128(data)
}

/// Align a value up to the nearest multiple of `alignment`.
///
/// `alignment` must be a power of two. Returns `None` when the aligned value
/// would exceed `usize::MAX`.
#[inline]
pub const fn align_up(value: usize, alignment: usize) -> Option<usize> {
    debug_assert!(alignment.is_power_of_two());
    let mask = alignment - 1;
    let remainder = value & mask;
    if remainder == 0 {
        Some(value)
    } else {
        value.checked_add(alignment - remainder)
    }
}

/// Align a value down to the nearest multiple of `alignment`.
///
/// `alignment` must be a power of 2.
#[inline]
pub const fn align_down(value: usize, alignment: usize) -> usize {
    debug_assert!(alignment.is_power_of_two());
    value & !(alignment - 1)
}

/// Returns the current monotonic timestamp in microseconds.
///
/// Used for internal timing (not wall-clock time). Monotonically increasing
/// within a single process.
#[inline]
pub fn monotonic_now_us() -> u64 {
    use std::time::Instant;
    static EPOCH: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    let epoch = EPOCH.get_or_init(Instant::now);
    epoch.elapsed().as_micros() as u64
}

/// Returns the current wall-clock time as microseconds since Unix epoch (UTC).
#[inline]
pub fn wall_clock_us() -> i64 {
    chrono::Utc::now().timestamp_micros()
}

/// Encode a `u64` as a variable-length integer (LEB128).
///
/// Used in WAL records and page headers to save space on small values.
/// Returns the number of bytes written, or an error when `buf` is too small.
pub fn encode_varint(value: u64, buf: &mut [u8]) -> SonicResult<usize> {
    let mut remaining = value;
    let mut index = 0usize;

    loop {
        if index >= buf.len() {
            return Err(SonicError::InvalidArgument(format!(
                "varint buffer too small: {index} bytes used, value needs more"
            )));
        }

        let byte = (remaining & 0x7F) as u8;
        remaining >>= 7;

        if remaining == 0 {
            buf[index] = byte;
            return Ok(index + 1);
        }

        buf[index] = byte | 0x80;
        index += 1;
    }
}

/// Decode a variable-length integer (LEB128) from a byte slice.
///
/// Returns the decoded value and the number of bytes consumed. Rejects
/// encodings that carry significant bits beyond the 64-bit range so that a
/// corrupted record cannot be silently reinterpreted as a valid value.
pub fn decode_varint(buf: &[u8]) -> SonicResult<(u64, usize)> {
    let mut value: u64 = 0;
    let mut shift: u32 = 0;

    for (index, &byte) in buf.iter().enumerate() {
        if shift >= 64 {
            return Err(SonicError::Corruption("varint exceeds 10 bytes".into()));
        }
        if shift == 63 && byte & 0x7E != 0 {
            return Err(SonicError::Corruption("varint overflows u64".into()));
        }

        value |= ((byte & 0x7F) as u64) << shift;

        if byte & 0x80 == 0 {
            return Ok((value, index + 1));
        }
        shift += 7;
    }

    Err(SonicError::Corruption("unterminated varint".into()))
}

/// Read a little-endian `u16` from the start of `buf`.
#[inline]
pub fn read_u16(buf: &[u8]) -> SonicResult<u16> {
    let bytes: [u8; 2] = buf
        .get(..2)
        .and_then(|slice| slice.try_into().ok())
        .ok_or_else(|| SonicError::Corruption("expected 2 bytes".into()))?;
    Ok(u16::from_le_bytes(bytes))
}

/// Read a little-endian `u32` from the start of `buf`.
#[inline]
pub fn read_u32(buf: &[u8]) -> SonicResult<u32> {
    let bytes: [u8; 4] = buf
        .get(..4)
        .and_then(|slice| slice.try_into().ok())
        .ok_or_else(|| SonicError::Corruption("expected 4 bytes".into()))?;
    Ok(u32::from_le_bytes(bytes))
}

/// Read a little-endian `u64` from the start of `buf`.
#[inline]
pub fn read_u64(buf: &[u8]) -> SonicResult<u64> {
    let bytes: [u8; 8] = buf
        .get(..8)
        .and_then(|slice| slice.try_into().ok())
        .ok_or_else(|| SonicError::Corruption("expected 8 bytes".into()))?;
    Ok(u64::from_le_bytes(bytes))
}

/// Read a little-endian `u128` from the start of `buf`.
#[inline]
pub fn read_u128(buf: &[u8]) -> SonicResult<u128> {
    let bytes: [u8; 16] = buf
        .get(..16)
        .and_then(|slice| slice.try_into().ok())
        .ok_or_else(|| SonicError::Corruption("expected 16 bytes".into()))?;
    Ok(u128::from_le_bytes(bytes))
}

/// Write a little-endian `u16` at the start of `buf`.
#[inline]
pub fn write_u16(value: u16, buf: &mut [u8]) -> SonicResult<()> {
    let target = buf
        .get_mut(..2)
        .ok_or_else(|| SonicError::InvalidArgument("buffer too small for u16".into()))?;
    target.copy_from_slice(&value.to_le_bytes());
    Ok(())
}

/// Write a little-endian `u32` at the start of `buf`.
#[inline]
pub fn write_u32(value: u32, buf: &mut [u8]) -> SonicResult<()> {
    let target = buf
        .get_mut(..4)
        .ok_or_else(|| SonicError::InvalidArgument("buffer too small for u32".into()))?;
    target.copy_from_slice(&value.to_le_bytes());
    Ok(())
}

/// Write a little-endian `u64` at the start of `buf`.
#[inline]
pub fn write_u64(value: u64, buf: &mut [u8]) -> SonicResult<()> {
    let target = buf
        .get_mut(..8)
        .ok_or_else(|| SonicError::InvalidArgument("buffer too small for u64".into()))?;
    target.copy_from_slice(&value.to_le_bytes());
    Ok(())
}

/// Write a little-endian `u128` at the start of `buf`.
#[inline]
pub fn write_u128(value: u128, buf: &mut [u8]) -> SonicResult<()> {
    let target = buf
        .get_mut(..16)
        .ok_or_else(|| SonicError::InvalidArgument("buffer too small for u128".into()))?;
    target.copy_from_slice(&value.to_le_bytes());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_crc32c() {
        let data = b"SonicDB is blazing fast";
        let checksum = crc32c(data);
        assert_eq!(checksum, crc32c(data), "CRC32C should be deterministic");
        assert_ne!(checksum, crc32c(b"different data"));
    }

    #[test]
    fn test_xxhash() {
        let data = b"hash me";
        let h64 = xxhash64(data);
        assert_ne!(h64, 0);
        assert_eq!(h64, xxhash64(data), "xxhash should be deterministic");

        let h128 = xxhash128(data);
        assert_ne!(h128, 0);
    }

    #[test]
    fn test_align_up() {
        assert_eq!(align_up(0, 4096), Some(0));
        assert_eq!(align_up(1, 4096), Some(4096));
        assert_eq!(align_up(4096, 4096), Some(4096));
        assert_eq!(align_up(4097, 4096), Some(8192));
        assert_eq!(align_up(13, 8), Some(16));
        assert_eq!(align_up(16, 8), Some(16));
    }

    #[test]
    fn test_align_up_saturates_instead_of_overflowing() {
        assert_eq!(align_up(usize::MAX, 4096), None);
        assert_eq!(align_up(usize::MAX - 1, 4096), None);
    }

    #[test]
    fn test_align_down() {
        assert_eq!(align_down(0, 4096), 0);
        assert_eq!(align_down(4095, 4096), 0);
        assert_eq!(align_down(4096, 4096), 4096);
        assert_eq!(align_down(8191, 4096), 4096);
    }

    #[test]
    fn test_varint_roundtrip() {
        let test_values: Vec<u64> = vec![
            0,
            1,
            127,
            128,
            255,
            256,
            16383,
            16384,
            u32::MAX as u64,
            u64::MAX,
        ];

        for &val in &test_values {
            let mut buf = [0u8; 10];
            let written = encode_varint(val, &mut buf).unwrap();
            let (decoded, consumed) = decode_varint(&buf[..written]).unwrap();
            assert_eq!(val, decoded, "varint roundtrip failed for {val}");
            assert_eq!(written, consumed);
        }
    }

    #[test]
    fn test_varint_encoding_size() {
        let mut buf = [0u8; 10];

        assert_eq!(encode_varint(0, &mut buf).unwrap(), 1);
        assert_eq!(encode_varint(127, &mut buf).unwrap(), 1);
        assert_eq!(encode_varint(128, &mut buf).unwrap(), 2);
        assert_eq!(encode_varint(16383, &mut buf).unwrap(), 2);
        assert_eq!(encode_varint(u64::MAX, &mut buf).unwrap(), 10);
    }

    #[test]
    fn test_encode_varint_rejects_small_buffer() {
        let mut buf = [0u8; 2];
        assert!(encode_varint(1 << 20, &mut buf).is_err());
    }

    #[test]
    fn test_decode_unterminated_varint() {
        let bad = [0x80, 0x80, 0x80];
        assert!(decode_varint(&bad).is_err());
    }

    #[test]
    fn test_decode_varint_rejects_out_of_range_payload() {
        let overflowing = [0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x7F];
        assert!(decode_varint(&overflowing).is_err());
    }

    #[test]
    fn test_little_endian_roundtrip() {
        let mut buf = [0u8; 16];

        write_u16(0xDEAD, &mut buf).unwrap();
        assert_eq!(read_u16(&buf).unwrap(), 0xDEAD);

        write_u32(0xDEADBEEF, &mut buf).unwrap();
        assert_eq!(read_u32(&buf).unwrap(), 0xDEADBEEF);

        write_u64(u64::MAX, &mut buf).unwrap();
        assert_eq!(read_u64(&buf).unwrap(), u64::MAX);

        write_u128(u128::MAX, &mut buf).unwrap();
        assert_eq!(read_u128(&buf).unwrap(), u128::MAX);
    }

    #[test]
    fn test_read_rejects_short_buffers() {
        let buf = [0u8; 3];
        assert!(read_u32(&buf).is_err());
        assert!(read_u64(&buf).is_err());
        assert!(read_u128(&buf).is_err());
    }

    #[test]
    fn test_monotonic_now() {
        let t1 = monotonic_now_us();
        std::thread::sleep(std::time::Duration::from_millis(1));
        let t2 = monotonic_now_us();
        assert!(t2 > t1, "monotonic clock should advance");
    }
}
