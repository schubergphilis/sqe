//! LEB128 varint encoding.
//!
//! - `encode_unsigned`/`decode_unsigned`: standard LEB128
//! - `encode_signed`/`decode_signed`: sign-extended LEB128 (terminates when
//!   remaining bits all match the sign), matching DuckDB's `EncodeSignedLEB128`
//!   in `src/include/duckdb/common/serializer/encoding_util.hpp`.

pub fn encode_unsigned(mut value: u64, out: &mut Vec<u8>) {
    loop {
        let mut byte = (value & 0x7F) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if value == 0 {
            return;
        }
    }
}

pub fn encode_signed(mut value: i64, out: &mut Vec<u8>) {
    loop {
        let byte = (value as u8) & 0x7F;
        value >>= 7; // arithmetic shift preserves sign
        let done = (value == 0 && byte & 0x40 == 0) || (value == -1 && byte & 0x40 != 0);
        if done {
            out.push(byte);
            return;
        }
        out.push(byte | 0x80);
    }
}

/// Decode a single sign-extended LEB128 varint from `input`.
/// Returns the value and the number of bytes consumed.
pub fn decode_signed(input: &[u8]) -> crate::Result<(i64, usize)> {
    let mut value: i64 = 0;
    let mut shift = 0u32;
    for (i, &byte) in input.iter().enumerate() {
        if i >= 10 {
            return Err(crate::WireError::VarintOverflow);
        }
        value |= ((byte & 0x7F) as i64) << shift;
        shift += 7;
        if byte & 0x80 == 0 {
            // sign-extend if the sign bit (0x40) of the last byte is set and
            // we did not consume all 64 bits.
            if shift < 64 && byte & 0x40 != 0 {
                value |= -1i64 << shift;
            }
            return Ok((value, i + 1));
        }
    }
    Err(crate::WireError::UnexpectedEof)
}

/// Decode a single unsigned LEB128 varint from `input`.
/// Returns the value and the number of bytes consumed.
pub fn decode_unsigned(input: &[u8]) -> crate::Result<(u64, usize)> {
    let mut value: u64 = 0;
    let mut shift = 0u32;
    for (i, &byte) in input.iter().enumerate() {
        if i >= 10 {
            return Err(crate::WireError::VarintOverflow);
        }
        value |= ((byte & 0x7F) as u64) << shift;
        if byte & 0x80 == 0 {
            return Ok((value, i + 1));
        }
        shift += 7;
    }
    Err(crate::WireError::UnexpectedEof)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unsigned_encode_table() {
        // (label, value, expected bytes)
        let cases: [(&str, u64, &[u8]); 4] = [
            ("unsigned_encodes_zero_as_single_zero_byte", 0, &[0x00]),
            (
                "unsigned_encodes_single_byte_for_values_below_128",
                0x7F,
                &[0x7F],
            ),
            ("unsigned_encodes_128_as_two_bytes", 128, &[0x80, 0x01]),
            (
                "unsigned_encodes_u64_max_as_ten_bytes",
                u64::MAX,
                &[0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x01],
            ),
        ];
        let mut failures = Vec::new();
        for (label, value, want) in cases {
            let mut buf = Vec::new();
            encode_unsigned(value, &mut buf);
            if buf != want {
                failures.push(format!("{label}: got {buf:02X?}, want {want:02X?}"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn decode_unsigned_roundtrips_a_range_of_values() {
        for value in [0u64, 1, 127, 128, 16_383, 16_384, u32::MAX as u64, u64::MAX] {
            let mut buf = Vec::new();
            encode_unsigned(value, &mut buf);
            let (decoded, consumed) = decode_unsigned(&buf).expect("decode");
            assert_eq!(decoded, value, "roundtrip failed for {value}");
            assert_eq!(consumed, buf.len(), "consumed mismatch for {value}");
        }
    }

    #[test]
    fn decode_unsigned_error_table() {
        // (label, input, predicate on the error)
        type Check = fn(&crate::WireError) -> bool;
        let cases: [(&str, &[u8], Check); 2] = [
            (
                // continuation bits but no terminator
                "decode_unsigned_reports_eof_when_continuation_unterminated",
                &[0x80, 0x80, 0x80],
                |e| matches!(e, crate::WireError::UnexpectedEof),
            ),
            (
                "decode_unsigned_reports_overflow_at_eleven_bytes",
                &[0xFF; 11],
                |e| matches!(e, crate::WireError::VarintOverflow),
            ),
        ];
        let mut failures = Vec::new();
        for (label, buf, is_expected) in cases {
            match decode_unsigned(buf) {
                Ok(v) => failures.push(format!("{label}: decoded {v:?}")),
                Err(e) if !is_expected(&e) => failures.push(format!("{label}: wrong error {e:?}")),
                Err(_) => {}
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn signed_encode_table() {
        // (label, value, expected bytes)
        let cases: [(&str, i64, &[u8]); 4] = [
            ("signed_encodes_zero_as_single_zero_byte", 0, &[0x00]),
            // -1 fits in one byte: low 7 bits all set, sign-extend matches.
            ("signed_encodes_minus_one_as_single_seven_f", -1, &[0x7F]),
            // 64 has bit 6 set, would look negative without a continuation byte.
            (
                "signed_encodes_sixty_four_with_continuation",
                64,
                &[0xC0, 0x00],
            ),
            // -64 = 0b1000000 truncated to 7 bits = 0x40, sign-extends to -1.
            (
                "signed_encodes_minus_sixty_four_as_single_byte",
                -64,
                &[0x40],
            ),
        ];
        let mut failures = Vec::new();
        for (label, value, want) in cases {
            let mut buf = Vec::new();
            encode_signed(value, &mut buf);
            if buf != want {
                failures.push(format!("{label}: got {buf:02X?}, want {want:02X?}"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn signed_roundtrips_across_boundaries() {
        for value in [
            0i64,
            1,
            -1,
            63,
            64,
            -64,
            -65,
            i32::MAX as i64,
            i32::MIN as i64,
            i64::MAX,
            i64::MIN,
        ] {
            let mut buf = Vec::new();
            encode_signed(value, &mut buf);
            let (decoded, consumed) = decode_signed(&buf).expect("decode");
            assert_eq!(decoded, value, "roundtrip failed for {value}");
            assert_eq!(consumed, buf.len(), "consumed mismatch for {value}");
        }
    }
}
