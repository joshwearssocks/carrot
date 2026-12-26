const fn make_crc_table() -> [u16; 256] {
    let mut table = [0u16; 256];
    let mut index = 0;
    while index < 256 {
        let mut crc = (index as u16) << 8;
        let mut bit = 0;
        while bit < 8 {
            if crc & 0x8000 != 0 {
                crc = (crc << 1) ^ 0x1021;
            } else {
                crc <<= 1;
            }
            bit += 1;
        }
        table[index] = crc;
        index += 1;
    }
    table
}

static CRC_TABLE: [u16; 256] = make_crc_table();

/// CRC-16/CCITT-FALSE over a payload chunk.
pub fn crc16_ccitt_false(payload: &[u8]) -> u16 {
    let mut crc = 0xFFFFu16;
    for &byte in payload {
        let index = ((crc >> 8) as u8 ^ byte) as usize;
        crc = (crc << 8) ^ CRC_TABLE[index];
    }
    crc
}

#[cfg(test)]
mod tests {
    use super::crc16_ccitt_false;

    #[test]
    fn check_vector_and_empty_payload() {
        assert_eq!(crc16_ccitt_false(b"123456789"), 0x29B1);
        assert_eq!(crc16_ccitt_false(b""), 0xFFFF);
    }

    #[test]
    fn table_matches_bitwise_reference() {
        fn reference(payload: &[u8]) -> u16 {
            let mut crc = 0xFFFFu16;
            for &byte in payload {
                crc ^= (byte as u16) << 8;
                for _ in 0..8 {
                    if crc & 0x8000 != 0 {
                        crc = (crc << 1) ^ 0x1021;
                    } else {
                        crc <<= 1;
                    }
                }
            }
            crc
        }

        let mut payload = [0u8; 256];
        for (index, byte) in payload.iter_mut().enumerate() {
            *byte = index as u8;
        }
        assert_eq!(crc16_ccitt_false(&payload), reference(&payload));
    }
}
