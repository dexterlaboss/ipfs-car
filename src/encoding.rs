use anyhow::Result;
use cid::multihash::{Code, MultihashDigest};
use cid::Cid;
use serde::{Serialize, Deserialize};
use serde_cbor::{to_vec, from_slice};

use crate::{RowKey, RowData};

#[derive(Serialize, Deserialize)]
struct EncodedRow {
    key: RowKey,
    // Encode as a CBOR byte string, not an array of integers (~1.9x
    // larger on disk). Decoding still accepts both encodings.
    #[serde(with = "serde_bytes")]
    data: RowData,
}

/// Encodes `(RowKey, RowData)` into CBOR and returns `(Cid, Bytes)`.
pub fn encode_row(key: &RowKey, data: &RowData) -> Result<(Cid, Vec<u8>)> {
    let to_encode = EncodedRow {
        key: key.clone(),
        data: data.clone(),
    };
    let cbor_data = to_vec(&to_encode)?;
    let hash = Code::Sha2_256.digest(&cbor_data);
    let cid = Cid::new_v1(0x71, hash); // 0x71 = dag-cbor
    Ok((cid, cbor_data))
}

/// Decodes bytes (CBOR) into `(RowKey, RowData)`.
pub fn decode_row(bytes: &[u8]) -> Result<(RowKey, RowData)> {
    let decoded: EncodedRow = from_slice(bytes)?;
    Ok((decoded.key, decoded.data))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The pre-fix row layout: `data` without `serde_bytes` serializes as
    /// a CBOR array of integers.
    #[derive(Serialize)]
    struct LegacyEncodedRow {
        key: RowKey,
        data: RowData,
    }

    fn sample() -> (RowKey, RowData) {
        let key = "00000000075bcd15".to_string();
        let data = (0..=255u8).cycle().take(4096).collect();
        (key, data)
    }

    #[test]
    fn encodes_data_as_byte_string() {
        let (key, data) = sample();
        let (_cid, bytes) = encode_row(&key, &data).unwrap();
        // Byte string = payload verbatim plus a small fixed envelope; the
        // integer-array encoding would be ~1.9x the payload size.
        assert!(
            bytes.len() < data.len() + 64,
            "encoded size {} suggests integer-array encoding",
            bytes.len()
        );
        let (k, d) = decode_row(&bytes).unwrap();
        assert_eq!(k, key);
        assert_eq!(d, data);
    }

    #[test]
    fn decodes_legacy_integer_array_rows() {
        let (key, data) = sample();
        let legacy = to_vec(&LegacyEncodedRow {
            key: key.clone(),
            data: data.clone(),
        })
        .unwrap();
        assert!(legacy.len() > data.len() * 3 / 2, "expected inflated legacy form");
        let (k, d) = decode_row(&legacy).unwrap();
        assert_eq!(k, key);
        assert_eq!(d, data);
    }
}
