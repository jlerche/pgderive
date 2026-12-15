use super::{BatchData, Entry};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub(super) const MAX_BLOCK_ROWS: usize = 65_536;
pub(super) const TARGET_OBJECT_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Pack {
    // Required field rename makes the global data-location codec a hard cutover.
    #[serde(rename = "file")]
    pub(super) path: String,
    pub(super) bytes: u64,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Block<T> {
    pub(super) pack: usize,
    pub(super) offset: u64,
    pub(super) first: T,
    pub(super) last: T,
    pub(super) length: u64,
    pub(super) rows: usize,
    pub(super) max_weight: u64,
    pub(super) hash: String,
}
pub(super) fn header_bytes(schema: &str) -> Result<usize> {
    // Covers fixed root/address framing; tuple fences are charged separately.
    super::bounded::encoded_len(&super::index::Root::<()> {
        schema: schema.into(),
        pack: None,
        node: None,
        inline: None,
    })
    .map(|bytes| bytes + 512)
}
pub(super) fn pack_bytes() -> Result<usize> {
    // Reserve the largest descriptor's decimal byte count before its digest is known.
    let digest = "0".repeat(64);
    super::bounded::encoded_len(&Pack {
        path: format!("pgderive/pack/{digest}"),
        bytes: u64::try_from(super::compression::STORED_LIMIT)?,
    })
}
pub(super) fn hash(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
/// Compare a canonical lowercase digest without allocating its hexadecimal text.
pub(super) fn hash_matches(bytes: &[u8], expected: &str) -> bool {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    expected.len() == 64
        && Sha256::digest(bytes)
            .iter()
            .flat_map(|byte| [HEX[usize::from(byte >> 4)], HEX[usize::from(byte & 15)]])
            .eq(expected.bytes())
}
pub(super) fn valid_hash(hash: &str) -> bool {
    hash.len() == 64
        && hash.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}
// Raw ASCII RS is illegal both inside JSON strings and between tokens.
// A literal separator in a user value is always escaped by the encoder.
pub(super) const RECORD: u8 = 0x1e;

pub(super) fn record_offsets(decoded: &[u8], count: usize) -> Result<Vec<usize>> {
    ensure!(
        (1..=MAX_BLOCK_ROWS).contains(&count)
            && decoded.first() == Some(&RECORD)
            && decoded.last() == Some(&b'\n'),
        "invalid row framing"
    );
    let mut offsets = Vec::with_capacity(count + 1);
    offsets.extend(memchr::memchr_iter(RECORD, decoded).take(count + 1));
    ensure!(offsets.len() == count, "immutable record count changed");
    offsets.push(decoded.len() - 1);
    ensure!(offsets.windows(2).all(|pair| pair[0] + 1 < pair[1]), "empty immutable record");
    Ok(offsets)
}

pub(super) fn validate<K: BatchData, V: BatchData>(rows: &[Entry<K, V>]) -> Result<()> {
    ensure!(rows.iter().all(|(_, weight)| *weight != 0), "zero weight in immutable batch");
    ensure!(
        rows.windows(2).all(|pair| pair[0].0 < pair[1].0),
        "noncanonical immutable batch order"
    );
    Ok(())
}
impl<T> Block<T> {
    pub(super) fn range(&self) -> Result<std::ops::Range<u64>> {
        Ok(self.offset..self.offset.checked_add(self.length).context("block range overflow")?)
    }

    pub(super) fn validate_address(&self) -> Result<()> {
        ensure!(
            self.rows > 0
                && self.rows <= MAX_BLOCK_ROWS
                && self.length > 0
                && self.length <= u64::try_from(super::compression::STORED_LIMIT)?,
            "invalid immutable block size"
        );
        ensure!(
            self.max_weight > 0 && self.max_weight <= i64::MIN.unsigned_abs(),
            "invalid immutable weight bound"
        );
        ensure!(valid_hash(&self.hash), "invalid immutable block checksum");
        Ok(())
    }
}
pub(super) fn row_count<T>(blocks: &[Block<T>]) -> Result<usize> {
    blocks.iter().try_fold(0_usize, |total, block| {
        total.checked_add(block.rows).context("object row count overflow")
    })
}
type EncodedBlock<T> = (Block<T>, Vec<u8>);
pub(super) fn encode_block<T: Clone>(rows: &[(T, i64)], decoded: &[u8]) -> Result<EncodedBlock<T>> {
    let encoded = super::compression::compress(decoded)?;
    let block = Block {
        pack: 0,
        offset: 0,
        first: rows.first().context("empty immutable block")?.0.clone(),
        last: rows.last().context("empty immutable block")?.0.clone(),
        length: u64::try_from(encoded.len())?,
        rows: rows.len(),
        max_weight: rows.iter().map(|(_, weight)| weight.unsigned_abs()).max().unwrap_or(0),
        hash: hash(&encoded),
    };
    Ok((block, encoded))
}

impl Pack {
    pub(super) const fn dense(&self, live: u64) -> bool {
        live >= self.bytes.div_ceil(2)
    }

    pub(super) fn digest(&self) -> &str {
        self.path.rsplit_once('/').map_or("", |(_, digest)| digest)
    }

    pub(super) fn validate(&self) -> Result<()> {
        ensure!(
            self.bytes > 0
                && self.bytes <= u64::try_from(super::compression::STORED_LIMIT)?
                && valid_hash(self.digest())
                && valid_pack_path(&self.path, self.digest()),
            "invalid immutable pack address/size"
        );
        Ok(())
    }
}

fn valid_pack_path(path: &str, hash: &str) -> bool {
    let Some(prefix) = path.strip_suffix(hash).and_then(|path| path.strip_suffix("pgderive/pack/"))
    else {
        return false;
    };
    prefix.is_empty() || prefix.strip_suffix('/').is_some_and(super::object::valid_namespace)
}

#[cfg(test)]
mod location_tests {
    use super::*;

    #[test]
    fn old_relative_path_descriptor_is_rejected_instead_of_reinterpreted() -> Result<()> {
        let digest = "a".repeat(64);
        let legacy = serde_json::json!({
            "path": format!("pgderive/pack/{digest}"), "bytes": 1, "hash": digest,
        });
        assert!(serde_json::from_value::<Pack>(legacy).is_err());
        let current = Pack { path: format!("pgderive/pack/{digest}"), bytes: 1 };
        let encoded = serde_json::to_value(&current)?;
        assert!(encoded.get("file").is_some());
        assert!(encoded.get("path").is_none());
        assert!(encoded.get("hash").is_none());
        let mut duplicate = encoded;
        duplicate["hash"] = serde_json::json!(digest);
        assert!(serde_json::from_value::<Pack>(duplicate).is_err());
        Ok(())
    }

    #[test]
    fn pack_locations_require_canonical_hashes_and_valid_upload_namespaces() -> Result<()> {
        let digest = "a".repeat(64);
        let relative = format!("pgderive/pack/{digest}");
        for path in [&relative, &format!("pgderive/upload-v1/good-1/{relative}")] {
            Pack { path: path.clone(), bytes: 1 }.validate()?;
        }
        for path in [
            format!("other/{relative}"),
            format!("/{relative}"),
            format!("pgderive/upload-v1/good-1{relative}"),
            format!("pgderive/upload-v1//{relative}"),
            format!("pgderive/upload-v1/../{relative}"),
            format!("pgderive/upload-v1/bad/nested/{relative}"),
            format!("pgderive/upload-v1/good-1/{relative}/extra"),
            format!("pgderive/upload-v1/good-1/pgderive/pack/{}", "B".repeat(64)),
        ] {
            assert!(Pack { path, bytes: 1 }.validate().is_err());
        }
        Ok(())
    }
}

#[cfg(test)]
mod digest_tests {
    use super::{hash, hash_matches};

    #[test]
    fn digest_comparison_requires_exact_canonical_lowercase_hex() {
        for bytes in [b"".as_slice(), b"payload", &[0, 255, 32]] {
            let expected = hash(bytes);
            assert!(hash_matches(bytes, &expected));
            assert!(!hash_matches(b"different", &expected));
            assert!(!hash_matches(bytes, &expected.to_uppercase()));
            assert!(!hash_matches(bytes, &expected[..63]));
            assert!(!hash_matches(bytes, &format!("{expected}0")));
            assert!(!hash_matches(bytes, &"z".repeat(64)));
        }
    }
}
