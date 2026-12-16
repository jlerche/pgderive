use super::bounded;
use anyhow::{Context as _, Result, ensure};

pub(super) const STORED_LIMIT: usize = bounded::MAX_BYTES + 65_536;
pub(super) fn decode(bytes: &[u8]) -> Result<Vec<u8>> {
    ensure!(
        zstd::zstd_safe::find_frame_compressed_size(bytes)
            .map_err(|code| anyhow::anyhow!("invalid Zstd frame: {code}"))?
            == bytes.len(),
        "trailing data after compressed block"
    );
    let size = zstd::zstd_safe::get_frame_content_size(bytes)
        .map_err(|_| anyhow::anyhow!("invalid Zstd content size"))?
        .context("immutable Zstd frame has no decoded size")?;
    let size = usize::try_from(size)?;
    ensure!(size <= bounded::MAX_BYTES, "decoded block exceeds byte limit");
    let mut decoder = zstd::bulk::Decompressor::new()?;
    decoder.set_parameter(zstd::zstd_safe::DParameter::WindowLogMax(23))?;
    let output = decoder.decompress(bytes, size)?;
    ensure!(output.len() == size, "decoded block size mismatch");
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::{bounded, decode};
    use crate::engine::reader::packing::Payload;
    use anyhow::Result;
    #[test]
    fn bounded_frames_reject_plain_json() -> Result<()> {
        let data = vec![b'x'; 100_000];
        let encoded = Payload::new(None).compress(&data)?;
        assert!(encoded.len() < 1000);
        assert_eq!(decode(&encoded)?, data);
        assert!(decode(b"[]").is_err());
        assert!(decode(b"invalid").is_err());
        let unknown_size = zstd::stream::encode_all(data.as_slice(), 3)?;
        assert!(decode(&unknown_size).is_err());
        let mut trailing = encoded.to_vec();
        trailing.extend_from_slice(&encoded);
        assert!(decode(&trailing).is_err());
        assert!(decode(&zstd::bulk::compress(&vec![0; bounded::MAX_BYTES + 1], 6)?).is_err());
        Ok(())
    }
}
