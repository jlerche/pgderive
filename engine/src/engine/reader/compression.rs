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

// The mode replaces the first record separator. Only difference rows
// when a majority of corresponding bytes match across the block.
pub(super) fn predict(data: &mut [u8], rows: usize) -> Result<()> {
    ensure!(
        (1..=super::format::MAX_BLOCK_ROWS).contains(&rows) && data.len() > rows,
        "invalid predictor input"
    );
    let width = (data.len() - 1) / rows;
    let aligned = rows > 1
        && (data.len() - 1).is_multiple_of(rows)
        && memchr::memchr_iter(super::format::RECORD, data).eq((0..rows).map(|i| i * width))
        && data.iter().zip(&data[width..data.len() - 1]).filter(|(a, b)| a == b).count()
            > (data.len() - 1 - width) / 2;
    if aligned {
        // Subtract backwards so the preceding row is still intact.
        let mut records = data.chunks_exact_mut(width).rev();
        let mut row = records.next().context("missing last row")?;
        for prior in records {
            for (byte, base) in row.iter_mut().zip(prior.iter()) {
                *byte = byte.wrapping_sub(*base);
            }
            row = prior;
        }
    }
    data[0] = u8::from(aligned);
    Ok(())
}

pub(super) fn decode_rows(bytes: &[u8], rows: usize) -> Result<Vec<u8>> {
    let mut data = decode(bytes)?;
    ensure!(
        (1..=super::format::MAX_BLOCK_ROWS).contains(&rows) && data.len() > rows && data[0] <= 1,
        "invalid row predictor"
    );
    let aligned = data[0] == 1;
    data[0] = super::format::RECORD;
    if aligned {
        let width = (data.len() - 1) / rows;
        // Raw JSON cannot contain NUL. The first zero is the difference
        // between the first two separators, independently binding the stride.
        ensure!(
            rows > 1
                && width > 1
                && (data.len() - 1).is_multiple_of(rows)
                && memchr::memchr(0, &data) == Some(width),
            "invalid row width"
        );
        let mut records = data.chunks_exact_mut(width);
        let mut prior = records.next().context("missing first row")?;
        for row in records {
            ensure!(row[0] == 0, "invalid row delta");
            for (byte, base) in row.iter_mut().zip(prior.iter()) {
                *byte = byte.wrapping_add(*base);
            }
            prior = row;
        }
    }
    Ok(data)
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

    #[test]
    fn row_prediction_round_trips_and_rejects_malformed_frames() -> Result<()> {
        let writer = Payload::new(None);
        for (input, rows, mode) in [
            (b"\x1e[19]\x1e[10]\x1e[11]\n".as_slice(), 3, 1),
            (b"\x1e[1]\x1e[100]\n", 2, 0),
            (b"\x1e[12345]\x1e[67890]\n", 2, 0),
            (b"\x1e[1]\n", 1, 0),
        ] {
            let mut data = input.to_vec();
            super::predict(&mut data, rows)?;
            assert_eq!(data[0], mode);
            assert_eq!(super::decode_rows(&writer.compress(&data)?, rows)?, input);
        }
        for (data, count) in [
            (b"\x1e[1]\n".as_slice(), 1),
            (b"", 0),
            (b"\x01[1]\n", 1),
            (b"\x01[1]\x00ab\n", 2),
            (b"\x01[1]\x00abc\x02abc\n", 3),
            (b"\x01[1]\x00abc\n", 4),
            (b"\x00[1]\n", usize::MAX),
        ] {
            assert!(super::decode_rows(&writer.compress(data)?, count).is_err());
        }
        Ok(())
    }
}
