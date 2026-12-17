use super::{bounded, streaming::TARGET_BLOCK_BYTES};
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

// Keep the shorter dimension contiguous. Tall blocks group differences
// within each row, wide blocks group them by byte position across rows.
const fn delta_index(row: usize, column: usize, rows: usize, width: usize) -> usize {
    if width < rows { row * width + column } else { column * (rows - 1) + row }
}

// Difference equal-width rows when most corresponding bytes match.
pub(super) fn predict(data: &mut [u8], rows: usize) -> Result<()> {
    ensure!(
        (1..=super::format::MAX_BLOCK_ROWS).contains(&rows) && data.len() > rows,
        "invalid predictor input"
    );
    let width = (data.len() - 1) / rows;
    let aligned = rows > 1
        && width > 1
        && data.len() <= TARGET_BLOCK_BYTES
        && (data.len() - 1).is_multiple_of(rows)
        && memchr::memchr_iter(super::format::RECORD, data).eq((0..rows).map(|i| i * width))
        && data.iter().zip(&data[width..data.len() - 1]).filter(|(a, b)| a == b).count()
            > (data.len() - 1 - width) / 2;
    if aligned {
        let mut deltas = vec![0; (rows - 1) * width];
        for (row, pair) in data.windows(2 * width).step_by(width).enumerate() {
            let (prior, next) = pair.split_at(width);
            for (i, (&byte, &base)) in next.iter().zip(prior).enumerate() {
                deltas[delta_index(row, i, rows, width)] = byte.wrapping_sub(base);
            }
        }
        data[width..width * rows].copy_from_slice(&deltas);
    }
    Ok(())
}

pub(super) fn decode_rows(bytes: &[u8], rows: usize) -> Result<Vec<u8>> {
    let mut data = decode(bytes)?;
    ensure!(
        (1..=super::format::MAX_BLOCK_ROWS).contains(&rows)
            && data.len() > rows
            && data[0] == super::format::RECORD,
        "invalid row framing"
    );
    // JSON cannot contain a raw NUL. The first zero is the difference
    // between the first two separators, so it also identifies the stride.
    let Some(width) = memchr::memchr(0, &data) else { return Ok(data) };
    ensure!(
        rows > 1
            && width > 1
            && data.len() <= TARGET_BLOCK_BYTES
            && (data.len() - 1).is_multiple_of(rows)
            && (data.len() - 1) / rows == width,
        "invalid row deltas"
    );
    let deltas = data[width..width * rows].to_vec();
    for row in 0..rows - 1 {
        ensure!(deltas[delta_index(row, 0, rows, width)] == 0, "invalid row separator");
        for i in 0..width {
            let base = data[row * width + i];
            data[(row + 1) * width + i] =
                base.wrapping_add(deltas[delta_index(row, i, rows, width)]);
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
        for (input, rows, predicted) in [
            (b"\x1e[19]\x1e[10]\x1e[11]\n".as_slice(), 3, true),
            (b"\x1e[1]\x1e[3]\x1e[2]\x1e[9]\x1e[0]\n", 5, true),
            (b"\x1e[1]\x1e[100]\n", 2, false),
            (b"\x1e[12345]\x1e[67890]\n", 2, false),
            (b"\x1e[1]\n", 1, false),
        ] {
            let mut data = input.to_vec();
            super::predict(&mut data, rows)?;
            assert_eq!(data.contains(&0), predicted);
            assert_eq!(super::decode_rows(&writer.compress(&data)?, rows)?, input);
        }
        let mut oversized = vec![0; super::TARGET_BLOCK_BYTES + 1];
        oversized[..super::TARGET_BLOCK_BYTES / 2].fill(super::super::format::RECORD);
        assert!(super::decode_rows(&writer.compress(&oversized)?, 2).is_err());
        for (data, count) in [
            (b"\x01[1]\n".as_slice(), 1),
            (b"", 0),
            (b"\x1e[1]\x00abc\n", 1),
            (b"\x1e[1]\x00ab\n", 2),
            (b"\x1e[1]\x00abc\x02abc\n", 3),
            (b"\x1e[1]\x00abc\n", 4),
            (b"\x1e[1]\n", usize::MAX),
        ] {
            assert!(super::decode_rows(&writer.compress(data)?, count).is_err());
        }
        Ok(())
    }
}
