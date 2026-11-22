use super::{Consolidator, Limits, OrderedTerm};
use anyhow::{Context as _, Result};
use num_bigint::BigInt;

fn limits(entries: usize) -> Limits {
    Limits { resident_entries: entries, ..Limits::default() }
}
#[test]
fn spill_boundaries_never_finalize_intermediate_weights() -> Result<()> {
    for size in [1, 2, 7, 4096] {
        let mut weights = Consolidator::new(limits(size))?;
        for n in 0..20 {
            weights.add((n, 0), BigInt::from(i64::MAX) * 2)?;
        }
        for n in (0..20).rev() {
            weights.add((n, 0), -BigInt::from(i64::MAX))?;
        }
        let batch = weights.finish_batch()?;
        assert_eq!(batch.iter().count(), 20);
        assert!(batch.iter().all(|(_, weight)| *weight == i64::MAX));
    }
    let mut overflow = Consolidator::new(limits(1))?;
    overflow.add((0, 0), BigInt::from(i64::MAX) + 1)?;
    assert!(overflow.finish_batch().is_err());
    Ok(())
}
#[test]
fn cancellation_and_resource_failures_are_explicit() -> Result<()> {
    let mut weights = Consolidator::new(limits(1))?;
    weights.add((0, 0), 3)?;
    weights.add((1, 0), 2)?;
    weights.add((0, 0), -3)?;
    weights.add((1, 0), -2)?;
    assert_eq!(weights.finish_batch()?.iter().count(), 0);
    let mut contributions = Consolidator::new(Limits { contributions: 1, ..limits(1) })?;
    contributions.add((0, 0), 1)?;
    assert!(contributions.add((0, 0), 1).is_err());
    assert!(contributions.finish_batch().is_err());
    let mut runs = Consolidator::new(Limits { spill_runs: 1, ..limits(1) })?;
    runs.add((0, 0), 1)?;
    runs.add((1, 0), 1)?;
    assert!(runs.add((2, 0), 1).is_err());
    let mut outputs = Consolidator::new(Limits { output_entries: 1, ..limits(1) })?;
    outputs.add((0, 0), 1)?;
    outputs.add((1, 0), 1)?;
    assert!(outputs.finish_batch().is_err());
    let mut disk = Consolidator::new(Limits { scratch_bytes: 1, ..limits(1) })?;
    disk.add((0, 0), 1)?;
    assert!(disk.add((1, 0), 1).is_err());
    assert!(disk.finish_batch().is_err());
    let mut record = Consolidator::new(Limits { record_bytes: 32, ..limits(1) })?;
    assert!(record.add((0, "x".repeat(64)), 1).is_err());
    assert!(Consolidator::<(i64, i64)>::new(Limits { resident_entries: 0, ..limits(1) }).is_err());
    Ok(())
}
#[test]
fn malformed_scratch_fails_closed() -> Result<()> {
    use std::io::Cursor;
    let bytes = encode(&(1, 2), &BigInt::from(3), 100)?;
    let mut record = Vec::new();
    super::record::write(&mut record, &bytes, 0, 1024)?;
    assert_eq!(
        super::record::read::<(i64, i64)>(&mut Cursor::new(&record), 100, &mut Vec::new())?,
        Some(((1, 2), BigInt::from(3)))
    );
    record[36] ^= 1;
    assert!(
        super::record::read::<(i64, i64)>(&mut Cursor::new(&record), 100, &mut Vec::new()).is_err()
    );
    assert!(
        super::record::read::<(i64, i64)>(&mut Cursor::new(&record[..8]), 100, &mut Vec::new())
            .is_err()
    );
    assert!(
        super::record::read::<(i64, i64)>(&mut Cursor::new(&record), 1, &mut Vec::new()).is_err()
    );
    Ok(())
}

#[test]
fn byte_spills_and_output_byte_budget_are_enforced() -> Result<()> {
    let limits = Limits { resident_bytes: 64, record_bytes: 64, ..limits(4096) };
    let mut weights = Consolidator::new(limits)?;
    for key in 0..20 {
        weights.add((key, "x".repeat(20)), 1)?;
        assert!(weights.bytes <= limits.resident_bytes);
        assert!(weights.entries.len() <= limits.resident_entries);
    }
    assert!(!weights.runs.is_empty());
    assert_eq!(weights.finish_batch()?.iter().count(), 20);
    let mut outputs = Consolidator::new(Limits { output_bytes: 1, ..limits })?;
    outputs.add((0, 0), 1)?;
    assert!(outputs.finish_batch().is_err());
    let mut enormous = Consolidator::new(Limits { record_bytes: 10, ..limits })?;
    assert!(enormous.add((0, 0), BigInt::from(1) << 100).is_err());
    Ok(())
}

#[test]
fn resident_finalization_needs_no_scratch_bytes_and_keeps_final_limits() -> Result<()> {
    let small = Limits { scratch_bytes: 1, ..Limits::default() };
    let mut weights = Consolidator::new(small)?;
    weights.add((0, 0), BigInt::from(i64::MAX) * 2)?;
    weights.add((0, 0), -BigInt::from(i64::MAX))?;
    weights.add((1, 0), 3)?;
    weights.add((1, 0), -3)?;
    assert_eq!(weights.finish_batch()?, crate::engine::Batch::from_updates([((0, 0), i64::MAX)])?);
    let mut overflow = Consolidator::new(small)?;
    overflow.add((0, 0), BigInt::from(i64::MAX) + 1)?;
    assert!(overflow.finish_batch().is_err());
    let mut limited = Consolidator::new(Limits { output_entries: 1, ..small })?;
    limited.add((0, 0), 1)?;
    limited.add((1, 0), 1)?;
    assert!(limited.finish_batch().is_err());
    Ok(())
}

#[test]
fn weighted_sizes_match_wire_encoding_at_exact_boundaries() -> Result<()> {
    let tuple = ("quoted\"\\\nλ", [None, Some("value")]);
    for weight in [
        BigInt::from(i64::MIN),
        BigInt::from(i64::MAX),
        BigInt::from(0),
        BigInt::from(1) << 256_usize,
        -(BigInt::from(1) << 256_usize),
    ] {
        let expected = encode(&tuple, &weight, 4096)?.len();
        assert_eq!(super::record::size(&tuple, &weight, expected)?, expected);
        assert!(super::record::size(&tuple, &weight, expected - 1).is_err());
        assert!(encode(&tuple, &weight, expected - 1).is_err());
    }
    assert!(super::record::weighted_size(usize::MAX, &BigInt::from(1), usize::MAX).is_err());
    Ok(())
}

#[test]
fn canonical_handoff_rejects_invalid_order_and_zero_weights() -> Result<()> {
    use crate::engine::Batch;
    assert!(Batch::from_canonical(vec![((1, 1), 0)]).is_err());
    assert!(Batch::from_canonical(vec![((1, 1), 1), ((1, 1), -1)]).is_err());
    assert!(Batch::from_canonical(vec![((2, 1), 1), ((1, 1), 1)]).is_err());
    assert_eq!(
        Batch::from_canonical(vec![((1, 1), -1), ((2, 1), 1)])?,
        Batch::from_updates([((2, 1), 1), ((1, 1), -1)])?
    );
    Ok(())
}

#[test]
fn resident_handoff_reuses_tuple_sizes_without_reserializing_rows() -> Result<()> {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static CALLS: AtomicUsize = AtomicUsize::new(0);
    #[derive(Clone, PartialEq, Eq, PartialOrd, Ord, std::hash::Hash, serde::Deserialize)]
    struct Counted(String);
    impl serde::Serialize for Counted {
        fn serialize<S: serde::Serializer>(
            &self,
            serializer: S,
        ) -> std::result::Result<S::Ok, S::Error> {
            CALLS.fetch_add(1, Ordering::Relaxed);
            serializer.serialize_str(&self.0)
        }
    }
    let mut weights = Consolidator::new(Limits::default())?;
    for key in ["quoted\"λ", "second"] {
        weights.add((Counted(key.into()), ()), i64::MAX)?;
        weights.add((Counted(key.into()), ()), -1)?;
    }
    assert_eq!(CALLS.load(Ordering::Relaxed), 2);
    let batch = weights.finish_batch()?;
    Limits::default().check_batch(&batch)?;
    assert_eq!(CALLS.load(Ordering::Relaxed), 2);
    let size = batch.encoded_size(4096, u64::MAX)?;
    let expected = batch
        .iter()
        .map(|row| serde_json::to_vec(&row))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    assert_eq!(
        size.bytes,
        expected
            .iter()
            .map(|row| u64::try_from(row.len()))
            .collect::<std::result::Result<Vec<_>, _>>()?
            .into_iter()
            .sum::<u64>()
    );
    assert_eq!(size.largest, expected.iter().map(Vec::len).max().unwrap_or(0));
    assert!(batch.encoded_size(size.largest - 1, u64::MAX).is_err());
    assert!(batch.encoded_size(4096, size.bytes - 1).is_err());
    Ok(())
}

#[test]
fn canonical_sizes_match_after_cross_run_cancellation() -> Result<()> {
    for entries in [1, 3, 4096] {
        let mut weights = Consolidator::new(limits(entries))?;
        for key in 0..12 {
            weights.add((key, format!("\\\"λ{key}")), BigInt::from(i64::MAX) * 2)?;
        }
        for key in (0..12).rev() {
            weights.add((key, format!("\\\"λ{key}")), -BigInt::from(i64::MAX))?;
        }
        let batch = weights.finish_batch()?;
        let size = batch.encoded_size(4096, u64::MAX)?;
        assert_eq!(size.entries, 12);
        let expected = batch
            .iter()
            .map(|row| Ok(u64::try_from(serde_json::to_vec(&row)?.len())?))
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .sum::<u64>();
        assert_eq!(size.bytes, expected);
        assert!(batch.iter().all(|(_, weight)| *weight == i64::MAX));
    }
    Ok(())
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
struct Representative {
    id: u64,
    payload: String,
}
impl PartialEq for Representative {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}
impl Eq for Representative {}
impl std::hash::Hash for Representative {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.id.hash(state);
    }
}
impl PartialOrd for Representative {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Representative {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.id.cmp(&other.id)
    }
}
#[test]
fn occupied_spill_rechecks_the_new_representative_size() -> Result<()> {
    let a = Representative { id: 0, payload: "a".into() };
    let b = Representative { id: 1, payload: "b".into() };
    let bound = encode(&(a.clone(), ()), &BigInt::from(9), 4096)?.len()
        + encode(&(b.clone(), ()), &BigInt::from(9), 4096)?.len();
    let mut weights = Consolidator::new(Limits {
        resident_bytes: bound,
        record_bytes: bound,
        ..Limits::default()
    })?;
    weights.add((a, ()), 9)?;
    weights.add((b, ()), 9)?;
    assert_eq!(weights.bytes, bound);
    assert!(
        weights.add((Representative { id: 0, payload: "large".repeat(bound) }, ()), 1).is_err()
    );
    assert!(weights.bytes <= bound);
    assert!(weights.finish_batch().is_err());
    Ok(())
}

#[test]
fn intermediate_spill_truncation_fails_before_finalization() -> Result<()> {
    use std::{fs::File, io::Read as _};
    for fanin in [2, 128] {
        for seal in [false, true] {
            let mut builder = Consolidator::new(Limits { spill_runs: fanin, ..limits(1) })?;
            for key in 0..20 {
                builder.add((key, key), 1)?;
            }
            let directory = builder
                .scratch
                .as_ref()
                .context("fixture did not spill")?
                .directory
                .path()
                .to_path_buf();
            let run = builder.runs.first().context("fixture did not spill")?;
            let mut length = [0; 4];
            File::open(&run.path)?.read_exact(&mut length)?;
            let first = 36 + u64::from(u32::from_le_bytes(length));
            let boundary = if first < run.bytes { first } else { 0 };
            std::fs::OpenOptions::new().write(true).open(&run.path)?.set_len(boundary)?;
            if seal {
                assert!(builder.seal().is_err());
            } else {
                assert!(builder.finish_batch().is_err());
            }
            assert!(directory.exists());
            std::fs::remove_dir_all(directory)?;
        }
    }
    Ok(())
}

#[test]
fn abandoned_consolidators_remove_scratch_but_failed_ones_keep_it() -> Result<()> {
    let mut abandoned = Consolidator::new(limits(1))?;
    for key in 0..20 {
        abandoned.add((key, key), 1)?;
    }
    let path =
        abandoned.scratch.as_ref().context("fixture did not spill")?.directory.path().to_path_buf();
    assert!(!abandoned.runs.is_empty());
    drop(abandoned);
    assert!(!path.exists());
    let mut failed = Consolidator::new(Limits { scratch_bytes: 1, ..limits(1) })?;
    assert!((0..20).try_for_each(|key| failed.add((key, key), 1)).is_err());
    let path =
        failed.scratch.as_ref().context("fixture did not spill")?.directory.path().to_path_buf();
    drop(failed);
    assert!(path.exists());
    std::fs::remove_dir_all(path)?;
    Ok(())
}

#[test]
fn decimal_weight_sizes_are_exact_at_powers_and_fixed_width_boundaries() -> Result<()> {
    let mut weights = vec![
        BigInt::from(0),
        BigInt::from(i128::MIN),
        BigInt::from(i128::MAX),
        BigInt::from(i128::MIN) - 1,
        BigInt::from(i128::MAX) + 1,
    ];
    let mut power = BigInt::from(1);
    for _ in 0..=40 {
        for delta in [-1, 0, 1] {
            let weight: BigInt = &power + delta;
            weights.push(weight.clone());
            weights.push(-weight);
        }
        power *= 10;
    }
    for weight in weights {
        let expected = encode(&(1, 2), &weight, 4096)?.len();
        assert_eq!(super::record::weighted_size(5, &weight, expected)?, expected);
        assert!(super::record::weighted_size(5, &weight, expected - 1).is_err());
    }
    Ok(())
}

fn encode(tuple: &impl serde::Serialize, weight: &BigInt, limit: usize) -> Result<Vec<u8>> {
    let mut buffer = Vec::new();
    super::record::encode(tuple, weight, limit, &mut buffer)?;
    Ok(buffer)
}

#[test]
fn scratch_codecs_reuse_capacity_and_clear_prior_record_bytes() -> Result<()> {
    use std::io::Cursor;
    let mut encoded = Vec::new();
    let mut decoded = Vec::new();
    let mut wire = Vec::new();
    let mut written = 0;
    let mut encode_capacity = 0;
    let mut decode_capacity = 0;
    for length in [128, 1, 64, 0] {
        let tuple = (length, "x".repeat(length));
        let weight = BigInt::from(3);
        super::record::encode(&tuple, &weight, 4096, &mut encoded)?;
        if encode_capacity == 0 {
            encode_capacity = encoded.capacity();
        }
        assert_eq!(encoded.capacity(), encode_capacity);
        assert_eq!(encoded, serde_json::to_vec(&(&tuple, "3"))?);
        written = super::record::write(&mut wire, &encoded, written, 4096)?;
        let mut reader = Cursor::new(&wire);
        reader.set_position(written - u64::try_from(encoded.len())? - 36);
        let read = super::record::read_complete::<(usize, String)>(
            &mut reader,
            4096,
            written,
            &mut decoded,
        )?;
        assert_eq!(read, Some((tuple, weight)));
        if decode_capacity == 0 {
            decode_capacity = decoded.capacity();
        }
        assert_eq!(decoded.capacity(), decode_capacity);
        assert!(
            super::record::read_complete::<(usize, String)>(
                &mut reader,
                4096,
                written,
                &mut decoded,
            )?
            .is_none()
        );
        assert!(decoded.is_empty());
    }
    assert!(super::record::encode(&(1, "too large"), &BigInt::from(1), 1, &mut encoded).is_err());
    super::record::encode(&(0, ""), &BigInt::from(0), 4096, &mut encoded)?;
    assert_eq!(encoded, serde_json::to_vec(&((0, ""), "0"))?);
    Ok(())
}

#[test]
fn resident_evaluations_do_not_create_scratch_even_on_failure() -> Result<()> {
    let mut resident = Consolidator::new(Limits::default())?;
    assert!(resident.scratch.is_none());
    resident.add((1, 2), 3)?;
    assert!(resident.scratch.is_none());
    assert_eq!(resident.finish_batch()?, crate::engine::Batch::from_updates([((1, 2), 3)])?);
    let mut invalid = Consolidator::new(Limits { contributions: 1, ..Limits::default() })?;
    invalid.add((1, 2), 3)?;
    let error = invalid.add((1, 2), 4).err().context("fixture did not fail")?;
    assert!(invalid.scratch.is_none());
    assert!(error.to_string().contains("before creating scratch"));
    assert!(invalid.finish_batch().is_err());
    Ok(())
}

#[test]
fn decimal_scratch_weights_preserve_exact_wire_and_json_escapes() -> Result<()> {
    for weight in [
        BigInt::from(0),
        BigInt::from(i128::MIN),
        BigInt::from(i128::MAX),
        BigInt::from(i128::MIN) - 1,
        BigInt::from(i128::MAX) + 1,
    ] {
        let wire = encode(&"tuple", &weight, 4096)?;
        assert_eq!(wire, serde_json::to_vec(&("tuple", weight.to_string()))?);
        let mut framed = Vec::new();
        super::record::write(&mut framed, &wire, 0, 8192)?;
        let decoded = super::record::read::<String>(
            &mut std::io::Cursor::new(framed),
            4096,
            &mut Vec::new(),
        )?;
        assert_eq!(decoded, Some((String::from("tuple"), weight)));
    }
    for (wire, expected) in [
        (r#"["tuple","\u002d\u0031"]"#, Some(-1)),
        (r#"["tuple","+1"]"#, Some(1)),
        (r#"["tuple","-0"]"#, Some(0)),
        (r#"["tuple","+0"]"#, Some(0)),
        (r#"["tuple","1_000"]"#, Some(1000)),
        (r#"["tuple","-+1"]"#, None),
        (r#"["tuple","invalid"]"#, None),
        (r#"["tuple",1]"#, None),
    ] {
        let mut framed = Vec::new();
        super::record::write(&mut framed, wire.as_bytes(), 0, 8192)?;
        let decoded =
            super::record::read::<String>(&mut std::io::Cursor::new(framed), 4096, &mut Vec::new());
        if let Some(weight) = expected {
            assert_eq!(decoded?, Some((String::from("tuple"), BigInt::from(weight))));
        } else {
            assert!(decoded.is_err());
        }
    }
    Ok(())
}

#[test]
fn scratch_merge_rejects_duplicate_and_descending_run_identities() -> Result<()> {
    for tuples in [["a", "a"], ["b", "a"]] {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("invalid-run");
        let mut writer = std::fs::File::create_new(&path)?;
        let mut bytes = 0;
        for tuple in tuples {
            let encoded = encode(&tuple, &BigInt::from(1), 4096)?;
            bytes = super::record::write(&mut writer, &encoded, bytes, 8192)?;
        }
        drop(writer);
        let mut merge =
            super::merge::Merge::<String>::open(&[super::record::Run { path, bytes }], 4096)?;
        let error = merge.next().err().context("accepted noncanonical run")?;
        assert!(error.to_string().contains("noncanonical scratch run"));
    }
    Ok(())
}

#[test]
fn ordered_join_terms_share_exact_resident_identity_and_limits() -> Result<()> {
    for entries in [1, 2, 8] {
        let mut output = Consolidator::new(limits(entries))?;
        let large = BigInt::from(i64::MAX) * 3;
        output.add((0, 0), &large + 1)?;
        output.add((0, 2), 2)?;
        output.add_ordered((0, 0), -&large * 2, OrderedTerm::Prior)?;
        output.add_ordered((0, 1), 3.into(), OrderedTerm::Prior)?;
        output.add_ordered((0, 0), large, OrderedTerm::Cross)?;
        output.add_ordered((0, 1), (-3).into(), OrderedTerm::Cross)?;
        let batch = output.finish_batch()?;
        assert_eq!(batch, crate::engine::Batch::from_updates([((0, 0), 1), ((0, 2), 2)])?);
    }
    let size = super::record::size(&(0, 0), &BigInt::from(9), 4096)?;
    let mut output = Consolidator::new(Limits { record_bytes: size, ..limits(8) })?;
    output.add_ordered((0, 0), 9.into(), OrderedTerm::Prior)?;
    let failure = output
        .add_ordered((0, 0), 1.into(), OrderedTerm::Cross)
        .err()
        .context("summed resident coefficient must fit")?;
    assert!(failure.is::<super::CapacityExceeded>());
    Ok(())
}
