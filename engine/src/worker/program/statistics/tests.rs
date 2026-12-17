use super::{finalize, pack};
use crate::{
    compiler::{
        ColumnRef,
        partition::{Aggregate, Function, Mode, Partition},
    },
    engine::{Batch, dataflow::TimedBatch},
};
use anyhow::{Context, Result};

fn spec(function: Function, oid: u32) -> Partition {
    Partition {
        mode: Mode::Grouped { keys: vec![] },
        previous_windows: None,
        aggregates: vec![Aggregate {
            expression: None,
            function,
            argument: Some(ColumnRef {
                name: "price".into(),
                right: false,
                oid,
                nullable: true,
                collation: 0,
                modifier: None,
            }),
            filter: None,
            field: "result".into(),
            navigation: None,
            position: None,
            string_agg: None,
        }],
    }
}
fn evaluate(spec: &Partition, values: &[&str]) -> Result<Option<String>> {
    let row = pack(values.join(" "));
    let output = finalize(spec).evaluate(&TimedBatch {
        time: 1,
        batch: Batch::from_updates([((vec![].into(), row), 1)])?,
    })?;
    output
        .batch
        .iter()
        .next()
        .context("finalized output absent")?
        .0
        .1
        .get("result")
        .cloned()
        .context("result field absent")
}

#[test]
fn cold_vectors_reject_malformed_or_ambiguous_state() {
    for text in ["1 1", "1 1 0 0", "1  1 0", "1 1 -0", "01 1 0", "1 1 {}"] {
        assert!(super::scalar::decode_fields(&pack(text.into()), 3).is_err());
    }
    let mut extra = pack("1 1 0".into());
    extra.insert("unused".into(), None);
    assert!(super::scalar::decode_fields(&extra, 3).is_err());
}

#[test]
fn cold_numeric_scale_must_match_the_live_histogram() -> Result<()> {
    let mut sum = serde_json::to_value(crate::numeric::sum::Sum::measure("1")?)?;
    sum["scale"] = 1.into();
    sum["coefficient"] = serde_json::json!([1, [10]]);
    let text = serde_json::to_string(&serde_json::from_value::<crate::numeric::sum::Sum>(sum)?)?;
    assert!(evaluate(&spec(Function::Sum, 1700), &["1", "1", &text]).is_err());
    Ok(())
}

#[test]
fn integer_cannot_replace_a_numeric_group_scale() -> Result<()> {
    let mut spec = spec(Function::Sum, 1700);
    let key = spec.aggregates.remove(0).argument.context("missing group key")?;
    spec.mode = Mode::Grouped { keys: vec![key] };
    let spec = crate::compiler::partition::statistics::with_key_scales(spec);
    let input = TimedBatch {
        time: 1,
        batch: Batch::from_updates([(
            (vec![Some("1".to_owned())].into(), pack("1 1 1".into())),
            1,
        )])?,
    };
    let result = finalize(&spec).evaluate(&input);
    assert!(result.is_err_and(|e| e.to_string().contains("expected numeric key-scale")));
    Ok(())
}

#[test]
fn finalizer_preserves_null_bigint_sum_ratio_and_width_error_domains() -> Result<()> {
    for function in [Function::Sum, Function::Average] {
        assert_eq!(evaluate(&spec(function, 23), &["1", "0", "0"])?, None);
    }
    let wide = "9223372036854775808";
    assert_eq!(evaluate(&spec(Function::Sum, 20), &["2", "2", wide])?, Some(wide.into()));
    assert_eq!(
        evaluate(&spec(Function::Average, 20), &["2", "2", wide])?,
        Some(format!("{wide}/2"))
    );
    for function in [Function::Sum, Function::Average] {
        assert!(evaluate(&spec(function, 23), &["2", "2", wide]).is_err());
    }
    assert!(evaluate(&spec(Function::Count, 20), &[wide, wide, "0"]).is_err());
    assert!(evaluate(&spec(Function::Average, 20), &[wide, wide, "0"]).is_err());
    Ok(())
}

#[test]
fn finalizer_validates_other_slots_and_does_not_skip_errors_on_retractions() -> Result<()> {
    let mut spec = spec(Function::Count, 20);
    let mut extra = spec.aggregates[0].clone();
    extra.field = "other".into();
    spec.aggregates.push(extra);
    // The requested result slot is valid, but another slot has sum without contributions.
    assert!(evaluate(&spec, &["1", "1", "0", "0", "1"]).is_err());
    let row = pack("1 1 0 2 0".into());
    for weight in [-1, 1] {
        let input = TimedBatch {
            time: 1,
            batch: Batch::from_updates([((vec![].into(), row.clone()), weight)])?,
        };
        assert!(finalize(&spec).evaluate(&input).is_err());
    }
    Ok(())
}

#[test]
fn integer_accumulator_sizes_match_serde_and_capacity_errors() -> Result<()> {
    use super::scalar::Scalar;
    use crate::engine::{
        dataflow::Additive,
        execution::{CapacityExceeded, paired_record_size},
    };
    use num_bigint::BigInt;

    let mut magnitudes = vec![0, 1, u64::from(u32::MAX), 1 << 32, (1 << 32) + 1, u64::MAX];
    for power in 1..=9 {
        let boundary = 10_u64.pow(power);
        magnitudes.extend([boundary - 1, boundary, (boundary << 32) + boundary]);
    }
    let values = magnitudes
        .into_iter()
        .flat_map(|magnitude| [BigInt::from(magnitude), -BigInt::from(magnitude)])
        .chain([BigInt::from(1) << 64, -(BigInt::from(1) << 96_u32)]);
    for value in values {
        let scalar = Scalar::Integer(value);
        let bytes = serde_json::to_vec(&scalar)?.len();
        let limit = 23 + 3 + bytes;
        assert_eq!(scalar.record_size(23, limit)?, limit);
        for tight in [0, 25, limit - 1] {
            let expected =
                paired_record_size(23, &scalar, tight).err().context("reference limit")?;
            let actual = scalar.record_size(23, tight).err().context("optimized limit")?;
            assert!(actual.is::<CapacityExceeded>());
            assert_eq!(actual.to_string(), expected.to_string());
        }
        assert!(scalar.record_size(usize::MAX, usize::MAX).is_err());
    }
    Ok(())
}

#[test]
fn integer_slots_exclude_decimal_storage_and_preserve_signed_weights() -> Result<()> {
    use super::Scalar;
    use crate::{engine::dataflow::Additive, numeric::sum::Sum};
    use num_bigint::BigInt;

    assert!(size_of::<Scalar>() < size_of::<Sum>());
    let mut total = Scalar::default();
    let value = BigInt::from(1) << 96_u32;
    let input = Scalar::Integer(value.clone());
    let mut expected = BigInt::default();
    for weight in [i64::MIN, 1, -1, i64::MAX, 1] {
        total.add_scaled(&input, weight)?;
        expected += &value * weight;
        assert_eq!(total.integer()?, &expected);
        assert_eq!(total.indirect_bytes(), 0);
    }
    let decimal = Scalar::Numeric(Box::new(Sum::measure("1.20")?));
    total.add_scaled(&decimal, 1)?;
    assert_eq!(total.indirect_bytes(), size_of::<Sum>());
    total.add_scaled(&decimal, -1)?;
    assert!(total.is_zero());
    assert_eq!(total.indirect_bytes(), size_of::<Sum>());
    Ok(())
}

#[test]
fn snapshot_charges_numeric_slots_even_when_the_measure_is_null() -> Result<()> {
    use crate::engine::execution::{CapacityExceeded, Limits};
    let spec = spec(Function::Sum, 1700);
    let row = [("price".to_owned(), None)].into();
    let key = super::Key::default();
    let values = super::measure(&spec, &row)?;
    let record_bytes = serde_json::to_vec(&(&key, &values))?.len();
    let resident_bytes = 2 * record_bytes + size_of_val(values.as_slice());
    let limits = Limits { resident_bytes, record_bytes, ..Limits::default() };
    let mut fold = super::operator(&spec).snapshot_fold(limits)?;
    let error = fold.observe(&key, &row, 1).err().context("unaccounted numeric slot")?;
    assert!(error.is::<CapacityExceeded>());
    assert_eq!(error.to_string(), "snapshot statistic exceeds resident budget");
    Ok(())
}
