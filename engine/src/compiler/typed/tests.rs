use super::{Typed, bind};
use crate::compiler::{
    ColumnRef,
    parser::expressions::{node, target},
};
use anyhow::{Context, Result};
use pg_query::NodeEnum;
pub(super) fn expression(sql: &str) -> Result<Typed> {
    let parsed = pg_query::parse(&format!("SELECT {sql}"))?;
    let statement = parsed
        .protobuf
        .stmts
        .first()
        .and_then(|value| value.stmt.as_ref())
        .context("missing statement")?;
    let NodeEnum::SelectStmt(statement) = node(statement)? else {
        anyhow::bail!("missing SELECT");
    };
    bind(
        target(statement.target_list.first().context("missing target")?)?,
        &|name| {
            Ok(ColumnRef {
                name: name.0.last().context("missing name")?.clone(),
                right: false,
                oid: 23,
                nullable: true,
                collation: 0,
                modifier: None,
            })
        },
        0,
    )?
    .fold()
}
#[test]
fn typed_integral_widths_nulls_and_lazy_coalesce() -> Result<()> {
    let row =
        [("a".into(), Some("7".into())), ("b".into(), None), ("c".into(), Some("32768".into()))]
            .into();
    for (sql, expected) in [
        ("a + 2", Some("9")),
        ("CASE WHEN a > 1 THEN a * 2 ELSE b END", Some("14")),
        ("CASE WHEN b > 1 THEN a * 2 END", None),
        ("a - 2", Some("5")),
        ("a * 2", Some("14")),
        ("a::smallint", Some("7")),
        ("NULL::bigint", None),
        ("COALESCE(b,a)", Some("7")),
        ("COALESCE(a, c::smallint)", Some("7")),
        ("b * a", None),
    ] {
        assert_eq!(expression(sql)?.evaluate(&row)?.as_deref(), expected, "{sql}");
    }
    for sql in ["32768::smallint", "2147483647 + 1", "COALESCE(b,32768::smallint)"] {
        assert!(expression(sql).and_then(|value| value.evaluate(&row)).is_err(), "{sql}");
    }
    for sql in ["random()", "a ^ 2", "NULL + NULL"] {
        assert!(expression(sql).is_err(), "{sql}");
    }
    Ok(())
}

#[test]
fn typed_predicates_preserve_null_unknown_and_width_errors() -> Result<()> {
    let row =
        [("a".into(), Some("7".into())), ("b".into(), None), ("c".into(), Some("32768".into()))]
            .into();
    for (sql, expected) in [
        ("a + 2 = 9", Some(true)),
        ("COALESCE(b,a) > 5", Some(true)),
        ("b::smallint IS NULL", Some(true)),
        ("b * a > 1", None),
    ] {
        let parsed = pg_query::parse(&format!("SELECT a WHERE {sql}"))?;
        let statement = parsed
            .protobuf
            .stmts
            .first()
            .and_then(|value| value.stmt.as_ref())
            .context("missing statement")?;
        let NodeEnum::SelectStmt(statement) = node(statement)? else {
            anyhow::bail!("missing SELECT");
        };
        let predicate = crate::compiler::syntax::predicate(statement.where_clause.as_deref())?
            .context("missing predicate")?;
        let predicate = crate::compiler::expression::bind(&predicate, &|name| {
            Ok(ColumnRef {
                name: name.0.last().context("missing name")?.clone(),
                right: false,
                oid: 23,
                nullable: true,
                collation: 0,
                modifier: None,
            })
        })?;
        assert_eq!(predicate.evaluate((&row, &row))?, expected, "{sql}");
    }
    Ok(())
}

#[test]
fn exact_numeric_computation_preserves_scale_and_special_values() -> Result<()> {
    let row = [("a".into(), Some("7".into()))].into();
    for (sql, expected) in [
        ("a::numeric * 1.20", "8.40"),
        ("1.20 + 2.3", "3.50"),
        ("1.20 - 2.3", "-1.10"),
        ("'NaN'::numeric + 1", "NaN"),
        ("'Infinity'::numeric * 0", "NaN"),
        ("COALESCE(NULL::numeric, 1.20)", "1.20"),
    ] {
        assert_eq!(expression(sql)?.evaluate(&row)?.as_deref(), Some(expected), "{sql}");
    }
    for sql in ["1.2 / 0", "32767.5::smallint", "999.995::numeric(5,2)"] {
        assert!(expression(sql).is_err(), "{sql}");
    }
    Ok(())
}

#[path = "tests/casts.rs"]
mod casts;

#[path = "tests/like.rs"]
mod like;

#[path = "tests/functions.rs"]
mod functions;

#[path = "tests/numeric.rs"]
mod numeric;

#[test]
fn calendar_functions_and_arithmetic_use_native_kernels() -> Result<()> {
    let row = crate::transaction::Row::new();
    for (sql, expected) in [
        ("EXTRACT(second FROM TIMESTAMP '2024-02-29 12:34:56.123456')", "56.123456"),
        ("EXTRACT(milliseconds FROM INTERVAL '25 hours 2.123456 seconds')", "2123.456"),
        ("EXTRACT(hour FROM INTERVAL '25 hours')", "25"),
        ("EXTRACT(epoch FROM DATE '2000-01-01')", "946684800"),
        ("EXTRACT(epoch FROM TIMESTAMP '2000-01-01 00:00:00')", "946684800.000000"),
        ("EXTRACT(week FROM DATE '2021-01-01')", "53"),
        ("EXTRACT(isoyear FROM DATE '2021-01-01')", "2020"),
        ("DATE '2024-02-28' + 2", "2024-03-01"),
        ("DATE '2024-03-01' - DATE '2024-02-28'", "2"),
        ("TIMESTAMP '2024-01-31 12:00:00' + INTERVAL '1 month'", "2024-02-29 12:00:00"),
        ("date_trunc('month', TIMESTAMP '2024-02-29 12:34:56')", "2024-02-01 00:00:00"),
        ("date_trunc('month', DATE '2024-02-29')", "2024-02-01 00:00:00+00"),
        ("(INTERVAL '1 month' = INTERVAL '30 days')", "t"),
        ("DATE '2024-02-29' = TIMESTAMP '2024-02-29 00:00:00'", "t"),
        ("DATE '5874897-12-31' > TIMESTAMP '294276-12-31 00:00:00'", "t"),
        ("TIMESTAMPTZ 'infinity' > DATE '5874897-12-31'", "t"),
        ("DATE 'infinity' = TIMESTAMP 'infinity'", "t"),
        ("TIMESTAMP '2000-01-01 12:00:00' = DATE '2000-01-01'", "f"),
    ] {
        assert_eq!(expression(sql)?.evaluate(&row)?.as_deref(), Some(expected), "{sql}");
    }
    for sql in [
        "date_trunc('year',NULL)",
        "EXTRACT(year FROM NULL)",
        "DATE '2000-01-01'+NULL",
        "DATE '2000-01-01'+1::bigint",
        "date_trunc('day',TIMESTAMPTZ '2000-01-01 00:00:00+00','America/New_York')",
        "date_part('year',DATE '2000-01-01')",
    ] {
        assert!(expression(sql).is_err(), "{sql}");
    }
    Ok(())
}

#[test]
fn boolean_tests_are_total_and_evaluate_their_input() -> Result<()> {
    let row = [("a".into(), Some("7".into())), ("b".into(), None)].into();
    for (input, expected) in [
        ("a > 0", ["t", "f", "f", "t", "f", "t"]),
        ("a < 0", ["f", "t", "t", "f", "f", "t"]),
        ("b > 0", ["f", "t", "f", "t", "t", "f"]),
        ("NULL", ["f", "t", "f", "t", "t", "f"]),
        ("'yes'", ["t", "f", "f", "t", "f", "t"]),
    ] {
        for (test, expected) in ["TRUE", "NOT TRUE", "FALSE", "NOT FALSE", "UNKNOWN", "NOT UNKNOWN"]
            .into_iter()
            .zip(expected)
        {
            let sql = format!("({input}) IS {test}");
            let value = expression(&sql)?;
            assert_eq!(value.oid(), 16, "{sql}");
            assert!(!value.nullable(), "{sql}");
            assert_eq!(value.evaluate(&row)?.as_deref(), Some(expected), "{sql}");
        }
    }
    assert_eq!(expression("NOT ((a > 0) IS NOT TRUE)")?, expression("(a > 0) IS TRUE")?);
    assert!(expression("a IS TRUE").is_err());
    assert!(expression("(1 / 0 = 1) IS UNKNOWN").is_err());
    assert!(expression("(1 / (a - 7) = 1) IS UNKNOWN")?.evaluate(&row).is_err());
    Ok(())
}

#[test]
fn distinctness_is_total_and_reuses_native_equality() -> Result<()> {
    let row = [("a".into(), Some("7".into())), ("b".into(), None)].into();
    for (left, right, distinct) in [
        ("a", "7::bigint", false),
        ("a", "8", true),
        ("a", "7.000", false),
        ("7.000", "a", false),
        ("a", "'7'", false),
        ("a", "b", true),
        ("b", "a", true),
        ("b", "b", false),
        ("NULL", "a", true),
        ("b", "NULL", false),
        ("NULL", "NULL", false),
        ("1", "NULL", true),
        ("NULL::integer", "NULL::bigint", false),
        ("'NaN'::numeric", "'NaN'::numeric", false),
        ("DATE '2020-01-01'", "TIMESTAMP '2020-01-01 00:00:00'", false),
        ("'é'::text", "'e'", true),
        ("TRUE", "'yes'", false),
    ] {
        for (test, expected) in [("DISTINCT", distinct), ("NOT DISTINCT", !distinct)] {
            let sql = format!("{left} IS {test} FROM {right}");
            let value = expression(&sql)?;
            assert_eq!(value.oid(), 16, "{sql}");
            assert!(!value.nullable(), "{sql}");
            assert_eq!(
                value.evaluate(&row)?.as_deref(),
                Some(if expected { "t" } else { "f" }),
                "{sql}"
            );
        }
    }
    for sql in [
        "a IS DISTINCT FROM TRUE",
        "ROW(a) IS DISTINCT FROM ROW(b)",
        "NULL IS DISTINCT FROM (1 / 0)",
        "(1 / 0) IS NOT DISTINCT FROM NULL::integer",
    ] {
        assert!(expression(sql).is_err(), "{sql}");
    }
    for sql in [
        "NULL IS DISTINCT FROM (1 / (a - 7))",
        "b IS DISTINCT FROM (1 / (a - 7))",
        "(1 / (a - 7)) IS NOT DISTINCT FROM b",
    ] {
        assert!(expression(sql)?.evaluate(&row).is_err(), "{sql}");
    }
    Ok(())
}

#[test]
fn simple_case_resolves_matches_and_results_independently() -> Result<()> {
    let row = [("a".into(), Some("7".into())), ("b".into(), None)].into();
    for (sql, oid, expected) in [
        ("CASE a WHEN 7.0 THEN '7.00' ELSE 1.5 END", 1700, Some("7.00")),
        ("CASE a WHEN '7' THEN 1 ELSE 2147483648 END", 20, Some("1")),
        ("CASE a WHEN b THEN 1 WHEN a THEN 2 WHEN a THEN 3 END", 23, Some("2")),
        ("CASE b WHEN NULL THEN 1 WHEN b THEN 2 ELSE 3 END", 23, Some("3")),
        ("CASE b WHEN NULL THEN 1 END", 23, None),
        ("CASE NULL WHEN NULL THEN 1 / 0 ELSE 2 END", 23, Some("2")),
        ("CASE 1 WHEN 1 THEN 7 WHEN 1 / 0 THEN 8 ELSE 9 / 0 END", 23, Some("7")),
        ("CASE a WHEN 7 THEN NULL END", 25, None),
        ("CASE 'yes' WHEN 'yes' THEN true ELSE 'no' END", 16, Some("t")),
        ("CASE a WHEN 7 THEN 'text' ELSE 'varchar'::varchar END", 1043, Some("text")),
        (
            "CASE a WHEN 7 THEN DATE '2020-01-01' ELSE TIMESTAMP '2020-01-02 00:00:00' END",
            1114,
            Some("2020-01-01 00:00:00"),
        ),
        ("CASE 1 WHEN a THEN 1 WHEN 1 THEN 2 ELSE 1 / 0 END", 23, Some("2")),
        ("CASE a WHEN 7 THEN 1 ELSE 1 / (a - 7) END", 23, Some("1")),
        ("CASE 1 / (a - 7) WHEN NULL THEN 1 ELSE 2 END", 23, Some("2")),
        ("CASE a WHEN 7 THEN 1 WHEN 1 / (a - 7) THEN 2 END", 23, Some("1")),
    ] {
        let value = expression(sql)?;
        assert_eq!(value.oid(), oid, "{sql}");
        assert_eq!(value.evaluate(&row)?.as_deref(), expected, "{sql}");
    }
    let typed = expression("CASE a WHEN 7 THEN 1::numeric(4,2) ELSE 2::numeric(4,2) END")?;
    assert_eq!(typed.modifier(&|_| None), crate::numeric::Typmod::new(4, 2)?.encoded());
    for sql in [
        "CASE NULL WHEN 1 THEN 2 END",
        "CASE '7' WHEN 7 THEN 2 END",
        "CASE a WHEN true THEN 2 END",
        "CASE a WHEN 7 THEN 'bad' ELSE 1 END",
        "CASE a WHEN 7 THEN true ELSE 1 END",
        "CASE NULL WHEN 1 / 0::numeric THEN 2 END",
        "CASE NULL::int WHEN 1 / 0 THEN 2 END",
        "CASE 1 / 0 WHEN NULL THEN 2 END",
    ] {
        assert!(expression(sql).is_err(), "{sql}");
    }
    for sql in
        ["CASE b WHEN 1 / (a - 7) THEN 1 ELSE 2 END", "CASE 1 / (a - 7) WHEN a THEN 1 ELSE 2 END"]
    {
        assert!(expression(sql)?.evaluate(&row).is_err(), "{sql}");
    }
    Ok(())
}

#[test]
fn nullif_returns_the_resolved_left_argument() -> Result<()> {
    let row = [("a".into(), Some("7".into())), ("b".into(), None)].into();
    for (sql, oid, expected) in [
        ("NULLIF(a, 7.00)", 1700, None),
        ("NULLIF(a, 8.00)", 1700, Some("7")),
        ("NULLIF(7.00, a + 1)", 1700, Some("7.00")),
        ("NULLIF(a, 8::bigint)", 23, Some("7")),
        ("NULLIF(7::smallint, a + 1)", 21, Some("7")),
        ("NULLIF(a, '7')", 23, None),
        ("NULLIF(a, b)", 23, Some("7")),
        ("NULLIF(b, a)", 23, None),
        ("NULLIF(b, NULL)", 23, None),
        ("NULLIF(NULL, NULL)", 25, None),
        ("NULLIF(NULL, a)", 23, None),
        ("NULLIF(a, NULL)", 23, Some("7")),
        ("NULLIF('é'::varchar, 'e')", 25, Some("é")),
        ("NULLIF('é'::varchar, 'é')", 25, None),
        ("NULLIF(TRUE, 'no')", 16, Some("t")),
        ("NULLIF('NaN'::numeric, 'NaN')", 1700, None),
        ("NULLIF(DATE '2020-01-01', TIMESTAMP '2020-01-02 00:00:00')", 1082, Some("2020-01-01")),
        ("NULLIF(NULL, 1 / (a - 7))", 23, None),
    ] {
        let value = expression(sql)?;
        assert_eq!(value.oid(), oid, "{sql}");
        assert_eq!(value.evaluate(&row)?.as_deref(), expected, "{sql}");
    }
    let typed = expression("NULLIF(7::numeric(4,2), a)")?;
    assert!(typed.nullable());
    assert_eq!(typed.modifier(&|_| None), crate::numeric::Typmod::new(4, 2)?.encoded());
    for sql in ["NULLIF(NULL, 1 / 0)", "NULLIF(1 / 0, NULL)", "NULLIF(a, TRUE)"] {
        assert!(expression(sql).is_err(), "{sql}");
    }
    for sql in ["NULLIF(b, 1 / (a - 7))", "NULLIF(1 / (a - 7), b)"] {
        assert!(expression(sql)?.evaluate(&row).is_err(), "{sql}");
    }
    Ok(())
}

#[test]
fn between_uses_independent_comparisons_and_three_valued_logic() -> Result<()> {
    let row = [("a".into(), Some("7".into())), ("b".into(), None)].into();
    for (sql, expected) in [
        ("a BETWEEN 7 AND 7::bigint", Some("t")),
        ("a BETWEEN 8 AND 6", Some("f")),
        ("a NOT BETWEEN 8 AND 6", Some("t")),
        ("a BETWEEN NULL AND 6", Some("f")),
        ("a NOT BETWEEN NULL AND 6", Some("t")),
        ("a BETWEEN NULL AND 7", None),
        ("a NOT BETWEEN 6 AND NULL", None),
        ("b BETWEEN 1 AND 9", None),
        ("b NOT BETWEEN 9 AND 1", None),
        ("'7' BETWEEN 7::smallint AND 7.01", Some("t")),
        ("a BETWEEN '7' AND 7.01", Some("t")),
        ("a BETWEEN 6.99 AND '7'", Some("t")),
        ("'NaN'::numeric BETWEEN 'Infinity'::numeric AND 'NaN'::numeric", Some("t")),
        (
            "DATE '2020-01-01' BETWEEN TIMESTAMP '2020-01-01 00:00:00' AND DATE '2020-01-02'",
            Some("t"),
        ),
    ] {
        let value = expression(sql)?;
        assert_eq!(value.oid(), 16, "{sql}");
        assert_eq!(value.evaluate(&row)?.as_deref(), expected, "{sql}");
    }
    for sql in ["a BETWEEN false AND 6", "a BETWEEN 8 AND 'bad'", "a NOT BETWEEN SYMMETRIC 1 AND 2"]
    {
        assert!(expression(sql).is_err(), "{sql}");
    }
    Ok(())
}

#[test]
fn text_concatenation_is_strict_and_has_text_result_type() -> Result<()> {
    let row = [("a".into(), Some("0".into())), ("b".into(), None)].into();
    for (sql, expected) in [
        ("'é' || '🙂' || '界'", Some("é🙂界")),
        ("''::text || 'text'", Some("text")),
        ("'text' || ''", Some("text")),
        ("NULL || 'text'", None),
        ("'text' || NULL::text", None),
        ("NULL || NULL", None),
        ("NULL::text || chr(a)", None),
        ("(CASE WHEN a = 0 THEN 'left' ELSE 'right' END) || ' side'", Some("left side")),
    ] {
        let value = expression(sql)?;
        assert_eq!(value.oid(), 25, "{sql}");
        assert_eq!(value.evaluate(&row)?.as_deref(), expected, "{sql}");
    }
    for sql in [
        "'text' || 1",
        "'text'::varchar || 'suffix'",
        "'text' || ARRAY['suffix']",
        "NULL || chr(0)",
        "chr(0) || NULL",
    ] {
        assert!(expression(sql).is_err(), "{sql}");
    }
    let value = expression("(CASE WHEN b IS NULL THEN NULL::text ELSE '' END) || chr(a)")?;
    assert!(value.evaluate(&row).is_err());
    Ok(())
}

#[test]
fn text_concatenation_checks_combined_utf8_bytes() -> Result<()> {
    let at_limit = expression("repeat('🙂', 4194303) || 'éé'")?;
    let value = at_limit.evaluate(&crate::transaction::Row::new())?.context("NULL text")?;
    assert_eq!(value.len(), super::TEXT_OUTPUT_LIMIT);
    assert!(value.ends_with("🙂éé"));
    assert!(
        expression("repeat('🙂', 4194303) || 'ééx'")
            .is_err_and(|error| format!("{error:#}").contains("concatenation output exceeds"))
    );
    Ok(())
}

#[test]
fn scalar_extrema_resolve_common_types_and_preserve_equal_representations() -> Result<()> {
    let row = [("a".into(), Some("7".into())), ("b".into(), None)].into();
    for (sql, oid, expected) in [
        ("GREATEST(NULL, NULL)", 25, None),
        ("LEAST(NULL, NULL::smallint)", 21, None),
        ("GREATEST(NULL, NULL::float8)", 701, None),
        ("LEAST(NULL, FLOAT8 '0.45')", 701, Some("0.45")),
        ("GREATEST(FLOAT8 '-0', FLOAT8 '0')", 701, Some("-0")),
        ("GREATEST(b, NULL::numeric)", 1700, None),
        ("GREATEST(NULL, a::smallint)", 21, Some("7")),
        ("LEAST(a::smallint, 8)", 23, Some("7")),
        ("GREATEST(a, NULL::bigint, 2147483648)", 20, Some("2147483648")),
        ("LEAST(b, a)", 23, Some("7")),
        ("LEAST(9)", 23, Some("9")),
        ("GREATEST('8', a, NULL)", 23, Some("8")),
        ("LEAST('7.000', a, 7.0)", 1700, Some("7.000")),
        ("GREATEST(a, 7.000)", 1700, Some("7")),
        ("GREATEST(7.000, a)", 1700, Some("7.000")),
        ("GREATEST('NaN'::numeric, 'Infinity', 42)", 1700, Some("NaN")),
        ("LEAST('NaN'::numeric, '-Infinity', 42)", 1700, Some("-Infinity")),
        ("LEAST('Infinity'::numeric, 42.00)", 1700, Some("42.00")),
        ("LEAST(' 7.00 ', 8.0)", 1700, Some("7.00")),
        ("GREATEST(' iNF ', 1.0)", 1700, Some("Infinity")),
        ("LEAST(' -inf '::numeric, 1.0)", 1700, Some("-Infinity")),
        ("GREATEST('nan'::numeric, 1.0)", 1700, Some("NaN")),
    ] {
        let value = expression(sql)?;
        assert_eq!(value.oid(), oid, "{sql}");
        assert_eq!(value.evaluate(&row)?.as_deref(), expected, "{sql}");
    }
    assert!(expression("GREATEST(b, NULL)")?.nullable());
    assert!(!expression("LEAST(b, a, 0)")?.nullable());
    for sql in [
        "GREATEST('a', 'b')",
        "LEAST(TRUE, 1)",
        "LEAST(FLOAT8 '1', 1)",
        "LEAST('+NaN', 1.0)",
        "GREATEST(32768, '40000'::smallint)",
        "LEAST(7, 'bad')",
        "GREATEST(NULL, 1 / 0)",
        "LEAST(-2147483648, 1 / 0)",
    ] {
        assert!(expression(sql).is_err(), "{sql}");
    }
    let value = expression("GREATEST(2147483647, NULL, 1 / (a - 7))")?;
    assert!(value.evaluate(&row).is_err());
    Ok(())
}

#[test]
fn integral_bitwise_operators_preserve_width_and_signed_bits() -> Result<()> {
    let row = [("a".into(), Some("-2".into())), ("b".into(), None)].into();
    for (sql, oid, expected) in [
        ("a & 3", 23, Some("2")),
        ("1::smallint | 2::bigint", 20, Some("3")),
        ("1::smallint # '3'", 21, Some("2")),
        ("~1::smallint", 21, Some("-2")),
        ("~0::bigint", 20, Some("-1")),
        ("1::smallint << 15", 21, Some("-32768")),
        ("a >> 1", 23, Some("-1")),
        ("1::bigint << 63", 20, Some("-9223372036854775808")),
        ("'1' << 2", 23, Some("4")),
        ("a & b", 23, None),
        ("a << NULL", 23, None),
    ] {
        let value = expression(sql)?;
        assert_eq!(value.oid(), oid, "{sql}");
        assert_eq!(value.evaluate(&row)?.as_deref(), expected, "{sql}");
    }
    for sql in [
        "1 << 2::bigint",
        "1.0 & 2",
        "~NULL",
        "NULL & NULL",
        "NULL << NULL",
        "'1' << 2::smallint",
        "NULL::int & (1/0)",
    ] {
        assert!(expression(sql).is_err(), "{sql}");
    }
    Ok(())
}

#[cfg(target_arch = "x86_64")]
#[test]
fn shift_counts_match_postgres_x86_64() -> Result<()> {
    for (sql, expected) in [
        ("1::smallint << -1", "0"),
        ("1::smallint << 16", "0"),
        ("1::smallint << 32", "1"),
        ("1 << -1", "-2147483648"),
        ("1 << 33", "2"),
        ("1::bigint << 64", "1"),
        ("-2::bigint >> -1", "-1"),
    ] {
        assert_eq!(
            expression(sql)?.evaluate(&crate::transaction::Row::new())?.as_deref(),
            Some(expected),
            "{sql}"
        );
    }
    Ok(())
}

#[test]
fn integral_remainder_resolves_widths_and_evaluates_computed_operands() -> Result<()> {
    let row = [("a".into(), Some("7".into())), ("b".into(), None)].into();
    for (sql, oid, expected) in [
        ("mod(a - 14, a - 4)", 23, Some("-1")),
        ("(a - 14) % (4 - a)", 23, Some("-1")),
        ("mod(7::smallint, 3::smallint)", 21, Some("1")),
        ("mod(7::smallint, 3::bigint)", 20, Some("1")),
        ("'7' % 3::smallint", 21, Some("1")),
        ("mod('-9223372036854775808'::bigint, -1)", 20, Some("0")),
        ("mod(a, b)", 23, None),
        ("NULL % a", 23, None),
        ("mod(a, NULL)", 23, None),
        ("mod(mod(a, 5), 2)", 23, Some("0")),
    ] {
        let value = expression(sql)?;
        assert_eq!(value.oid(), oid, "{sql}");
        assert_eq!(value.evaluate(&row)?.as_deref(), expected, "{sql}");
    }
    for sql in ["mod(NULL,NULL)", "mod(7.0,TRUE)", "1 % 0", "mod(NULL,1/0)"] {
        assert!(expression(sql).is_err(), "{sql}");
    }
    for sql in ["mod(a, a - 7)", "b % (1 / (a - 7))"] {
        let value = expression(sql)?;
        assert!(value.evaluate(&row).is_err(), "{sql}");
    }
    Ok(())
}

#[test]
fn exact_numeric_remainder_preserves_scale_and_postgres_special_values() -> Result<()> {
    let row = [("a".into(), Some("7".into())), ("b".into(), None)].into();
    for (sql, expected) in [
        ("mod(a, 2.00)", Some("1.00")),
        ("mod('7.99', 2.0)", Some("1.99")),
        ("a % -2.00", Some("1.00")),
        ("-7.99 % -2.0", Some("-1.99")),
        ("mod(2.00, 3.000)", Some("2.000")),
        ("mod(6.00, 3.000)", Some("0.000")),
        ("mod(999999999999999999999999999999.01, 3.00)", Some("0.01")),
        ("mod(2.00, 'Infinity')", Some("2.00")),
        ("mod('Infinity'::numeric, 2.00)", Some("NaN")),
        ("'-Infinity'::numeric % 'Infinity'", Some("NaN")),
        ("mod('NaN'::numeric, 0)", Some("NaN")),
        ("0.00 % 'NaN'", Some("NaN")),
        ("mod(b, 2.0)", None),
        ("mod(a::numeric, NULL)", None),
    ] {
        let value = expression(sql)?;
        assert_eq!(value.oid(), 1700, "{sql}");
        assert_eq!(value.modifier(&|_| None), -1, "{sql}");
        assert_eq!(value.evaluate(&row)?.as_deref(), expected, "{sql}");
    }
    for sql in ["mod(1.00, 0.0)", "'Infinity'::numeric % 0", "mod(NULL::numeric, 1/0)"] {
        assert!(expression(sql).is_err(), "{sql}");
    }
    assert!(
        expression("mod(-1, 3e-4094)")
            .is_err_and(|error| format!("{error:#}").contains("numeric display exceeds budget"))
    );
    let value = expression("mod(1.00, a - 7)")?;
    assert!(value.evaluate(&row).is_err());
    Ok(())
}

#[test]
fn boolean_common_results_and_all_unknown_controls() -> Result<()> {
    let row = crate::transaction::Row::new();
    for (sql, oid, expected) in [
        ("CASE WHEN true THEN ' Ye ' ELSE false END", 16, Some("t")),
        ("CASE WHEN false THEN true ELSE 'of' END", 16, Some("f")),
        ("CASE WHEN 'yes' COLLATE \"C\" THEN '0' ELSE true END", 16, Some("f")),
        ("CASE WHEN false THEN true END", 16, None),
        ("CASE WHEN NULL THEN NULL ELSE NULL END", 25, None),
        ("CASE true WHEN 'yes' COLLATE \"C\" THEN 'off' ELSE true END", 16, Some("f")),
        ("CASE NULL::boolean WHEN NULL THEN true ELSE NULL END", 16, None),
        ("CASE true WHEN 'yes' THEN NULL END", 25, None),
        ("COALESCE(NULL, NULL)", 25, None),
        ("COALESCE(NULL, 'on')", 25, Some("on")),
        ("COALESCE(NULL COLLATE \"C\", NULL::boolean, '1')", 16, Some("t")),
        ("COALESCE(false, 'yes')", 16, Some("f")),
        ("COALESCE(CASE WHEN false THEN 'off' ELSE NULL::boolean END,' yes ')", 16, Some("t")),
    ] {
        let value = expression(sql)?;
        assert_eq!(value.oid(), oid, "{sql}");
        assert_eq!(value.evaluate(&row)?.as_deref(), expected, "{sql}");
    }
    for sql in [
        "CASE WHEN true THEN true ELSE 'o' END",
        "CASE WHEN false THEN 'bad' ELSE true END",
        "CASE true WHEN true THEN true ELSE 'bad' END",
        "CASE 'yes' WHEN true THEN true ELSE false END",
        "CASE WHEN true THEN true ELSE NULL::text END",
        "COALESCE(true, 'invalid')",
        "COALESCE(true, 'yes'::text)",
        "COALESCE(true, COALESCE(NULL,NULL))",
        "COALESCE(CASE WHEN false THEN NULL END, true)",
    ] {
        assert!(expression(sql).is_err(), "{sql}");
    }
    Ok(())
}

#[test]
fn float8_multiplication_preserves_bits_and_checks_range() -> Result<()> {
    let row = crate::transaction::Row::new();
    for (sql, bits) in [
        ("FLOAT8 '-0' * FLOAT8 '0.08'", (-0.0_f64).to_bits()),
        ("FLOAT8 '-1e-322' * FLOAT8 '0.08'", (-1e-323_f64).to_bits()),
    ] {
        let result = expression(sql)?.evaluate(&row)?.context("expected float8 product")?;
        assert_eq!(result.parse::<f64>()?.to_bits(), bits, "{sql}");
    }
    assert!(expression("NULL::float8 * FLOAT8 '0.08'")?.evaluate(&row)?.is_none());
    for sql in ["FLOAT8 '1e308' * FLOAT8 '10'", "FLOAT8 '5e-324' * FLOAT8 '0.08'"] {
        assert!(expression(sql).and_then(|value| value.evaluate(&row)).is_err(), "{sql}");
    }
    assert!(expression("FLOAT8 '1' * 2::numeric").is_err());
    Ok(())
}

#[test]
fn float8_subtraction_preserves_bits_and_checks_range() -> Result<()> {
    let row = crate::transaction::Row::new();
    for (sql, bits) in [
        ("FLOAT8 '-0' - FLOAT8 '0'", (-0.0_f64).to_bits()),
        ("FLOAT8 '1e-323' - FLOAT8 '5e-324'", 1),
        ("FLOAT8 '0.05' - FLOAT8 '0.05'", 0),
    ] {
        let result = expression(sql)?.evaluate(&row)?.context("expected float8 difference")?;
        assert_eq!(result.parse::<f64>()?.to_bits(), bits, "{sql}");
    }
    assert!(expression("NULL::float8 - FLOAT8 '0.05'")?.evaluate(&row)?.is_none());
    let overflow =
        expression("FLOAT8 '1e308' - FLOAT8 '-1e308'").and_then(|value| value.evaluate(&row));
    assert!(
        overflow.is_err_and(|error| format!("{error:#}").contains("float8 subtraction overflow"))
    );
    assert!(expression("FLOAT8 '1' - 2::numeric").is_err());
    Ok(())
}

#[test]
fn float8_division_handles_zero_and_range_boundaries() -> Result<()> {
    let row = crate::transaction::Row::new();
    for (sql, bits) in
        [("FLOAT8 '-0' / FLOAT8 '2'", (-0.0_f64).to_bits()), ("FLOAT8 '1e-323' / FLOAT8 '2'", 1)]
    {
        let result = expression(sql)?.evaluate(&row)?.context("expected float8 quotient")?;
        assert_eq!(result.parse::<f64>()?.to_bits(), bits, "{sql}");
    }
    assert!(expression("FLOAT8 '1' / NULLIF(FLOAT8 '-0', FLOAT8 '0')")?.evaluate(&row)?.is_none());
    for (sql, diagnostic) in [
        ("FLOAT8 '1' / FLOAT8 '-0'", "division by zero"),
        ("FLOAT8 '1e308' / FLOAT8 '0.01'", "division overflow"),
        ("FLOAT8 '5e-324' / FLOAT8 '2'", "division underflow"),
    ] {
        let result = expression(sql).and_then(|value| value.evaluate(&row));
        assert!(result.is_err_and(|error| format!("{error:#}").contains(diagnostic)), "{sql}");
    }
    assert!(expression("FLOAT8 '1' / 2::numeric").is_err());
    Ok(())
}

#[test]
fn float8_addition_preserves_bits_and_checks_range() -> Result<()> {
    let row = crate::transaction::Row::new();
    for (sql, bits) in [
        ("FLOAT8 '-0' + FLOAT8 '-0'", (-0.0_f64).to_bits()),
        ("FLOAT8 '5e-324' + FLOAT8 '5e-324'", 2),
        ("FLOAT8 '1' + FLOAT8 '-1'", 0),
    ] {
        let result = expression(sql)?.evaluate(&row)?.context("expected float8 sum")?;
        assert_eq!(result.parse::<f64>()?.to_bits(), bits, "{sql}");
    }
    assert!(expression("NULL::float8 + FLOAT8 '1'")?.evaluate(&row)?.is_none());
    let overflow =
        expression("FLOAT8 '1e308' + FLOAT8 '1e308'").and_then(|value| value.evaluate(&row));
    assert!(overflow.is_err_and(|error| format!("{error:#}").contains("float8 addition overflow")));
    assert!(expression("FLOAT8 '1' + 2::numeric").is_err());
    Ok(())
}

#[test]
fn integral_float8_casts_round_at_binary_precision() -> Result<()> {
    let row = crate::transaction::Row::new();
    for (sql, expected) in [
        ("(-32768)::smallint::float8", -32768.0_f64),
        ("2147483647::integer::float8", 2_147_483_647.0_f64),
        ("9007199254740993::bigint::float8", 9_007_199_254_740_992.0_f64),
        ("9223372036854775807::bigint::float8", 9_223_372_036_854_775_808.0_f64),
        ("'-9223372036854775808'::bigint::float8", -9_223_372_036_854_775_808.0_f64),
    ] {
        let value = expression(sql)?;
        assert_eq!(value.oid(), 701, "{sql}");
        let text = value.evaluate(&row)?.context("expected float8")?;
        assert_eq!(text.parse::<f64>()?.to_bits(), expected.to_bits(), "{sql}");
    }
    assert!(expression("NULL::bigint::float8")?.evaluate(&row)?.is_none());
    assert!(expression("1.0::numeric::float8").is_err());
    Ok(())
}

#[test]
fn binary_float8_arithmetic_promotes_integral_operands_in_place() -> Result<()> {
    let row = crate::transaction::Row::new();
    for (sql, expected) in [
        ("FLOAT8 '0.5' + 2::smallint", Some("2.5")),
        ("2 - FLOAT8 '0.5'", Some("1.5")),
        ("FLOAT8 '0.5' * 9007199254740993::bigint", Some("4503599627370496")),
        ("2::bigint / FLOAT8 '0.5'", Some("4")),
        ("FLOAT8 '0.5' * NULL::integer", None),
    ] {
        let value = expression(sql)?;
        assert_eq!(value.oid(), 701, "{sql}");
        assert_eq!(value.evaluate(&row)?.as_deref(), expected, "{sql}");
    }
    Ok(())
}

#[test]
fn mixed_integral_float8_comparisons_preserve_sql_truth() -> Result<()> {
    let row = crate::transaction::Row::new();
    for (sql, expected) in [
        ("FLOAT8 '-0' = 0", Some("t")),
        ("0::smallint < FLOAT8 '5e-324'", Some("t")),
        ("FLOAT8 '2.5' > 3::bigint", Some("f")),
        ("9007199254740993 = FLOAT8 '9007199254740992'", Some("t")),
        ("NULL::integer >= FLOAT8 '1'", None),
    ] {
        let value = expression(sql)?;
        assert_eq!(value.oid(), 16, "{sql}");
        assert_eq!(value.evaluate(&row)?.as_deref(), expected, "{sql}");
    }
    assert!(expression("FLOAT8 '1' = 1::numeric").is_err());
    Ok(())
}

#[test]
fn float8_coalesce_preserves_selected_representation_and_type() -> Result<()> {
    let row = crate::transaction::Row::new();
    for (sql, expected) in [
        ("COALESCE(NULL, FLOAT8 '0.05')", Some("0.05")),
        ("COALESCE(FLOAT8 '-0', FLOAT8 '0.05')", Some("-0")),
        ("COALESCE(NULL::float8, NULL)", None),
    ] {
        let value = expression(sql)?;
        assert_eq!(value.oid(), 701, "{sql}");
        assert_eq!(value.evaluate(&row)?.as_deref(), expected, "{sql}");
    }
    assert!(expression("COALESCE(NULL::float8, 1)").is_err());
    Ok(())
}

#[test]
fn uuid_common_results_use_native_input_and_typed_nulls() -> Result<()> {
    const RAW: &str = "{A0EE-BC99-9C0B-4EF8-BB6D-6BB9-BD38-0A11}";
    const UUID: &str = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";
    let row = crate::transaction::Row::new();
    for (sql, expected) in [
        (format!("CASE WHEN true THEN '{RAW}' ELSE NULL::uuid END"), Some(UUID)),
        (format!("CASE WHEN false THEN '{RAW}' COLLATE \"C\" ELSE NULL::uuid END"), None),
        (format!("CASE 1 WHEN 1 THEN '{RAW}' ELSE NULL::uuid END"), Some(UUID)),
        (format!("CASE '{UUID}'::uuid WHEN '{RAW}' THEN '{RAW}' ELSE NULL::uuid END"), Some(UUID)),
        (format!("COALESCE(NULL, NULL::uuid, '{RAW}' COLLATE \"POSIX\")"), Some(UUID)),
        (format!("CASE WHEN false THEN '{UUID}'::uuid END"), None),
    ] {
        let result = expression(&sql)?;
        assert_eq!(result.oid(), 2950, "{sql}");
        assert_eq!(result.evaluate(&row)?.as_deref(), expected, "{sql}");
    }
    for sql in [
        format!("CASE WHEN true THEN '{UUID}'::uuid ELSE 'invalid' END"),
        format!("COALESCE('{UUID}'::uuid, ' {UUID}')"),
        format!("COALESCE('{UUID}'::uuid, '{UUID}'::text)"),
        format!("COALESCE(COALESCE(NULL,NULL), '{UUID}'::uuid)"),
        "CASE WHEN true THEN NULL::uuid ELSE NULL::boolean END".into(),
    ] {
        assert!(expression(&sql).is_err(), "{sql}");
    }
    Ok(())
}

#[test]
fn temporal_common_results_coerce_unknowns_and_widen_in_utc() -> Result<()> {
    let row = crate::transaction::Row::new();
    for (sql, oid, expected) in [
        ("CASE WHEN true THEN '2024-02-29' ELSE NULL::date END", 1082, Some("2024-02-29")),
        ("CASE 1 WHEN 1 THEN 'infinity' ELSE NULL::timestamp END", 1114, Some("infinity")),
        ("COALESCE(NULL::interval, '1 mon 2 days')", 1186, Some("P1M2DT0H0.000000S")),
        ("COALESCE(NULL::timestamp, NULL)", 1114, None),
        ("COALESCE(NULL::timestamptz, '2024-02-29')", 1184, Some("2024-02-29 00:00:00+00")),
        (
            "COALESCE(NULL::timestamptz, '2024-02-29 01:02:03')",
            1184,
            Some("2024-02-29 01:02:03+00"),
        ),
        ("COALESCE(NULL::timestamp, '2024-02-29 01:02:03+02')", 1114, Some("2024-02-29 01:02:03")),
        ("COALESCE(DATE '2024-02-29', NULL::timestamp)", 1114, Some("2024-02-29 00:00:00")),
        (
            "CASE WHEN true THEN DATE '2024-02-29' ELSE NULL::timestamptz END",
            1184,
            Some("2024-02-29 00:00:00+00"),
        ),
        (
            "COALESCE(NULL::date, NULL::timestamp, NULL::timestamptz, '2024-02-29 01:02:03+02')",
            1184,
            Some("2024-02-28 23:02:03+00"),
        ),
    ] {
        let value = expression(sql)?;
        assert_eq!(value.oid(), oid, "{sql}");
        assert_eq!(value.evaluate(&row)?.as_deref(), expected, "{sql}");
    }
    for sql in [
        "CASE WHEN true THEN DATE '2024-02-29' ELSE '2024-02-30' END",
        "CASE 1 WHEN 1 THEN NULL::interval ELSE 'bad' END",
        "COALESCE(TIMESTAMP '2024-02-29 00:00:00', 'invalid')",
        "COALESCE(NULL::timestamp, '2024-02-29 01:02:03Z02')",
        "COALESCE(NULL::timestamptz, '2024-02-29 01:02:03++02')",
        "COALESCE(NULL::date, NULL::interval)",
        "COALESCE(NULL::timestamptz, NULL::text)",
        "COALESCE(COALESCE(NULL,NULL), NULL::date)",
    ] {
        assert!(expression(sql).is_err(), "{sql}");
    }
    Ok(())
}

#[test]
fn literal_utc_conversion_preserves_instant_fields_and_rejects_other_zones() -> Result<()> {
    let row = crate::transaction::Row::new();
    for (sql, expected) in [
        (
            "TIMESTAMPTZ '2024-03-10 01:00:00.123456+02' AT TIME ZONE 'UTC'",
            Some("2024-03-09 23:00:00.123456"),
        ),
        ("pg_catalog.timezone('utc', TIMESTAMPTZ 'infinity')", Some("infinity")),
        ("NULL::timestamptz AT TIME ZONE 'UTC'", None),
    ] {
        let value = expression(sql)?;
        assert_eq!(value.oid, 1114, "{sql}");
        assert_eq!(value.evaluate(&row)?.as_deref(), expected, "{sql}");
    }
    for sql in [
        "TIMESTAMPTZ '2024-03-10 01:00:00+00' AT TIME ZONE 'America/New_York'",
        "TIMESTAMP '2024-03-10 01:00:00' AT TIME ZONE 'America/New_York'",
        "TIMESTAMP '2024-03-10 01:00:00' AT TIME ZONE NULL",
        "DATE '2024-03-10' AT TIME ZONE 'UTC'",
    ] {
        assert!(expression(sql).is_err(), "{sql}");
    }
    for (sql, expected) in [
        (
            "TIMESTAMP '1969-12-31 23:59:59.999999' AT TIME ZONE 'UTC'",
            Some("1969-12-31 23:59:59.999999+00"),
        ),
        ("pg_catalog.timezone('utc', TIMESTAMP '-infinity')", Some("-infinity")),
        ("NULL::timestamp AT TIME ZONE 'UTC'", None),
    ] {
        let value = expression(sql)?;
        assert_eq!(value.oid, 1184, "{sql}");
        assert_eq!(value.evaluate(&row)?.as_deref(), expected, "{sql}");
    }
    Ok(())
}

#[test]
fn timestamp_format_literals_keep_postgresql_null_and_calendar_semantics() -> Result<()> {
    let row = crate::transaction::Row::new();
    for (sql, expected) in [
        ("to_char(TIMESTAMP '0002-03-04 05:06:07 BC','YYYY-MM-DD')", Some("0002-03-04")),
        ("to_char(TIMESTAMP '1999-12-31 23:59:59.999999','HH24:MI')", Some("23:59")),
        ("to_char(TIMESTAMP '294276-12-31 00:00:00','YYYY-MM-DD')", Some("294276-12-31")),
        ("to_char(TIMESTAMP 'infinity','HH24:MI')", None),
        ("to_char(NULL::timestamp,'YYYY-MM-DD')", None),
    ] {
        assert_eq!(expression(sql)?.evaluate(&row)?.as_deref(), expected, "{sql}");
    }
    assert!(expression("to_char(TIMESTAMP '2000-01-01','Month')").is_err());
    Ok(())
}

#[test]
fn q21_capture_preserves_empty_and_first_match_and_rejects_other_forms() -> Result<()> {
    let row = crate::transaction::Row::new();
    for (input, expected) in [
        ("channel_id=&channel_id=last", Some("")),
        ("xchannel_id=no&channel_id=字=1&channel_id=last", Some("字=1")),
        ("?channel_id=no&xchannel_id=no", None),
    ] {
        let sql = format!(
            r#"(regexp_match('{input}' COLLATE pg_catalog."C",'(&|^)channel_id=([^&]*)'))[2]"#
        );
        assert_eq!(expression(&sql)?.evaluate(&row)?.as_deref(), expected, "{sql}");
    }
    for sql in [
        r#"(regexp_match('x' COLLATE "C",'(&|^)channel_id=([^&]*)'))[1]"#,
        r#"(regexp_match('x' COLLATE "C",'(x)'))[2]"#,
        "(regexp_match('x','(&|^)channel_id=([^&]*)'))[2]",
        r#"(regexp_match('x' COLLATE "C",'(&|^)channel_id=([^&]*)','i'))[2]"#,
    ] {
        assert!(expression(sql).is_err(), "{sql}");
    }
    Ok(())
}

#[test]
fn q22_field_selection_distinguishes_empty_fields_from_absent_fields() -> Result<()> {
    let row = crate::transaction::Row::new();
    for (input, delimiter, position, expected) in [
        ("", "/", 1, None),
        ("a/", "/", 2, Some("")),
        ("a", "/", 2, None),
        ("a🙂🙂字", "🙂", 2, Some("")),
        ("a🙂🙂字", "🙂", 3, Some("字")),
    ] {
        let sql = format!(
            r#"(pg_catalog.string_to_array('{input}' COLLATE pg_catalog."C",'{delimiter}'))[{position}]"#
        );
        assert_eq!(expression(&sql)?.evaluate(&row)?.as_deref(), expected, "{sql}");
    }
    for sql in [
        r#"(string_to_array('a' COLLATE "C",''))[1]"#,
        r#"(string_to_array('a' COLLATE "C",'/'))[0]"#,
        r#"(string_to_array('a' COLLATE "C",'/','x'))[1]"#,
        "(string_to_array('a','/'))[1]",
    ] {
        assert!(expression(sql).is_err(), "{sql}");
    }
    Ok(())
}
