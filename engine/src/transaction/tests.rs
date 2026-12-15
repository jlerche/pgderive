use super::Decoder;

#[test]
fn enforce_transaction_boundaries() -> anyhow::Result<()> {
    let mut decoder = Decoder::default();
    assert!(decoder.commit("0/1".into(), "0/2".into()).is_err());
    decoder.begin(42)?;
    assert!(decoder.begin(43).is_err());
    let tx = decoder.commit("0/1".into(), "0/2".into())?;
    assert_eq!(tx.xid, 42);
    assert!(tx.changes.is_empty());
    decoder.begin(43)?;
    Ok(())
}

fn insert(tag: u8) -> anyhow::Result<postgres_replication::protocol::LogicalReplicationMessage> {
    insert_value(tag, b"1")
}

fn insert_value(
    tag: u8,
    value: &[u8],
) -> anyhow::Result<postgres_replication::protocol::LogicalReplicationMessage> {
    let mut bytes = vec![b'I'];
    bytes.extend(1_u32.to_be_bytes());
    bytes.push(b'N');
    bytes.extend(1_u16.to_be_bytes());
    bytes.push(tag);
    if matches!(tag, b't' | b'b') {
        bytes.extend(i32::try_from(value.len())?.to_be_bytes());
        bytes.extend(value);
    }
    Ok(postgres_replication::protocol::LogicalReplicationMessage::parse(&bytes.into())?)
}

#[test]
fn float8_nan_poisoning_prevents_partial_commit() -> anyhow::Result<()> {
    let mut decoder = with_relation();
    decoder
        .relations
        .get_mut(&1)
        .ok_or_else(|| anyhow::anyhow!("missing fixture relation"))?
        .float_columns
        .push(0);
    decoder.begin(1)?;
    decoder.message(&insert_value(b't', b"-0")?, 10)?;
    let error = decoder
        .message(&insert_value(b't', b"NaN")?, 10)
        .err()
        .ok_or_else(|| anyhow::anyhow!("accepted lossy float8 payload"))?;
    assert!(error.to_string().contains("requires binary source transport"));
    assert!(decoder.commit("0/1".into(), "0/2".into()).is_err());
    Ok(())
}

fn with_relation() -> Decoder {
    let mut decoder = Decoder::default();
    decoder.relations.insert(
        1,
        super::Relation {
            schema: "source".into(),
            table: "rows".into(),
            columns: vec!["id".into()],
            float_columns: Vec::new(),
        },
    );
    decoder
}

#[test]
fn reject_missing_context_and_transaction_limit() -> anyhow::Result<()> {
    let message = insert(b't')?;
    assert!(Decoder::default().message(&message, 10).is_err());
    let mut decoder = with_relation();
    assert!(decoder.message(&message, 10).is_err());
    let mut decoder = with_relation();
    decoder.begin(1)?;
    decoder.message(&message, 1)?;
    assert!(decoder.message(&message, 1).is_err());
    Ok(())
}

#[test]
fn unsupported_tuple_encodings_and_column_mismatch_fail_closed() -> anyhow::Result<()> {
    for tag in [b'u', b'b'] {
        let mut decoder = with_relation();
        decoder.begin(1)?;
        assert!(decoder.message(&insert(tag)?, 10).is_err());
    }
    let mut decoder = with_relation();
    decoder.begin(1)?;
    decoder
        .relations
        .get_mut(&1)
        .ok_or_else(|| anyhow::anyhow!("missing fixture relation"))?
        .columns
        .clear();
    assert!(decoder.message(&insert(b't')?, 10).is_err());
    Ok(())
}

#[test]
fn source_byte_budget_failure_cannot_commit_partial_transaction() -> anyhow::Result<()> {
    let mut decoder = with_relation();
    decoder.limits.output_bytes = 1;
    decoder.begin(1)?;
    assert!(decoder.message(&insert(b't')?, 10).is_err());
    assert!(decoder.commit("0/1".into(), "0/2".into()).is_err());
    assert!(decoder.message(&insert(b't')?, 10).is_err());
    let mut decoder = with_relation();
    decoder.limits.record_bytes = 1;
    decoder.begin(2)?;
    assert!(decoder.message(&insert(b't')?, 10).is_err());
    assert!(decoder.commit("0/3".into(), "0/4".into()).is_err());
    Ok(())
}

#[test]
fn contiguous_fields_preserve_sorted_nullable_row_identity() -> anyhow::Result<()> {
    use super::Row;
    let mut row: Row = serde_json::from_str(r#"{"z":"text","a":null}"#)?;
    assert_eq!(serde_json::to_string(&row)?, r#"{"a":null,"z":"text"}"#);
    assert_eq!(serde_json::to_string(&Row::new())?, "{}");
    assert!(serde_json::from_str::<Row>("[]").is_err());
    let before = row.clone();
    assert_eq!(row.insert("a".into(), Some(String::new())), Some(None));
    assert!(row > before);
    row.remove("z");
    assert_eq!(row, Row::from([("a".into(), Some(String::new()))]));
    Ok(())
}
