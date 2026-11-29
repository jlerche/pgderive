use super::*;
#[test]
fn untyped_source_and_worker_errors_never_echo_private_details() {
    let error = anyhow::anyhow!("postgresql://private:password@host/db");
    for diagnostic in [
        classify(&error, true),
        classify(&error, false),
        connection(),
        timeout(),
        stopped(),
    ] {
        let value = serde_json::to_string(&diagnostic).unwrap_or_default();
        assert!(!value.contains("password"));
        assert!(diagnostic.position.is_none());
    }
    let query = error.context(pgderive::worker::QueryValidation);
    assert_eq!(classify(&query, true).category, "query");
    assert_eq!(classify(&query, false).category, "worker");
    assert_eq!(
        timeout().response().0,
        axum::http::StatusCode::UNPROCESSABLE_ENTITY
    );
}

#[tokio::test]
async fn real_postgres_codes_and_only_original_submitted_positions_are_exposed()
-> anyhow::Result<()> {
    let (_fixture, client) = crate::test_postgres::fixture().await?;
    let sql = "SELECT '😀'::text,\n unknown_diagnostic_column";
    let error = match client.prepare(sql).await {
        Err(error) => anyhow::Error::from(error),
        Ok(_) => anyhow::bail!("Expected missing-column error"),
    };
    let source = classify(&error, true);
    assert_eq!(source.category, "source_setup");
    assert!(source.position.is_none());
    assert!(!source.message.contains("unknown_diagnostic_column"));
    let error = error
        .context(pgderive::worker::SubmittedSql)
        .context(pgderive::worker::QueryValidation);
    let query = classify(&error, true);
    assert_eq!(query.sqlstate.as_deref(), Some("42703"));
    let prefix = sql
        .split("unknown_diagnostic_column")
        .next()
        .ok_or_else(|| anyhow::anyhow!("missing SQL prefix"))?;
    assert_eq!(
        query.position,
        Some(u32::try_from(prefix.chars().count())? + 1)
    );
    assert_eq!(classify(&error, false).category, "worker");
    assert!(classify(&error, false).position.is_none());
    client.batch_execute("SET statement_timeout='10ms'").await?;
    let timeout_error = match client.query_one("SELECT pg_sleep(1)", &[]).await {
        Err(error) => anyhow::Error::from(error),
        Ok(_) => anyhow::bail!("Expected statement timeout"),
    };
    assert_eq!(classify(&timeout_error, true).category, "timeout");
    client.batch_execute("SET statement_timeout=0; CREATE FUNCTION diagnostic_internal() RETURNS int LANGUAGE plpgsql AS $$BEGIN RETURN unknown_internal_column; END$$").await?;
    let nested = match client.query_one("SELECT diagnostic_internal()", &[]).await {
        Err(error) => anyhow::Error::from(error)
            .context(pgderive::worker::SubmittedSql)
            .context(pgderive::worker::QueryValidation),
        Ok(_) => anyhow::bail!("Expected internal query error"),
    };
    assert!(classify(&nested, true).position.is_none());
    client.batch_execute("SET statement_timeout=0; CREATE TABLE private_diagnostic(id int); CREATE ROLE diagnostic_reader; SET ROLE diagnostic_reader").await?;
    let permission = match client
        .query_one("SELECT * FROM private_diagnostic", &[])
        .await
    {
        Err(error) => anyhow::Error::from(error),
        Ok(_) => anyhow::bail!("Expected permission error"),
    };
    assert_eq!(classify(&permission, true).category, "permissions");
    Ok(())
}
