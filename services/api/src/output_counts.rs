//! Bounded background measurements, independent of dashboard polling frequency.
use crate::{credentials, execution, results};
use anyhow::Result;
use serde_json::{Value, json};
use tokio_postgres::Row;

pub const AGE: &str = "EXTRACT(epoch FROM clock_timestamp()-(output_count->>'cached_at')::timestamptz)::double precision AS count_age_seconds";
const DUE: &str = "q.operation='run' AND q.state IN ('running','paused','failed') AND (q.state='running' OR q.operational->>'end_lsn' IS NOT NULL) AND (q.output_count IS NULL OR q.output_count->>'generation'<>q.generation::text OR (q.output_count->>'checked_at')::timestamptz < clock_timestamp()-($1::bigint * interval '1 millisecond'))";

pub fn summary(row: &Row) -> Value {
    project(
        row.get("output_count"),
        row.get("generation"),
        row.get("count_age_seconds"),
    )
}

fn project(cache: Option<Value>, generation: i64, age: Option<f64>) -> Value {
    let Some(cache) = cache.filter(|value| value["generation"].as_i64() == Some(generation)) else {
        return json!({"ready":false,"status":"pending","row_count":null,"measured_at":null,"end_lsn":null,"age_seconds":null});
    };
    let failed = cache["failed"].as_bool() == Some(true);
    let ready = cache["row_count"].as_str().is_some();
    let status = if failed {
        "unavailable"
    } else if age.is_some_and(|age| (0.0..90.0).contains(&age)) {
        "fresh"
    } else {
        "stale"
    };
    json!({"ready":ready,"status":status,"row_count":cache["row_count"],"measured_at":cache["measured_at"],"end_lsn":cache["end_lsn"],"age_seconds":age,"checked_at":cache["checked_at"]})
}

pub async fn monitor(dsn: String, interval_ms: u32) {
    let interval = std::time::Duration::from_millis(u64::from(interval_ms));
    let interval_ms = i64::from(interval_ms);
    loop {
        if collect(&dsn, interval_ms).await.is_err() {
            // Errors may contain source credentials. Keep this diagnostic generic.
            eprintln!("Output count collection could not complete");
        }
        tokio::time::sleep(interval).await;
    }
}

async fn collect(dsn: &str, interval_ms: i64) -> Result<()> {
    let mut database = execution::connect(dsn).await?;
    let rows = database
        .query(
            &format!("SELECT q.id FROM maintained_queries q WHERE {DUE} ORDER BY q.id"),
            &[&interval_ms],
        )
        .await?;
    for row in rows {
        let id = row.get("id");
        if refresh(&mut database, id, interval_ms).await.is_err() {
            eprintln!("Output count metadata update failed for query {id}");
        }
    }
    Ok(())
}

async fn refresh(database: &mut pgderive::SqlConnection, id: i64, interval_ms: i64) -> Result<()> {
    let tx = database.transaction().await?;
    tx.batch_execute("SET LOCAL statement_timeout='7s'; SET LOCAL lock_timeout='1s'")
        .await?;
    // A transaction-scoped lock serializes collectors across API replicas. No
    // query row lock is held during source IO; lifecycle updates remain available.
    let locked: bool = tx
        .query_one("SELECT pg_try_advisory_xact_lock(-758274121::bigint)", &[])
        .await?
        .get(0);
    if !locked {
        return Ok(());
    }
    let Some(row) = tx.query_opt(&format!("SELECT q.generation,c.revision,c.credential,c.organization_id AS credential_org,c.id AS credential_id FROM maintained_queries q JOIN connections c ON c.id=q.connection_id AND c.organization_id=q.organization_id WHERE q.id=$2 AND {DUE}"), &[&interval_ms,&id]).await? else {
        return Ok(());
    };
    let generation: i64 = row.get("generation");
    let revision: i64 = row.get("revision");
    let measured = match credentials::source(&row) {
        Ok(dsn) => results::count_snapshot(&dsn, id).await.ok(),
        Err(_) => None,
    };
    // Serialize the short metadata publication with credential replacement. This
    // lock comes after source IO and follows rotation's connection-before-query
    // order; EXISTS alone could read an old revision from its statement snapshot.
    let connection: i64 = row.get("credential_id");
    if tx
        .query_opt(
            "SELECT id FROM connections WHERE id=$1 AND revision=$2 FOR SHARE",
            &[&connection, &revision],
        )
        .await?
        .is_none()
    {
        return Ok(());
    }
    // Fence both lifecycle changes and credential replacement while source IO was
    // in flight. Old-generation or old-credential observations cannot be published.
    tx.execute("UPDATE maintained_queries q SET output_count=CASE WHEN $4::jsonb IS NULL THEN CASE WHEN output_count->>'generation'=$2::bigint::text THEN output_count ELSE '{}'::jsonb END || jsonb_build_object('generation',$2::bigint,'failed',true,'checked_at',clock_timestamp()) ELSE $4::jsonb || jsonb_build_object('generation',$2::bigint,'failed',false,'checked_at',clock_timestamp(),'cached_at',clock_timestamp()) END WHERE q.id=$1 AND q.generation=$2 AND q.operation='run' AND q.state IN ('running','paused','failed') AND EXISTS(SELECT 1 FROM connections c WHERE c.id=q.connection_id AND c.organization_id=q.organization_id AND c.revision=$3)", &[&id,&generation,&revision,&measured]).await?;
    tx.commit().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::project;
    use serde_json::json;

    #[test]
    fn generation_age_and_failures_are_explicit_without_coercing_counts() {
        let cache = json!({"generation":2,"row_count":"9007199254740993","measured_at":"snapshot","end_lsn":"0/ABC","failed":false});
        assert_eq!(project(None, 2, None)["status"], "pending");
        assert!(
            !project(Some(cache.clone()), 3, Some(1.0))["ready"]
                .as_bool()
                .unwrap_or(true)
        );
        let fresh = project(Some(cache.clone()), 2, Some(1.0));
        assert_eq!(fresh["status"], "fresh");
        assert_eq!(fresh["row_count"], "9007199254740993");
        assert_eq!(fresh["end_lsn"], "0/ABC");
        assert_eq!(
            project(Some(cache.clone()), 2, Some(-1.0))["status"],
            "stale"
        );
        assert_eq!(
            project(Some(cache.clone()), 2, Some(90.0))["status"],
            "stale"
        );
        assert_eq!(project(Some(cache.clone()), 2, None)["status"], "stale");
        let mut unavailable = cache;
        unavailable["failed"] = json!(true);
        let failed = project(Some(unavailable), 2, Some(1.0));
        assert_eq!(failed["status"], "unavailable");
        assert_eq!(failed["row_count"], "9007199254740993");
        let empty = project(Some(json!({"generation":2,"failed":true})), 2, None);
        assert_eq!(empty["ready"], false);
        assert_eq!(empty["status"], "unavailable");
    }
}
