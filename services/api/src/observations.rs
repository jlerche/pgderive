//! Customer-safe projection of the engine's production status contract.
use serde_json::{Value, json};

// Carry the idle window across observations of the same slot and published LSN.
pub const RECORD_RUNNING: &str = "
    UPDATE maintained_queries
    SET state=$2, error=NULL, error_diagnostic=NULL, heartbeat=now(),
        operational=(
            SELECT $3::jsonb || jsonb_build_object(
                'publication_unchanged_since', since,
                'idle_wal_warning', COALESCE(
                    clock_timestamp()-since >= interval '15 minutes'
                    AND ($3::jsonb->>'retained_wal_bytes')::numeric >= 67108864,
                    false))
            FROM (SELECT CASE
                WHEN $2 <> 'running' OR $3::jsonb->>'slot_name' IS NULL
                    OR $3::jsonb->>'end_lsn' IS NULL THEN NULL
                WHEN state='running'
                    AND operational->>'slot_name' = $3::jsonb->>'slot_name'
                    AND operational->>'end_lsn' = $3::jsonb->>'end_lsn'
                    THEN COALESCE((operational->>'publication_unchanged_since')::timestamptz,
                                  observed_at, clock_timestamp())
                ELSE clock_timestamp()
            END AS since) AS idle
        ),
        observed_at=clock_timestamp()
    WHERE id=$1 AND generation=$4 AND desired_state='running'";

pub fn summary(status: &Value) -> Value {
    let health = &status["health"];
    let worker = &health["worker"];
    let source = &health["observation"];
    let progress = &status["progress"];
    // Do not return registration/binding/configuration or arbitrary diagnostics.
    json!({
        "source_observed_at":source["observed_at"],
        "ready_at_observation":health["ready"],
        "phase":worker["diagnostics"]["phase"],
        "heartbeat_at":worker["heartbeat_at"],
        "heartbeat_recent":worker["recent"],
        "owner_live":worker["owner_live"],
        "fence_current":worker["fence_current"],
        "logical_time":progress["logical_time"].as_u64().map(|time| time.to_string()),
        "commit_lsn":if progress["xid"].is_null() { Value::Null } else { progress["commit_lsn"].clone() },
        "source_commit_at":progress["source_commit_at"],
        "publication_sample_at":progress["publication_sample_at"],
        "publication_history":status["publication_history"],
        "end_lsn":progress["end_lsn"],
        "checkpoint_lsn":progress["checkpoint_lsn"],
        "resume_lsn":progress["resume_lsn"],
        "wal_distance_bytes":source["backlog_wal_bytes"],
        "slot_active":source["slot"]["active"],
        "slot_name":source["slot"]["name"],
        "slot_wal_status":source["slot"]["wal_status"],
        "retained_wal_bytes":source["slot"]["retained_wal_bytes"],
        "alerts":health["alerts"],
    })
}

#[cfg(test)]
mod tests {
    use super::summary;
    use serde_json::json;

    #[test]
    fn only_published_progress_and_allowed_health_fields_leave_the_worker() {
        let value = summary(&json!({
            "registration":{"password":"private"},
            "progress":{"xid":12,"logical_time":9_007_199_254_740_993_u64,"commit_lsn":"0/100","end_lsn":"0/110"},
            "health":{"ready":false,"alerts":["heartbeat_stale"],
                "worker":{"diagnostics":{"phase":"publishing","secret":"private"}},
                "observation":{"backlog_wal_bytes":"9007199254740993"}}
        }));
        assert_eq!(value["logical_time"], "9007199254740993");
        assert_eq!(value["wal_distance_bytes"], "9007199254740993");
        assert_eq!(value["commit_lsn"], "0/100");
        assert_eq!(value["phase"], "publishing");
        assert!(!value.to_string().contains("private"));
        assert!(summary(&json!({}))["end_lsn"].is_null());
        assert!(summary(&json!({"progress":{"commit_lsn":"0/100","end_lsn":"0/100","xid":null}}))["commit_lsn"].is_null());
    }

    #[tokio::test]
    async fn idle_retention_requires_elapsed_time_and_resets_on_progress() -> anyhow::Result<()> {
        let (_fixture, client) = crate::test_postgres::fixture().await?;
        client
            .batch_execute(
                "
            CREATE TEMP TABLE maintained_queries (
                id bigint, state text, heartbeat timestamptz, error text, error_diagnostic jsonb,
                operational jsonb, observed_at timestamptz, generation bigint, desired_state text
            );
            INSERT INTO maintained_queries (id,state,generation,desired_state)
            VALUES (1,'running',1,'running')",
            )
            .await?;
        let check = client
            .prepare("SELECT operational->'idle_wal_warning' FROM maintained_queries")
            .await?;
        let record = client.prepare(super::RECORD_RUNNING).await?;
        for (slot, lsn, bytes, backdate, warning) in [
            ("first", "0/42", "67108864", false, false),
            ("first", "0/42", "67108863", true, false),
            ("first", "0/42", "67108864", false, true),
            ("first", "0/43", "67108864", false, false),
            ("first", "0/43", "67108864", true, true),
            ("second", "0/43", "67108864", false, false),
        ] {
            if backdate {
                client.execute(
                    "UPDATE maintained_queries SET operational=jsonb_set(operational, '{publication_unchanged_since}', to_jsonb(clock_timestamp()-interval '16 minutes'))", &[],
                ).await?;
            }
            let sample = json!({"slot_name":slot,"end_lsn":lsn,"retained_wal_bytes":bytes});
            client
                .execute(&record, &[&1_i64, &"running", &sample, &1_i64])
                .await?;
            let result: serde_json::Value = client.query_one(&check, &[]).await?.try_get(0)?;
            assert_eq!(result, warning, "sample {sample}");
        }
        Ok(())
    }
}
