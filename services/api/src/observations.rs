//! Customer-safe projection of the engine's production status contract.
use serde_json::{Value, json};

pub const WAL_WARNING_BYTES: i64 = 64 * 1024 * 1024;

// Never copy SQL, connection details, arbitrary errors or publication history into alerts.
pub const MONITOR: &str = "
    SELECT id,credential,revision,organization_id AS credential_org,id AS credential_id,
        ARRAY(SELECT jsonb_build_object(
            'id', q.id, 'state', q.state, 'desired', q.desired_state,
            'stale', COALESCE(q.observed_at,q.created_at) < now()-interval '10 seconds',
            'slot_name', q.operational->'slot_name',
            'alerts', q.operational->'alerts',
            'safe_wal_size', q.operational->'safe_wal_size',
            'idle_wal_warning', q.operational->'idle_wal_warning')
          FROM maintained_queries q
          WHERE q.connection_id=c.id AND q.organization_id=c.organization_id) AS observations
    FROM connections c ORDER BY id";

fn inactive(query: &Value) -> bool {
    query["stale"] == true || matches!(query["state"].as_str(), Some("paused" | "failed"))
}

pub async fn report(connection: i64, queries: &[Value], dsn: &str) {
    // Paused and failed workers cannot report growing WAL. Poll their assigned
    // slots together, including running queries whose observations have expired.
    let names = queries
        .iter()
        .filter(|q| inactive(q))
        .filter_map(|q| q["slot_name"].as_str().map(str::to_owned))
        .collect::<Vec<_>>();
    let slots = crate::connection_slots::observe(dsn, &names)
        .await
        .unwrap_or_default();
    for query in queries {
        let alerts = alerts(query, &slots);
        if !alerts.is_empty() {
            eprintln!(
                "{}",
                json!({"event":"pgderive_alert", "connection_id":connection,
                "query_id":query["id"], "alerts":alerts})
            );
        }
    }
}

fn alerts<'a>(query: &'a Value, slots: &[Value]) -> Vec<&'a str> {
    let mut alerts = vec![];
    if query["state"] == "failed" {
        alerts.push("worker_failed");
    } else if query["desired"] == "running" && query["stale"] == true {
        alerts.push("observation_stale");
    }
    if !inactive(query) && query["state"] == "running" {
        if let Some(codes) = query["alerts"].as_array() {
            alerts.extend(codes.iter().filter_map(Value::as_str));
        }
        if query["idle_wal_warning"] == true {
            alerts.push("idle_wal_warning");
        }
    }
    let wal = if inactive(query) {
        if !query["slot_name"].is_string() {
            return alerts;
        }
        let Some(slot) = slots.iter().find(|slot| slot["name"] == query["slot_name"]) else {
            alerts.push("slot_observation_unavailable");
            return alerts;
        };
        if slot["exists"] != true {
            alerts.push("slot_missing");
        } else if !slot["invalidation_reason"].is_null() {
            alerts.push("slot_invalidated");
        } else if !matches!(slot["wal_status"].as_str(), Some("reserved" | "extended")) {
            alerts.push("slot_wal_unsafe");
        }
        if bytes(&slot["retained_wal_bytes"]).is_some_and(|n| n >= WAL_WARNING_BYTES) {
            alerts.push("wal_retention");
        }
        slot
    } else {
        query
    };
    if bytes(&wal["safe_wal_size"]).is_some_and(|n| n <= WAL_WARNING_BYTES) {
        alerts.push("wal_headroom_low");
    }
    alerts
}

fn bytes(value: &Value) -> Option<i64> {
    value.as_str()?.parse().ok()
}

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
    // A published query still owns its registered name if the physical slot
    // disappears. Before activation, there may legitimately be no slot.
    let slot_name = if progress.is_null() {
        &source["slot"]["name"]
    } else {
        &status["registration"]["slot_name"]
    };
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
        "slot_name":slot_name,
        "slot_wal_status":source["slot"]["wal_status"],
        "safe_wal_size":source["slot"]["safe_wal_size"],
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
            "registration":{"password":"private","slot_name":"assigned"},
            "progress":{"xid":12,"logical_time":9_007_199_254_740_993_u64,"commit_lsn":"0/100","end_lsn":"0/110"},
            "health":{"ready":false,"alerts":["heartbeat_stale"],
                "worker":{"diagnostics":{"phase":"publishing","secret":"private"}},
                "observation":{"backlog_wal_bytes":"9007199254740993"}}
        }));
        assert_eq!(value["logical_time"], "9007199254740993");
        assert_eq!(value["wal_distance_bytes"], "9007199254740993");
        assert_eq!(value["commit_lsn"], "0/100");
        assert_eq!(value["phase"], "publishing");
        assert_eq!(value["slot_name"], "assigned");
        assert!(!value.to_string().contains("private"));
        assert!(summary(&json!({}))["end_lsn"].is_null());
        assert!(summary(&json!({"progress":{"commit_lsn":"0/100","end_lsn":"0/100","xid":null}}))["commit_lsn"].is_null());
    }

    #[test]
    fn running_alerts_expire_and_paused_slots_use_live_wal() {
        let mut query = json!({"state":"running", "desired":"running", "stale":false,
            "slot_name":"owned", "alerts":["wal_backlog"], "idle_wal_warning":true,
            "safe_wal_size":"67108865"});
        assert_eq!(
            super::alerts(&query, &[]),
            ["wal_backlog", "idle_wal_warning"]
        );
        query["state"] = json!("provisioning");
        assert!(super::alerts(&query, &[]).is_empty());
        query["state"] = json!("running");
        query["stale"] = json!(true);
        assert_eq!(
            super::alerts(&query, &[]),
            ["observation_stale", "slot_observation_unavailable"]
        );
        query["state"] = json!("paused");
        query["desired"] = json!("paused");
        let mut slot = json!({"name":"owned", "exists":true, "wal_status":"extended",
            "safe_wal_size":"67108864", "retained_wal_bytes":"67108864"});
        let check = |slot| super::alerts(&query, &[json!({"name":"other"}), slot]);
        assert_eq!(check(slot.clone()), ["wal_retention", "wal_headroom_low"]);
        slot["retained_wal_bytes"] = json!("67108863");
        slot["safe_wal_size"] = json!(null);
        assert!(check(slot.clone()).is_empty());
        slot["invalidation_reason"] = json!("wal_removed");
        assert_eq!(check(slot), ["slot_invalidated"]);
        assert_eq!(
            check(json!({"name":"owned","exists":false})),
            ["slot_missing"]
        );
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
