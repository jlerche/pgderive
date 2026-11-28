//! Customer-safe projection of the engine's production status contract.
use serde_json::{Value, json};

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
}
