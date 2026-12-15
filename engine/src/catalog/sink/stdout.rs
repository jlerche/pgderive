//! Diagnostic SQL transport. Printed attempts are not atomic with `PostgreSQL` COMMIT.
use anyhow::Result;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

/// Selected result transport, persisted in the destination binding.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SinkOutput {
    /// Maintain an owned ordinary `PostgreSQL` table.
    #[default]
    Postgres,
    /// Print attempted `PostgreSQL` DML and parameters without executing it.
    Stdout,
}
pub(super) fn emit(context: &Value, sql: &str, payload: &Value, occurrences: u64) -> Result<()> {
    crate::diagnostics::emit(&event(context, sql, payload, occurrences), None)
}
fn event(context: &Value, sql: &str, payload: &Value, occurrences: u64) -> Value {
    json!({
        "event":"sink_batch", "version":1, "status":"attempted",
        "context":context, "sql":sql, "parameters":[payload], "occurrences":occurrences
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::diagnostics::write_line;
    use std::io;
    #[test]
    fn bindings_roundtrip_explicit_output_modes() -> Result<()> {
        let value = json!({"table":"results","columns":[],"output":"postgres","primary_key":[]});
        let mut sink: crate::catalog::Sink = serde_json::from_value(value.clone())?;
        assert_eq!(sink.output, SinkOutput::Postgres);
        assert_eq!(serde_json::to_value(&sink)?, value);
        sink.output = SinkOutput::Stdout;
        assert_eq!(serde_json::to_value(&sink)?["output"], "stdout");
        assert!(serde_json::from_value::<SinkOutput>(json!("invalid")).is_err());
        Ok(())
    }
    #[test]
    fn preserves_parameters_and_reports_write_failures() -> Result<()> {
        let payload = json!([[[null, ["1.00", "a'\n🙂"]], 2]]);
        let mut buffer = Vec::new();
        let batch = event(&json!({"time":2}), "INSERT $1", &payload, 2);
        write_line(&mut buffer, &batch, None)?;
        let event: Value = serde_json::from_slice(&buffer)?;
        assert_eq!(event["parameters"], json!([payload]));
        assert_eq!(event["status"], "attempted");
        assert!(buffer.ends_with(b"\n"));
        assert!(write_line(&mut io::sink(), &batch, None).is_ok());
        assert!(write_line(&mut io::Cursor::new(&mut [0_u8; 0][..]), &batch, None).is_err());
        Ok(())
    }
}
