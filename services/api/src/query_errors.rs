//! Structured, credential-safe errors for automatic preflight and worker failures.
use axum::{Json, http::StatusCode};
use serde::Serialize;
use tokio_postgres::error::ErrorPosition;

#[derive(Clone, Serialize)]
pub struct Diagnostic {
    category: &'static str,
    code: &'static str,
    pub message: String,
    guidance: &'static str,
    sqlstate: Option<String>,
    position: Option<u32>,
    end_position: Option<u32>,
    documentation: &'static str,
}
impl Diagnostic {
    const fn new(
        category: &'static str,
        code: &'static str,
        message: String,
        guidance: &'static str,
    ) -> Self {
        Self {
            category,
            code,
            message,
            guidance,
            sqlstate: None,
            position: None,
            end_position: None,
            documentation: "/support/sql",
        }
    }
    pub fn response(self) -> crate::queries::ApiError {
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(serde_json::json!({"message":self.message,"diagnostic":self})),
        )
    }
}

pub fn connection() -> Diagnostic {
    Diagnostic::new(
        "connection",
        "source_unreachable",
        "Cannot connect to the source.".into(),
        "Check the saved connection credentials, TLS settings and network access.",
    )
}
pub fn timeout() -> Diagnostic {
    Diagnostic::new(
        "timeout",
        "validation_timeout",
        "The source did not respond in time.".into(),
        "Check source connectivity and locks, then try again.",
    )
}
pub fn stopped() -> Diagnostic {
    Diagnostic::new(
        "worker",
        "worker_stopped",
        "The query worker stopped.".into(),
        "Check source access and worker health before retrying. Existing committed results are preserved.",
    )
}

pub fn classify(error: &anyhow::Error, validation: bool) -> Diagnostic {
    let query = validation
        && error
            .downcast_ref::<pgderive::worker::QueryValidation>()
            .is_some();
    let submitted = validation
        && error
            .downcast_ref::<pgderive::worker::SubmittedSql>()
            .is_some();
    let postgres = error
        .chain()
        .find_map(|cause| cause.downcast_ref::<tokio_postgres::Error>());
    let database = postgres.and_then(tokio_postgres::Error::as_db_error);
    let code = database.map(|error| error.code().code());
    let mut diagnostic = match code {
        Some("42501" | "28000" | "28P01") => Diagnostic::new(
            "permissions",
            "source_permissions",
            "The source role does not have the required access.".into(),
            "Check source credentials, table privileges and replication permissions.",
        ),
        Some("57014" | "55P03") => timeout(),
        Some(code) if code.starts_with("08") => connection(),
        _ if postgres.is_some() && database.is_none() => connection(),
        _ if query => Diagnostic::new(
            "query",
            "query_rejected",
            if submitted {
                database.map_or_else(
                    || "PostgreSQL rejected this query.".into(),
                    |error| error.message().into(),
                )
            } else if database.is_none() {
                format!("{error:#}")
            } else {
                "Could not resolve this query against PostgreSQL.".into()
            },
            "Review the SQL and supported-query contract before submitting again.",
        ),
        _ if validation => Diagnostic::new(
            "source_setup",
            "source_setup_required",
            "The source is not ready for maintained queries.".into(),
            "Check the publication, primary keys, REPLICA IDENTITY FULL, wal_level and source-role access in connection details.",
        ),
        _ => Diagnostic::new(
            "worker",
            "execution_failed",
            "Could not start or maintain this query.".into(),
            "Check source access and worker logs. Retry continues the recorded operation; changing the query requires Edit and rebuild.",
        ),
    };
    diagnostic.sqlstate = code.map(str::to_owned);
    if submitted
        && let Some(ErrorPosition::Original(position)) =
            database.and_then(tokio_postgres::error::DbError::position)
    {
        diagnostic.position = Some(*position);
    } else if query && let Some(span) = error.downcast_ref::<pgderive::compiler::SourceSpan>() {
        diagnostic.position = Some(span.start);
        diagnostic.end_position = Some(span.end);
    }
    diagnostic
}

#[cfg(test)]
mod tests;
