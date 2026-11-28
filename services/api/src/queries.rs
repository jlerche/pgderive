use crate::{AppState, connections::check_origin, organization_user};
use axum::{
    Json,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
};
use serde::{Deserialize, Serialize};
use std::time::Duration;
use tokio_postgres::Row;

pub const SCHEMA: &str = "
    CREATE TABLE IF NOT EXISTS maintained_queries (
        id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
        organization_id text NOT NULL,
        connection_id bigint NOT NULL REFERENCES connections(id),
        name text NOT NULL,
        sql_text text NOT NULL,
        publication text NOT NULL,
        state text NOT NULL CHECK(state IN ('provisioning','running','failed')),
        error text,
        heartbeat timestamptz,
        created_at timestamptz NOT NULL DEFAULT now()
    );
    ALTER TABLE maintained_queries ADD COLUMN IF NOT EXISTS operational jsonb;
    ALTER TABLE maintained_queries ADD COLUMN IF NOT EXISTS error_diagnostic jsonb;
    ALTER TABLE maintained_queries ADD COLUMN IF NOT EXISTS output_count jsonb;
    ALTER TABLE maintained_queries ADD COLUMN IF NOT EXISTS observed_at timestamptz;
    ALTER TABLE maintained_queries ADD COLUMN IF NOT EXISTS created_by text;
    ALTER TABLE maintained_queries ADD COLUMN IF NOT EXISTS desired_state text NOT NULL DEFAULT 'running' CHECK(desired_state IN ('running','paused'));
    ALTER TABLE maintained_queries ADD COLUMN IF NOT EXISTS generation bigint NOT NULL DEFAULT 1 CHECK(generation>0);
    ALTER TABLE maintained_queries DROP CONSTRAINT IF EXISTS maintained_queries_state_check;
    ALTER TABLE maintained_queries ADD CONSTRAINT maintained_queries_state_check CHECK(state IN ('provisioning','running','failed','pausing','paused','rebuilding','deleting','restarting'));
    ALTER TABLE maintained_queries ADD COLUMN IF NOT EXISTS operation text NOT NULL DEFAULT 'run' CHECK(operation IN ('run','rebuild','delete'));
    ALTER TABLE maintained_queries ADD COLUMN IF NOT EXISTS pending_definition jsonb;
    CREATE INDEX IF NOT EXISTS maintained_queries_organization ON maintained_queries(organization_id, id);";

#[derive(Deserialize)]
pub struct NewQuery {
    connection_id: i64,
    name: String,
    sql: String,
    publication: String,
}

#[derive(Serialize)]
pub struct Query {
    id: i64,
    connection_id: i64,
    connection_name: String,
    connection_endpoint: serde_json::Value,
    name: String,
    sql: String,
    publication: String,
    state: String,
    generation: i64,
    operation: String,
    pending_definition: Option<serde_json::Value>,
    error: Option<String>,
    error_diagnostic: Option<serde_json::Value>,
    created_at: String,
    created_by: Option<String>,
    destination_table: String,
    operational: Option<serde_json::Value>,
    output_count: serde_json::Value,
    observation_age_seconds: Option<f64>,
}

pub type ApiError = (StatusCode, Json<serde_json::Value>);
pub fn error(status: StatusCode, message: &str) -> ApiError {
    (status, Json(serde_json::json!({"message":message})))
}
fn query(row: &Row) -> Query {
    Query {
        id: row.get("id"),
        created_at: row.get("created_at_text"),
        created_by: row.get("created_by"),
        destination_table: format!("{}.results", crate::execution::catalog(row.get("id"))),
        operational: row.get("operational"),
        output_count: crate::output_counts::summary(row),
        observation_age_seconds: row.get("observation_age_seconds"),
        connection_name: row.get("connection_name"),
        connection_endpoint: row.get("connection_endpoint"),
        connection_id: row.get("connection_id"),
        name: row.get("name"),
        sql: row.get("sql_text"),
        publication: row.get("publication"),
        state: row.get("observed_state"),
        generation: row.get("generation"),
        operation: row.get("operation"),
        pending_definition: row.get("pending_definition"),
        error: row.get("error"),
        error_diagnostic: row.get("error_diagnostic"),
    }
}
const SELECT: &str = "SELECT id,created_by,connection_id,name,sql_text,publication,generation,operation,
    pending_definition,error,error_diagnostic,output_count,{OPERATIONAL} AS operational,{COUNT_AGE}, (to_jsonb(created_at)#>>'{}') AS created_at_text,
    EXTRACT(epoch FROM clock_timestamp()-observed_at)::double precision AS observation_age_seconds, (SELECT c.name FROM connections c WHERE c.id=maintained_queries.connection_id AND c.organization_id=maintained_queries.organization_id) AS connection_name, (SELECT c.endpoint FROM connections c WHERE c.id=maintained_queries.connection_id AND c.organization_id=maintained_queries.organization_id) AS connection_endpoint, CASE WHEN state IN ('running','provisioning') AND
    COALESCE(heartbeat,created_at) < now()-interval '10 seconds' THEN 'recovering' ELSE state END AS observed_state
    FROM maintained_queries WHERE organization_id=$1";

fn select(include_history: bool) -> String {
    let operational = if include_history {
        "operational"
    } else {
        "operational - 'publication_history'"
    };
    SELECT
        .replace("{COUNT_AGE}", crate::output_counts::AGE)
        .replace("{OPERATIONAL}", operational)
}

pub async fn list(
    State(state): State<AppState>,
    Path(org): Path<String>,
    headers: HeaderMap,
) -> Result<Json<Vec<Query>>, StatusCode> {
    organization_user(&org, &headers)?;
    let rows = state
        .database
        .query(&format!("{} ORDER BY id", select(false)), &[&org])
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(Json(rows.iter().map(query).collect()))
}

pub async fn detail(
    State(state): State<AppState>,
    Path((org, id)): Path<(String, i64)>,
    headers: HeaderMap,
) -> Result<Json<Query>, StatusCode> {
    organization_user(&org, &headers)?;
    let row = state
        .database
        .query_opt(&format!("{} AND id=$2", select(true)), &[&org, &id])
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .ok_or(StatusCode::NOT_FOUND)?;
    Ok(Json(query(&row)))
}

pub async fn create(
    State(state): State<AppState>,
    Path(org): Path<String>,
    headers: HeaderMap,
    Json(input): Json<NewQuery>,
) -> Result<(StatusCode, Json<Query>), ApiError> {
    let user =
        organization_user(&org, &headers).map_err(|s| error(s, "Organization access denied."))?;
    check_origin(&state, &headers).map_err(|s| error(s, "Request origin denied."))?;
    let name = input.name.trim();
    if name.is_empty()
        || name.chars().count() > 100
        || input.sql.trim().is_empty()
        || input.sql.len() > 65536
        || input.publication.is_empty()
        || input.publication.len() > 63
    {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "Enter a query name, publication, and SQL within the form limits.",
        ));
    }
    let mut database = crate::execution::connect(&state.database_url)
        .await
        .map_err(|_| {
            error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Could not open metadata connection.",
            )
        })?;
    let transaction = database.transaction().await.map_err(|_| {
        error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Could not start query creation.",
        )
    })?;
    transaction
        .batch_execute("SET LOCAL lock_timeout='2s'")
        .await
        .map_err(|_| {
            error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Could not configure query creation.",
            )
        })?;
    let row = transaction
        .query_opt(
            "SELECT credential,organization_id AS credential_org,id AS credential_id FROM connections WHERE organization_id=$1 AND id=$2 FOR SHARE",
            &[&org, &input.connection_id],
        )
        .await
        .map_err(|_| {
            error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Could not load connection.",
            )
        })?
        .ok_or_else(|| {
            error(
                StatusCode::NOT_FOUND,
                "The selected connection is unavailable.",
            )
        })?;
    let dsn = crate::credentials::source(&row).map_err(|_| {
        error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Stored credentials are unavailable.",
        )
    })?;
    match tokio::time::timeout(
        Duration::from_secs(15),
        inspect(&dsn, &input.sql, &input.publication),
    )
    .await
    {
        Ok(Ok(())) => {}
        Ok(Err(diagnostic)) => return Err(diagnostic.response()),
        Err(_) => return Err(crate::query_errors::timeout().response()),
    }
    let row = transaction.query_one("INSERT INTO maintained_queries(organization_id,connection_id,name,sql_text,publication,state,created_by) VALUES($1,$2,$3,$4,$5,'provisioning',$6) RETURNING *, NULL::double precision AS count_age_seconds, (to_jsonb(created_at)#>>'{}') AS created_at_text, NULL::double precision AS observation_age_seconds, state AS observed_state, (SELECT c.name FROM connections c WHERE c.id=$2) AS connection_name, (SELECT c.endpoint FROM connections c WHERE c.id=$2 AND c.organization_id=$1) AS connection_endpoint",
        &[&org,&input.connection_id,&name,&input.sql,&input.publication,&user]).await
        .map_err(|_| error(StatusCode::INTERNAL_SERVER_ERROR,"Could not create query."))?;
    transaction.commit().await.map_err(|_| {
        error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Query creation could not be confirmed. Refresh before retrying.",
        )
    })?;
    Ok((StatusCode::ACCEPTED, Json(query(&row))))
}

pub async fn inspect(
    dsn: &str,
    sql: &str,
    publication: &str,
) -> Result<(), crate::query_errors::Diagnostic> {
    let mut client = crate::execution::connect(dsn)
        .await
        .map_err(|_| crate::query_errors::connection())?;
    pgderive::worker::validate_draft(&mut client, sql, publication)
        .await
        .map(|_| ())
        .map_err(|error| crate::query_errors::classify(&error, true))
}

pub async fn publications(
    State(state): State<AppState>,
    Path((org, id)): Path<(String, i64)>,
    headers: HeaderMap,
) -> Result<Json<Vec<String>>, StatusCode> {
    organization_user(&org, &headers)?;
    let row = state
        .database
        .query_opt(
            "SELECT credential,organization_id AS credential_org,id AS credential_id FROM connections WHERE organization_id=$1 AND id=$2",
            &[&org, &id],
        )
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .ok_or(StatusCode::NOT_FOUND)?;
    let dsn = crate::credentials::source(&row).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let rows = tokio::time::timeout(Duration::from_secs(5), async {
        let client = crate::execution::connect(&dsn).await?;
        crate::connection_diagnostics::publications(&client)
            .await
            .map_err(anyhow::Error::from)
    })
    .await
    .map_err(|_| StatusCode::BAD_GATEWAY)?
    .map_err(|_| StatusCode::BAD_GATEWAY)?;
    Ok(Json(rows))
}
