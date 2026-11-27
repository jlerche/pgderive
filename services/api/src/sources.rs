//! Read-only catalog discovery; engine activation remains the compatibility authority.
use crate::{
    AppState, execution, organization_user,
    queries::{ApiError, error},
};
use axum::{
    Json,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::time::Duration;

#[derive(Default, Deserialize)]
pub struct Filter {
    #[serde(default)]
    q: String,
    publication: Option<String>,
}

pub async fn get(
    State(state): State<AppState>,
    Path((org, id)): Path<(String, i64)>,
    Query(filter): Query<Filter>,
    headers: HeaderMap,
) -> Result<Json<Value>, ApiError> {
    organization_user(&org, &headers).map_err(|s| error(s, "Organization access denied."))?;
    if filter.q.len() > 256 || filter.publication.as_ref().is_some_and(|p| p.len() > 63) {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "Catalog filter is too long.",
        ));
    }
    let row = state
        .database
        .query_opt(
            "SELECT credential,organization_id AS credential_org,id AS credential_id FROM connections WHERE organization_id=$1 AND id=$2",
            &[&org, &id],
        )
        .await
        .map_err(|_| {
            error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Could not load connection.",
            )
        })?
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "Connection not found."))?;
    let dsn = crate::credentials::source(&row).map_err(|_| {
        error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Stored credentials are unavailable.",
        )
    })?;
    match tokio::time::timeout(Duration::from_secs(6), inspect(&dsn, &filter)).await {
        Ok(Ok(value)) => Ok(Json(value)),
        _ => Err(error(
            StatusCode::BAD_GATEWAY,
            "Source catalog is unavailable. Check source access, TLS trust, and catalog permissions.",
        )),
    }
}

async fn inspect(dsn: &str, filter: &Filter) -> anyhow::Result<Value> {
    let mut client = execution::connect(dsn).await?;
    let tx = client
        .build_transaction()
        .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .await?;
    tx.batch_execute("SET LOCAL statement_timeout='2s'; SET LOCAL lock_timeout='500ms'")
        .await?;
    let observation = tx
        .query_one(
            "SELECT to_jsonb(clock_timestamp())#>>'{}',current_database()",
            &[],
        )
        .await?;
    let observed: String = observation.try_get(0)?;
    let database: String = observation.try_get(1)?;
    let publications=tx.query("SELECT jsonb_build_object('name',p.pubname,'all_tables',p.puballtables,'insert',p.pubinsert,'update',p.pubupdate,'delete',p.pubdelete,'truncate',p.pubtruncate,'via_partition_root',p.pubviaroot,'schema_scope',EXISTS(SELECT 1 FROM pg_catalog.pg_publication_namespace pn WHERE pn.pnpubid=p.oid),'filtered_tables',EXISTS(SELECT 1 FROM pg_catalog.pg_publication_rel pr WHERE pr.prpubid=p.oid AND (pr.prqual IS NOT NULL OR pr.prattrs IS NOT NULL))) FROM pg_catalog.pg_publication p ORDER BY p.pubname",&[]).await?.iter().map(|r|r.try_get::<_,Value>(0)).collect::<Result<Vec<_>,_>>()?;
    let mut tables = tx
        .query(TABLES, &[&filter.q, &filter.publication])
        .await?
        .iter()
        .map(|r| r.try_get::<_, Value>(0))
        .collect::<Result<Vec<_>, _>>()?;
    let truncated = tables.len() > 200;
    tables.truncate(200);
    tx.commit().await?;
    Ok(
        json!({"tables":tables,"publications":publications,"observed_at":observed,"database":database,"truncated":truncated}),
    )
}
const TABLES: &str = r"
SELECT jsonb_build_object('id',c.oid::text,'schema',n.nspname,'name',c.relname,
 'kind',c.relkind::text,'persistence',c.relpersistence::text,'replica_identity',c.relreplident::text,
 'inherited',EXISTS(SELECT 1 FROM pg_catalog.pg_inherits i WHERE i.inhrelid=c.oid OR i.inhparent=c.oid),
 'column_count',(SELECT count(*) FROM pg_catalog.pg_attribute a WHERE a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped),
 'columns',COALESCE((SELECT jsonb_agg(jsonb_build_object('name',a.attname,'type',pg_catalog.format_type(a.atttypid,a.atttypmod),'nullable',NOT a.attnotnull,'generated',a.attgenerated<>'') ORDER BY a.attnum) FROM (SELECT * FROM pg_catalog.pg_attribute WHERE attrelid=c.oid AND attnum>0 AND NOT attisdropped ORDER BY attnum LIMIT 64) a),'[]'::jsonb),
 'publications',COALESCE((SELECT jsonb_agg(jsonb_build_object('name',pt.pubname,'row_filter',pt.rowfilter,'column_list',pr.prattrs IS NOT NULL) ORDER BY pt.pubname) FROM pg_catalog.pg_publication_tables pt JOIN pg_catalog.pg_publication p ON p.pubname=pt.pubname LEFT JOIN pg_catalog.pg_publication_rel pr ON pr.prpubid=p.oid AND pr.prrelid=c.oid WHERE pt.schemaname=n.nspname AND pt.tablename=c.relname),'[]'::jsonb))
FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
WHERE c.relkind IN ('r','p') AND n.nspname NOT IN ('pg_catalog','information_schema')
 AND n.nspname !~ '^pg_(toast|temp)'
 AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_class owned WHERE owned.relnamespace=n.oid AND owned.relname='pgderive_tenant_owner') AND has_schema_privilege(n.oid,'USAGE') AND has_table_privilege(c.oid,'SELECT')
 AND strpos(lower(n.nspname||'.'||c.relname),lower($1))>0
 AND ($2::text IS NULL OR EXISTS(SELECT 1 FROM pg_catalog.pg_publication_tables pt WHERE pt.pubname=$2 AND pt.schemaname=n.nspname AND pt.tablename=c.relname))
ORDER BY n.nspname,c.relname,c.oid LIMIT 201
";
