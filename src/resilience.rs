use crate::{admin, db, error, ApiResult, App};
use axum::{
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    Json,
};
use serde::Deserialize;
use serde_json::json;
use sqlx::Row;
pub fn endpoint_key(name: &str, url: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut digest = Sha256::new();
    digest.update(name.as_bytes());
    digest.update([0]);
    digest.update(url.as_bytes());
    hex::encode(digest.finalize())
}

pub fn disk_ok(a: &App) -> bool {
    let parent = a
        .cfg
        .database
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(std::path::Path::new("."));
    fs2::available_space(parent).is_ok_and(|n| n >= a.cfg.min_free_bytes)
}
// Account for reusable SQLite pages instead of treating the file high-water
// mark as live data. The filesystem free-space reserve remains independent.
pub async fn storage_admits(a: &App, conn: &mut sqlx::SqliteConnection) -> bool {
    if !disk_ok(a) {
        return false;
    }
    let used: Result<i64, _> = sqlx::query_scalar(
        "SELECT (p.page_count-f.freelist_count)*s.page_size FROM pragma_page_count p,pragma_freelist_count f,pragma_page_size s",
    )
    .fetch_one(conn)
    .await;
    let Ok(used) = used else { return false };
    let sidecars = ["-wal", "-shm"].iter().try_fold(0u64, |sum, suffix| {
        let mut path = a.cfg.database.as_os_str().to_os_string();
        path.push(suffix);
        match std::fs::metadata(path) {
            Ok(meta) => Some(sum.saturating_add(meta.len())),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Some(sum),
            Err(_) => None,
        }
    });
    sidecars.is_some_and(|n| n.saturating_add(used.max(0) as u64) < a.cfg.max_database_bytes)
}
pub async fn list(State(a): State<App>, h: HeaderMap) -> ApiResult {
    admin(&a, &h)?;
    let now = db::now();
    let current = a.integrations.read().await;
    let names: std::collections::HashMap<String, String> = current
        .integrations
        .destinations
        .iter()
        .map(|(name, d)| (name.clone(), endpoint_key(name, &d.url)))
        .collect();
    drop(current);
    let rows=sqlx::query("SELECT n.destination,coalesce(c.paused,0) AS paused,coalesce(ec.failures,0) AS failures,coalesce(ec.open_until,0) AS open_until FROM (SELECT destination FROM destination_control UNION SELECT destination FROM deliveries UNION SELECT key AS destination FROM json_each(?)) n LEFT JOIN destination_control c ON c.destination=n.destination LEFT JOIN endpoint_circuit ec ON ec.endpoint_key=(SELECT value FROM json_each(?) WHERE key=n.destination) ORDER BY n.destination").bind(serde_json::to_string(&names).unwrap_or_else(|_|"{}".into())).bind(serde_json::to_string(&names).unwrap_or_else(|_|"{}".into())).fetch_all(&a.pool).await?;
    let items:Vec<_>=rows.iter().map(|r|{let until:i64=r.get("open_until");json!({"destination":r.get::<String,_>("destination"),"paused":r.get::<bool,_>("paused"),"failures":r.get::<i64,_>("failures"),"open_until":until,"circuit":if until>now {"open"}else if until>0 {"half_open"}else{"closed"}})}).collect();
    Ok((
        [("cache-control", "no-store")],
        Json(json!({"items":items,"disk_ok":disk_ok(&a),"min_free_bytes":a.cfg.min_free_bytes})),
    )
        .into_response())
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Control {
    paused: bool,
}
pub async fn control(
    State(a): State<App>,
    Path(name): Path<String>,
    h: HeaderMap,
    Json(c): Json<Control>,
) -> ApiResult {
    admin(&a, &h)?;
    let cfg = a.integrations.read().await;
    if !cfg.integrations.destinations.contains_key(&name)
        && sqlx::query_scalar::<_, i64>(
            "SELECT EXISTS(SELECT 1 FROM deliveries WHERE destination=?)",
        )
        .bind(&name)
        .fetch_one(&a.pool)
        .await?
            == 0
    {
        return Err(error(StatusCode::NOT_FOUND, "unknown destination"));
    }
    let mut tx = a.pool.begin().await?;
    sqlx::query("INSERT INTO destination_control(destination,paused) VALUES(?,?) ON CONFLICT(destination) DO UPDATE SET paused=excluded.paused").bind(&name).bind(c.paused).execute(&mut *tx).await?;
    sqlx::query("INSERT INTO operational_audit(at,action,target) VALUES(?,?,?)")
        .bind(db::now())
        .bind(if c.paused { "pause" } else { "resume" })
        .bind(&name)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    a.delivery_wake.notify_one();
    Ok(Json(json!({"destination":name,"paused":c.paused})).into_response())
}
pub async fn discard(State(a): State<App>, Path(id): Path<String>, h: HeaderMap) -> ApiResult {
    admin(&a, &h)?;
    let mut tx = a.pool.begin().await?;
    let n = sqlx::query("DELETE FROM deliveries WHERE id=? AND state='dead'")
        .bind(&id)
        .execute(&mut *tx)
        .await?
        .rows_affected();
    if n == 0 {
        return Err(error(StatusCode::CONFLICT, "delivery is not dead"));
    }
    sqlx::query("INSERT INTO operational_audit(at,action,target) VALUES(?,'discard_dead',?)")
        .bind(db::now())
        .bind(&id)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    a.inbox_wake.notify_one();
    Ok(Json(json!({"id":id,"discarded":true})).into_response())
}

// A read transaction makes the export internally consistent even during concurrent discard.
pub async fn export_dead(State(a): State<App>, Path(id): Path<String>, h: HeaderMap) -> ApiResult {
    admin(&a, &h)?;
    let mut tx = a.pool.begin().await?;
    let r=sqlx::query("SELECT d.id,d.event_id,d.destination,d.state,d.attempts,d.max_attempts,d.last_error,d.updated_at,d.parent_delivery_id,d.config_revision_snapshot,e.source,e.event_type,e.external_id,e.created_at,e.body AS original,coalesce(p.body,e.body) AS outbound FROM deliveries d JOIN events e ON e.id=d.event_id LEFT JOIN delivery_payloads p ON p.delivery_id=d.id WHERE d.id=? AND d.state='dead'").bind(&id).fetch_optional(&mut *tx).await?.ok_or(error(StatusCode::NOT_FOUND,"dead delivery not found"))?;
    let attempts=sqlx::query("SELECT attempt,at,outcome,success,duration_ms,http_status FROM delivery_attempts WHERE delivery_id=? ORDER BY id").bind(&id).fetch_all(&mut *tx).await?;
    let history:Vec<_>=attempts.iter().map(|t|json!({"attempt":t.get::<i64,_>("attempt"),"at":t.get::<i64,_>("at"),"outcome":t.get::<String,_>("outcome"),"success":t.get::<Option<bool>,_>("success"),"duration_ms":t.get::<Option<i64>,_>("duration_ms"),"http_status":t.get::<Option<i64>,_>("http_status")})).collect();
    use base64::Engine;
    let encode =
        |key: &str| base64::engine::general_purpose::STANDARD.encode(r.get::<Vec<u8>, _>(key));
    let result = json!({"format":"hookflow-dlq-v1","id":id,"event_id":r.get::<String,_>("event_id"),"destination":r.get::<String,_>("destination"),"state":r.get::<String,_>("state"),"source":r.get::<String,_>("source"),"event":r.get::<String,_>("event_type"),"external_id":r.get::<String,_>("external_id"),"created_at":r.get::<i64,_>("created_at"),"updated_at":r.get::<i64,_>("updated_at"),"attempts":r.get::<i64,_>("attempts"),"max_attempts":r.get::<i64,_>("max_attempts"),"last_error":r.get::<Option<String>,_>("last_error"),"parent_delivery_id":r.get::<Option<String>,_>("parent_delivery_id"),"config_revision":r.get::<Option<i64>,_>("config_revision_snapshot"),"original_base64":encode("original"),"outbound_base64":encode("outbound"),"history":history});
    tx.commit().await?;
    Ok(([("cache-control", "no-store")], Json(result)).into_response())
}
