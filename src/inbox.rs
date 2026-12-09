//! Durable ingress is independent of routing. A single processor owns fan-out.
use crate::{admin, config, db, engine, error, ApiResult, App};
use axum::{
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    Json,
};
use serde_json::{json, Value};
use sqlx::Row;
use std::time::Duration;
use tokio::sync::watch;
use uuid::Uuid;
pub const STORED_BYTES: &str = "SELECT stored_bytes FROM capacity_global WHERE singleton=1";
// Charge each destination for its complete outbound payload, even when the original
// bytes are shared. Include retained deliveries so completed history is bounded too.
pub const DESTINATION_BYTES: &str =
    "SELECT coalesce((SELECT stored_bytes FROM capacity_destination WHERE destination=?),0)";

pub async fn run(a: App, mut stop: watch::Receiver<bool>) {
    loop {
        if *stop.borrow() {
            break;
        }
        let delay = match process(&a).await {
            Ok(true) => 10,
            Ok(false) => next_wait(&a).await.unwrap_or(5000),
            Err(e) => {
                tracing::error!(error=%e,"inbox processing error");
                2000
            }
        };
        tokio::select! {_=tokio::time::sleep(Duration::from_millis(delay))=>{},_=a.inbox_wake.notified()=>{},_=stop.changed()=>{}}
    }
}
async fn next_wait(a: &App) -> anyhow::Result<u64> {
    let due: Option<i64> = sqlx::query_scalar(
        "SELECT min(processing_next_at) FROM events WHERE processing_state='pending'",
    )
    .fetch_one(&a.pool)
    .await?;
    Ok(due.map_or(30000, |at| ((at - db::now()).clamp(1, 30) * 1000) as u64))
}
async fn process(a: &App) -> anyhow::Result<bool> {
    let Some(r)=sqlx::query("SELECT e.id,e.source,e.event_type,e.body,e.config_revision,c.body AS config FROM events e JOIN config_revisions c ON c.revision=e.config_revision WHERE e.processing_state='pending' AND e.processing_next_at<=? ORDER BY e.created_at,e.id LIMIT 1").bind(db::now()).fetch_optional(&a.pool).await? else{return Ok(false)};
    let id: String = r.get("id");
    let source: String = r.get("source");
    let kind: String = r.get("event_type");
    let body: Vec<u8> = r.get("body");
    let cfg: config::Integrations = serde_json::from_str(&r.get::<String, _>("config"))?;
    let revision: i64 = r.get("config_revision");
    let payload: Value = serde_json::from_slice(&body)?;
    let plan = engine::plan(&cfg, &source, &kind, &payload, a.cfg.max_payload_bytes);
    let mut tx = a.pool.begin().await?;
    // First statement acquires writer lock and fences concurrent admin changes.
    let changed=sqlx::query("UPDATE events SET processing_state='processed',processing_error=NULL,processing_next_at=0 WHERE id=? AND processing_state='pending'").bind(&id).execute(&mut *tx).await?.rows_affected();
    if changed == 0 {
        return Ok(true);
    }
    let plan = match plan {
        Ok(p) => p,
        Err(_) => {
            sqlx::query("UPDATE events SET processing_state='failed',processing_error='route mapping failed or conflicting outputs' WHERE id=?").bind(&id).execute(&mut *tx).await?;
            tx.commit().await?;
            return Ok(true);
        }
    };
    // Persist admitted destinations independently. A pending event keeps its
    // immutable routing revision until every original delivery exists.
    let mut deferred = false;
    let mut permanent = false;
    let mut pending: i64 =
        sqlx::query_scalar("SELECT pending FROM capacity_global WHERE singleton=1")
            .fetch_one(&mut *tx)
            .await?;
    let mut stored: i64 = sqlx::query_scalar(STORED_BYTES).fetch_one(&mut *tx).await?;
    let now = db::now();
    for (target, mapped) in plan {
        // A durable receipt survives DLQ discard and delivery retention.
        let exists: i64 = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM fanout_receipts WHERE event_id=? AND destination=?)",
        )
        .bind(&id)
        .bind(&target)
        .fetch_one(&mut *tx)
        .await?;
        if exists != 0 {
            continue;
        }
        let d = cfg
            .destinations
            .get(&target)
            .ok_or_else(|| anyhow::anyhow!("missing snapshot destination"))?;
        let snapshot = serde_json::to_string(d)?;
        let extra = snapshot.len() as i64 + mapped.as_ref().map_or(0, |b| b.len() as i64);
        let charge = mapped.as_ref().map_or(body.len(), |b| b.len()) as i64 + snapshot.len() as i64;
        if charge > a.cfg.destination_byte_limit(&target) || extra > a.cfg.max_stored_bytes {
            permanent = true;
            continue;
        }
        let n: i64 = sqlx::query_scalar(
            "SELECT coalesce((SELECT outstanding FROM capacity_destination WHERE destination=?),0)",
        )
        .bind(&target)
        .fetch_one(&mut *tx)
        .await?;
        let bytes: i64 = sqlx::query_scalar(DESTINATION_BYTES)
            .bind(&target)
            .fetch_one(&mut *tx)
            .await?;
        if n >= a.cfg.destination_pending_limit(&target)
            || bytes.saturating_add(charge) > a.cfg.destination_byte_limit(&target)
            || pending >= a.cfg.max_pending
            || stored.saturating_add(extra) > a.cfg.max_stored_bytes
            || !crate::resilience::storage_admits(a, &mut tx).await
        {
            deferred = true;
            continue;
        }
        let did = Uuid::new_v4().to_string();
        let endpoint = crate::resilience::endpoint_key(&target, &d.url);
        let window = d.retry_window_seconds.unwrap_or(a.cfg.retry_window_seconds);
        let base = d.retry_base_seconds.unwrap_or(a.cfg.retry_base_seconds);
        let cap = d
            .retry_cap_seconds
            .unwrap_or(a.cfg.retry_cap_seconds)
            .max(base);
        sqlx::query("INSERT INTO deliveries(id,event_id,destination,state,max_attempts,next_at,updated_at,destination_snapshot,config_revision_snapshot,retry_deadline,retry_base,retry_cap,retry_window,endpoint_key) VALUES(?,?,?,'pending',?,?,?,?,?,?,?,?,?,?)").bind(&did).bind(&id).bind(&target).bind(i64::from(d.max_attempts)).bind(now).bind(now).bind(snapshot).bind(revision).bind(now+window).bind(base).bind(cap).bind(window).bind(endpoint).execute(&mut *tx).await?;
        if let Some(b) = mapped {
            sqlx::query("INSERT INTO delivery_payloads(delivery_id,body) VALUES(?,?)")
                .bind(&did)
                .bind(b)
                .execute(&mut *tx)
                .await?;
        }
        pending += 1;
        stored += extra;
    }
    if deferred {
        sqlx::query("UPDATE events SET processing_state='pending',processing_error='waiting for delivery capacity',processing_next_at=? WHERE id=?").bind(now+30).bind(&id).execute(&mut *tx).await?;
    } else if permanent {
        sqlx::query("UPDATE events SET processing_state='failed',processing_error='one or more destinations exceed configured capacity' WHERE id=?").bind(&id).execute(&mut *tx).await?;
    }
    tx.commit().await?;
    a.delivery_wake.notify_waiters();
    a.delivery_wake.notify_one();
    Ok(true)
}
pub async fn list(State(a): State<App>, h: HeaderMap) -> ApiResult {
    admin(&a, &h)?;
    let rows=sqlx::query("SELECT id,source,event_type,processing_state,processing_error,processing_next_at,config_revision,created_at FROM events ORDER BY CASE processing_state WHEN 'failed' THEN 0 WHEN 'pending' THEN 1 ELSE 2 END,created_at DESC,id LIMIT 100").fetch_all(&a.pool).await?;
    let items:Vec<_>=rows.iter().map(|r|json!({"id":r.get::<String,_>("id"),"source":r.get::<String,_>("source"),"event":r.get::<String,_>("event_type"),"state":r.get::<String,_>("processing_state"),"error":r.get::<Option<String>,_>("processing_error"),"next_at":r.get::<i64,_>("processing_next_at"),"revision":r.get::<Option<i64>,_>("config_revision"),"created_at":r.get::<i64,_>("created_at")})).collect();
    Ok((
        [("cache-control", "no-store")],
        Json(json!({"items":items})),
    )
        .into_response())
}
pub async fn reprocess(State(a): State<App>, Path(id): Path<String>, h: HeaderMap) -> ApiResult {
    admin(&a, &h)?;
    let snapshot = a.integrations.read().await;
    let mut tx = a.pool.begin().await?;
    sqlx::query(
        "INSERT INTO config_revisions(revision,body) VALUES(?,?) ON CONFLICT(revision) DO NOTHING",
    )
    .bind(snapshot.revision)
    .bind(serde_json::to_string(&snapshot.integrations).map_err(|_| {
        error(
            StatusCode::SERVICE_UNAVAILABLE,
            "configuration serialization failed",
        )
    })?)
    .execute(&mut *tx)
    .await?;
    let n=sqlx::query("UPDATE events SET processing_state='pending',processing_error=NULL,processing_next_at=0,config_revision=CASE WHEN EXISTS(SELECT 1 FROM fanout_receipts WHERE event_id=events.id) THEN config_revision ELSE ? END WHERE id=? AND processing_state='failed'").bind(snapshot.revision).bind(&id).execute(&mut *tx).await?.rows_affected();
    if n == 0 {
        return Err(error(StatusCode::CONFLICT, "event is not failed"));
    }
    let stored: i64 = sqlx::query_scalar(STORED_BYTES).fetch_one(&mut *tx).await?;
    if stored > a.cfg.max_stored_bytes {
        return Err(error(
            StatusCode::SERVICE_UNAVAILABLE,
            "event capacity exceeded",
        ));
    }
    tx.commit().await?;
    a.inbox_wake.notify_one();
    Ok((
        StatusCode::ACCEPTED,
        Json(json!({"id":id,"state":"pending"})),
    )
        .into_response())
}
