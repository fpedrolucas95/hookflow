use crate::{admin, db, error, ApiResult, App};
use axum::{
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    Json,
};
use serde::Deserialize;
use serde_json::{json, Value};
use sqlx::Row;

// Aggregate completed HTTP attempts, not manual replay markers. Retention applies.
pub async fn metrics(State(a): State<App>, h: HeaderMap) -> ApiResult {
    admin(&a, &h)?;
    let now = db::now();
    let rows = sqlx::query("SELECT d.destination, count(*) AS total, sum(t.success) AS successes, avg(t.duration_ms) AS average_ms, max(t.duration_ms) AS maximum_ms FROM delivery_attempts t JOIN deliveries d ON d.id=t.delivery_id WHERE t.at>=? AND t.at<=? AND t.success IS NOT NULL GROUP BY d.destination")
        .bind(now-86400).bind(now).fetch_all(&a.pool).await?;
    let queue = sqlx::query("SELECT destination,state,count(*) AS total,min(next_at) AS oldest FROM deliveries GROUP BY destination,state").fetch_all(&a.pool).await?;
    let last = sqlx::query("SELECT d.destination,t.at,t.success,t.duration_ms,t.http_status,t.outcome FROM delivery_attempts t JOIN deliveries d ON d.id=t.delivery_id WHERE t.id IN (SELECT max(t2.id) FROM delivery_attempts t2 JOIN deliveries d2 ON d2.id=t2.delivery_id WHERE t2.success IS NOT NULL GROUP BY d2.destination)").fetch_all(&a.pool).await?;
    let names: Vec<String> = a
        .integrations
        .read()
        .await
        .integrations
        .destinations
        .keys()
        .cloned()
        .collect();
    let mut destinations = Vec::new();
    for name in names {
        let aggregate = rows
            .iter()
            .find(|r| r.get::<String, _>("destination") == name);
        let latest = last
            .iter()
            .find(|r| r.get::<String, _>("destination") == name);
        let total = aggregate.map_or(0, |r| r.get::<i64, _>("total"));
        let successes = aggregate.map_or(0, |r| r.get::<i64, _>("successes"));
        let states:Vec<Value>=queue.iter().filter(|r|r.get::<String,_>("destination")==name).map(|r|json!({"state":r.get::<String,_>("state"),"count":r.get::<i64,_>("total"),"oldest_due_at":r.get::<i64,_>("oldest")})).collect();
        destinations.push(json!({"destination":name,"attempts_24h":total,"successes_24h":successes,"success_rate":if total>0 {Some(successes as f64/total as f64)}else{None},"average_ms":aggregate.and_then(|r|r.get::<Option<f64>,_>("average_ms")),"maximum_ms":aggregate.and_then(|r|r.get::<Option<i64>,_>("maximum_ms")),"queue":states,"last_attempt":latest.map(|r|json!({"at":r.get::<i64,_>("at"),"success":r.get::<bool,_>("success"),"duration_ms":r.get::<Option<i64>,_>("duration_ms"),"http_status":r.get::<Option<i64>,_>("http_status"),"outcome":r.get::<String,_>("outcome")}))}));
    }
    let db_path = &a.cfg.database;
    let parent = db_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(std::path::Path::new("."));
    let sizes: Vec<Value> = ["", "-wal", "-shm"].iter().map(|suffix| {let mut path=db_path.as_os_str().to_os_string();path.push(suffix);json!({"file":if suffix.is_empty(){"database"}else{suffix},"bytes":std::fs::metadata(path).ok().map(|m|m.len())})}).collect();
    let oldest: Option<i64> =
        sqlx::query_scalar("SELECT min(next_at) FROM deliveries WHERE state='pending'")
            .fetch_one(&a.pool)
            .await?;
    Ok(([("cache-control","no-store")],Json(json!({"at":now,"window_seconds":86400,"destinations":destinations,"storage":{"files":sizes,"free_bytes":fs2::available_space(parent).ok(),"total_bytes":fs2::total_space(parent).ok()},"oldest_due_delay_seconds":oldest.map(|x|(now-x).max(0))}))).into_response())
}
#[derive(Deserialize)]
pub struct DeadQuery {
    before: Option<i64>,
    before_id: Option<String>,
    destination: Option<String>,
    limit: Option<u32>,
}
pub async fn dead(State(a): State<App>, h: HeaderMap, Query(q): Query<DeadQuery>) -> ApiResult {
    admin(&a, &h)?;
    let limit = q.limit.unwrap_or(50).clamp(1, 100);
    let rows=sqlx::query("SELECT d.id,d.event_id,d.destination,d.attempts,d.updated_at,d.last_error,e.source,e.event_type FROM deliveries d JOIN events e ON e.id=d.event_id WHERE d.state='dead' AND (? IS NULL OR d.destination=?) AND (d.updated_at<? OR (d.updated_at=? AND d.id<?)) ORDER BY d.updated_at DESC,d.id DESC LIMIT ?")
        .bind(&q.destination).bind(&q.destination).bind(q.before.unwrap_or(i64::MAX)).bind(q.before.unwrap_or(i64::MAX)).bind(q.before_id.unwrap_or_default()).bind(i64::from(limit)+1).fetch_all(&a.pool).await?;
    let items:Vec<Value>=rows.iter().take(limit as usize).map(|r|json!({"id":r.get::<String,_>("id"),"event_id":r.get::<String,_>("event_id"),"destination":r.get::<String,_>("destination"),"attempts":r.get::<i64,_>("attempts"),"updated_at":r.get::<i64,_>("updated_at"),"last_error":r.get::<Option<String>,_>("last_error"),"source":r.get::<String,_>("source"),"event":r.get::<String,_>("event_type")})).collect();
    let next = if rows.len() > limit as usize {
        items
            .last()
            .map(|v| json!({"before":v["updated_at"],"before_id":v["id"]}))
    } else {
        None
    };
    Ok((
        [("cache-control", "no-store")],
        Json(json!({"items":items,"next":next})),
    )
        .into_response())
}
pub async fn retry_now(State(a): State<App>, h: HeaderMap, Path(id): Path<String>) -> ApiResult {
    admin(&a, &h)?;
    let mut tx = a.pool.begin().await?;
    let now = db::now();
    let n =
        sqlx::query("UPDATE deliveries SET next_at=?,updated_at=? WHERE id=? AND state='pending'")
            .bind(now)
            .bind(now)
            .bind(&id)
            .execute(&mut *tx)
            .await?
            .rows_affected();
    if n == 0 {
        return Err(error(StatusCode::CONFLICT, "delivery is not pending"));
    }
    sqlx::query("INSERT INTO delivery_attempts(delivery_id,attempt,at,outcome) VALUES(?,0,?,'manual expedite')").bind(&id).bind(now).execute(&mut *tx).await?;
    tx.commit().await?;
    a.delivery_wake.notify_one();
    Ok((
        StatusCode::ACCEPTED,
        Json(json!({"id":id,"state":"pending"})),
    )
        .into_response())
}
