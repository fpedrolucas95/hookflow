use crate::{config, db, App};
use sqlx::Row;
use std::time::Duration;
use tokio::sync::watch;

pub async fn run(a: App, mut stop: watch::Receiver<bool>) {
    loop {
        if *stop.borrow() {
            break;
        }
        let delay = match process(&a).await {
            Ok(true) => Duration::from_millis(10),
            Ok(false) => next_wait(&a).await.unwrap_or(Duration::from_secs(5)),
            Err(e) => {
                tracing::error!(error=%e,"worker database error");
                Duration::from_secs(2)
            }
        };
        tokio::select! { _=tokio::time::sleep(delay)=>{}, _=a.delivery_wake.notified()=>{}, _=stop.changed()=>{} }
    }
}
pub async fn maintenance(a: App, mut stop: watch::Receiver<bool>) {
    loop {
        if *stop.borrow() {
            break;
        }
        a.lab.expire();
        a.egress.expire();
        if let Err(e) = cleanup(&a).await {
            tracing::error!(error=%e,"cleanup failed");
        }
        tokio::select! { _=tokio::time::sleep(Duration::from_secs(60))=>{}, _=stop.changed()=>{} }
    }
}
async fn cleanup(a: &App) -> anyhow::Result<()> {
    sqlx::query("DELETE FROM admin_sessions WHERE expires_at<=?")
        .bind(db::now())
        .execute(&a.pool)
        .await?;
    let cutoff = db::now() - a.cfg.retention_days * 86400;
    // Keep dead letters until replay; prune successful and unrouted events only.
    sqlx::query("DELETE FROM events WHERE id IN (SELECT e.id FROM events e WHERE e.processing_state='processed' AND e.created_at<? AND NOT EXISTS(SELECT 1 FROM deliveries d WHERE d.event_id=e.id AND (d.state!='delivered' OR d.updated_at>=?)) LIMIT 500)").bind(cutoff).bind(cutoff).execute(&a.pool).await?;
    sqlx::query("DELETE FROM deduplication_keys WHERE (source,external_id) IN (SELECT source,external_id FROM deduplication_keys k WHERE expires_at<=? AND NOT EXISTS(SELECT 1 FROM events e WHERE e.id=k.event_id) ORDER BY expires_at LIMIT 500)").bind(db::now()).execute(&a.pool).await?;
    // Keep the newest 10,000 operational records; remove at most 500 per pass.
    sqlx::query("DELETE FROM operational_audit WHERE id IN (SELECT id FROM operational_audit WHERE id < (SELECT id FROM operational_audit ORDER BY id DESC LIMIT 1 OFFSET 9999) ORDER BY id LIMIT 500)").execute(&a.pool).await?;
    sqlx::query("DELETE FROM config_revisions WHERE NOT EXISTS(SELECT 1 FROM events e WHERE e.config_revision=config_revisions.revision) AND revision!=(SELECT revision FROM integration_config WHERE singleton=1)").execute(&a.pool).await?;
    if let Some(days) = a.cfg.failure_retention_days {
        let failed_cutoff = db::now() - days * 86400;
        sqlx::query("DELETE FROM events WHERE id IN (SELECT id FROM events WHERE processing_state='failed' AND created_at<? AND NOT EXISTS(SELECT 1 FROM deliveries WHERE event_id=events.id) LIMIT 500)").bind(failed_cutoff).execute(&a.pool).await?;
        sqlx::query("DELETE FROM deliveries WHERE id IN (SELECT id FROM deliveries WHERE state='dead' AND updated_at<? LIMIT 500)").bind(failed_cutoff).execute(&a.pool).await?;
    }
    let current = a.integrations.read().await;
    let names: Vec<_> = current.integrations.destinations.keys().collect();
    let names = serde_json::to_string(&names)?;
    for sql in [
        "DELETE FROM destination_schedule WHERE destination NOT IN (SELECT value FROM json_each(?)) AND NOT EXISTS(SELECT 1 FROM deliveries WHERE destination=destination_schedule.destination) AND NOT EXISTS(SELECT 1 FROM events WHERE processing_state IN ('pending','failed'))",
        "DELETE FROM destination_control WHERE destination NOT IN (SELECT value FROM json_each(?)) AND NOT EXISTS(SELECT 1 FROM deliveries WHERE destination=destination_control.destination) AND NOT EXISTS(SELECT 1 FROM events WHERE processing_state IN ('pending','failed'))",
    ] {
        sqlx::query(sql).bind(&names).execute(&a.pool).await?;
    }
    sqlx::query("DELETE FROM endpoint_circuit WHERE NOT EXISTS(SELECT 1 FROM deliveries d WHERE d.endpoint_key=endpoint_circuit.endpoint_key) AND open_until<=?").bind(db::now()).execute(&a.pool).await?;
    // Reclaim reusable WAL disk space; never VACUUM in the worker loop.
    sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
        .execute(&a.pool)
        .await?;
    Ok(())
}
// The next due time includes retry deadlines, circuit reopening and expired leases.
async fn next_wait(a: &App) -> anyhow::Result<Duration> {
    let due: Option<i64> = sqlx::query_scalar("SELECT min(due) FROM (SELECT lease_until AS due FROM deliveries WHERE state='running' UNION ALL SELECT CASE WHEN attempts>=max_attempts THEN 0 ELSE retry_deadline END AS due FROM deliveries WHERE state='pending' UNION ALL SELECT max(d.next_at,coalesce(ec.open_until,0)) AS due FROM deliveries d LEFT JOIN destination_control c ON c.destination=d.destination LEFT JOIN endpoint_circuit ec ON ec.endpoint_key=d.endpoint_key WHERE d.state='pending' AND d.attempts<d.max_attempts AND coalesce(c.paused,0)=0 AND NOT EXISTS(SELECT 1 FROM deliveries r WHERE r.destination=d.destination AND r.state='running'))").fetch_one(&a.pool).await?;
    let seconds = due.map_or(30, |at| (at - db::now()).clamp(1, 30));
    Ok(Duration::from_secs(seconds as u64))
}
async fn process(a: &App) -> anyhow::Result<bool> {
    let now = db::now();
    let available:i64=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM deliveries d WHERE (d.state='running' AND d.lease_until<=?1) OR (d.state='pending' AND (d.retry_deadline<=?1 OR d.attempts>=d.max_attempts)) OR (d.state='pending' AND d.next_at<=?1 AND d.attempts<d.max_attempts AND NOT EXISTS(SELECT 1 FROM destination_control c WHERE c.destination=d.destination AND c.paused=1) AND NOT EXISTS(SELECT 1 FROM endpoint_circuit ec WHERE ec.endpoint_key=d.endpoint_key AND ec.open_until>?1) AND NOT EXISTS(SELECT 1 FROM deliveries r WHERE r.destination=d.destination AND r.state='running')))").bind(now).fetch_one(&a.pool).await?;
    if available == 0 {
        return Ok(false);
    }
    let token = uuid::Uuid::new_v4().to_string();
    let mut tx = a.pool.begin().await?;
    sqlx::query(include_str!("../sql/recover.sql"))
        .bind(now)
        .execute(&mut *tx)
        .await?;
    sqlx::query("UPDATE deliveries SET state='dead',updated_at=?,last_error='retry window expired' WHERE id IN (SELECT id FROM deliveries WHERE state='pending' AND (retry_deadline<=? OR attempts>=max_attempts) LIMIT 500)").bind(now).bind(now).execute(&mut *tx).await?;
    let row = sqlx::query(include_str!("../sql/claim.sql"))
        .bind(now)
        .bind(&token)
        .fetch_optional(&mut *tx)
        .await?;
    if let Some(r) = &row {
        let dest: String = r.get("destination");
        sqlx::query("INSERT INTO destination_schedule(destination,last_claim) VALUES(?,(SELECT coalesce(max(last_claim),0)+1 FROM destination_schedule)) ON CONFLICT(destination) DO UPDATE SET last_claim=excluded.last_claim").bind(dest).execute(&mut *tx).await?;
    }
    tx.commit().await?;
    let Some(r) = row else { return Ok(false) };
    let id: String = r.get("id");
    // Failed finalization leaves an expiring lease, never an unbounded recovery loop.
    finish(a, &r, &id).await?;
    Ok(true)
}
async fn finish(a: &App, r: &sqlx::sqlite::SqliteRow, id: &str) -> anyhow::Result<()> {
    let event_id: String = r.get("event_id");
    let dest: String = r.get("destination");
    let endpoint: String = r.get("endpoint_key");
    let attempts: i64 = r.get("attempts");
    let max: i64 = r.get("max_attempts");
    let e=sqlx::query("SELECT e.source,e.event_type,coalesce(p.body,e.body) AS body FROM events e LEFT JOIN delivery_payloads p ON p.delivery_id=? WHERE e.id=?").bind(id).bind(&event_id).fetch_one(&a.pool).await?;
    let source: String = e.get("source");
    let kind: String = e.get("event_type");
    let body: Vec<u8> = e.get("body");
    let started = std::time::Instant::now();
    let snapshot: Option<String> = r.get("destination_snapshot");
    let DeliveryOutcome {
        ok,
        retry,
        message,
        http_status,
        retry_after,
    } = send(
        a,
        DeliveryRequest {
            name: &dest,
            snapshot: snapshot.as_deref(),
            id,
            attempt_id: &r.get::<String, _>("lease_token"),
            event_id: &event_id,
            source: &source,
            kind: &kind,
            body,
        },
    )
    .await;
    let duration_ms = started.elapsed().as_millis().min(i64::MAX as u128) as i64;
    let attempt = attempts;
    let now = db::now();
    let delay = retry_delay(
        attempt,
        retry_after,
        r.get("retry_base"),
        r.get("retry_cap"),
    );
    let deadline: i64 = r.get("retry_deadline");
    let state = if ok {
        "delivered"
    } else if retry && attempt < max && now + delay < deadline {
        "pending"
    } else {
        "dead"
    };
    let token: String = r.get("lease_token");
    let mut tx = a.pool.begin().await?;
    let n = sqlx::query(include_str!("../sql/finish.sql"))
        .bind(state)
        .bind(now + delay)
        .bind(if ok { None } else { Some(message.as_str()) })
        .bind(now)
        .bind(id)
        .bind(token)
        .execute(&mut *tx)
        .await?
        .rows_affected();
    if n == 0 {
        tracing::warn!(delivery=%id,"expired or superseded lease; outcome unknown");
        return Ok(());
    }
    sqlx::query("INSERT INTO delivery_attempts(delivery_id,attempt,at,outcome,success,duration_ms,http_status) VALUES(?,?,?,?,?,?,?)").bind(id).bind(attempt).bind(now).bind(&message).bind(ok).bind(duration_ms).bind(http_status).execute(&mut *tx).await?;
    if ok {
        sqlx::query("INSERT INTO endpoint_circuit(endpoint_key,failures,open_until) VALUES(?,0,0) ON CONFLICT(endpoint_key) DO UPDATE SET failures=0,open_until=0").bind(&endpoint).execute(&mut *tx).await?;
    } else if retry {
        sqlx::query(include_str!("../sql/circuit_failure.sql"))
            .bind(&endpoint)
            .bind(now)
            .bind(retry_after.unwrap_or(0).clamp(0, 86400))
            .bind(a.cfg.circuit_failure_threshold)
            .bind(a.cfg.circuit_cooldown_seconds)
            .execute(&mut *tx)
            .await?;
    }
    tx.commit().await?;
    a.delivery_wake.notify_one();
    if state != "pending" {
        a.inbox_wake.notify_one();
    }
    tracing::info!(delivery=%id,state,attempt,"delivery result");
    Ok(())
}
struct DeliveryRequest<'a> {
    name: &'a str,
    snapshot: Option<&'a str>,
    id: &'a str,
    attempt_id: &'a str,
    event_id: &'a str,
    source: &'a str,
    kind: &'a str,
    body: Vec<u8>,
}

struct DeliveryOutcome {
    ok: bool,
    retry: bool,
    message: String,
    http_status: Option<i64>,
    retry_after: Option<i64>,
}
impl DeliveryOutcome {
    fn failure(retry: bool, message: &str) -> Self {
        Self {
            ok: false,
            retry,
            message: message.into(),
            http_status: None,
            retry_after: None,
        }
    }
}

async fn send(a: &App, delivery: DeliveryRequest<'_>) -> DeliveryOutcome {
    let DeliveryRequest {
        name,
        snapshot,
        id,
        attempt_id,
        event_id,
        source,
        kind,
        body,
    } = delivery;
    let Some(d) = snapshot.and_then(|s| serde_json::from_str::<config::Destination>(s).ok()) else {
        return DeliveryOutcome::failure(false, "missing destination snapshot");
    };
    let managed = a.managed.read().await;
    if a.policy
        .read()
        .await
        .validate_destination(name, &d)
        .is_err()
    {
        return DeliveryOutcome::failure(false, "destination no longer authorized");
    }
    let client = match a.egress.client(&a.cfg, &d.url).await {
        Ok(c) => c,
        Err(e) => return DeliveryOutcome::failure(e.retry, e.message),
    };
    let signature = if let Some(env) = &d.signing_env {
        match crate::managed::resolve(&managed, env).and_then(|s| crate::protocol::signing_key(&s))
        {
            Ok(key) => Some(crate::protocol::sign(&key, id, db::now(), &body)),
            Err(_) => {
                return DeliveryOutcome::failure(false, "destination signing key unavailable")
            }
        }
    } else {
        None
    };
    let mut request = client
        .post(&d.url)
        .header("content-type", "application/json")
        .header("x-hookflow-delivery-id", id)
        .header("x-hookflow-message-id", id)
        .header("x-hookflow-attempt-id", attempt_id)
        .header("x-hookflow-event-id", event_id)
        .header("x-hookflow-source", source)
        .header("x-hookflow-event-type", kind)
        .header("idempotency-key", id)
        .body(body);
    if let Some((timestamp, signature)) = signature {
        request = request
            .header("webhook-id", id)
            .header("webhook-timestamp", timestamp.to_string())
            .header("webhook-signature", signature);
    }
    if let Some(env) = &d.bearer_env {
        match crate::managed::resolve(&managed, env) {
            Ok(s) => request = request.bearer_auth(s),
            Err(_) => return DeliveryOutcome::failure(false, "destination credential unavailable"),
        }
    }
    drop(managed);
    match request.send().await {
        Ok(mut r) => {
            let status = r.status();
            let retry_after = r
                .headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok())
                .and_then(|v| crate::protocol::retry_after(v, std::time::SystemTime::now()));
            // Drain small responses to enable reuse; never collect an unbounded body.
            if r.content_length().is_none_or(|n| n <= 65536) {
                let _ = tokio::time::timeout(Duration::from_secs(2), async {
                    let mut bytes = 0usize;
                    while let Ok(Some(chunk)) = r.chunk().await {
                        bytes = bytes.saturating_add(chunk.len());
                        if bytes > 65536 {
                            break;
                        }
                    }
                })
                .await;
            }
            DeliveryOutcome {
                ok: status.is_success(),
                retry: status.is_server_error() || matches!(status.as_u16(), 408 | 425 | 429),
                message: format!("HTTP {}", status.as_u16()),
                http_status: Some(i64::from(status.as_u16())),
                retry_after,
            }
        }
        Err(e) => DeliveryOutcome::failure(
            true,
            if e.is_timeout() {
                "request timeout"
            } else {
                "HTTP transport error"
            },
        ),
    }
}

fn retry_delay(attempt: i64, retry_after: Option<i64>, base: i64, cap: i64) -> i64 {
    let shift = attempt.saturating_sub(1).clamp(0, 20) as u32;
    let delay = base.saturating_mul(1i64 << shift).min(cap);
    let jitter = i64::from(uuid::Uuid::new_v4().as_bytes()[0]) * (delay / 5) / 255;
    (delay + jitter)
        .min(cap)
        .max(retry_after.unwrap_or(0).min(86400))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn retry_floor() {
        assert!(retry_delay(1, None, 10, 28800) >= 10);
        assert!(retry_delay(2, Some(120), 10, 28800) >= 120);
        assert!(retry_delay(20, None, 10, 28800) == 28800);
    }
}
