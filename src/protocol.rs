//! Immutable redelivery and symmetric Standard Webhooks signing.
use crate::{admin, db, error, ApiResult, App};
use axum::{
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    Json,
};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use hmac::{Hmac, Mac};
use serde_json::json;
use sha2::Sha256;
use std::time::SystemTime;

pub fn signing_key(secret: &str) -> anyhow::Result<Vec<u8>> {
    let encoded = secret
        .strip_prefix("whsec_")
        .ok_or_else(|| anyhow::anyhow!("expected whsec_ signing key"))?;
    let key = STANDARD
        .decode(encoded)
        .map_err(|_| anyhow::anyhow!("invalid signing key encoding"))?;
    anyhow::ensure!(
        (24..=64).contains(&key.len()),
        "signing key must contain 24–64 decoded bytes"
    );
    Ok(key)
}
pub fn sign(key: &[u8], id: &str, timestamp: i64, body: &[u8]) -> (i64, String) {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC accepts arbitrary keys");
    mac.update(id.as_bytes());
    mac.update(b".");
    mac.update(timestamp.to_string().as_bytes());
    mac.update(b".");
    mac.update(body);
    (
        timestamp,
        format!("v1,{}", STANDARD.encode(mac.finalize().into_bytes())),
    )
}
pub fn retry_after(value: &str, now: SystemTime) -> Option<i64> {
    if let Ok(seconds) = value.parse::<u64>() {
        return Some(seconds.min(86400) as i64);
    }
    let date = httpdate::parse_http_date(value).ok()?;
    Some(
        date.duration_since(now)
            .unwrap_or_default()
            .as_secs()
            .min(86400) as i64,
    )
}
pub async fn redeliver(
    State(a): State<App>,
    Path(parent): Path<String>,
    h: HeaderMap,
) -> ApiResult {
    admin(&a, &h)?;
    if !crate::resilience::disk_ok(&a) {
        return Err(error(
            StatusCode::SERVICE_UNAVAILABLE,
            "disk reserve reached",
        ));
    }
    let id = uuid::Uuid::new_v4().to_string();
    let now = db::now();
    let mut tx = a.pool.begin().await?;
    // Dead letters can be recovered in place without duplicating stored bytes.
    let recovered = sqlx::query("UPDATE deliveries SET state='pending',attempts=0,next_at=?,retry_deadline=?+retry_window,updated_at=?,last_error=NULL,lease_token=NULL,lease_until=NULL WHERE id=? AND state='dead' AND destination_snapshot IS NOT NULL").bind(now).bind(now).bind(now).bind(&parent).execute(&mut *tx).await?.rows_affected();
    if recovered != 0 {
        let pending: i64 =
            sqlx::query_scalar("SELECT pending FROM capacity_global WHERE singleton=1")
                .fetch_one(&mut *tx)
                .await?;
        let name: String = sqlx::query_scalar("SELECT destination FROM deliveries WHERE id=?")
            .bind(&parent)
            .fetch_one(&mut *tx)
            .await?;
        let active: i64 =
            sqlx::query_scalar("SELECT outstanding FROM capacity_destination WHERE destination=?")
                .bind(&name)
                .fetch_one(&mut *tx)
                .await?;
        if pending > a.cfg.max_pending || active > a.cfg.destination_pending_limit(&name) {
            return Err(error(
                StatusCode::SERVICE_UNAVAILABLE,
                "active delivery capacity exceeded",
            ));
        }
        sqlx::query("INSERT INTO delivery_attempts(delivery_id,attempt,at,outcome) VALUES(?,0,?,'manual DLQ recovery')").bind(&parent).bind(now).execute(&mut *tx).await?;
        sqlx::query("INSERT INTO operational_audit(at,action,target) VALUES(?,'recover_dead',?)")
            .bind(now)
            .bind(&parent)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        a.delivery_wake.notify_one();
        return Ok((
            StatusCode::ACCEPTED,
            Json(json!({"id":parent,"state":"pending","recovered":true})),
        )
            .into_response());
    }
    let n = sqlx::query(include_str!("../sql/redeliver.sql"))
        .bind(&id)
        .bind(now)
        .bind(&parent)
        .execute(&mut *tx)
        .await?
        .rows_affected();
    if n == 0 {
        return Err(error(StatusCode::CONFLICT, "delivery is not redeliverable"));
    }
    sqlx::query("INSERT INTO delivery_payloads(delivery_id,body) SELECT ?,body FROM delivery_payloads WHERE delivery_id=?").bind(&id).bind(&parent).execute(&mut *tx).await?;
    let pending: i64 = sqlx::query_scalar("SELECT pending FROM capacity_global WHERE singleton=1")
        .fetch_one(&mut *tx)
        .await?;
    let destination:i64=sqlx::query_scalar("SELECT coalesce((SELECT outstanding FROM capacity_destination WHERE destination=(SELECT destination FROM deliveries WHERE id=?)),0)").bind(&id).fetch_one(&mut *tx).await?;
    let name: String = sqlx::query_scalar("SELECT destination FROM deliveries WHERE id=?")
        .bind(&id)
        .fetch_one(&mut *tx)
        .await?;
    let destination_bytes: i64 = sqlx::query_scalar(crate::inbox::DESTINATION_BYTES)
        .bind(&name)
        .fetch_one(&mut *tx)
        .await?;
    let stored: i64 = sqlx::query_scalar(crate::inbox::STORED_BYTES)
        .fetch_one(&mut *tx)
        .await?;
    if pending > a.cfg.max_pending
        || destination > a.cfg.destination_pending_limit(&name)
        || destination_bytes > a.cfg.destination_byte_limit(&name)
        || stored > a.cfg.max_stored_bytes
        || !crate::resilience::storage_admits(&a, &mut tx).await
    {
        return Err(error(
            StatusCode::SERVICE_UNAVAILABLE,
            "redelivery capacity exceeded",
        ));
    }
    sqlx::query("INSERT INTO operational_audit(at,action,target) VALUES(?,'redeliver',?)")
        .bind(now)
        .bind(format!("{parent}:{id}"))
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    a.delivery_wake.notify_one();
    Ok((
        StatusCode::ACCEPTED,
        Json(json!({"id":id,"parent_delivery_id":parent,"state":"pending"})),
    )
        .into_response())
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn signing_vector() {
        let key = signing_key("whsec_AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=").unwrap();
        assert_eq!(
            sign(&key, "delivery-1", 1700000000, b"{\"x\":1}").1,
            "v1,d9DyJjUv6KyDqjhfxELCh80ppxoEdbSMzmxyMyqkJOM="
        );
    }
    #[test]
    fn retry_dates() {
        let now = SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1700000000);
        let later = httpdate::fmt_http_date(now + std::time::Duration::from_secs(60));
        assert_eq!(retry_after(&later, now), Some(60));
        assert_eq!(retry_after("999999999", now), Some(86400));
        assert_eq!(retry_after("invalid", now), None);
    }
}
