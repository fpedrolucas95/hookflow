use crate::{admin, error, ApiResult, App};
use axum::{
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    Json,
};
use serde_json::json;
pub async fn check(State(a): State<App>, Path(name): Path<String>, h: HeaderMap) -> ApiResult {
    admin(&a, &h)?;
    let current = a.integrations.read().await;
    let d = current
        .integrations
        .destinations
        .get(&name)
        .ok_or(error(StatusCode::NOT_FOUND, "unknown destination"))?;
    let managed = a.managed.read().await;
    if a.policy
        .read()
        .await
        .validate_destination(&name, d)
        .is_err()
        || crate::managed::validate_signing(&managed, &name, d).is_err()
    {
        return Ok(Json(
            json!({"ok":false,"stage":"policy","detail":"destination or credential denied"}),
        )
        .into_response());
    }
    let started = std::time::Instant::now();
    let client = match a.egress.client(&a.cfg, &d.url).await {
        Ok(c) => c,
        Err(e) => {
            return Ok(
                Json(json!({"ok":false,"stage":"dns_or_policy","detail":e.message}))
                    .into_response(),
            )
        }
    };
    // HEAD is a connectivity probe, not a webhook delivery. Never forward credentials.
    let result = match client.head(&d.url).send().await {
        Ok(r) => {
            json!({"ok":true,"stage":"http","http_status":r.status().as_u16(),"elapsed_ms":started.elapsed().as_millis() as u64,"detail":"HTTP reachable; use a real test event to validate delivery"})
        }
        Err(e) => {
            json!({"ok":false,"stage":"transport","detail":if e.is_timeout() {"timeout"} else {"TCP/TLS/HTTP connection failed"}})
        }
    };
    Ok(([("cache-control", "no-store")], Json(result)).into_response())
}
