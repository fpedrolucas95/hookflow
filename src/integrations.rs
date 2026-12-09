use crate::{
    admin,
    config::{Integrations, Policy},
    db, error, ApiResult, App,
};
use axum::{
    body::Bytes,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    Json,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::SqlitePool;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Snapshot {
    pub revision: i64,
    pub integrations: Integrations,
}

pub async fn load(
    pool: &SqlitePool,
    seed: Integrations,
    policy: &Policy,
) -> anyhow::Result<Snapshot> {
    let body = serde_json::to_string(&seed)?;
    sqlx::query("INSERT INTO integration_config(singleton,revision,body,updated_at) VALUES(1,1,?,?) ON CONFLICT(singleton) DO NOTHING").bind(body).bind(db::now()).execute(pool).await?;
    let (revision, body): (i64, String) =
        sqlx::query_as("SELECT revision,body FROM integration_config WHERE singleton=1")
            .fetch_one(pool)
            .await?;
    let integrations = serde_json::from_str(&body)?;
    policy.validate(&integrations)?;
    Ok(Snapshot {
        revision,
        integrations,
    })
}

pub async fn get_config(State(a): State<App>, h: HeaderMap) -> ApiResult {
    admin(&a, &h)?;
    let current = a.integrations.read().await;
    Ok(([ ("cache-control","no-store") ],Json(json!({"revision":current.revision,"integrations":current.integrations,"policy":&*a.policy.read().await}))).into_response())
}

pub async fn put_config(State(a): State<App>, h: HeaderMap, body: Bytes) -> ApiResult {
    admin(&a, &h)?;
    let next: Snapshot = serde_json::from_slice(&body)
        .map_err(|_| error(StatusCode::BAD_REQUEST, "invalid configuration JSON"))?;
    // Keep commit + publication running even if the HTTP request is cancelled.
    tokio::spawn(async move { apply(a, next).await })
        .await
        .map_err(|_| error(StatusCode::SERVICE_UNAVAILABLE, "configuration task failed"))?
}
async fn apply(a: App, next: Snapshot) -> ApiResult {
    let mut current = a.integrations.write().await;
    if let Err(e) = a.policy.read().await.validate(&next.integrations) {
        // Validation errors do not include secret values or full URLs.
        return Ok((
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(json!({"error":e.to_string()})),
        )
            .into_response());
    }
    {
        let managed = a.managed.read().await;
        for (name, d) in &next.integrations.destinations {
            if crate::managed::validate_signing(&managed, name, d).is_err() {
                return Err(error(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "invalid signing credential",
                ));
            }
        }
    }
    if current.revision != next.revision {
        return Err(error(
            StatusCode::CONFLICT,
            "configuration revision changed; reload before saving",
        ));
    }
    if current.integrations == next.integrations {
        return Ok(Json(json!({"revision":current.revision,"unchanged":true})).into_response());
    }
    let revision = current
        .revision
        .checked_add(1)
        .ok_or(error(StatusCode::CONFLICT, "revision exhausted"))?;
    let body = serde_json::to_string(&next.integrations).map_err(|_| {
        error(
            StatusCode::BAD_REQUEST,
            "configuration serialization failed",
        )
    })?;
    let mut tx = a.pool.begin().await?;
    // CAS also takes the SQLite write lock. Ingress holds a read guard until commit.
    let changed=sqlx::query("UPDATE integration_config SET revision=?,body=?,updated_at=? WHERE singleton=1 AND revision=?")
        .bind(revision).bind(body).bind(db::now()).bind(next.revision).execute(&mut *tx).await?.rows_affected();
    if changed != 1 {
        return Err(error(
            StatusCode::CONFLICT,
            "configuration revision changed",
        ));
    }
    // Existing deliveries retain immutable destination snapshots, independent of configuration edits.
    for (name, old) in &current.integrations.sources {
        if !next
            .integrations
            .sources
            .get(name)
            .is_some_and(|s| s.kind == old.kind)
        {
            let used: i64 =
                sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM events WHERE source=? UNION ALL SELECT 1 FROM deduplication_keys WHERE source=?)")
                    .bind(name)
                    .bind(name)
                    .fetch_one(&mut *tx)
                    .await?;
            if used != 0 {
                return Ok((StatusCode::CONFLICT,Json(json!({"error":format!("source {name} has event history; remove routes or use a new identifier")}))).into_response());
            }
        }
    }
    sqlx::query("INSERT INTO config_audit(revision,at,source_count,destination_count,route_count) VALUES(?,?,?,?,?)")
        .bind(revision).bind(db::now()).bind(next.integrations.sources.len() as i64).bind(next.integrations.destinations.len() as i64).bind(next.integrations.routes.len() as i64).execute(&mut *tx).await?;
    // Bound audit metadata independently of payload retention.
    sqlx::query("DELETE FROM config_audit WHERE revision<=?")
        .bind(revision - 1000)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    *current = Snapshot {
        revision,
        integrations: next.integrations,
    };
    a.limits.retain_sources(&current.integrations.sources);
    Ok(Json(json!({"revision":revision})).into_response())
}

pub async fn audit(State(a): State<App>, h: HeaderMap) -> ApiResult {
    admin(&a, &h)?;
    let rows:Vec<(i64,i64,i64,i64,i64)>=sqlx::query_as("SELECT revision,at,source_count,destination_count,route_count FROM config_audit ORDER BY revision DESC LIMIT 100").fetch_all(&a.pool).await?;
    let entries:Vec<_>=rows.into_iter().map(|(revision,at,sources,destinations,routes)|json!({"revision":revision,"at":at,"sources":sources,"destinations":destinations,"routes":routes})).collect();
    Ok((
        [("cache-control", "no-store")],
        Json(json!({"entries":entries})),
    )
        .into_response())
}
