use crate::{admin, config, db, error, ApiResult, App};
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    Json,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeMap;

#[derive(Clone, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Managed {
    pub origins: Vec<String>,
    pub credentials: BTreeMap<String, Credential>,
}
#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Credential {
    pub value: String,
    pub origin: Option<String>,
}
pub fn resolve(managed: &Managed, name: &str) -> anyhow::Result<String> {
    if name.starts_with("HF_MANAGED_") {
        return managed
            .credentials
            .get(name)
            .map(|c| c.value.clone())
            .ok_or_else(|| anyhow::anyhow!("managed credential unavailable"));
    }
    config::secret(name)
}
pub fn policy(base: &config::Policy, managed: &Managed) -> anyhow::Result<config::Policy> {
    anyhow::ensure!(
        managed.origins.len() <= 128 && managed.credentials.len() <= 128,
        "managed capacity exceeded"
    );
    let mut p = base.clone();
    for origin in &managed.origins {
        let normalized = config::declared_origin(origin)?;
        anyhow::ensure!(
            normalized.starts_with("https://"),
            "managed origins require HTTPS"
        );
        p.destination_origins.insert(normalized);
    }
    for (name, cred) in &managed.credentials {
        anyhow::ensure!(
            name.starts_with("HF_MANAGED_"),
            "reserved credential prefix required"
        );
        config::env_name(name)?;
        anyhow::ensure!(
            (16..=4096).contains(&cred.value.len()) && !cred.value.chars().any(char::is_control),
            "invalid credential"
        );
        if let Some(origin) = &cred.origin {
            let normalized = config::declared_origin(origin)?;
            anyhow::ensure!(
                p.destination_origins.contains(&normalized),
                "credential origin not authorized"
            );
            p.destination_credentials
                .entry(normalized)
                .or_default()
                .insert(name.clone());
        } else {
            p.source_secrets.insert(name.clone());
        }
    }
    Ok(p)
}
pub async fn load(pool: &sqlx::SqlitePool, vault: &crate::vault::Vault) -> anyhow::Result<Managed> {
    let body: Option<String> =
        sqlx::query_scalar("SELECT body FROM managed_settings WHERE singleton=1")
            .fetch_optional(pool)
            .await?;
    Ok(match body {
        Some(body) => serde_json::from_slice(&vault.open_envelope(&body)?)?,
        None => Managed::default(),
    })
}
pub async fn get(State(a): State<App>, h: HeaderMap) -> ApiResult {
    admin(&a, &h)?;
    let m = a.managed.read().await;
    let credentials: Vec<_> = m
        .credentials
        .iter()
        .map(|(name, c)| json!({"name":name,"origin":c.origin}))
        .collect();
    Ok((
        [("cache-control", "no-store")],
        Json(json!({"origins":m.origins,"credentials":credentials})),
    )
        .into_response())
}
#[derive(Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum Change {
    Allow {
        origin: String,
    },
    Revoke {
        origin: String,
    },
    Create {
        name: String,
        origin: Option<String>,
        value: Option<String>,
    },
    Rotate {
        name: String,
        value: Option<String>,
    },
    Delete {
        name: String,
    },
}
fn fresh_secret() -> String {
    format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    )
}
pub async fn change(State(a): State<App>, h: HeaderMap, Json(change): Json<Change>) -> ApiResult {
    admin(&a, &h)?;
    tokio::spawn(async move { apply(a, change).await })
        .await
        .map_err(|_| error(StatusCode::SERVICE_UNAVAILABLE, "settings task failed"))?
}
async fn apply(a: App, change: Change) -> ApiResult {
    // Same lock order as configuration edits and ingress.
    let current = a.integrations.write().await;
    let mut managed = a.managed.write().await;
    let mut next = managed.clone();
    let mut revealed = None;
    let (action, target) = match change {
        Change::Allow { origin } => {
            let origin = config::declared_origin(&origin)
                .map_err(|_| error(StatusCode::BAD_REQUEST, "invalid origin"))?;
            if !next.origins.contains(&origin) {
                next.origins.push(origin.clone());
            }
            ("allow_origin", origin)
        }
        Change::Revoke { origin } => {
            next.origins.retain(|o| o != &origin);
            ("revoke_origin", origin)
        }
        Change::Create {
            name,
            origin,
            value,
        } => {
            let name = format!("HF_MANAGED_{}", name);
            if next.credentials.contains_key(&name) {
                return Err(error(StatusCode::CONFLICT, "credential already exists"));
            }
            let generated = value.is_none();
            let value = value.unwrap_or_else(fresh_secret);
            if generated {
                revealed = Some(value.clone());
            }
            next.credentials
                .insert(name.clone(), Credential { value, origin });
            ("create_credential", name)
        }
        Change::Rotate { name, value } => {
            let c = next
                .credentials
                .get_mut(&name)
                .ok_or(error(StatusCode::NOT_FOUND, "credential not found"))?;
            let generated = value.is_none();
            c.value = value.unwrap_or_else(fresh_secret);
            if generated {
                revealed = Some(c.value.clone());
            }
            ("rotate_credential", name)
        }
        Change::Delete { name } => {
            if next.credentials.remove(&name).is_none() {
                return Err(error(StatusCode::NOT_FOUND, "credential not found"));
            }
            ("delete_credential", name)
        }
    };
    let p = policy(&a.base_policy, &next).map_err(|_| {
        error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid policy or credential",
        )
    })?;
    p.validate(&current.integrations).map_err(|_| {
        error(
            StatusCode::CONFLICT,
            "setting is required by active integrations",
        )
    })?;
    // Do not revoke dependencies of retained snapshots, including replayable deliveries.
    let snapshots: Vec<String> = sqlx::query_scalar("SELECT DISTINCT destination_snapshot FROM deliveries WHERE destination_snapshot IS NOT NULL").fetch_all(&a.pool).await?;
    for body in snapshots {
        let d: config::Destination = serde_json::from_str(&body)
            .map_err(|_| error(StatusCode::SERVICE_UNAVAILABLE, "invalid stored snapshot"))?;
        p.validate_destination("retained", &d).map_err(|_| {
            error(
                StatusCode::CONFLICT,
                "setting is required by retained deliveries",
            )
        })?;
        validate_signing(&next, "retained", &d).map_err(|_| {
            error(
                StatusCode::UNPROCESSABLE_ENTITY,
                "invalid retained signing credential",
            )
        })?;
    }
    for (name, d) in &current.integrations.destinations {
        validate_signing(&next, name, d).map_err(|_| {
            error(
                StatusCode::UNPROCESSABLE_ENTITY,
                "invalid signing credential",
            )
        })?;
    }
    let mut tx = a.pool.begin().await?;
    let plaintext = serde_json::to_vec(&next)
        .map_err(|_| error(StatusCode::BAD_REQUEST, "invalid settings"))?;
    let body = a
        .vault
        .seal(&plaintext)
        .map_err(|_| error(StatusCode::SERVICE_UNAVAILABLE, "vault encryption failed"))?;
    sqlx::query("INSERT INTO managed_settings(singleton,body) VALUES(1,?) ON CONFLICT(singleton) DO UPDATE SET body=excluded.body").bind(body).execute(&mut *tx).await?;
    sqlx::query("INSERT INTO operational_audit(at,action,target) VALUES(?,?,?)")
        .bind(db::now())
        .bind(action)
        .bind(&target)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    *managed = next;
    *a.policy.write().await = p;
    Ok((
        [("cache-control", "no-store")],
        Json(json!({"name":target,"generated_secret":revealed})),
    )
        .into_response())
}
pub fn validate_signing(m: &Managed, _name: &str, d: &config::Destination) -> anyhow::Result<()> {
    if let Some(key) = &d.signing_env {
        crate::protocol::signing_key(&resolve(m, key)?)?;
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Provision {
    revision: i64,
    name: String,
    kind: config::Kind,
    url: String,
    event: String,
    secret: Option<String>,
    mapping: Option<crate::engine::Mapping>,
    payload: serde_json::Value,
}
pub async fn provision(
    State(a): State<App>,
    h: HeaderMap,
    Json(req): Json<Provision>,
) -> ApiResult {
    admin(&a, &h)?;
    tokio::spawn(async move { provision_inner(a, req).await })
        .await
        .map_err(|_| error(StatusCode::SERVICE_UNAVAILABLE, "provision task failed"))?
}
async fn provision_inner(a: App, req: Provision) -> ApiResult {
    let mut current = a.integrations.write().await;
    let mut managed = a.managed.write().await;
    if current.revision != req.revision {
        return Err(error(
            StatusCode::CONFLICT,
            "configuration revision changed",
        ));
    }
    if req.name.len() > 40
        || req.name.is_empty()
        || !req
            .name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_')
        || current.integrations.sources.contains_key(&req.name)
        || current.integrations.destinations.contains_key(&req.name)
    {
        return Err(error(
            StatusCode::CONFLICT,
            "invalid or existing integration name",
        ));
    }
    let url = reqwest::Url::parse(&req.url)
        .map_err(|_| error(StatusCode::BAD_REQUEST, "invalid destination URL"))?;
    if url.scheme() != "https"
        || url.fragment().is_some()
        || url.password().is_some()
        || !url.username().is_empty()
    {
        return Err(error(StatusCode::BAD_REQUEST, "HTTPS destination required"));
    }
    let origin = url.origin().ascii_serialization();
    let mut next = managed.clone();
    if !a.base_policy.destination_origins.contains(&origin) && !next.origins.contains(&origin) {
        next.origins.push(origin);
    }
    let key = format!("HF_MANAGED_{}", req.name);
    if next.credentials.contains_key(&key) {
        return Err(error(StatusCode::CONFLICT, "credential already exists"));
    }
    let generated = req.secret.is_none();
    let value = req.secret.unwrap_or_else(fresh_secret);
    next.credentials.insert(
        key.clone(),
        Credential {
            value: value.clone(),
            origin: None,
        },
    );
    let mut integrations = current.integrations.clone();
    integrations.sources.insert(
        req.name.clone(),
        config::Source {
            kind: req.kind,
            secret_env: key,
        },
    );
    let destination: config::Destination =
        serde_json::from_value(json!({"url":req.url,"max_attempts":5}))
            .map_err(|_| error(StatusCode::BAD_REQUEST, "invalid destination"))?;
    integrations
        .destinations
        .insert(req.name.clone(), destination);
    integrations.routes.push(config::Route {
        source: req.name.clone(),
        event: req.event.clone(),
        destinations: vec![req.name.clone()],
        filters: Default::default(),
        mapping: req.mapping,
    });
    let p = policy(&a.base_policy, &next).map_err(|_| {
        error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid integration policy",
        )
    })?;
    p.validate(&integrations)
        .map_err(|_| error(StatusCode::UNPROCESSABLE_ENTITY, "invalid integration"))?;
    if serde_json::to_vec(&req.payload)
        .map_err(|_| error(StatusCode::BAD_REQUEST, "invalid payload"))?
        .len()
        > a.cfg.max_payload_bytes
    {
        return Err(error(StatusCode::PAYLOAD_TOO_LARGE, "payload too large"));
    }
    let event = if req.event == "*" {
        "test.event"
    } else {
        &req.event
    };
    let plan = crate::engine::plan(
        &integrations,
        &req.name,
        event,
        &req.payload,
        a.cfg.max_payload_bytes,
    )
    .map_err(|_| error(StatusCode::UNPROCESSABLE_ENTITY, "invalid example mapping"))?;
    if !plan.contains_key(&req.name) {
        return Err(error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "example does not route",
        ));
    }
    let revision = current
        .revision
        .checked_add(1)
        .ok_or(error(StatusCode::CONFLICT, "revision exhausted"))?;
    let body = serde_json::to_string(&integrations)
        .map_err(|_| error(StatusCode::BAD_REQUEST, "invalid configuration"))?;
    let plaintext = serde_json::to_vec(&next)
        .map_err(|_| error(StatusCode::BAD_REQUEST, "invalid settings"))?;
    let encrypted = a
        .vault
        .seal(&plaintext)
        .map_err(|_| error(StatusCode::SERVICE_UNAVAILABLE, "vault encryption failed"))?;
    let mut tx = a.pool.begin().await?;
    sqlx::query("UPDATE integration_config SET revision=?,body=?,updated_at=? WHERE singleton=1 AND revision=?").bind(revision).bind(body).bind(db::now()).bind(current.revision).execute(&mut *tx).await?;
    sqlx::query("INSERT INTO managed_settings(singleton,body) VALUES(1,?) ON CONFLICT(singleton) DO UPDATE SET body=excluded.body").bind(encrypted).execute(&mut *tx).await?;
    sqlx::query("INSERT INTO config_audit(revision,at,source_count,destination_count,route_count) VALUES(?,?,?,?,?)").bind(revision).bind(db::now()).bind(integrations.sources.len() as i64).bind(integrations.destinations.len() as i64).bind(integrations.routes.len() as i64).execute(&mut *tx).await?;
    sqlx::query("DELETE FROM config_audit WHERE revision<=?")
        .bind(revision - 1000)
        .execute(&mut *tx)
        .await?;
    sqlx::query(
        "INSERT INTO operational_audit(at,action,target) VALUES(?,'provision_integration',?)",
    )
    .bind(db::now())
    .bind(&req.name)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    *managed = next;
    *a.policy.write().await = p;
    *current = crate::integrations::Snapshot {
        revision,
        integrations,
    };
    Ok(([("cache-control","no-store")],Json(json!({"revision":revision,"name":req.name,"generated_secret":if generated { Some(value) } else { None }}))).into_response())
}
