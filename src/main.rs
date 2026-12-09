mod auth;
mod config;
mod db;
mod diagnostics;
mod egress;
mod engine;
mod inbox;
mod integrations;
mod limits;
mod managed;
mod observability;
mod playground;
mod protocol;
mod resilience;
mod security;
mod vault;
mod worker;

use axum::{
    body::Bytes,
    extract::{DefaultBodyLimit, Path, State},
    http::{HeaderMap, StatusCode},
    response::{Html, IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use config::{Config, Kind};
use serde_json::{json, Value};
use sqlx::{Row, SqlitePool};
use std::sync::Arc;
use uuid::Uuid;

#[derive(Clone)]
pub struct App {
    cfg: Arc<Config>,
    auth_gate: Arc<auth::Gate>,
    auth_lock: Arc<tokio::sync::Mutex<()>>,
    pool: SqlitePool,
    limits: Arc<limits::Limiter>,
    integrations: Arc<tokio::sync::RwLock<integrations::Snapshot>>,
    policy: Arc<tokio::sync::RwLock<config::Policy>>,
    base_policy: Arc<config::Policy>,
    managed: Arc<tokio::sync::RwLock<managed::Managed>>,
    vault: Arc<vault::Vault>,
    egress: Arc<egress::ClientCache>,
    lab: Arc<playground::Lab>,
    http_slots: Arc<tokio::sync::Semaphore>,
    inbox_wake: Arc<tokio::sync::Notify>,
    delivery_wake: Arc<tokio::sync::Notify>,
}
type ApiResult = Result<Response, ApiError>;
struct ApiError(StatusCode, &'static str);
impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(json!({"error":self.1}))).into_response()
    }
}
impl From<sqlx::Error> for ApiError {
    fn from(e: sqlx::Error) -> Self {
        tracing::error!(error=%e,"database operation failed");
        Self(StatusCode::SERVICE_UNAVAILABLE, "storage unavailable")
    }
}
fn error(code: StatusCode, message: &'static str) -> ApiError {
    ApiError(code, message)
}
fn admin(a: &App, h: &HeaderMap) -> Result<(), ApiError> {
    let token = config::secret(&a.cfg.admin_token_env)
        .map_err(|_| error(StatusCode::SERVICE_UNAVAILABLE, "configuration unavailable"))?;
    if !security::header(h, "authorization")
        .and_then(|s| s.strip_prefix("Bearer "))
        .is_some_and(|s| security::equal(s, &token))
    {
        return Err(error(StatusCode::UNAUTHORIZED, "unauthorized"));
    }
    Ok(())
}
async fn ingress(
    State(a): State<App>,
    Path(source): Path<String>,
    h: HeaderMap,
    body: Bytes,
) -> ApiResult {
    let snapshot = a.integrations.read().await;
    let s = snapshot
        .integrations
        .sources
        .get(&source)
        .ok_or(error(StatusCode::NOT_FOUND, "unknown source"))?;
    let secret = managed::resolve(&*a.managed.read().await, &s.secret_env)
        .map_err(|_| error(StatusCode::SERVICE_UNAVAILABLE, "configuration unavailable"))?;
    if !security::authenticate(s.kind, &secret, &h, &body, db::now()) {
        return Err(error(StatusCode::UNAUTHORIZED, "invalid authentication"));
    }
    let payload: Value = serde_json::from_slice(&body)
        .map_err(|_| error(StatusCode::BAD_REQUEST, "invalid JSON"))?;
    let (external, event_type) = match s.kind {
        Kind::Github => (
            security::header(&h, "x-github-delivery"),
            security::header(&h, "x-github-event"),
        ),
        Kind::Stripe => (
            payload.get("id").and_then(Value::as_str),
            payload.get("type").and_then(Value::as_str),
        ),
        Kind::Asaas => (
            payload.get("id").and_then(Value::as_str),
            payload.get("event").and_then(Value::as_str),
        ),
        Kind::Generic => (
            security::header(&h, "x-event-id"),
            security::header(&h, "x-event-type"),
        ),
    };
    admit_event(&a, &snapshot, &source, external, event_type, body).await
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct TestEvent {
    source: String,
    event: String,
    payload: Value,
    revision: i64,
}

async fn test_event(State(a): State<App>, h: HeaderMap, Json(req): Json<TestEvent>) -> ApiResult {
    admin(&a, &h)?;
    let snapshot = a.integrations.read().await;
    if snapshot.revision != req.revision {
        return Err(error(
            StatusCode::CONFLICT,
            "configuration revision changed; reload before testing",
        ));
    }
    if !snapshot.integrations.sources.contains_key(&req.source) {
        return Err(error(StatusCode::NOT_FOUND, "unknown source"));
    }
    let body = serde_json::to_vec(&req.payload)
        .map_err(|_| error(StatusCode::BAD_REQUEST, "invalid payload"))?;
    if body.len() > a.cfg.max_payload_bytes {
        return Err(error(StatusCode::PAYLOAD_TOO_LARGE, "payload too large"));
    }
    let external = format!("hookflow-test-{}", Uuid::new_v4());
    admit_event(
        &a,
        &snapshot,
        &req.source,
        Some(&external),
        Some(&req.event),
        Bytes::from(body),
    )
    .await
}

async fn admit_event(
    a: &App,
    snapshot: &integrations::Snapshot,
    source: &str,
    external: Option<&str>,
    event_type: Option<&str>,
    body: Bytes,
) -> ApiResult {
    if !a.limits.allow(source) {
        return Err(error(StatusCode::TOO_MANY_REQUESTS, "source rate exceeded"));
    }
    let external = external
        .filter(|v| !v.is_empty() && v.len() <= 256 && !v.chars().any(char::is_control))
        .ok_or(error(
            StatusCode::BAD_REQUEST,
            "missing or invalid event id",
        ))?;
    let event_type = event_type
        .filter(|v| !v.is_empty() && v.len() <= 128 && !v.chars().any(char::is_control))
        .ok_or(error(
            StatusCode::BAD_REQUEST,
            "missing or invalid event type",
        ))?;
    if !resilience::disk_ok(a) {
        return Err(error(
            StatusCode::SERVICE_UNAVAILABLE,
            "disk reserve reached",
        ));
    }
    let id = Uuid::new_v4().to_string();
    let now = db::now();
    let mut tx = a.pool.begin().await?;
    // First statement is a write: acquire SQLite writer before checking quotas.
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
    use sha2::Digest;
    let digest = sha2::Sha256::digest(&body);
    // Expired keys are removed only after the original event has been retained
    // or deleted; a still-retained event always remains deduplicated.
    sqlx::query("DELETE FROM deduplication_keys WHERE source=? AND external_id=? AND expires_at<=? AND NOT EXISTS(SELECT 1 FROM events WHERE id=deduplication_keys.event_id)").bind(source).bind(external).bind(now).execute(&mut *tx).await?;
    let old: Option<(String, String, Vec<u8>)> = sqlx::query_as("SELECT event_id,event_type,body_hash FROM deduplication_keys WHERE source=? AND external_id=?").bind(source).bind(external).fetch_optional(&mut *tx).await?;
    if let Some((old_id, old_type, old_hash)) = old {
        if old_hash.as_slice() != &digest[..] || old_type != event_type {
            return Err(error(
                StatusCode::CONFLICT,
                "event id already used for different content",
            ));
        }
        tx.commit().await?;
        return Ok((StatusCode::OK, Json(json!({"id":old_id,"duplicate":true}))).into_response());
    }
    let keys: i64 = sqlx::query_scalar("SELECT count(*) FROM deduplication_keys")
        .fetch_one(&mut *tx)
        .await?;
    if keys >= a.cfg.max_deduplication_keys {
        return Err(error(
            StatusCode::SERVICE_UNAVAILABLE,
            "deduplication capacity exceeded",
        ));
    }
    sqlx::query("INSERT INTO deduplication_keys(source,external_id,event_id,event_type,body_hash,expires_at) VALUES(?,?,?,?,?,?)").bind(source).bind(external).bind(&id).bind(event_type).bind(&digest[..]).bind(now+a.cfg.deduplication_days*86400).execute(&mut *tx).await?;
    sqlx::query("INSERT INTO events(id,source,external_id,event_type,body,created_at,processing_state,config_revision) VALUES(?,?,?,?,?,?,'pending',?)").bind(&id).bind(source).bind(external).bind(event_type).bind(body.as_ref()).bind(now).bind(snapshot.revision).execute(&mut *tx).await?;
    if !resilience::storage_admits(a, &mut tx).await {
        return Err(error(
            StatusCode::SERVICE_UNAVAILABLE,
            "disk reserve reached",
        ));
    }
    let source_count: i64 = sqlx::query_scalar(
        "SELECT coalesce((SELECT events FROM capacity_source WHERE source=?),0)",
    )
    .bind(source)
    .fetch_one(&mut *tx)
    .await?;
    if source_count > a.cfg.max_source_events {
        return Err(error(
            StatusCode::SERVICE_UNAVAILABLE,
            "source capacity exceeded",
        ));
    }
    let count: i64 = sqlx::query_scalar("SELECT events FROM capacity_global WHERE singleton=1")
        .fetch_one(&mut *tx)
        .await?;
    let stored: i64 = sqlx::query_scalar(inbox::STORED_BYTES)
        .fetch_one(&mut *tx)
        .await?;
    if stored > a.cfg.max_stored_bytes || count > a.cfg.max_events {
        tx.rollback().await?;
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
async fn health(State(a): State<App>) -> ApiResult {
    sqlx::query("SELECT 1").execute(&a.pool).await?;
    Ok(Json(json!({"status":"ok"})).into_response())
}
async fn dashboard() -> Response {
    ([ ("cache-control","no-store"), ("content-security-policy","default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'"), ("x-content-type-options","nosniff") ],Html(include_str!("../assets/index.html"))).into_response()
}
async fn js() -> Response {
    (
        [
            ("content-type", "application/javascript"),
            ("x-content-type-options", "nosniff"),
        ],
        include_str!("../assets/app.js"),
    )
        .into_response()
}
async fn css() -> Response {
    (
        [
            ("content-type", "text/css"),
            ("x-content-type-options", "nosniff"),
        ],
        include_str!("../assets/style.css"),
    )
        .into_response()
}
async fn list(State(a): State<App>, h: HeaderMap) -> ApiResult {
    admin(&a, &h)?;
    let counts = sqlx::query("SELECT state,count(*) AS n FROM deliveries GROUP BY state")
        .fetch_all(&a.pool)
        .await?;
    let stats: std::collections::HashMap<String, i64> = counts
        .iter()
        .map(|r| (r.get("state"), r.get("n")))
        .collect();
    let rows=sqlx::query("SELECT d.id,d.event_id,e.source,e.event_type,d.destination,d.state,d.attempts,d.max_attempts,d.next_at,d.last_error,d.updated_at,d.parent_delivery_id,d.config_revision_snapshot FROM deliveries d JOIN events e ON e.id=d.event_id ORDER BY d.updated_at DESC LIMIT 100").fetch_all(&a.pool).await?;
    let deliveries:Vec<Value>=rows.iter().map(|r|json!({"id":r.get::<String,_>("id"),"event_id":r.get::<String,_>("event_id"),"source":r.get::<String,_>("source"),"event":r.get::<String,_>("event_type"),"destination":r.get::<String,_>("destination"),"state":r.get::<String,_>("state"),"attempts":r.get::<i64,_>("attempts"),"max_attempts":r.get::<i64,_>("max_attempts"),"next_at":r.get::<i64,_>("next_at"),"last_error":r.get::<Option<String>,_>("last_error"),"updated_at":r.get::<i64,_>("updated_at"),"parent_delivery_id":r.get::<Option<String>,_>("parent_delivery_id"),"config_revision":r.get::<Option<i64>,_>("config_revision_snapshot")})).collect();
    let events: i64 = sqlx::query_scalar("SELECT events FROM capacity_global WHERE singleton=1")
        .fetch_one(&a.pool)
        .await?;
    Ok((
        [("cache-control", "no-store")],
        Json(json!({"stats":stats,"events":events,"deliveries":deliveries})),
    )
        .into_response())
}
async fn integration_summary(State(a): State<App>, h: HeaderMap) -> ApiResult {
    admin(&a, &h)?;
    let snapshot = a.integrations.read().await;
    let sources: Vec<_> = snapshot.integrations.sources.keys().collect();
    let destinations: Vec<_> = snapshot.integrations.destinations.keys().collect();
    let routes:Vec<_>=snapshot.integrations.routes.iter().map(|r|json!({"source":r.source,"event":r.event,"filters":r.filters,"destinations":r.destinations})).collect();
    let bytes: i64 = sqlx::query_scalar(inbox::STORED_BYTES)
        .fetch_one(&a.pool)
        .await?;
    Ok(([ ("cache-control","no-store") ],Json(json!({"sources":sources,"destinations":destinations,"routes":routes,"workers":a.cfg.workers,"requests_per_minute":a.cfg.requests_per_minute,"stored_bytes":bytes,"max_stored_bytes":a.cfg.max_stored_bytes}))).into_response())
}
async fn detail(State(a): State<App>, Path(id): Path<String>, h: HeaderMap) -> ApiResult {
    admin(&a, &h)?;
    let r =
        sqlx::query("SELECT source,event_type,external_id,body,created_at FROM events WHERE id=?")
            .bind(id)
            .fetch_optional(&a.pool)
            .await?
            .ok_or(error(StatusCode::NOT_FOUND, "event not found"))?;
    let body: Vec<u8> = r.get("body");
    Ok(([("cache-control","no-store")],Json(json!({"source":r.get::<String,_>("source"),"event":r.get::<String,_>("event_type"),"external_id":r.get::<String,_>("external_id"),"created_at":r.get::<i64,_>("created_at"),"payload":serde_json::from_slice::<Value>(&body).unwrap_or(Value::Null)}))).into_response())
}
async fn history(State(a): State<App>, Path(id): Path<String>, h: HeaderMap) -> ApiResult {
    admin(&a, &h)?;
    let rows=sqlx::query("SELECT attempt,at,outcome,success,duration_ms,http_status FROM delivery_attempts WHERE delivery_id=? ORDER BY id DESC LIMIT 100").bind(id).fetch_all(&a.pool).await?;
    let attempts:Vec<Value>=rows.iter().map(|r|json!({"attempt":r.get::<i64,_>("attempt"),"at":r.get::<i64,_>("at"),"outcome":r.get::<String,_>("outcome"),"success":r.get::<Option<bool>,_>("success"),"duration_ms":r.get::<Option<i64>,_>("duration_ms"),"http_status":r.get::<Option<i64>,_>("http_status")})).collect();
    Ok((
        [("cache-control", "no-store")],
        Json(json!({"attempts":attempts})),
    )
        .into_response())
}
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "hookflow=info".into()),
        )
        .init();
    let path = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "hookflow.toml".into());
    let cfg = Arc::new(Config::load(&path)?);
    let mut lock_path = cfg.database.as_os_str().to_os_string();
    lock_path.push(".lock");
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(lock_path)?;
    fs2::FileExt::try_lock_exclusive(&lock)?;
    let pool = db::open(&cfg.database).await?;
    let base_policy = Arc::new(config::Policy::from_config(&cfg)?);
    let existing: i64 = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM managed_settings)")
        .fetch_one(&pool)
        .await?;
    let vault = Arc::new(vault::Vault::open(&cfg.database, existing != 0)?);
    let managed = managed::load(&pool, &vault).await?;
    let policy = managed::policy(&base_policy, &managed)?;
    let snapshot = integrations::load(&pool, cfg.seed(), &policy).await?;
    let app = App {
        cfg: cfg.clone(),
        auth_gate: Arc::new(auth::Gate::default()),
        auth_lock: Arc::new(tokio::sync::Mutex::new(())),
        pool,
        limits: Arc::new(limits::Limiter::new(cfg.requests_per_minute)),
        integrations: Arc::new(tokio::sync::RwLock::new(snapshot)),
        policy: Arc::new(tokio::sync::RwLock::new(policy)),
        base_policy,
        vault,
        managed: Arc::new(tokio::sync::RwLock::new(managed)),
        egress: Arc::new(egress::ClientCache::default()),
        lab: Arc::new(playground::Lab::default()),
        http_slots: Arc::new(tokio::sync::Semaphore::new(cfg.max_http_concurrency)),
        inbox_wake: Arc::new(tokio::sync::Notify::new()),
        delivery_wake: Arc::new(tokio::sync::Notify::new()),
    };
    let listener = tokio::net::TcpListener::bind(cfg.listen).await?;
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let mut workers = Vec::new();
    for _ in 0..cfg.workers {
        workers.push(tokio::spawn(worker::run(app.clone(), stop_rx.clone())));
    }
    let processor = tokio::spawn(inbox::run(app.clone(), stop_rx.clone()));
    let maintenance = tokio::spawn(worker::maintenance(app.clone(), stop_rx));
    let router = Router::new()
        .route("/", get(dashboard))
        .route("/app.js", get(js))
        .route("/style.css", get(css))
        .route("/health", get(health))
        .route("/admin/auth/status", get(auth::status))
        .route(
            "/admin/auth/login",
            post(auth::login).layer(DefaultBodyLimit::max(4096)),
        )
        .route("/admin/auth/logout", post(auth::logout))
        .route(
            "/admin/auth/password",
            post(auth::change_password).layer(DefaultBodyLimit::max(4096)),
        )
        .route("/admin/auth/sessions", get(auth::sessions))
        .route(
            "/admin/auth/sessions/{id}",
            axum::routing::delete(auth::revoke),
        )
        .route(
            "/hooks/{source}",
            post(ingress).layer(DefaultBodyLimit::max(cfg.max_payload_bytes)),
        )
        .route(
            "/admin/managed",
            get(managed::get)
                .post(managed::change)
                .layer(DefaultBodyLimit::max(16384)),
        )
        .route(
            "/admin/provision",
            post(managed::provision).layer(DefaultBodyLimit::max(cfg.max_payload_bytes + 262144)),
        )
        .route(
            "/admin/destination-diagnostic/{name}",
            post(diagnostics::check),
        )
        .route(
            "/admin/test-event",
            post(test_event).layer(DefaultBodyLimit::max(cfg.max_payload_bytes + 4096)),
        )
        .route("/admin/destination-control", get(resilience::list))
        .route(
            "/admin/destination-control/{name}",
            post(resilience::control),
        )
        .route("/admin/dlq/{id}/discard", post(resilience::discard))
        .route("/admin/dlq/{id}/export", get(resilience::export_dead))
        .route("/admin/inbox", get(inbox::list))
        .route("/admin/inbox/{id}/reprocess", post(inbox::reprocess))
        .route("/admin/metrics", get(observability::metrics))
        .route("/admin/dlq", get(observability::dead))
        .route(
            "/admin/deliveries/{id}/retry-now",
            post(observability::retry_now),
        )
        .route("/admin/integrations", get(integration_summary))
        .route(
            "/admin/config",
            get(integrations::get_config)
                .put(integrations::put_config)
                .layer(DefaultBodyLimit::max(262144)),
        )
        .route("/admin/config/audit", get(integrations::audit))
        .route(
            "/admin/simulate",
            post(simulate).layer(DefaultBodyLimit::max(cfg.max_payload_bytes + 262144)),
        )
        .route("/admin/deliveries/{id}/payload", get(delivery_payload))
        .route("/admin/deliveries", get(list))
        .route("/admin/events/{id}", get(detail))
        .route(
            "/admin/deliveries/{id}/redeliver",
            post(protocol::redeliver),
        )
        .route("/admin/deliveries/{id}/attempts", get(history))
        .route(
            "/test/{id}",
            axum::routing::any(playground::capture).layer(DefaultBodyLimit::max(65536)),
        )
        .route(
            "/admin/playground",
            get(playground::list).post(playground::create),
        )
        .route(
            "/admin/playground/{id}",
            get(playground::read).delete(playground::remove),
        )
        .route("/admin/playground/{id}/{rid}", get(playground::detail))
        .layer(axum::middleware::from_fn_with_state(
            app.clone(),
            auth::middleware,
        ))
        .layer(axum::middleware::from_fn_with_state(
            app.clone(),
            admit_http,
        ))
        .with_state(app);
    tracing::info!(listen=%cfg.listen,"HookFlow started");
    let result = axum::serve(listener, router)
        .with_graceful_shutdown(shutdown())
        .await;
    let _ = stop_tx.send(true);
    for worker in workers {
        worker.await?;
    }
    maintenance.await?;
    processor.await?;
    result?;
    drop(lock);
    Ok(())
}
async fn admit_http(
    State(a): State<App>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    let Ok(_permit) = a.http_slots.try_acquire() else {
        return error(StatusCode::SERVICE_UNAVAILABLE, "HTTP concurrency exceeded").into_response();
    };
    match tokio::time::timeout(
        std::time::Duration::from_secs(a.cfg.request_timeout_seconds),
        next.run(request),
    )
    .await
    {
        Ok(response) => response,
        Err(_) => error(StatusCode::REQUEST_TIMEOUT, "request deadline exceeded").into_response(),
    }
}
async fn shutdown() {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("signal handler");
        tokio::select! { _=tokio::signal::ctrl_c()=>{}, _=term.recv()=>{} }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Simulation {
    source: String,
    event: String,
    payload: Value,
    draft: Option<config::Integrations>,
}
async fn simulate(State(a): State<App>, h: HeaderMap, body: Bytes) -> ApiResult {
    admin(&a, &h)?;
    let request: Simulation = serde_json::from_slice(&body)
        .map_err(|_| error(StatusCode::BAD_REQUEST, "invalid simulation JSON"))?;
    let active = a.integrations.read().await;
    let config = request.draft.as_ref().unwrap_or(&active.integrations);
    if request.draft.is_some() && a.policy.read().await.validate(config).is_err() {
        return Err(error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid draft configuration",
        ));
    }
    if !config.sources.contains_key(&request.source)
        || request.event.is_empty()
        || request.event.len() > 128
        || request.event.chars().any(char::is_control)
    {
        return Err(error(StatusCode::BAD_REQUEST, "invalid source or event"));
    }
    let bytes = serde_json::to_vec(&request.payload)
        .map_err(|_| error(StatusCode::BAD_REQUEST, "invalid payload"))?;
    if bytes.len() > a.cfg.max_payload_bytes {
        return Err(error(StatusCode::PAYLOAD_TOO_LARGE, "payload too large"));
    }
    let plan = match engine::plan(
        config,
        &request.source,
        &request.event,
        &request.payload,
        a.cfg.max_payload_bytes,
    ) {
        Ok(p) => p,
        Err(e) => {
            return Ok((
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(json!({"error":e.to_string()})),
            )
                .into_response())
        }
    };
    let deliveries:Vec<_>=plan.into_iter().map(|(destination,body)|json!({"destination":destination,"transformed":body.is_some(),"payload":body.as_ref().and_then(|b|serde_json::from_slice::<Value>(b).ok())})).collect();
    // Unmapped deliveries reference the single original payload, avoiding repeated copies.
    Ok(([ ("cache-control","no-store") ],Json(json!({"revision":active.revision,"draft":request.draft.is_some(),"original_payload":request.payload,"deliveries":deliveries,"sent":false}))).into_response())
}
async fn delivery_payload(State(a): State<App>, Path(id): Path<String>, h: HeaderMap) -> ApiResult {
    admin(&a, &h)?;
    let row=sqlx::query("SELECT coalesce(p.body,e.body) AS body,p.delivery_id IS NOT NULL AS transformed FROM deliveries d JOIN events e ON e.id=d.event_id LEFT JOIN delivery_payloads p ON p.delivery_id=d.id WHERE d.id=?").bind(id).fetch_optional(&a.pool).await?.ok_or(error(StatusCode::NOT_FOUND,"delivery not found"))?;
    let bytes: Vec<u8> = row.get("body");
    let transformed: bool = row.get("transformed");
    Ok(([ ("cache-control","no-store") ],Json(json!({"transformed":transformed,"payload":serde_json::from_slice::<Value>(&bytes).unwrap_or(Value::Null)}))).into_response())
}
