//! Single administrator, revocable opaque browser sessions. API bearer auth remains separate.
use crate::{db, error, ApiError, ApiResult, App};
use axum::{
    extract::{Path, State},
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use ring::{
    pbkdf2,
    rand::{SecureRandom, SystemRandom},
};
use serde::Deserialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{num::NonZeroU32, sync::Mutex, time::Instant};

const COOKIE: &str = "hookflow_session";
const ROUNDS: u32 = 600_000;
const SHORT: i64 = 12 * 3600;
const LONG: i64 = 30 * 86400;
const MAX_SESSIONS: i64 = 32;

pub struct Gate(Mutex<(f64, Instant)>);
impl Default for Gate {
    fn default() -> Self {
        Self(Mutex::new((5.0, Instant::now())))
    }
}
impl Gate {
    fn allow(&self) -> bool {
        let Ok(mut g) = self.0.lock() else {
            return false;
        };
        let now = Instant::now();
        g.0 = (g.0 + now.duration_since(g.1).as_secs_f64() / 12.0).min(5.0);
        g.1 = now;
        if g.0 < 1.0 {
            return false;
        }
        g.0 -= 1.0;
        true
    }
}
fn random<const N: usize>() -> Result<[u8; N], ApiError> {
    let mut bytes = [0; N];
    SystemRandom::new().fill(&mut bytes).map_err(|_| {
        error(
            StatusCode::SERVICE_UNAVAILABLE,
            "random generator unavailable",
        )
    })?;
    Ok(bytes)
}
fn hash(token: &str) -> Vec<u8> {
    Sha256::digest(token.as_bytes()).to_vec()
}
fn session_token(h: &HeaderMap) -> Option<&str> {
    let mut found = None;
    for value in h.get_all(header::COOKIE) {
        for pair in value.to_str().ok()?.split(';') {
            if let Some((name, value)) = pair.trim().split_once('=') {
                if name == COOKIE {
                    if found.is_some()
                        || value.len() != 64
                        || !value.bytes().all(|b| b.is_ascii_hexdigit())
                    {
                        return None;
                    }
                    found = Some(value);
                }
            }
        }
    }
    found
}
pub async fn session_id(a: &App, h: &HeaderMap) -> Result<Option<String>, ApiError> {
    let Some(token) = session_token(h) else {
        return Ok(None);
    };
    Ok(
        sqlx::query_scalar("SELECT id FROM admin_sessions WHERE token_hash=? AND expires_at>?")
            .bind(hash(token))
            .bind(db::now())
            .fetch_optional(&a.pool)
            .await?,
    )
}
fn cookie(a: &App, value: &str, lifetime: Option<i64>) -> String {
    let mut c = format!("{COOKIE}={value}; Path=/admin; HttpOnly; SameSite=Strict");
    if a.cfg.admin_origin.starts_with("https://") {
        c.push_str("; Secure");
    }
    if let Some(seconds) = lifetime {
        c.push_str(&format!("; Max-Age={seconds}"));
    }
    c
}
fn reply(a: &App, value: &str, lifetime: Option<i64>) -> Response {
    (
        [
            (header::SET_COOKIE, cookie(a, value, lifetime)),
            (header::CACHE_CONTROL, "no-store".into()),
        ],
        Json(json!({"authenticated":!value.is_empty()})),
    )
        .into_response()
}
fn same_origin(a: &App, h: &HeaderMap) -> Result<(), ApiError> {
    if crate::security::header(h, "origin") != Some(a.cfg.admin_origin.as_str())
        || crate::security::header(h, "x-hookflow-browser") != Some("1")
    {
        return Err(error(
            StatusCode::FORBIDDEN,
            "browser origin or CSRF header rejected",
        ));
    }
    Ok(())
}
pub async fn middleware(
    State(a): State<App>,
    mut req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    let path = req.uri().path();
    if path.starts_with("/admin/")
        && req.headers().contains_key(header::COOKIE)
        && !req.headers().contains_key(header::AUTHORIZATION)
    {
        let is_read =
            req.method() == axum::http::Method::GET || req.method() == axum::http::Method::HEAD;
        if !is_read {
            if let Err(e) = same_origin(&a, req.headers()) {
                return e.into_response();
            }
        }
        match session_id(&a, req.headers()).await {
            Ok(Some(_)) => {
                // Internal request only: no permanent token is returned to the browser.
                let Ok(token) = crate::config::secret(&a.cfg.admin_token_env) else {
                    return error(StatusCode::SERVICE_UNAVAILABLE, "configuration unavailable")
                        .into_response();
                };
                let Ok(value) = format!("Bearer {token}").parse() else {
                    return error(StatusCode::SERVICE_UNAVAILABLE, "configuration unavailable")
                        .into_response();
                };
                req.headers_mut().insert(header::AUTHORIZATION, value);
            }
            Ok(None) => {}
            Err(e) => return e.into_response(),
        }
    }
    let mut response = next.run(req).await;
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    response
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Login {
    pub password: String,
    #[serde(default)]
    pub remember: bool,
    pub bootstrap_token: Option<String>,
}
fn password_valid(s: &str) -> bool {
    s.len() >= 12 && s.len() <= 1024 && !s.chars().any(char::is_control)
}
fn derive(password: &[u8], salt: &[u8]) -> [u8; 32] {
    let mut result = [0; 32];
    pbkdf2::derive(
        pbkdf2::PBKDF2_HMAC_SHA256,
        NonZeroU32::new(ROUNDS).unwrap(),
        salt,
        password,
        &mut result,
    );
    result
}
async fn password_hash(password: String, salt: Vec<u8>) -> Result<Vec<u8>, ApiError> {
    tokio::task::spawn_blocking(move || derive(password.as_bytes(), &salt).to_vec())
        .await
        .map_err(|_| {
            error(
                StatusCode::SERVICE_UNAVAILABLE,
                "password worker unavailable",
            )
        })
}
pub async fn status(State(a): State<App>, h: HeaderMap) -> ApiResult {
    let configured: i64 = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM admin_account)")
        .fetch_one(&a.pool)
        .await?;
    Ok(
        Json(
            json!({"configured":configured!=0,"authenticated":session_id(&a,&h).await?.is_some()}),
        )
        .into_response(),
    )
}
pub async fn login(State(a): State<App>, h: HeaderMap, Json(req): Json<Login>) -> ApiResult {
    same_origin(&a, &h)?;
    if !a.auth_gate.allow() {
        return Err(error(
            StatusCode::TOO_MANY_REQUESTS,
            "too many attempts; try again later",
        ));
    }
    if !password_valid(&req.password) {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "password must contain 12 to 1024 bytes",
        ));
    }
    // Serialize password derivation and account changes, including concurrent setup.
    let _lock = a.auth_lock.lock().await;
    let account: Option<(Vec<u8>, Vec<u8>)> =
        sqlx::query_as("SELECT salt,password_hash FROM admin_account WHERE singleton=1")
            .fetch_optional(&a.pool)
            .await?;
    let mut new_account = None;
    match account {
        Some((salt, expected)) => {
            if req.bootstrap_token.is_some() {
                return Err(error(StatusCode::CONFLICT, "account already configured"));
            }
            let actual = password_hash(req.password, salt).await?;
            use subtle::ConstantTimeEq;
            if !bool::from(actual.as_slice().ct_eq(expected.as_slice())) {
                return Err(error(StatusCode::UNAUTHORIZED, "invalid password"));
            }
        }
        None => {
            let token = crate::config::secret(&a.cfg.admin_token_env)
                .map_err(|_| error(StatusCode::SERVICE_UNAVAILABLE, "configuration unavailable"))?;
            if !req
                .bootstrap_token
                .as_deref()
                .is_some_and(|s| crate::security::equal(s, &token))
            {
                return Err(error(StatusCode::UNAUTHORIZED, "invalid setup token"));
            }
            let salt = random::<32>()?.to_vec();
            let derived = password_hash(req.password, salt.clone()).await?;
            new_account = Some((salt, derived));
        }
    }
    let now = db::now();
    let lifetime = if req.remember { LONG } else { SHORT };
    let token = hex::encode(random::<32>()?);
    let id = uuid::Uuid::new_v4().to_string();
    let mut tx = a.pool.begin().await?;
    if let Some((salt, derived)) = new_account {
        sqlx::query("INSERT INTO admin_account(singleton,salt,password_hash) VALUES(1,?,?)")
            .bind(salt)
            .bind(derived)
            .execute(&mut *tx)
            .await?;
    }
    sqlx::query("DELETE FROM admin_sessions WHERE expires_at<=?")
        .bind(now)
        .execute(&mut *tx)
        .await?;
    if let Some(old) = session_token(&h) {
        sqlx::query("DELETE FROM admin_sessions WHERE token_hash=?")
            .bind(hash(old))
            .execute(&mut *tx)
            .await?;
    }
    sqlx::query("DELETE FROM admin_sessions WHERE id IN (SELECT id FROM admin_sessions ORDER BY created_at DESC,id DESC LIMIT -1 OFFSET ?)").bind(MAX_SESSIONS-1).execute(&mut *tx).await?;
    sqlx::query("INSERT INTO admin_sessions(id,token_hash,created_at,expires_at) VALUES(?,?,?,?)")
        .bind(id)
        .bind(hash(&token))
        .bind(now)
        .bind(now + lifetime)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(reply(&a, &token, req.remember.then_some(lifetime)))
}
pub async fn logout(State(a): State<App>, h: HeaderMap) -> ApiResult {
    same_origin(&a, &h)?;
    if let Some(token) = session_token(&h) {
        sqlx::query("DELETE FROM admin_sessions WHERE token_hash=?")
            .bind(hash(token))
            .execute(&a.pool)
            .await?;
    }
    Ok(reply(&a, "", Some(0)))
}
pub async fn sessions(State(a): State<App>, h: HeaderMap) -> ApiResult {
    crate::admin(&a, &h)?;
    let current = session_id(&a, &h).await?;
    let rows: Vec<(String,i64,i64)> = sqlx::query_as("SELECT id,created_at,expires_at FROM admin_sessions WHERE expires_at>? ORDER BY created_at DESC").bind(db::now()).fetch_all(&a.pool).await?;
    let items: Vec<_> = rows.into_iter().map(|(id,created,expires)| json!({"id":id,"created_at":created,"expires_at":expires,"current":current.as_ref()==Some(&id)})).collect();
    Ok(Json(json!({"items":items})).into_response())
}
pub async fn revoke(State(a): State<App>, Path(id): Path<String>, h: HeaderMap) -> ApiResult {
    crate::admin(&a, &h)?;
    sqlx::query("DELETE FROM admin_sessions WHERE id=?")
        .bind(id)
        .execute(&a.pool)
        .await?;
    Ok(Json(json!({"revoked":true})).into_response())
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PasswordChange {
    current_password: Option<String>,
    recovery_token: Option<String>,
    new_password: String,
}
pub async fn change_password(
    State(a): State<App>,
    h: HeaderMap,
    Json(req): Json<PasswordChange>,
) -> ApiResult {
    same_origin(&a, &h)?;
    if !a.auth_gate.allow() {
        return Err(error(StatusCode::TOO_MANY_REQUESTS, "too many attempts"));
    }
    if !password_valid(&req.new_password) {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "password must contain 12 to 1024 bytes",
        ));
    }
    let _lock = a.auth_lock.lock().await;
    let (salt, expected): (Vec<u8>, Vec<u8>) =
        sqlx::query_as("SELECT salt,password_hash FROM admin_account WHERE singleton=1")
            .fetch_optional(&a.pool)
            .await?
            .ok_or(error(StatusCode::CONFLICT, "account not configured"))?;
    if let Some(recovery) = req.recovery_token {
        let token = crate::config::secret(&a.cfg.admin_token_env)
            .map_err(|_| error(StatusCode::SERVICE_UNAVAILABLE, "configuration unavailable"))?;
        if !crate::security::equal(&recovery, &token) {
            return Err(error(StatusCode::UNAUTHORIZED, "invalid recovery token"));
        }
    } else {
        if session_id(&a, &h).await?.is_none() {
            return Err(error(StatusCode::UNAUTHORIZED, "session required"));
        }
        let password = req
            .current_password
            .filter(|p| password_valid(p))
            .ok_or(error(StatusCode::UNAUTHORIZED, "current password required"))?;
        use subtle::ConstantTimeEq;
        if !bool::from(
            password_hash(password, salt)
                .await?
                .as_slice()
                .ct_eq(expected.as_slice()),
        ) {
            return Err(error(StatusCode::UNAUTHORIZED, "invalid password"));
        }
    }
    let salt = random::<32>()?.to_vec();
    let derived = password_hash(req.new_password, salt.clone()).await?;
    let mut tx = a.pool.begin().await?;
    sqlx::query("UPDATE admin_account SET salt=?,password_hash=? WHERE singleton=1")
        .bind(salt)
        .bind(derived)
        .execute(&mut *tx)
        .await?;
    sqlx::query("DELETE FROM admin_sessions")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(reply(&a, "", Some(0)))
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cookie_parser_rejects_duplicates() {
        let mut h = HeaderMap::new();
        let token = "a".repeat(64);
        h.insert(header::COOKIE, format!("{COOKIE}={token}").parse().unwrap());
        assert_eq!(session_token(&h), Some(token.as_str()));
        h.append(header::COOKIE, format!("{COOKIE}={token}").parse().unwrap());
        assert!(session_token(&h).is_none());
    }
    #[test]
    fn salt_changes_password_hash() {
        assert_ne!(
            derive(b"example password", &[1; 32]),
            derive(b"example password", &[2; 32])
        );
    }
}
