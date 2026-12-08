//! Ephemeral, bounded request capture. Never dispatches to gateway destinations.
use crate::{admin, db, error, ApiResult, App};
use axum::{
    body::Bytes,
    extract::{OriginalUri, Path, State},
    http::{HeaderMap, Method, StatusCode},
    response::IntoResponse,
    Json,
};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    collections::{HashMap, VecDeque},
    sync::Mutex,
};
use uuid::Uuid;
const TTL: i64 = 3600;
const MAX_SESSIONS: usize = 8;
const MAX_REQUESTS: usize = 30;
const MAX_BYTES: usize = 4 * 1024 * 1024;
const MAX_BODY: usize = 65536;
const MAX_META: usize = 8192;
#[derive(Default)]
pub struct Lab(Mutex<HashMap<String, Session>>);
impl Lab {
    pub fn expire(&self) {
        if let Ok(mut sessions) = self.0.lock() {
            sessions.retain(|_, s| s.expires > db::now());
        }
    }
}
struct Session {
    expires: i64,
    status: u16,
    requests: VecDeque<Capture>,
    window: i64,
    count: u32,
}
#[derive(Serialize)]
struct Capture {
    id: String,
    at: i64,
    method: String,
    query: String,
    headers: Vec<(String, String)>,
    body_base64: String,
    body_bytes: usize,
    status: u16,
    #[serde(skip)]
    size: usize,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Create {
    status: u16,
}
fn lock(lab: &Lab) -> Result<std::sync::MutexGuard<'_, HashMap<String, Session>>, crate::ApiError> {
    let mut sessions = lab
        .0
        .lock()
        .map_err(|_| error(StatusCode::SERVICE_UNAVAILABLE, "playground unavailable"))?;
    sessions.retain(|_, s| s.expires > db::now());
    Ok(sessions)
}
fn response(v: serde_json::Value) -> axum::response::Response {
    ([("cache-control", "no-store")], Json(v)).into_response()
}
pub async fn create(State(a): State<App>, h: HeaderMap, Json(c): Json<Create>) -> ApiResult {
    admin(&a, &h)?;
    if !matches!(c.status, 200 | 204 | 400 | 429 | 500 | 503) {
        return Err(error(StatusCode::BAD_REQUEST, "unsupported test status"));
    }
    let mut sessions = lock(&a.lab)?;
    if sessions.len() >= MAX_SESSIONS {
        return Err(error(
            StatusCode::TOO_MANY_REQUESTS,
            "playground session limit",
        ));
    }
    let id = Uuid::new_v4().simple().to_string();
    let expires = db::now() + TTL;
    sessions.insert(
        id.clone(),
        Session {
            expires,
            status: c.status,
            requests: VecDeque::new(),
            window: 0,
            count: 0,
        },
    );
    Ok(response(
        json!({"id":id,"expires_at":expires,"status":c.status}),
    ))
}
pub async fn list(State(a): State<App>, h: HeaderMap) -> ApiResult {
    admin(&a, &h)?;
    let sessions = lock(&a.lab)?;
    let items:Vec<_>=sessions.iter().map(|(id,s)|json!({"id":id,"expires_at":s.expires,"status":s.status,"count":s.requests.len()})).collect();
    Ok(response(json!({"items":items})))
}
pub async fn read(State(a): State<App>, Path(id): Path<String>, h: HeaderMap) -> ApiResult {
    admin(&a, &h)?;
    let sessions = lock(&a.lab)?;
    let s = sessions
        .get(&id)
        .ok_or(error(StatusCode::NOT_FOUND, "session expired or missing"))?;
    let items:Vec<_>=s.requests.iter().rev().map(|r|json!({"id":r.id,"at":r.at,"method":r.method,"body_bytes":r.body_bytes,"status":r.status})).collect();
    Ok(response(
        json!({"items":items,"expires_at":s.expires,"status":s.status}),
    ))
}
pub async fn detail(
    State(a): State<App>,
    Path((id, rid)): Path<(String, String)>,
    h: HeaderMap,
) -> ApiResult {
    admin(&a, &h)?;
    let sessions = lock(&a.lab)?;
    let r = sessions
        .get(&id)
        .and_then(|s| s.requests.iter().find(|r| r.id == rid))
        .ok_or(error(StatusCode::NOT_FOUND, "capture missing"))?;
    Ok(response(json!(r)))
}
pub async fn remove(State(a): State<App>, Path(id): Path<String>, h: HeaderMap) -> ApiResult {
    admin(&a, &h)?;
    let mut sessions = lock(&a.lab)?;
    sessions
        .remove(&id)
        .ok_or(error(StatusCode::NOT_FOUND, "session missing"))?;
    Ok(response(json!({"deleted":true})))
}
pub async fn capture(
    State(a): State<App>,
    Path(id): Path<String>,
    method: Method,
    OriginalUri(uri): OriginalUri,
    h: HeaderMap,
    body: Bytes,
) -> ApiResult {
    let mut sessions = lock(&a.lab)?;
    let now = db::now();
    let s = sessions
        .get_mut(&id)
        .ok_or(error(StatusCode::NOT_FOUND, "session expired or missing"))?;
    if now / 60 != s.window {
        s.window = now / 60;
        s.count = 0;
    }
    if s.count >= 60 {
        return Err(error(
            StatusCode::TOO_MANY_REQUESTS,
            "playground rate exceeded",
        ));
    }
    s.count += 1;
    if body.len() > MAX_BODY {
        return Err(error(StatusCode::PAYLOAD_TOO_LARGE, "test body too large"));
    }
    let query = uri.query().unwrap_or("").to_string();
    let mut meta = query.len() + method.as_str().len();
    let mut headers = Vec::new();
    for (name, value) in &h {
        let n = name.as_str();
        let v = if matches!(
            n,
            "content-type"
                | "content-length"
                | "accept"
                | "user-agent"
                | "x-event-type"
                | "x-github-event"
        ) {
            value.to_str().unwrap_or("[binary]").to_string()
        } else {
            "[redacted]".into()
        };
        meta += n.len() + v.len() + 32;
        if meta > MAX_META {
            return Err(error(
                StatusCode::PAYLOAD_TOO_LARGE,
                "test metadata too large",
            ));
        }
        headers.push((n.to_string(), v));
    }
    if meta > MAX_META {
        return Err(error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "test metadata too large",
        ));
    }
    let status = s.status;
    let encoded = STANDARD.encode(&body);
    let size = encoded.len() + meta + 256;
    // Evict only this session's oldest entries; never erase another session to admit traffic.
    let other: usize = sessions
        .iter()
        .filter(|(k, _)| *k != &id)
        .flat_map(|(_, s)| s.requests.iter())
        .map(|r| r.size)
        .sum();
    let s = sessions.get_mut(&id).unwrap();
    if other + size > MAX_BYTES {
        return Err(error(
            StatusCode::SERVICE_UNAVAILABLE,
            "playground capacity reached",
        ));
    }
    while s.requests.len() >= MAX_REQUESTS
        || other + size + s.requests.iter().map(|r| r.size).sum::<usize>() > MAX_BYTES
    {
        s.requests.pop_front();
    }
    s.requests.push_back(Capture {
        id: Uuid::new_v4().to_string(),
        at: now,
        method: method.to_string(),
        query,
        headers,
        body_base64: encoded,
        body_bytes: body.len(),
        status,
        size,
    });
    Ok((
        StatusCode::from_u16(status).unwrap(),
        [
            ("cache-control", "no-store"),
            ("x-content-type-options", "nosniff"),
        ],
    )
        .into_response())
}
