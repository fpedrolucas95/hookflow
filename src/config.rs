use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    net::SocketAddr,
    path::PathBuf,
};

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub listen: SocketAddr,
    pub database: PathBuf,
    pub admin_token_env: String,
    #[serde(default)]
    pub admin_origin: String,
    pub max_payload_bytes: usize,
    pub max_pending: i64,
    #[serde(default = "default_source_events")]
    pub max_source_events: i64,
    #[serde(default = "default_destination_pending")]
    pub max_destination_pending: i64,
    /// Overrides keyed by logical destination, including historical deliveries.
    #[serde(default)]
    pub destination_pending_limits: HashMap<String, i64>,
    #[serde(default)]
    pub destination_byte_limits: HashMap<String, i64>,
    #[serde(default = "default_free")]
    pub min_free_bytes: u64,
    #[serde(default)]
    pub allowed_private_targets: HashMap<String, Vec<std::net::IpAddr>>,
    pub max_events: i64,
    pub retention_days: i64,
    #[serde(default = "default_dedup_days")]
    pub deduplication_days: i64,
    #[serde(default = "default_dedup_limit")]
    pub max_deduplication_keys: i64,
    #[serde(default = "default_retry_base")]
    pub retry_base_seconds: i64,
    #[serde(default = "default_retry_cap")]
    pub retry_cap_seconds: i64,
    #[serde(default = "default_circuit_threshold")]
    pub circuit_failure_threshold: i64,
    #[serde(default = "default_circuit_cooldown")]
    pub circuit_cooldown_seconds: i64,
    #[serde(default = "default_retry_window")]
    pub retry_window_seconds: i64,
    #[serde(default = "default_request_timeout")]
    pub request_timeout_seconds: u64,
    /// Opt-in retention for terminal failures; absent means retain indefinitely.
    pub failure_retention_days: Option<i64>,
    #[serde(default = "default_http_concurrency")]
    pub max_http_concurrency: usize,
    #[serde(default = "default_workers")]
    pub workers: usize,
    #[serde(default = "default_rate")]
    pub requests_per_minute: u32,
    #[serde(default = "default_bytes")]
    pub max_stored_bytes: i64,
    #[serde(default = "default_physical_bytes")]
    pub max_database_bytes: u64,
    #[serde(default)]
    pub allowed_source_secrets: Vec<String>,
    #[serde(default)]
    pub allowed_destination_origins: Vec<String>,
    /// Explicit origin -> bearer environment names; HTTP requires opt-in per destination.
    #[serde(default)]
    pub allowed_destination_credentials: HashMap<String, Vec<String>>,
    #[serde(default)]
    pub sources: HashMap<String, Source>,
    #[serde(default)]
    pub destinations: HashMap<String, Destination>,
    #[serde(default)]
    pub routes: Vec<Route>,
}
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Source {
    pub kind: Kind,
    pub secret_env: String,
}
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Github,
    Stripe,
    Generic,
    Asaas,
}
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Destination {
    pub url: String,
    pub bearer_env: Option<String>,
    #[serde(default)]
    pub signing_env: Option<String>,
    pub allow_http: Option<bool>,
    pub max_attempts: u32,
    #[serde(default)]
    pub retry_window_seconds: Option<i64>,
    #[serde(default)]
    pub retry_base_seconds: Option<i64>,
    #[serde(default)]
    pub retry_cap_seconds: Option<i64>,
}
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Route {
    pub source: String,
    pub event: String,
    #[serde(default)]
    pub filters: HashMap<String, serde_json::Value>,
    pub destinations: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mapping: Option<crate::engine::Mapping>,
}
fn default_dedup_days() -> i64 {
    30
}
fn default_dedup_limit() -> i64 {
    100000
}
fn default_retry_window() -> i64 {
    86400
}
fn default_request_timeout() -> u64 {
    30
}
fn default_retry_base() -> i64 {
    10
}
fn default_retry_cap() -> i64 {
    28800
}
fn default_circuit_threshold() -> i64 {
    3
}
fn default_circuit_cooldown() -> i64 {
    60
}
fn default_physical_bytes() -> u64 {
    256 * 1024 * 1024
}
fn default_http_concurrency() -> usize {
    16
}
fn default_source_events() -> i64 {
    1000
}
fn default_destination_pending() -> i64 {
    250
}
fn default_free() -> u64 {
    128 * 1024 * 1024
}
fn default_workers() -> usize {
    4
}
fn default_rate() -> u32 {
    120
}
fn default_bytes() -> i64 {
    64 * 1024 * 1024
}
pub fn secret(name: &str) -> Result<String> {
    let s = std::env::var(name).with_context(|| format!("missing environment variable {name}"))?;
    if s.len() < 16 || s.chars().any(char::is_control) {
        bail!("invalid secret in {name}");
    }
    Ok(s)
}
impl Config {
    pub fn load(path: &str) -> Result<Self> {
        let mut c: Self = toml::from_str(&std::fs::read_to_string(path)?)?;
        if !c.listen.ip().is_loopback() {
            bail!("listen must be loopback; use a reverse proxy or tunnel");
        }
        if !(1024..=1048576).contains(&c.max_payload_bytes)
            || !(1..=100000).contains(&c.max_pending)
            || !(1..=100000).contains(&c.max_events)
            || !(1..=365).contains(&c.retention_days)
            || !(1..=365).contains(&c.deduplication_days)
            || !(1..=1000000).contains(&c.max_deduplication_keys)
            || !(1..=604800).contains(&c.retry_window_seconds)
            || !(1..=120).contains(&c.request_timeout_seconds)
            || !(1..=3600).contains(&c.retry_base_seconds)
            || !(c.retry_base_seconds..=86400).contains(&c.retry_cap_seconds)
            || !(1..=100).contains(&c.circuit_failure_threshold)
            || !(1..=86400).contains(&c.circuit_cooldown_seconds)
            || c.failure_retention_days
                .is_some_and(|days| !(1..=365).contains(&days))
            || !(1..=128).contains(&c.max_http_concurrency)
            || !(16 * 1024 * 1024..=8 * 1024 * 1024 * 1024).contains(&c.max_database_bytes)
            || c.max_database_bytes <= c.max_stored_bytes as u64
        {
            bail!("invalid resource limits");
        }
        if !(1..=8).contains(&c.workers)
            || !(1..=6000).contains(&c.requests_per_minute)
            || !(1048576..=536870912).contains(&c.max_stored_bytes)
        {
            bail!("invalid worker, rate or storage limits");
        }
        if !(1..=100000).contains(&c.max_source_events)
            || !(1..=100000).contains(&c.max_destination_pending)
            || c.min_free_bytes < 16 * 1024 * 1024
        {
            bail!("invalid resilience limits");
        }
        for (name, limit) in &c.destination_pending_limits {
            validate_name(name)?;
            if !(1..=c.max_pending).contains(limit) {
                bail!("invalid destination pending limit");
            }
        }
        for (name, limit) in &c.destination_byte_limits {
            validate_name(name)?;
            if !(1024..=c.max_stored_bytes).contains(limit) {
                bail!("invalid destination byte limit");
            }
        }
        if c.admin_origin.is_empty() {
            c.admin_origin = format!("http://localhost:{}", c.listen.port());
        }
        let parsed = reqwest::Url::parse(&c.admin_origin)?;
        anyhow::ensure!(
            parsed.origin().ascii_serialization() == c.admin_origin
                && parsed.username().is_empty()
                && parsed.password().is_none()
                && (parsed.scheme() == "https"
                    || (parsed.scheme() == "http"
                        && matches!(parsed.host_str(), Some("localhost" | "127.0.0.1" | "[::1]")))),
            "admin_origin must be an HTTPS origin or local HTTP origin"
        );
        secret(&c.admin_token_env)?;
        let policy = Policy::from_config(&c)?;
        policy.validate(&c.seed())?;
        Ok(c)
    }
    pub fn destination_pending_limit(&self, name: &str) -> i64 {
        self.destination_pending_limits
            .get(name)
            .copied()
            .unwrap_or(self.max_destination_pending)
            .min(self.max_pending)
    }
    pub fn destination_byte_limit(&self, name: &str) -> i64 {
        self.destination_byte_limits
            .get(name)
            .copied()
            .unwrap_or(self.max_stored_bytes)
    }
    pub fn seed(&self) -> Integrations {
        Integrations {
            sources: self.sources.clone(),
            destinations: self.destinations.clone(),
            routes: self.routes.clone(),
        }
    }
}
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Integrations {
    pub sources: HashMap<String, Source>,
    pub destinations: HashMap<String, Destination>,
    pub routes: Vec<Route>,
}
fn validate_name(name: &str) -> Result<()> {
    if name.is_empty()
        || name.len() > 64
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        bail!("invalid identifier {name}");
    }
    Ok(())
}

/// The browser can select only credentials and origins explicitly authorized by the operator.
/// An origin allowlist is not a DNS/IP firewall. Only trusted operators should configure it.
#[derive(Clone, Debug, Serialize)]
pub struct Policy {
    pub source_secrets: HashSet<String>,
    pub destination_origins: HashSet<String>,
    pub destination_credentials: HashMap<String, HashSet<String>>,
}
fn parse_destination(url: &str) -> Result<reqwest::Url> {
    let u = reqwest::Url::parse(url)?;
    if !matches!(u.scheme(), "http" | "https")
        || u.host_str().is_none()
        || !u.username().is_empty()
        || u.password().is_some()
        || u.fragment().is_some()
    {
        bail!("invalid destination URL");
    }
    Ok(u)
}
fn origin(url: &str) -> Result<String> {
    Ok(parse_destination(url)?.origin().ascii_serialization())
}
pub(crate) fn declared_origin(url: &str) -> Result<String> {
    let u = parse_destination(url)?;
    if u.path() != "/" || u.query().is_some() {
        bail!("allowlist entries must be origins, not paths");
    }
    Ok(u.origin().ascii_serialization())
}
pub(crate) fn env_name(name: &str) -> Result<()> {
    if name.is_empty()
        || name.len() > 128
        || !name
            .bytes()
            .enumerate()
            .all(|(i, b)| b == b'_' || b.is_ascii_alphabetic() || (i > 0 && b.is_ascii_digit()))
    {
        bail!("invalid environment reference");
    }
    Ok(())
}
impl Policy {
    pub fn from_config(c: &Config) -> Result<Self> {
        let mut p = Self {
            source_secrets: c.allowed_source_secrets.iter().cloned().collect(),
            destination_origins: HashSet::new(),
            destination_credentials: HashMap::new(),
        };
        p.source_secrets
            .extend(c.sources.values().map(|s| s.secret_env.clone()));
        for o in &c.allowed_destination_origins {
            p.destination_origins.insert(declared_origin(o)?);
        }
        for (o, names) in &c.allowed_destination_credentials {
            let o = declared_origin(o)?;
            p.destination_origins.insert(o.clone());
            p.destination_credentials
                .entry(o)
                .or_default()
                .extend(names.iter().cloned());
        }
        for d in c.destinations.values() {
            let o = origin(&d.url)?;
            p.destination_origins.insert(o.clone());
            for env in [&d.bearer_env, &d.signing_env].into_iter().flatten() {
                p.destination_credentials
                    .entry(o.clone())
                    .or_default()
                    .insert(env.clone());
            }
        }
        if p.source_secrets.len() > 256
            || p.destination_origins.len() > 256
            || p.destination_credentials
                .values()
                .map(HashSet::len)
                .sum::<usize>()
                > 256
        {
            bail!("policy capacity exceeded");
        }
        for name in &p.source_secrets {
            env_name(name)?;
            if name == &c.admin_token_env {
                bail!("admin token cannot be used as source credential");
            }
            secret(name)?;
        }
        for name in p.destination_credentials.values().flatten() {
            env_name(name)?;
            if name == &c.admin_token_env || p.source_secrets.contains(name) {
                bail!("destination credentials must be separate from admin and source credentials");
            }
            secret(name)?;
        }
        Ok(p)
    }
    pub fn validate_destination(&self, name: &str, d: &Destination) -> Result<()> {
        validate_name(name)?;
        if d.url.len() > 2048 {
            bail!("destination {name}: URL too long");
        }
        let u = parse_destination(&d.url)
            .map_err(|_| anyhow::anyhow!("destination {name}: invalid URL"))?;
        let o = u.origin().ascii_serialization();
        if !self.destination_origins.contains(&o) {
            bail!("destination {name}: origin not authorized");
        }
        if u.scheme() == "http" && d.allow_http != Some(true) {
            bail!("destination {name}: HTTP requires explicit opt-in");
        }
        if !(1..=20).contains(&d.max_attempts) {
            bail!("destination {name}: invalid max_attempts");
        }
        if d.retry_window_seconds
            .is_some_and(|n| !(1..=604800).contains(&n))
            || d.retry_base_seconds
                .is_some_and(|n| !(1..=3600).contains(&n))
            || d.retry_cap_seconds
                .is_some_and(|n| !(3600..=86400).contains(&n))
        {
            bail!("destination {name}: invalid retry policy");
        }
        for env in [&d.bearer_env, &d.signing_env].into_iter().flatten() {
            if !self
                .destination_credentials
                .get(&o)
                .is_some_and(|names| names.contains(env))
            {
                bail!("destination {name}: credential not authorized for origin");
            }
        }
        if let Some(env) = &d.signing_env {
            if d.bearer_env.as_ref() == Some(env) {
                bail!("destination {name}: signing and bearer credentials must differ");
            }
            if !env.starts_with("HF_MANAGED_") {
                crate::protocol::signing_key(&secret(env)?)?;
            }
        }
        Ok(())
    }
    pub fn validate(&self, c: &Integrations) -> Result<()> {
        if c.sources.len() > 128 || c.destinations.len() > 128 || c.routes.len() > 512 {
            bail!("too many configured integrations");
        }
        for (name, s) in &c.sources {
            validate_name(name)?;
            if !self.source_secrets.contains(&s.secret_env) {
                bail!("source {name}: credential not authorized");
            }
        }
        for (name, d) in &c.destinations {
            self.validate_destination(name, d)?;
        }
        for r in &c.routes {
            if !c.sources.contains_key(&r.source)
                || r.event.is_empty()
                || r.event.len() > 128
                || r.event.chars().any(char::is_control)
                || r.destinations.is_empty()
                || r.destinations.len() > 128
                || r.filters.len() > 32
                || r.filters.keys().any(|k| !valid_pointer(k))
            {
                bail!("invalid route");
            }
            if let Some(mapping) = &r.mapping {
                crate::engine::validate(mapping)?;
            }
            for d in &r.destinations {
                if !c.destinations.contains_key(d) {
                    bail!("unknown destination {d}");
                }
            }
        }
        Ok(())
    }
}
pub(crate) fn valid_pointer(p: &str) -> bool {
    if !p.starts_with('/') || p.len() > 512 {
        return false;
    }
    let mut it = p.bytes();
    while let Some(b) = it.next() {
        if b == b'~' && !matches!(it.next(), Some(b'0' | b'1')) {
            return false;
        }
    }
    true
}
#[cfg(test)]
mod policy_tests {
    use super::*;
    #[test]
    fn origin_bound_credentials() {
        let p = Policy {
            source_secrets: HashSet::from(["SOURCE".into()]),
            destination_origins: HashSet::from([
                "https://example.com".into(),
                "https://example.org".into(),
            ]),
            destination_credentials: HashMap::from([(
                "https://example.com".into(),
                HashSet::from(["TOKEN".into()]),
            )]),
        };
        let mut i = Integrations {
            sources: HashMap::new(),
            destinations: HashMap::from([(
                "d".into(),
                Destination {
                    url: "https://example.com/hook".into(),
                    bearer_env: Some("TOKEN".into()),
                    signing_env: None,
                    allow_http: None,
                    max_attempts: 3,
                    retry_window_seconds: None,
                    retry_base_seconds: None,
                    retry_cap_seconds: None,
                },
            )]),
            routes: vec![],
        };
        assert!(p.validate(&i).is_ok());
        i.destinations.get_mut("d").unwrap().url = "https://example.org/hook".into();
        assert!(p.validate(&i).is_err());
        i.destinations.get_mut("d").unwrap().bearer_env = None;
        assert!(p.validate(&i).is_ok());
        i.destinations.get_mut("d").unwrap().url = "https://127.0.0.1/hook".into();
        assert!(p.validate(&i).is_err());
    }
    #[test]
    fn json_pointer_escaping() {
        assert!(valid_pointer("/a~1b/~0"));
        assert!(!valid_pointer("/a~2"));
        assert!(!valid_pointer("a"));
    }
}
