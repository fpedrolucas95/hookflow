//! Conservative IPv4-only public egress. Explicit private IP pinning per origin.
use crate::config::Config;
use std::{
    net::{IpAddr, Ipv4Addr, SocketAddr},
    time::{Duration, Instant},
};
pub struct EgressError {
    pub retry: bool,
    pub message: &'static str,
}
fn denied() -> EgressError {
    EgressError {
        retry: false,
        message: "egress address denied",
    }
}
fn transient() -> EgressError {
    EgressError {
        retry: true,
        message: "egress DNS unavailable",
    }
}
fn permitted(ip: IpAddr, allowed: &[IpAddr]) -> bool {
    let IpAddr::V4(v) = ip else { return false };
    let [a, b, c, _] = v.octets();
    // Always deny special-purpose and link-local ranges; private/loopback require exact operator opt-in.
    if a == 0
        || a >= 224
        || (a == 169 && b == 254)
        || (a == 100 && (64..=127).contains(&b))
        || (a == 192 && b == 0 && (c == 0 || c == 2))
        || (a == 192 && b == 88 && c == 99)
        || (a == 198 && (b == 18 || b == 19 || b == 51 && c == 100))
        || (a == 203 && b == 0 && c == 113)
    {
        return false;
    }
    if v.is_private() || v.is_loopback() {
        return allowed.contains(&ip);
    }
    true
}
const CACHE_LIMIT: usize = 16;
const CACHE_TTL: Duration = Duration::from_secs(60);

#[derive(Default)]
pub struct ClientCache {
    entries: std::sync::Mutex<Vec<Entry>>,
}
struct Entry {
    origin: String,
    addresses: Vec<SocketAddr>,
    created: Instant,
    client: reqwest::Client,
}
impl ClientCache {
    pub fn expire(&self) {
        if let Ok(mut entries) = self.entries.lock() {
            entries.retain(|e| e.created.elapsed() < CACHE_TTL);
        }
    }

    pub async fn client(&self, cfg: &Config, url: &str) -> Result<reqwest::Client, EgressError> {
        let u = reqwest::Url::parse(url).map_err(|_| denied())?;
        let host = u.host_str().ok_or_else(denied)?;
        let port = u.port_or_known_default().ok_or_else(denied)?;
        let origin = u.origin().ascii_serialization();
        let allowed = cfg
            .allowed_private_targets
            .get(&origin)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        // Resolve and validate on every attempt, including cache hits.
        let addresses = if let Ok(ip) = host.parse::<Ipv4Addr>() {
            vec![SocketAddr::new(IpAddr::V4(ip), port)]
        } else {
            if host.contains(':') {
                return Err(denied());
            }
            tokio::time::timeout(
                Duration::from_secs(5),
                tokio::net::lookup_host((host, port)),
            )
            .await
            .map_err(|_| transient())?
            .map_err(|_| transient())?
            .filter(|a| a.is_ipv4())
            .collect()
        };
        self.validated_client(origin, host, addresses, allowed)
    }

    fn validated_client(
        &self,
        origin: String,
        host: &str,
        mut addresses: Vec<SocketAddr>,
        allowed: &[IpAddr],
    ) -> Result<reqwest::Client, EgressError> {
        // A changed or forbidden DNS answer cannot reuse an older pool.
        if addresses.is_empty() || addresses.iter().any(|a| !permitted(a.ip(), allowed)) {
            if let Ok(mut entries) = self.entries.lock() {
                entries.retain(|e| e.origin != origin);
            }
            return Err(denied());
        }
        addresses.sort_unstable();
        addresses.dedup();
        let mut entries = self.entries.lock().map_err(|_| transient())?;
        entries.retain(|e| e.created.elapsed() < CACHE_TTL);
        if let Some(entry) = entries
            .iter()
            .find(|e| e.origin == origin && e.addresses == addresses)
        {
            return Ok(entry.client.clone());
        }
        entries.retain(|e| e.origin != origin);
        let mut builder = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(20))
            .pool_idle_timeout(Duration::from_secs(30))
            .pool_max_idle_per_host(2);
        if host.parse::<Ipv4Addr>().is_err() {
            builder = builder.resolve_to_addrs(host, &addresses);
        }
        let client = builder.build().map_err(|_| transient())?;
        if entries.len() >= CACHE_LIMIT {
            entries.remove(0);
        }
        entries.push(Entry {
            origin,
            addresses,
            created: Instant::now(),
            client: client.clone(),
        });
        Ok(client)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn cache_revalidates_and_bounds_entries() {
        let cache = ClientCache::default();
        let origin = "http://example.test".to_owned();
        let first = vec!["8.8.8.8:80".parse().unwrap()];
        assert!(cache
            .validated_client(origin.clone(), "example.test", first.clone(), &[])
            .is_ok());
        let created = cache.entries.lock().unwrap()[0].created;
        assert!(cache
            .validated_client(origin.clone(), "example.test", first, &[])
            .is_ok());
        assert_eq!(cache.entries.lock().unwrap()[0].created, created);
        let changed = vec!["1.1.1.1:80".parse().unwrap()];
        assert!(cache
            .validated_client(origin.clone(), "example.test", changed.clone(), &[])
            .is_ok());
        assert_eq!(cache.entries.lock().unwrap()[0].addresses, changed);
        let forbidden = vec!["127.0.0.1:80".parse().unwrap()];
        assert!(cache
            .validated_client(origin, "example.test", forbidden, &[])
            .is_err());
        assert!(cache.entries.lock().unwrap().is_empty());
        for i in 0..CACHE_LIMIT + 1 {
            let host = format!("host{i}.test");
            assert!(cache
                .validated_client(format!("http://{host}"), &host, changed.clone(), &[])
                .is_ok());
        }
        assert_eq!(cache.entries.lock().unwrap().len(), CACHE_LIMIT);
        for entry in cache.entries.lock().unwrap().iter_mut() {
            entry.created -= CACHE_TTL;
        }
        cache.expire();
        assert!(cache.entries.lock().unwrap().is_empty());
    }
    #[test]
    fn policy() {
        let ip = |s: &str| s.parse::<IpAddr>().unwrap();
        assert!(permitted(ip("8.8.8.8"), &[]));
        assert!(!permitted(ip("127.0.0.1"), &[]));
        assert!(permitted(ip("127.0.0.1"), &[ip("127.0.0.1")]));
        assert!(!permitted(ip("169.254.169.254"), &[ip("169.254.169.254")]));
        assert!(!permitted(ip("::ffff:127.0.0.1"), &[]));
    }
}
