//! Conservative IPv4-only public egress. Explicit private IP pinning per origin.
use crate::config::Config;
use std::{
    net::{IpAddr, Ipv4Addr, SocketAddr},
    time::Duration,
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
pub async fn client(cfg: &Config, url: &str) -> Result<reqwest::Client, EgressError> {
    let u = reqwest::Url::parse(url).map_err(|_| denied())?;
    let host = u.host_str().ok_or_else(denied)?;
    let port = u.port_or_known_default().ok_or_else(denied)?;
    let origin = u.origin().ascii_serialization();
    let allowed = cfg
        .allowed_private_targets
        .get(&origin)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let mut builder = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(20));
    if let Ok(ip) = host.parse::<Ipv4Addr>() {
        if !permitted(IpAddr::V4(ip), allowed) {
            return Err(denied());
        }
    } else {
        if host.contains(':') {
            return Err(denied());
        }
        let addrs: Vec<SocketAddr> = tokio::time::timeout(
            Duration::from_secs(5),
            tokio::net::lookup_host((host, port)),
        )
        .await
        .map_err(|_| transient())?
        .map_err(|_| transient())?
        .collect();
        // Ignore IPv6 (unsupported), but reject any unauthorized IPv4 answer, not just the first one.
        let ipv4: Vec<_> = addrs.into_iter().filter(|a| a.is_ipv4()).collect();
        if ipv4.is_empty() || ipv4.iter().any(|a| !permitted(a.ip(), allowed)) {
            return Err(denied());
        }
        builder = builder.resolve_to_addrs(host, &ipv4);
    }
    builder.build().map_err(|_| transient())
}
#[cfg(test)]
mod tests {
    use super::*;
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
