use crate::config::Kind;
use axum::http::HeaderMap;
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

type HmacSha256 = Hmac<Sha256>;
pub fn header<'a>(h: &'a HeaderMap, key: &str) -> Option<&'a str> {
    h.get(key)?.to_str().ok()
}
pub fn equal(a: &str, b: &str) -> bool {
    let a = Sha256::digest(a.as_bytes());
    let b = Sha256::digest(b.as_bytes());
    bool::from(a.ct_eq(&b))
}
fn verify(secret: &str, chunks: &[&[u8]], signature: &str) -> bool {
    let Ok(bytes) = hex::decode(signature) else {
        return false;
    };
    let mut mac =
        HmacSha256::new_from_slice(secret.as_bytes()).expect("HMAC accepts arbitrary keys");
    for c in chunks {
        mac.update(c);
    }
    mac.verify_slice(&bytes).is_ok()
}
pub fn authenticate(kind: Kind, secret: &str, h: &HeaderMap, body: &[u8], now: i64) -> bool {
    match kind {
        Kind::Github => header(h, "x-hub-signature-256")
            .and_then(|s| s.strip_prefix("sha256="))
            .is_some_and(|s| verify(secret, &[body], s)),
        Kind::Generic => header(h, "authorization")
            .and_then(|s| s.strip_prefix("Bearer "))
            .is_some_and(|s| equal(s, secret)),
        Kind::Asaas => header(h, "asaas-access-token").is_some_and(|s| equal(s, secret)),
        Kind::Stripe => {
            let Some(s) = header(h, "stripe-signature") else {
                return false;
            };
            let mut ts = s.split(',').filter_map(|v| v.strip_prefix("t="));
            let Some(t) = ts.next() else {
                return false;
            };
            if ts.next().is_some() {
                return false;
            }
            let Ok(n) = t.parse::<i64>() else {
                return false;
            };
            if now.abs_diff(n) > 300 {
                return false;
            }
            s.split(',')
                .filter_map(|v| v.strip_prefix("v1="))
                .any(|sig| verify(secret, &[t.as_bytes(), b".", body], sig))
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn github_raw_body() {
        let body = b"{\"x\":1}";
        let key = "test-secret";
        let mut mac = HmacSha256::new_from_slice(key.as_bytes()).unwrap();
        mac.update(body);
        let mut h = HeaderMap::new();
        h.insert(
            "x-hub-signature-256",
            format!("sha256={}", hex::encode(mac.finalize().into_bytes()))
                .parse()
                .unwrap(),
        );
        assert!(authenticate(Kind::Github, key, &h, body, 0));
        assert!(!authenticate(Kind::Github, key, &h, b"{}", 0));
    }
    #[test]
    fn stripe_timestamp() {
        let mut mac = HmacSha256::new_from_slice(b"test-secret").unwrap();
        mac.update(b"1000.{}");
        let mut h = HeaderMap::new();
        h.insert(
            "stripe-signature",
            format!("t=1000,v1={}", hex::encode(mac.finalize().into_bytes()))
                .parse()
                .unwrap(),
        );
        assert!(authenticate(Kind::Stripe, "test-secret", &h, b"{}", 1001));
        assert!(!authenticate(Kind::Stripe, "test-secret", &h, b"{}", 1301));
    }
}
