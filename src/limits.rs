use std::{collections::HashMap, sync::Mutex, time::Instant};
/// Token bucket per configured, authenticated source. No unbounded attacker keys.
pub struct Limiter {
    rate: u32,
    buckets: Mutex<HashMap<String, (f64, Instant)>>,
}
impl Limiter {
    pub fn new(rate: u32) -> Self {
        Self {
            rate,
            buckets: Mutex::new(HashMap::new()),
        }
    }
    pub fn retain_sources(&self, sources: &HashMap<String, crate::config::Source>) {
        if let Ok(mut buckets) = self.buckets.lock() {
            buckets.retain(|name, _| sources.contains_key(name));
        }
    }
    pub fn allow(&self, source: &str) -> bool {
        let Ok(mut buckets) = self.buckets.lock() else {
            return false;
        };
        let now = Instant::now();
        let cap = f64::from(self.rate);
        let bucket = buckets.entry(source.to_owned()).or_insert((cap, now));
        bucket.0 = (bucket.0 + now.duration_since(bucket.1).as_secs_f64() * cap / 60.0).min(cap);
        bucket.1 = now;
        if bucket.0 < 1.0 {
            false
        } else {
            bucket.0 -= 1.0;
            true
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn independent_sources() {
        let l = Limiter::new(2);
        assert!(l.allow("a"));
        assert!(l.allow("a"));
        assert!(!l.allow("a"));
        assert!(l.allow("b"));
    }
}
