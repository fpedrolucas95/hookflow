//! Deterministic, non-executable JSON mapping. No network or secret access.
use crate::config::Integrations;
use anyhow::{bail, Result};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Field {
    Pointer {
        path: String,
        #[serde(default)]
        optional: bool,
    },
    Literal {
        value: Value,
    },
    Metadata {
        field: Metadata,
    },
    Template {
        segments: Vec<Segment>,
    },
}
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Segment {
    Text {
        value: String,
    },
    Pointer {
        path: String,
        #[serde(default)]
        optional: bool,
    },
    Metadata {
        field: Metadata,
    },
}
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Metadata {
    Source,
    Event,
}
pub type Mapping = BTreeMap<String, Field>;
pub type Plan = BTreeMap<String, Option<Vec<u8>>>;

pub fn validate(mapping: &Mapping) -> Result<()> {
    if mapping.len() > 64 {
        bail!("mapping has too many fields");
    }
    for (key, field) in mapping {
        if key.is_empty() || key.len() > 128 || key.chars().any(char::is_control) {
            bail!("invalid mapping key");
        }
        if let Field::Template { segments } = field {
            if segments.is_empty() || segments.len() > 64 {
                bail!("invalid template segments");
            }
            for segment in segments {
                if let Segment::Pointer { path, .. } = segment {
                    if !crate::config::valid_pointer(path) {
                        bail!("invalid template pointer");
                    }
                }
            }
        }
        if let Field::Pointer { path, .. } = field {
            if !path.is_empty() && !crate::config::valid_pointer(path) {
                bail!("invalid mapping JSON pointer");
            }
        }
    }
    if serde_json::to_vec(mapping)?.len() > 65536 {
        bail!("mapping definition exceeds 64 KiB");
    }
    Ok(())
}
fn render(
    mapping: &Mapping,
    source: &str,
    event: &str,
    payload: &Value,
    limit: usize,
) -> Result<Vec<u8>> {
    let mut obj = Map::new();
    let mut size = 2usize;
    for (key, field) in mapping {
        let owned;
        let value = match field {
            Field::Pointer { path, optional } => match payload.pointer(path) {
                Some(v) => v,
                None if *optional => &Value::Null,
                None => bail!("required mapping field is missing"),
            },
            Field::Literal { value } => value,
            Field::Template { segments } => {
                let mut text = String::new();
                for segment in segments {
                    match segment {
                        Segment::Text { value } => text.push_str(value),
                        Segment::Metadata { field } => text.push_str(match field {
                            Metadata::Source => source,
                            Metadata::Event => event,
                        }),
                        Segment::Pointer { path, optional } => match payload.pointer(path) {
                            Some(Value::String(s)) => text.push_str(s),
                            Some(v) => text.push_str(&serde_json::to_string(v)?),
                            None if *optional => {}
                            None => bail!("required template field is missing"),
                        },
                    }
                    if text.len() > limit {
                        bail!("mapped payload exceeds limit");
                    }
                }
                owned = Value::String(text);
                &owned
            }
            Field::Metadata { field } => {
                owned = Value::String(
                    match field {
                        Metadata::Source => source,
                        Metadata::Event => event,
                    }
                    .to_owned(),
                );
                &owned
            }
        };
        size = size.saturating_add(
            serde_json::to_vec(key)?.len()
                + serde_json::to_vec(value)?.len()
                + 1
                + usize::from(!obj.is_empty()),
        );
        if size > limit {
            bail!("mapped payload exceeds limit");
        }
        obj.insert(key.clone(), value.clone());
    }
    let body = serde_json::to_vec(&obj)?;
    if body.len() > limit {
        bail!("mapped payload exceeds limit");
    }
    Ok(body)
}
/// One delivery per destination. Identical mappings coalesce; conflicting output is rejected.
/// The extra stored output per event is bounded, independently of number of routes.
pub fn plan(
    config: &Integrations,
    source: &str,
    event: &str,
    payload: &Value,
    limit: usize,
) -> Result<Plan> {
    let mut plan = Plan::new();
    let mut stored = 0usize;
    let budget = limit.saturating_mul(4).min(1048576);
    for route in &config.routes {
        if route.source != source
            || (route.event != "*" && route.event != event)
            || !route
                .filters
                .iter()
                .all(|(p, v)| payload.pointer(p) == Some(v))
        {
            continue;
        }
        let body = route
            .mapping
            .as_ref()
            .map(|m| render(m, source, event, payload, limit))
            .transpose()?;
        for dest in &route.destinations {
            if let Some(previous) = plan.get(dest) {
                if previous != &body {
                    bail!("overlapping routes produce conflicting payloads");
                }
                continue;
            }
            stored = stored.saturating_add(body.as_ref().map_or(0, Vec::len));
            if stored > budget {
                bail!("combined mapped payloads exceed event budget");
            }
            plan.insert(dest.clone(), body.clone());
        }
    }
    Ok(plan)
}
#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    fn config(routes: Value) -> Integrations {
        serde_json::from_value(json!({"sources":{},"destinations":{},"routes":routes})).unwrap()
    }
    #[test]
    fn mapping_preserves_types_and_optional_null() {
        let c = config(
            json!([{"source":"s","event":"*","destinations":["d"],"mapping":{"id":{"kind":"pointer","path":"/id"},"missing":{"kind":"pointer","path":"/absent","optional":true},"agent":{"kind":"literal","value":"review"},"event":{"kind":"metadata","field":"event"}}}]),
        );
        let p = plan(&c, "s", "opened", &json!({"id":42}), 1024).unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(p["d"].as_ref().unwrap()).unwrap(),
            json!({"id":42,"missing":null,"agent":"review","event":"opened"})
        );
    }
    #[test]
    fn missing_required_and_limit() {
        let c = config(
            json!([{"source":"s","event":"*","destinations":["d"],"mapping":{"x":{"kind":"pointer","path":"/x"}}}]),
        );
        assert!(plan(&c, "s", "e", &json!({}), 1024).is_err());
        assert!(plan(&c, "s", "e", &json!({"x":"a".repeat(1024)}), 1024).is_err());
    }
    #[test]
    fn exact_payload_limit() {
        let mapping: Mapping =
            serde_json::from_value(json!({"x":{"kind":"literal","value":1}})).unwrap();
        assert_eq!(
            render(&mapping, "s", "e", &json!({}), 7).unwrap(),
            b"{\"x\":1}"
        );
        assert!(render(&mapping, "s", "e", &json!({}), 6).is_err());
    }
    #[test]
    fn overlap_and_legacy() {
        let route = json!({"source":"s","event":"*","destinations":["d"]});
        let c = config(json!([route.clone(), route.clone()]));
        assert_eq!(plan(&c, "s", "e", &json!({}), 1024).unwrap()["d"], None);
        let mut other = route.clone();
        other["mapping"] = json!({});
        assert!(plan(&config(json!([route, other])), "s", "e", &json!({}), 1024).is_err());
    }
}
