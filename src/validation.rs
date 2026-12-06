use std::{collections::HashSet, fmt};

use serde::{
    Deserialize,
    de::{self, MapAccess, SeqAccess, Visitor},
};
use serde_json::{Map, Value};

const MAX_SCHEMA_DEPTH: usize = 12;
const MAX_SCHEMA_NODES: usize = 128;
pub(crate) const MAX_RESULT_VALIDATION_BYTES: usize = 256 * 1024;
pub(crate) const MIN_VALIDATED_RESULT_BYTES: usize = 192;

pub(crate) fn parse_unique_json(bytes: &[u8]) -> Result<Value, serde_json::Error> {
    serde_json::from_slice::<UniqueValue>(bytes).map(|value| value.0)
}

struct UniqueValue(Value);
impl<'de> Deserialize<'de> for UniqueValue {
    fn deserialize<D: de::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct UniqueVisitor;
        impl<'de> Visitor<'de> for UniqueVisitor {
            type Value = UniqueValue;
            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("JSON without duplicate keys")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut result = Map::new();
                while let Some(key) = map.next_key::<String>()? {
                    if result.contains_key(&key) {
                        return Err(de::Error::custom("duplicate key"));
                    }
                    result.insert(key, map.next_value::<UniqueValue>()?.0);
                }
                Ok(UniqueValue(Value::Object(result)))
            }
            fn visit_seq<A: SeqAccess<'de>>(
                self,
                mut sequence: A,
            ) -> Result<Self::Value, A::Error> {
                let mut values = Vec::new();
                while let Some(value) = sequence.next_element::<UniqueValue>()? {
                    values.push(value.0);
                }
                Ok(UniqueValue(Value::Array(values)))
            }
            fn visit_str<E: de::Error>(self, value: &str) -> Result<Self::Value, E> {
                Ok(UniqueValue(Value::String(value.into())))
            }
            fn visit_string<E: de::Error>(self, value: String) -> Result<Self::Value, E> {
                Ok(UniqueValue(Value::String(value)))
            }
            fn visit_bool<E: de::Error>(self, value: bool) -> Result<Self::Value, E> {
                Ok(UniqueValue(Value::Bool(value)))
            }
            fn visit_i64<E: de::Error>(self, value: i64) -> Result<Self::Value, E> {
                Ok(UniqueValue(value.into()))
            }
            fn visit_u64<E: de::Error>(self, value: u64) -> Result<Self::Value, E> {
                Ok(UniqueValue(value.into()))
            }
            fn visit_f64<E: de::Error>(self, value: f64) -> Result<Self::Value, E> {
                serde_json::Number::from_f64(value)
                    .map(|number| UniqueValue(Value::Number(number)))
                    .ok_or_else(|| de::Error::custom("invalid number"))
            }
            fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
                Ok(UniqueValue(Value::Null))
            }
        }
        deserializer.deserialize_any(UniqueVisitor)
    }
}

// Compare integral tokens exactly, including mixed integer/float bounds above 2^53.
fn numeric_order(a: &Value, b: &Value) -> Option<std::cmp::Ordering> {
    fn integer(v: &Value) -> Option<i128> {
        v.as_i64()
            .map(i128::from)
            .or_else(|| v.as_u64().map(i128::from))
    }
    fn mixed(i: i128, f: f64) -> std::cmp::Ordering {
        i.cmp(&(f as i128)).then_with(|| {
            if f.fract() < 0.0 {
                std::cmp::Ordering::Greater
            } else if f.fract() > 0.0 {
                std::cmp::Ordering::Less
            } else {
                std::cmp::Ordering::Equal
            }
        })
    }
    match (integer(a), integer(b)) {
        (Some(a), Some(b)) => Some(a.cmp(&b)),
        (Some(i), None) => Some(mixed(i, b.as_f64()?)),
        (None, Some(i)) => Some(mixed(i, a.as_f64()?).reverse()),
        (None, None) => a.as_f64()?.partial_cmp(&b.as_f64()?),
    }
}

/// Checks the explicitly supported schema subset without evaluating output or resolving references.
pub(crate) fn valid_schema(schema: &Value) -> bool {
    fn walk(schema: &Value, depth: usize, nodes: &mut usize) -> bool {
        *nodes += 1;
        if depth > MAX_SCHEMA_DEPTH || *nodes > MAX_SCHEMA_NODES {
            return false;
        }
        let Some(object) = schema.as_object() else {
            return false;
        };
        let Some(kind) = object.get("type").and_then(Value::as_str) else {
            return false;
        };
        let keywords: &[&str] = match kind {
            "object" => &["properties", "required", "additionalProperties"],
            "array" => &["items", "minItems", "maxItems"],
            "string" => &["enum", "minLength", "maxLength"],
            "number" | "integer" => &["minimum", "maximum"],
            "boolean" | "null" => &[],
            _ => return false,
        };
        if object
            .keys()
            .any(|key| key != "type" && !keywords.contains(&key.as_str()))
        {
            return false;
        }
        for (lo, hi) in [
            ("minLength", "maxLength"),
            ("minItems", "maxItems"),
            ("minimum", "maximum"),
        ] {
            if [lo, hi].iter().filter_map(|k| object.get(*k)).any(|v| {
                if lo == "minimum" {
                    !v.is_number()
                } else {
                    !v.is_u64()
                }
            }) {
                return false;
            }
            if let (Some(a), Some(b)) = (object.get(lo), object.get(hi))
                && numeric_order(a, b).is_none_or(|o| o.is_gt())
            {
                return false;
            }
        }
        if let Some(choices) = object.get("enum") {
            let Some(choices) = choices.as_array() else {
                return false;
            };
            let mut seen = HashSet::new();
            if choices.is_empty()
                || choices.len() > MAX_SCHEMA_NODES
                || choices
                    .iter()
                    .any(|v| v.as_str().is_none_or(|s| !seen.insert(s)))
            {
                return false;
            }
        }
        if let Some(properties) = object.get("properties") {
            let Some(properties) = properties.as_object() else {
                return false;
            };
            for child in properties.values() {
                if !walk(child, depth + 1, nodes) {
                    return false;
                }
            }
        }
        if let Some(required) = object.get("required") {
            let Some(required) = required.as_array() else {
                return false;
            };
            let mut names = HashSet::new();
            if required.len() > MAX_SCHEMA_NODES
                || required
                    .iter()
                    .any(|item| item.as_str().is_none_or(|name| !names.insert(name)))
            {
                return false;
            }
        }
        if object
            .get("additionalProperties")
            .is_some_and(|value| !value.is_boolean())
        {
            return false;
        }
        if let Some(items) = object.get("items")
            && !walk(items, depth + 1, nodes)
        {
            return false;
        }
        true
    }
    walk(schema, 0, &mut 0)
}

/// Validates a parsed result against a schema already accepted by `valid_schema`.
pub(crate) fn matches_schema(schema: &Value, value: &Value) -> bool {
    let Some(object) = schema.as_object() else {
        return false;
    };
    let Some(kind) = object.get("type").and_then(Value::as_str) else {
        return false;
    };
    let length_ok = |n: usize, min: &str, max: &str| {
        object
            .get(min)
            .is_none_or(|v| v.as_u64().is_some_and(|lo| n as u64 >= lo))
            && object
                .get(max)
                .is_none_or(|v| v.as_u64().is_some_and(|hi| n as u64 <= hi))
    };
    match kind {
        "object" => {
            let Some(value) = value.as_object() else {
                return false;
            };
            if let Some(required) = object.get("required").and_then(Value::as_array)
                && required
                    .iter()
                    .any(|key| key.as_str().is_none_or(|key| !value.contains_key(key)))
            {
                return false;
            }
            let properties = object.get("properties").and_then(Value::as_object);
            for (key, item) in value {
                if let Some(child) = properties.and_then(|properties| properties.get(key)) {
                    if !matches_schema(child, item) {
                        return false;
                    }
                } else if object.get("additionalProperties").and_then(Value::as_bool) == Some(false)
                {
                    return false;
                }
            }
            true
        }
        "array" => value.as_array().is_some_and(|items| {
            length_ok(items.len(), "minItems", "maxItems")
                && object
                    .get("items")
                    .is_none_or(|schema| items.iter().all(|item| matches_schema(schema, item)))
        }),
        "string" => value.as_str().is_some_and(|s| {
            length_ok(s.chars().count(), "minLength", "maxLength")
                && object
                    .get("enum")
                    .is_none_or(|e| e.as_array().is_some_and(|a| a.contains(value)))
        }),
        "integer" | "number" => {
            value.is_number()
                && (kind == "number" || value.is_i64() || value.is_u64())
                && object
                    .get("minimum")
                    .is_none_or(|lo| numeric_order(value, lo).is_some_and(|o| !o.is_lt()))
                && object
                    .get("maximum")
                    .is_none_or(|hi| numeric_order(value, hi).is_some_and(|o| !o.is_gt()))
        }

        "boolean" => value.is_boolean(),
        "null" => value.is_null(),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn schema_checks_nested_required_properties_and_array_items() {
        let schema = json!({"type":"object","required":["items"],"additionalProperties":false,"properties":{"items":{"type":"array","items":{"type":"number"}}}});
        assert!(valid_schema(&schema));
        assert!(matches_schema(&schema, &json!({"items":[1,2.0]})));
        assert!(!matches_schema(&schema, &json!({"items":[1,"bad"]})));
        assert!(!matches_schema(&schema, &json!({"items":[],"extra":true})));
        assert!(!matches_schema(&schema, &json!({})));
    }

    #[test]
    fn bounded_keywords_cover_unicode_and_exact_numeric_edges() {
        let schema = json!({"type":"array","minItems":1,"maxItems":2,"items":{"type":"string","enum":["한글","😃","too"],"minLength":1,"maxLength":2}});
        assert!(valid_schema(&schema));
        assert!(matches_schema(&schema, &json!(["😃", "한글"])));
        for bad in [
            json!([]),
            json!(["too"]),
            json!(["no"]),
            json!(["😃", "😃", "😃"]),
        ] {
            assert!(!matches_schema(&schema, &bad));
        }
        let int = json!({"type":"integer","minimum":-1.5,"maximum":9007199254740992_u64});
        assert!(valid_schema(&int));
        for yes in [json!(-1), json!(9007199254740992_u64)] {
            assert!(matches_schema(&int, &yes));
        }
        for no in [json!(-2), json!(0.1), json!(9007199254740993_u64)] {
            assert!(!matches_schema(&int, &no));
        }
        let number = json!({"type":"number","minimum":-1,"maximum":9007199254740992.0});
        assert!(!matches_schema(&number, &json!(-1.01)));
        assert!(!matches_schema(&number, &json!(9007199254740993_u64)));
        assert!(matches_schema(&number, &json!(0.75)));
    }

    #[test]
    fn exact_schema_budget_edges_remain_inclusive() {
        let mut node = json!({"type":"boolean"});
        for _ in 0..MAX_SCHEMA_DEPTH {
            node = json!({"type":"array","items":node});
        }
        assert!(valid_schema(&node));
        assert!(!valid_schema(&json!({"type":"array","items":node})));
        let mut props = serde_json::Map::new();
        for i in 1..MAX_SCHEMA_NODES {
            props.insert(i.to_string(), json!({"type":"integer"}));
        }
        assert!(valid_schema(&json!({"type":"object","properties":props})));
        props.insert("extra".into(), json!({"type":"null"}));
        assert!(!valid_schema(&json!({"type":"object","properties":props})));
        let mut values: Vec<String> = (0..128).map(|n| n.to_string()).collect();
        assert!(valid_schema(&json!({"type":"string","enum":values})));
        values.push("extra".to_owned());
        assert!(!valid_schema(&json!({"type":"string","enum":values})));
    }

    #[test]
    fn unsupported_or_ambiguous_schemas_and_duplicate_json_are_rejected() {
        for schema in [
            json!({"type":"object","$ref":"https://example.invalid"}),
            json!({"type":"string","required":["x"]}),
            json!({"type":"object","required":["x","x"]}),
            json!({"type":["string","null"]}),
            json!({"type":"object","additionalProperties":null}),
            json!({"type":"integer","items":{}}),
            json!({"type":"string","enum":[]}),
            json!({"type":"string","enum":["x","x"]}),
            json!({"type":"string","enum":[1]}),
            json!({"type":"number","minimum":2,"maximum":1.5}),
            json!({"type":"string","minLength":-1}),
            json!({"type":"array","maxItems":1.5}),
            json!({"type":"number","maximum":"5"}),
            json!({"type":"array","minItems":2,"maxItems":1}),
        ] {
            assert!(!valid_schema(&schema), "{schema}");
        }
        let mut too_deep = json!({"type":"string"});
        for _ in 0..14 {
            too_deep = json!({"type":"array","items":too_deep});
        }
        assert!(!valid_schema(&too_deep));
        let mut properties = serde_json::Map::new();
        for index in 0..129 {
            properties.insert(format!("key{index}"), json!({"type":"string"}));
        }
        assert!(!valid_schema(
            &json!({"type":"object","properties":properties})
        ));
        assert!(parse_unique_json(br#"{"value":1,"value":2}"#).is_err());
        assert!(parse_unique_json(br#"{"nested":{"value":1,"value":2}}"#).is_err());
    }
}
