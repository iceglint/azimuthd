//! The same typed subset as StdioMCP.call. Drop extras before dispatch.
use crate::Result;
use serde_json::{Value, json};

pub fn arguments(tool: &Value, params: &Value) -> Result<Value> {
    let schema = &tool["inputSchema"];
    let input = &params["arguments"];
    if !(input.is_object() || input.is_null()) {
        return Err("arguments must be an object".into());
    }
    for name in schema["required"].as_array().into_iter().flatten() {
        let name = name.as_str().ok_or("invalid schema")?;
        if input.get(name).is_none() {
            return Err(format!("missing a required argument: '{name}'").into());
        }
    }
    let props = schema["properties"].as_object().ok_or("invalid schema")?;
    let mut args = json!({});
    for (key, value) in input.as_object().into_iter().flatten() {
        if let Some(property) = props.get(key) {
            validate(value, property)?;
            args[key] = value.clone();
        }
    }
    for (key, property) in props {
        if args.get(key).is_none() {
            args[key] = property["default"].clone();
        }
    }
    Ok(args)
}

fn validate(value: &Value, schema: &Value) -> Result {
    if let Some(options) = schema["anyOf"].as_array() {
        if options.iter().any(|s| validate(value, s).is_ok()) {
            return Ok(());
        }
        return Err("Argument does not match any allowed type".into());
    }
    let kind = schema["type"].as_str().unwrap_or("");
    let valid = match kind {
        "" => true,
        "string" => value.is_string(),
        "object" => value.is_object(),
        "integer" => value.is_i64() || value.is_u64(),
        "number" => value.is_number(),
        "boolean" => value.is_boolean(),
        "null" => value.is_null(),
        "array" => value.is_array(),
        _ => false,
    };
    if !valid {
        return Err(format!("Expected {kind}").into());
    }
    if schema["enum"]
        .as_array()
        .is_some_and(|values| !values.contains(value))
    {
        return Err("Argument is not an allowed enum value".into());
    }
    if schema.get("const").is_some_and(|c| c != value) {
        return Err("Argument is not the required constant".into());
    }
    if let Some(items) = value.as_array() {
        for item in items {
            validate(item, &schema["items"])?;
        }
    }
    if let Some(map) = value
        .as_object()
        .filter(|_| schema["additionalProperties"].is_object())
    {
        for item in map.values() {
            validate(item, &schema["additionalProperties"])?;
        }
    }
    Ok(())
}
