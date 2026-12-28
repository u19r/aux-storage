use std::{
    fs,
    path::{Path, PathBuf},
    sync::Arc,
};

use serde_json::{Value, json};

use crate::{constants::MAX_INTERPOLATION_DEPTH, error::ConfigError, model::RootConfig, schema};

#[derive(Debug, Clone)]
pub struct Config {
    pub root: RootConfig,
    pub effective_json: Value,
}

impl Config {
    pub fn schema_json() -> Result<String, ConfigError> {
        schema::schema_json()
    }

    pub fn write_schema_to(path: &Path) -> Result<(), ConfigError> {
        fs::write(path, Self::schema_json()?)?;
        Ok(())
    }

    #[must_use]
    pub fn effective_pretty(&self) -> String {
        serde_json::to_string_pretty(&self.effective_json).unwrap_or_default()
    }
}

pub fn load(path: &Path) -> Result<Arc<Config>, ConfigError> {
    load_with_overrides(path, &[])
}

pub fn load_with_overrides(
    path: &Path,
    cli_overrides: &[(String, String)],
) -> Result<Arc<Config>, ConfigError> {
    load_impl(Some(path), true, cli_overrides)
}

pub fn load_optional_with_overrides(
    path: Option<&Path>,
    cli_overrides: &[(String, String)],
) -> Result<Arc<Config>, ConfigError> {
    load_impl(path, false, cli_overrides)
}

fn load_impl(
    path: Option<&Path>,
    require_file: bool,
    cli_overrides: &[(String, String)],
) -> Result<Arc<Config>, ConfigError> {
    let mut value = serde_json::to_value(RootConfig::default())?;
    let mut overlay = match path {
        Some(path) => match fs::read_to_string(path) {
            Ok(raw) => serde_json::from_str(&raw)?,
            Err(error) if require_file => return Err(error.into()),
            Err(error) => {
                tracing::warn!(
                    target = "config",
                    path = %path.display(),
                    error = %error,
                    "Config file missing/unreadable; using defaults"
                );
                json!({})
            }
        },
        None => json!({}),
    };

    if !cli_overrides.is_empty() {
        apply_kv_overrides(&mut overlay, cli_overrides)?;
    }
    merge_config_overlay(&mut value, &overlay, "")?;
    let base_dir = path
        .and_then(Path::parent)
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."));
    resolve_placeholders_in_value(&mut value, &base_dir, "$")?;

    let root: RootConfig = serde_json::from_value(value.clone())
        .map_err(|error| ConfigError::validation(error.to_string()))?;
    validate_root(&root)?;

    Ok(Arc::new(Config {
        root,
        effective_json: value,
    }))
}

fn validate_root(root: &RootConfig) -> Result<(), ConfigError> {
    root.execution.validate()?;
    if root.jobs.gsi_backfill_interval_ms == 0 {
        return Err(ConfigError::validation(
            "jobs.gsi_backfill_interval_ms must be greater than 0",
        ));
    }
    validate_backend_details(&root.features.backends, "features.backends")?;
    if let Some(registry) = &root.features.storage_connections {
        if registry.default_connection.trim().is_empty() {
            return Err(ConfigError::validation(
                "features.storage_connections.default_connection must not be empty",
            ));
        }
        if registry.connections.is_empty() {
            return Err(ConfigError::validation(
                "features.storage_connections.connections must not be empty",
            ));
        }
        if !registry
            .connections
            .contains_key(registry.default_connection.as_str())
        {
            return Err(ConfigError::validation(format!(
                "features.storage_connections.default_connection '{}' not found in connections",
                registry.default_connection
            )));
        }
        for (connection_id, backends) in &registry.connections {
            validate_backend_details(
                backends,
                &format!("features.storage_connections.connections.{connection_id}"),
            )?;
        }
    }
    if let Some(identity) = &root.dynamodb_identity {
        let valid_segment = |value: &str| {
            !value.is_empty()
                && value
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        };
        if !valid_segment(&identity.partition)
            || !valid_segment(&identity.region)
            || identity.account_id.len() != 12
            || !identity.account_id.bytes().all(|b| b.is_ascii_digit())
        {
            return Err(ConfigError::validation(
                "dynamodb_identity requires a partition, region and 12-digit account_id",
            ));
        }
    }
    if let Some(authority) = &root.http.dynamodb_discovery_authority {
        let parsed = url::Url::parse(&format!("https://{authority}"));
        if authority.is_empty()
            || authority.ends_with(':')
            || authority
                .bytes()
                .any(|byte| !byte.is_ascii_graphic() || b"/?#@%\\".contains(&byte))
            || !parsed.is_ok_and(|url| url.has_host() && url.port() != Some(0))
        {
            return Err(ConfigError::validation(
                "http.dynamodb_discovery_authority must be a host with an optional TCP port",
            ));
        }
    }
    validate_queue_config(root)?;
    validate_pubsub_config(root)?;
    validate_storage_admission_config(&root.features.storage_admission)?;
    validate_storage_deadlines_config(&root.features.storage_deadlines)?;
    Ok(())
}

fn validate_storage_deadlines_config(
    deadlines: &crate::StorageDeadlinesConfig,
) -> Result<(), ConfigError> {
    for (name, value) in deadlines.named_budgets() {
        if value == 0 {
            return Err(ConfigError::validation(format!(
                "features.storage_deadlines.{name} must be greater than 0"
            )));
        }
    }
    if deadlines.long_poll_probe_ms > deadlines.point_read_ms {
        return Err(ConfigError::validation(
            "features.storage_deadlines.long_poll_probe_ms must not exceed point_read_ms",
        ));
    }
    Ok(())
}

fn validate_storage_admission_config(
    admission: &crate::StorageAdmissionConfig,
) -> Result<(), ConfigError> {
    admission.bootstrap_limit().map(|_| ()).map_err(|error| {
        let separator = match error {
            crate::StorageAdmissionError::Foreground
            | crate::StorageAdmissionError::Overflow
            | crate::StorageAdmissionError::Size => " ",
            _ => ".",
        };
        ConfigError::validation(format!(
            "features.storage_admission{separator}{}",
            error
                .message()
                .replace("greater than zero", "greater than 0")
        ))
    })
}

fn validate_queue_config(root: &RootConfig) -> Result<(), ConfigError> {
    if root.queue.account_id.trim().is_empty() {
        return Err(ConfigError::validation(
            "queue.account_id must not be empty",
        ));
    }
    if root.queue.region.trim().is_empty() {
        return Err(ConfigError::validation("queue.region must not be empty"));
    }
    if root.queue.partition.trim().is_empty() {
        return Err(ConfigError::validation("queue.partition must not be empty"));
    }
    if let Some(public_base_url) = root.queue.public_base_url.as_deref()
        && public_base_url.trim().is_empty()
    {
        return Err(ConfigError::validation(
            "queue.public_base_url must not be empty when set",
        ));
    }
    Ok(())
}

fn validate_pubsub_config(root: &RootConfig) -> Result<(), ConfigError> {
    root.pubsub.validate()
}

fn validate_backend_details(backends: &crate::Backends, path: &str) -> Result<(), ConfigError> {
    let selected = [
        backends.sqlite.is_some(),
        backends.turso.is_some(),
        backends.postgres.is_some(),
        backends.rocksdb.is_some(),
        backends.foundationdb.is_some(),
        backends.remote.is_some(),
    ];
    if selected.into_iter().filter(|selected| *selected).count() != 1 {
        return Err(ConfigError::validation(format!(
            "{path} must select exactly one backend"
        )));
    }
    if let Some(postgres) = &backends.postgres {
        if postgres.dsn.trim().is_empty() {
            return Err(ConfigError::validation(format!(
                "{path}.postgres.dsn must not be empty"
            )));
        }
        if postgres.max_pool_size == 0 {
            return Err(ConfigError::validation(format!(
                "{path}.postgres.max_pool_size must be greater than 0"
            )));
        }
    }
    if let Some(foundationdb) = &backends.foundationdb
        && !(storage_types::FOUNDATIONDB_MIN_REPLY_BYTE_LIMIT
            ..=storage_types::FOUNDATIONDB_MAX_REPLY_BYTE_LIMIT)
            .contains(&foundationdb.reply_byte_limit)
    {
        return Err(ConfigError::validation(format!(
            "{path}.foundationdb.reply_byte_limit must be between {} and {}",
            storage_types::FOUNDATIONDB_MIN_REPLY_BYTE_LIMIT,
            storage_types::FOUNDATIONDB_MAX_REPLY_BYTE_LIMIT
        )));
    }
    if let Some(rocksdb) = &backends.rocksdb
        && rocksdb.writer_queue_capacity == 0
    {
        return Err(ConfigError::validation(format!(
            "{path}.rocksdb.writer_queue_capacity must be greater than 0"
        )));
    }
    if let Some(remote) = &backends.remote {
        if remote.endpoint_urls.is_empty() {
            return Err(ConfigError::validation(format!(
                "{path}.remote.endpoint_urls must not be empty"
            )));
        }
        if remote
            .region
            .as_deref()
            .is_some_and(|region| region.trim().is_empty())
        {
            return Err(ConfigError::validation(format!(
                "{path}.remote.region must not be empty"
            )));
        }
        if let Some(timeouts) = &remote.timeout_overrides
            && let (Some(connect), Some(request)) =
                (timeouts.connect_timeout_ms, timeouts.request_timeout_ms)
            && connect >= request
        {
            return Err(ConfigError::validation(format!(
                "{path}.remote.timeout_overrides.connect_timeout_ms ({connect}) must be less than \
                 request_timeout_ms ({request})"
            )));
        }
    }
    Ok(())
}

fn merge_config_overlay(
    base: &mut Value,
    overlay: &Value,
    parent: &str,
) -> Result<(), ConfigError> {
    match (base, overlay) {
        (Value::Object(base_map), Value::Object(overlay_map)) => {
            for (key, overlay_value) in overlay_map {
                if overlay_value.is_null() {
                    base_map.insert(key.clone(), Value::Null);
                } else if key == "mode"
                    || (parent == "execution" && matches!(key.as_str(), "ingress" | "admin"))
                {
                    base_map.insert(key.clone(), overlay_value.clone());
                } else if let Some(base_value) = base_map.get_mut(key) {
                    merge_config_overlay(base_value, overlay_value, key)?;
                } else {
                    base_map.insert(key.clone(), overlay_value.clone());
                }
            }
            Ok(())
        }
        (base, overlay) => {
            *base = overlay.clone();
            Ok(())
        }
    }
}

fn apply_kv_overrides(
    target: &mut Value,
    overrides: &[(String, String)],
) -> Result<(), ConfigError> {
    for (path, value) in overrides {
        let parsed = serde_json::from_str(value).unwrap_or_else(|_| Value::String(value.clone()));
        set_dot_path(target, path, parsed)?;
    }
    Ok(())
}

fn set_dot_path(target: &mut Value, path: &str, value: Value) -> Result<(), ConfigError> {
    let mut current = target;
    let mut parts = path.split('.').peekable();
    while let Some(part) = parts.next() {
        if part.is_empty() {
            return Err(ConfigError::validation(
                "override path contains an empty segment",
            ));
        }
        if parts.peek().is_none() {
            ensure_object(current)?.insert(part.to_string(), value);
            return Ok(());
        }
        current = ensure_object(current)?
            .entry(part.to_string())
            .or_insert_with(|| json!({}));
    }
    Ok(())
}

fn ensure_object(value: &mut Value) -> Result<&mut serde_json::Map<String, Value>, ConfigError> {
    if !value.is_object() {
        *value = json!({});
    }
    value
        .as_object_mut()
        .ok_or_else(|| ConfigError::validation("expected object while applying override"))
}

fn resolve_placeholders_in_value(
    value: &mut Value,
    base_dir: &Path,
    json_path: &str,
) -> Result<(), ConfigError> {
    match value {
        Value::String(raw) => {
            *raw = resolve_string(raw, base_dir, json_path, 0)?;
            Ok(())
        }
        Value::Array(items) => {
            for (index, item) in items.iter_mut().enumerate() {
                resolve_placeholders_in_value(item, base_dir, &format!("{json_path}[{index}]"))?;
            }
            Ok(())
        }
        Value::Object(map) => {
            for (key, value) in map.iter_mut() {
                resolve_placeholders_in_value(value, base_dir, &format!("{json_path}.{key}"))?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn resolve_string(
    raw: &str,
    base_dir: &Path,
    json_path: &str,
    depth: usize,
) -> Result<String, ConfigError> {
    if depth > MAX_INTERPOLATION_DEPTH {
        return Err(ConfigError::interpolation(
            json_path,
            "resolver nesting limit exceeded",
        ));
    }

    let mut output = String::new();
    let mut index = 0;
    while index < raw.len() {
        let Some(rest) = raw.get(index..) else {
            return Err(ConfigError::interpolation(
                json_path,
                "resolver parser reached a non-character boundary",
            ));
        };
        if rest.starts_with("${") {
            let end = find_env_end(raw, index + 2).ok_or_else(|| {
                ConfigError::interpolation(json_path, "unterminated environment resolver")
            })?;
            let expression = raw.get(index + 2..end).ok_or_else(|| {
                ConfigError::interpolation(
                    json_path,
                    "environment resolver contains invalid UTF-8 boundaries",
                )
            })?;
            let name = resolve_string(expression, base_dir, json_path, depth + 1)?;
            if name.trim().is_empty() {
                return Err(ConfigError::interpolation(
                    json_path,
                    "empty environment resolver",
                ));
            }
            let value = std::env::var(&name).map_err(|_| {
                ConfigError::interpolation(
                    json_path,
                    format!("environment variable '{name}' is not set"),
                )
            })?;
            output.push_str(&value);
            index = end + 1;
        } else if rest.starts_with("file::") {
            let content_start = index + "file::".len();
            let end = find_file_end(raw, content_start).ok_or_else(|| {
                ConfigError::interpolation(json_path, "unterminated file resolver")
            })?;
            let expression = raw.get(content_start..end).ok_or_else(|| {
                ConfigError::interpolation(
                    json_path,
                    "file resolver contains invalid UTF-8 boundaries",
                )
            })?;
            let path = resolve_string(expression, base_dir, json_path, depth + 1)?;
            if path.trim().is_empty() {
                return Err(ConfigError::interpolation(
                    json_path,
                    "empty file resolver path",
                ));
            }
            let resolved_path = resolve_file_path(base_dir, &path);
            let contents = fs::read_to_string(&resolved_path).map_err(|error| {
                ConfigError::interpolation(
                    json_path,
                    format!("failed to read file '{}': {error}", resolved_path.display()),
                )
            })?;
            output.push_str(&contents);
            index = end + 2;
        } else if let Some(ch) = rest.chars().next() {
            output.push(ch);
            index += ch.len_utf8();
        } else {
            break;
        }
    }
    Ok(output)
}

fn resolve_file_path(base_dir: &Path, raw_path: &str) -> PathBuf {
    let path = Path::new(raw_path);
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        base_dir.join(path)
    }
}

fn find_env_end(raw: &str, mut index: usize) -> Option<usize> {
    let mut nested = 0usize;
    while index < raw.len() {
        let rest = raw.get(index..)?;
        if rest.starts_with("${") {
            nested += 1;
            index += 2;
        } else if rest.starts_with('}') {
            if nested == 0 {
                return Some(index);
            }
            nested -= 1;
            index += 1;
        } else {
            let ch = rest.chars().next()?;
            index += ch.len_utf8();
        }
    }
    None
}

fn find_file_end(raw: &str, mut index: usize) -> Option<usize> {
    let mut env_depth = 0usize;
    while index < raw.len() {
        let rest = raw.get(index..)?;
        if rest.starts_with("${") {
            env_depth += 1;
            index += 2;
        } else if rest.starts_with('}') && env_depth > 0 {
            env_depth -= 1;
            index += 1;
        } else if rest.starts_with("::") && env_depth == 0 {
            return Some(index);
        } else {
            let ch = rest.chars().next()?;
            index += ch.len_utf8();
        }
    }
    None
}
