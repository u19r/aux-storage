use crate::errors::{ExecutionError, InvalidRequest};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConcurrencyRule {
    pub pattern: String,
    pub capacity: u32,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RuleLimit {
    pub path: String,
    pub capacity: u32,
}

pub fn validate_component(value: &str) -> Result<(), ExecutionError> {
    if value.is_empty()
        || value.len() > 36
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_.-".contains(&byte))
    {
        return Err(InvalidRequest::Body.into());
    }
    Ok(())
}

pub fn normalize_pattern(pattern: &str) -> Result<String, ExecutionError> {
    let pattern = pattern.trim();
    let components: Vec<_> = pattern.split_terminator('/').map(str::trim).collect();
    if components.is_empty() || components.len() > 3 {
        return Err(InvalidRequest::Body.into());
    }
    for component in &components {
        if *component != "*" {
            validate_component(component)?;
        }
    }
    Ok(components.join("/"))
}

pub fn validate_pattern(pattern: &str) -> Result<(), ExecutionError> {
    if pattern.split('/').count() > 3 {
        return Err(InvalidRequest::Body.into());
    }
    for component in pattern.split('/') {
        if component != "*" {
            validate_component(component)?;
        }
    }
    Ok(())
}

pub fn resolve(
    scope: &str,
    limit_key: Option<&str>,
    rules: &[ConcurrencyRule],
) -> Result<Vec<RuleLimit>, ExecutionError> {
    let scope = scope.trim();
    validate_component(scope)?;
    let mut path = vec![scope];
    if let Some(key) = limit_key {
        for component in key.trim().split_terminator('/') {
            let component = component.trim();
            validate_component(component)?;
            path.push(component);
        }
    }
    if path.len() > 3 {
        return Err(InvalidRequest::Body.into());
    }
    // One pass over the cached catalog. An exact scope outweighs both deeper
    // components.
    let mut selected = [None; 3];
    'rule: for rule in rules {
        let mut rank = 0;
        let mut level = 0;
        for (index, component) in rule.pattern.split('/').enumerate() {
            let Some(actual) = path.get(index) else {
                continue 'rule;
            };
            if component == *actual {
                rank |= 4 >> index;
            } else if component != "*" {
                continue 'rule;
            }
            level = index;
        }
        if selected[level].is_none_or(|(previous, _)| rank > previous) {
            selected[level] = Some((rank, rule.capacity));
        }
    }
    Ok(selected
        .into_iter()
        .enumerate()
        .filter_map(|(level, choice)| {
            let (_, capacity) = choice?;
            Some(RuleLimit {
                path: path[..=level].join("/"),
                capacity,
            })
        })
        .collect())
}
