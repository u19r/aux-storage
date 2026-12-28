use super::{
    DYNAMODB_RESERVED_WORDS, ExpressionKind, Hash, HashSet, Hasher, LazyLock,
    MAX_EXPRESSION_SUBSTITUTION_BYTES, validation_message,
};

#[derive(Clone, Copy, Eq)]
struct AsciiCaseInsensitive<'a>(&'a str);

impl PartialEq for AsciiCaseInsensitive<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.0.eq_ignore_ascii_case(other.0)
    }
}

impl Hash for AsciiCaseInsensitive<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        for byte in self.0.bytes() {
            state.write_u8(byte.to_ascii_uppercase());
        }
    }
}

static DYNAMODB_RESERVED_WORD_SET: LazyLock<HashSet<AsciiCaseInsensitive<'static>>> =
    LazyLock::new(|| {
        DYNAMODB_RESERVED_WORDS
            .split_ascii_whitespace()
            .map(AsciiCaseInsensitive)
            .collect()
    });

pub(crate) fn validate_expression_attribute_value_keys(
    values: Option<&crate::AttributeMap>,
    prefixed: bool,
) -> Result<(), String> {
    validate_value_keys(values, prefixed, true)
}

/// A transactional member reports an overlong value key without its size.
pub(crate) fn validate_transact_expression_attribute_value_keys(
    values: Option<&crate::AttributeMap>,
) -> Result<(), String> {
    validate_value_keys(values, false, false)
}

fn validate_value_keys(
    values: Option<&crate::AttributeMap>,
    prefixed: bool,
    report_key_size: bool,
) -> Result<(), String> {
    let Some(values) = values else {
        return Ok(());
    };
    if values.is_empty() {
        return Err(validation_message(
            "ExpressionAttributeValues must not be empty".to_string(),
            prefixed,
        ));
    }
    let value_size = values.iter().try_fold(0u64, |size, (key, value)| {
        crate::storage_serde::json_encoded_len(value)
            .map(|encoded| {
                size.saturating_add(key.len() as u64)
                    .saturating_add(encoded)
            })
            .map_err(|err| format!("Invalid ExpressionAttributeValues: {err}"))
    })?;
    if value_size > MAX_EXPRESSION_SUBSTITUTION_BYTES as u64 {
        return Err(validation_message(
            "ExpressionAttributeValues exceeds max size".to_string(),
            prefixed,
        ));
    }
    for key in values.keys() {
        validate_substitution_key(key, b':', "ExpressionAttributeValues", report_key_size)
            .map_err(|message| validation_message(message, prefixed))?;
    }
    Ok(())
}

pub(crate) fn validate_expression_attribute_name_keys(
    names: Option<&crate::VecMap<String, String>>,
    prefixed: bool,
) -> Result<(), String> {
    let Some(names) = names else {
        return Ok(());
    };
    if names.is_empty() {
        return Err(validation_message(
            "ExpressionAttributeNames must not be empty".to_string(),
            prefixed,
        ));
    }
    let name_size = names
        .iter()
        .map(|(key, value)| key.len() + value.len())
        .sum::<usize>();
    if name_size > MAX_EXPRESSION_SUBSTITUTION_BYTES {
        return Err(validation_message(
            "ExpressionAttributeNames exceeds max size".to_string(),
            prefixed,
        ));
    }
    for (key, value) in names.iter() {
        validate_substitution_key(key, b'#', "ExpressionAttributeNames", true)
            .map_err(|message| validation_message(message, prefixed))?;
        if value.len() > crate::constants::MAX_ATTRIBUTE_NAME_BYTES {
            return Err(validation_message(
                format!(
                    "{} for key {key}",
                    crate::dynamodb_limits::ATTRIBUTE_NAME_TOO_LARGE_MESSAGE
                ),
                prefixed,
            ));
        }
        if value.is_empty() {
            return Err(validation_message(
                format!(
                    "ExpressionAttributeNames contains invalid value: Empty attribute name for \
                     key {key}"
                ),
                prefixed,
            ));
        }
    }
    Ok(())
}

fn validate_substitution_key(
    key: &str,
    prefix: u8,
    field: &str,
    report_key_size: bool,
) -> Result<(), String> {
    if key.len() > 255 {
        let size_suffix = if report_key_size {
            format!(" size of key: {}", key.len())
        } else {
            String::new()
        };
        return Err(format!(
            "{field} contains invalid key: The expression attribute map contains a key that is \
             too long;{size_suffix}"
        ));
    }
    let mut bytes = key.bytes();
    if bytes.next() != Some(prefix)
        || key.len() == 1
        || !bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
    {
        return Err(format!(
            "{field} contains invalid key: Syntax error; key: \"{key}\""
        ));
    }
    Ok(())
}

pub(crate) fn is_dynamodb_reserved_word(token: &str) -> bool {
    DYNAMODB_RESERVED_WORD_SET.contains(&AsciiCaseInsensitive(token))
}

pub(super) fn is_expression_grammar_keyword(token: &str, kind: ExpressionKind) -> bool {
    let is_one_of = |words: &[&str]| words.iter().any(|word| word.eq_ignore_ascii_case(token));
    match kind {
        ExpressionKind::Projection => false,
        ExpressionKind::Update => is_one_of(&[
            "AND", "OR", "NOT", "BETWEEN", "IN", "SET", "ADD", "REMOVE", "DELETE",
        ]),
        _ => is_one_of(&["AND", "OR", "NOT", "BETWEEN", "IN"]),
    }
}
