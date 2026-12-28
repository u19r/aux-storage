use std::{borrow::Cow, collections::HashSet};

use base64::Engine as _;

use crate::{
    AttributeValue, AttributeValueLookup, CreateGlobalSecondaryIndex, IndexName, KeyAttributes,
    KeySchemaElement, KeyType, LocalSecondaryIndex, Projection, ProjectionType, StorageEnum,
    StorageError, StorageValidationKind, TableKey,
    constants::{
        DYNAMODB_NUMBER_ZERO_PADDING, DYNAMODB_WRITE_NUMBER_BYTES, MAX_ATTRIBUTE_NAME_BYTES,
        MAX_ATTRIBUTE_NESTING_DEPTH, MAX_INDEX_NAME_BYTES, MAX_PARTITION_KEY_BYTES,
        MAX_PROJECTED_ATTRIBUTES, MAX_SORT_KEY_BYTES, MAX_TRANSACTION_REQUEST_BYTES,
        MIN_INDEX_NAME_BYTES, SMALL_SET_DUPLICATE_SCAN_LIMIT,
    },
    context::WrappedError as _,
    dynamodb_binary,
};

pub fn validate_index_name(index_name: &IndexName, field: &str) -> Result<(), String> {
    validate_index_name_lazy(index_name, || field.to_owned())
}

pub(crate) fn validate_index_name_lazy<F>(index_name: &IndexName, field: F) -> Result<(), String>
where F: FnOnce() -> String {
    let name = index_name.as_ref();
    let len = name.len();
    if !(MIN_INDEX_NAME_BYTES..=MAX_INDEX_NAME_BYTES).contains(&len) {
        return Err(format!("{} must be between 3 and 255 characters", field()));
    }
    if !name
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
    {
        return Err(format!("{} contains invalid characters", field()));
    }
    Ok(())
}

/// AWS text for an item attribute name over the limit, without the
/// validation-count prefix.
pub(crate) const ATTRIBUTE_NAME_TOO_LARGE_MESSAGE: &str =
    "Attribute name is too large, must be less than 65536 bytes";

/// AWS text for an attribute value nested deeper than the limit, without the
/// validation-count prefix.
pub(crate) const NESTING_LEVELS_MESSAGE: &str = "Nesting Levels have exceeded supported limits: \
                                                 Attributes in the item have nested levels beyond \
                                                 supported limit";

/// Validate the name of an item attribute or of a nested map member.
pub(crate) fn validate_item_attribute_name(
    name: &str,
    field: impl FnOnce() -> String,
) -> Result<(), String> {
    if name.len() > MAX_ATTRIBUTE_NAME_BYTES {
        return Err(ATTRIBUTE_NAME_TOO_LARGE_MESSAGE.to_owned());
    }
    validate_attribute_name(name, field)
}

pub(crate) fn validate_attribute_name(
    name: &str,
    field: impl FnOnce() -> String,
) -> Result<(), String> {
    let len = name.len();
    if len == 0 {
        return Err(format!("{} cannot be empty", field()));
    }
    if len > MAX_ATTRIBUTE_NAME_BYTES {
        return Err(format!(
            "{} cannot exceed {MAX_ATTRIBUTE_NAME_BYTES} bytes",
            field()
        ));
    }
    Ok(())
}

pub fn validate_attribute_value_for_write(
    value: &AttributeValue,
    field: &str,
) -> Result<(), String> {
    validate_attribute_value(value, 0, field)
}

pub fn normalize_dynamodb_number_for_write(value: &str) -> Cow<'_, str> {
    if !number_needs_write_normalization(value) {
        return Cow::Borrowed(value);
    }
    if value.len() <= DYNAMODB_WRITE_NUMBER_BYTES
        && let Some(expanded) = expand_scientific_number(value)
    {
        return Cow::Owned(expanded);
    }
    crate::canonical_dynamodb_number(value).map_or(Cow::Borrowed(value), Cow::Owned)
}

fn number_needs_write_normalization(value: &str) -> bool {
    value.len() > DYNAMODB_WRITE_NUMBER_BYTES
        || value.contains(['e', 'E'])
        || !is_canonical_plain_number(value)
}

/// `-?(0|[1-9][0-9]*)(\.[0-9]*[1-9])?`, except negative zero. A number in
/// this form is already stored as written.
fn is_canonical_plain_number(value: &str) -> bool {
    let unsigned = value.strip_prefix('-').unwrap_or(value);
    let (integer, fraction) = match unsigned.split_once('.') {
        Some((integer, fraction)) => (integer, Some(fraction)),
        None => (unsigned, None),
    };
    let integer_ok = match integer.as_bytes() {
        [b'0'] => true,
        [b'1'..=b'9', rest @ ..] => rest.iter().all(u8::is_ascii_digit),
        _ => false,
    };
    let fraction_ok = fraction.is_none_or(|fraction| {
        fraction.ends_with(|ch: char| ch.is_ascii_digit() && ch != '0')
            && fraction.bytes().all(|byte| byte.is_ascii_digit())
    });
    integer_ok && fraction_ok && value != "-0"
}

pub fn validate_transaction_request_size(
    value: &serde_json::Value,
    field: &str,
) -> Result<(), String> {
    let size = crate::storage_serde::json_encoded_len(value)
        .map_err(|err| format!("Invalid request format: {err}"))?;
    if size > MAX_TRANSACTION_REQUEST_BYTES as u64 {
        return Err(format!(
            "{field} cannot exceed {MAX_TRANSACTION_REQUEST_BYTES} bytes"
        ));
    }
    Ok(())
}

pub fn validate_key_attributes_for_schema(
    key_schema: &[KeySchemaElement],
    key: &KeyAttributes,
) -> Result<(), StorageError> {
    for element in key_schema {
        let value = key
            .get(&element.attribute_name)
            .ok_or_else(StorageError::invalid_or_missing_key)?;
        validate_key_attribute_value_for_schema(element, value)?;
    }
    Ok(())
}

/// Point reads and Query report malformed numeric key operands without the
/// write-request validation prefix.
pub fn read_key_validation_error(error: StorageError) -> StorageError {
    numeric_key_validation_error(error, ": ")
}

/// Batch and transaction writes return malformed numeric keys without the
/// ordinary validation prefix or the point-read empty-number suffix.
pub fn batch_write_key_validation_error(error: StorageError) -> StorageError {
    numeric_key_validation_error(error, "")
}

fn numeric_key_validation_error(error: StorageError, empty_number_suffix: &str) -> StorageError {
    let StorageEnum::Validation { message, .. } = error.to_enum() else {
        return error;
    };
    match message.as_str() {
        "The parameter cannot be converted to a numeric value"
        | "The parameter cannot be converted to a numeric value: " => StorageError::raw_validation(
            format!("The parameter cannot be converted to a numeric value{empty_number_suffix}"),
        ),
        message
            if message.starts_with("The parameter cannot be converted to a numeric value: ") =>
        {
            StorageError::raw_validation(message.to_owned())
        }
        "Attempting to store more than 38 significant digits in a Number"
        | "Number underflow. Attempting to store a number with magnitude smaller than supported \
         range"
        | "Number overflow. Attempting to store a number with magnitude larger than supported \
         range" => StorageError::raw_validation(message.clone()),
        _ => error,
    }
}

pub fn validate_item_key_attributes_for_schema(
    key_schema: &[KeySchemaElement],
    item: &impl AttributeValueLookup,
) -> Result<(), StorageError> {
    for element in key_schema {
        let value = item
            .get_attribute_value(&element.attribute_name)
            .ok_or_else(StorageError::invalid_or_missing_key)?;
        validate_key_attribute_value_for_schema(element, value)?;
    }
    Ok(())
}

pub fn validate_key_attribute_value_for_schema(
    element: &KeySchemaElement,
    value: &AttributeValue,
) -> Result<(), StorageError> {
    validate_key_value_size(&element.key_type, &element.attribute_name, value, None)
}

pub fn validate_index_key_attribute_value_for_schema(
    index_name: &IndexName,
    element: &KeySchemaElement,
    value: &AttributeValue,
) -> Result<(), StorageError> {
    validate_key_value_size(
        &element.key_type,
        &element.attribute_name,
        value,
        Some(index_name),
    )
    .map_err(|error| error.for_index_key_put(index_name.as_ref(), &element.attribute_name))
}

pub(crate) fn validate_table_key(key: &TableKey) -> Result<(), StorageError> {
    validate_key_value_size(&KeyType::Hash, "partition key", &key.hash_key, None)?;
    if let Some(range_key) = key.range_key.as_ref() {
        validate_key_value_size(&KeyType::Range, "sort key", range_key, None)?;
    }
    Ok(())
}

pub fn validate_projected_attribute_limit(
    gsis: Option<&[CreateGlobalSecondaryIndex]>,
    lsis: Option<&[LocalSecondaryIndex]>,
) -> Result<(), String> {
    let gsi_count = gsis
        .into_iter()
        .flatten()
        .map(|index| projected_attribute_count(&index.projection))
        .sum::<usize>();
    let lsi_count = lsis
        .into_iter()
        .flatten()
        .map(|index| projected_attribute_count(&index.projection))
        .sum::<usize>();
    let total = gsi_count + lsi_count;
    if total > MAX_PROJECTED_ATTRIBUTES {
        return Err(format!(
            "One or more parameter values were invalid: Number of projected attributes in all \
             indexes exceeds limit of {MAX_PROJECTED_ATTRIBUTES}, number of projected \
             attributes:{total}"
        ));
    }
    Ok(())
}

pub(crate) fn validate_key_value_size(
    key_type: &KeyType,
    attribute_name: &str,
    value: &AttributeValue,
    index_name: Option<&IndexName>,
) -> Result<(), StorageError> {
    if let AttributeValue::N(value) = value {
        crate::dynamodb_number::validate_dynamodb_number(value).map_err(|error| {
            let kind = error.validation_kind();
            let mut message = number_validation_error(error, value);
            if kind == StorageValidationKind::InvalidNumber && value.is_empty() {
                message.push_str(": ");
            }
            StorageError::validation_detail(kind, message)
        })?;
    }
    let size = key_value_size(value).map_err(StorageError::validation)?;
    if size == 0 {
        let (kind, value_type) = match value {
            AttributeValue::S(_) => (StorageValidationKind::EmptyStringKey, "string"),
            AttributeValue::B(_) => (StorageValidationKind::EmptyBinaryKey, "binary"),
            _ => {
                return Err(StorageError::validation(
                    "Key attributes must be scalar string, number, or binary values",
                ));
            }
        };
        return Err(StorageError::validation_detail(
            kind,
            format!(
                "One or more parameter values are not valid. The AttributeValue for a key \
                 attribute cannot contain an empty {value_type} value. Key: {}",
                attribute_name
            ),
        ));
    }
    let max = match key_type {
        KeyType::Hash => MAX_PARTITION_KEY_BYTES,
        KeyType::Range => MAX_SORT_KEY_BYTES,
    };
    if size > max {
        if let Some(index_name) = index_name {
            return Err(StorageError::validation(format!(
                "One or more parameter values were invalid: Size limit exceeded for Index Key \
                 {attribute_name} Actual Size: {size} bytes Max Size: {max} bytes IndexName: \
                 {index_name}"
            )));
        }
        let message = match key_type {
            KeyType::Hash => {
                format!(
                    "One or more parameter values were invalid: Size of hashkey has exceeded the \
                     maximum size limit of{MAX_PARTITION_KEY_BYTES} bytes"
                )
            }
            KeyType::Range => {
                format!(
                    "One or more parameter values were invalid: Aggregated size of all range keys \
                     has exceeded the size limit of {MAX_SORT_KEY_BYTES} bytes"
                )
            }
        };
        return Err(StorageError::validation(message));
    }
    Ok(())
}

fn key_value_size(value: &AttributeValue) -> Result<usize, String> {
    match value {
        AttributeValue::S(value) | AttributeValue::N(value) => Ok(value.len()),
        AttributeValue::B(value) => {
            validate_binary(value)?;
            Ok(dynamodb_binary::decoded_binary_len(value))
        }
        _ => Err("Key attributes must be scalar string, number, or binary values".to_string()),
    }
}

pub(crate) fn validate_attribute_value(
    value: &AttributeValue,
    depth: usize,
    field: &str,
) -> Result<(), String> {
    // The attribute value itself is level one; the leaf counts as a level.
    if depth >= MAX_ATTRIBUTE_NESTING_DEPTH {
        return Err(NESTING_LEVELS_MESSAGE.to_owned());
    }
    match value {
        AttributeValue::NULL(false) => {
            return Err(
                "One or more parameter values were invalid: Null attribute value types must have \
                 the value of true"
                    .to_owned(),
            );
        }
        AttributeValue::SS(values) => validate_string_set(values)?,
        AttributeValue::N(value) => validate_number(value)?,
        AttributeValue::NS(values) => validate_number_set(values)?,
        AttributeValue::B(value) => validate_binary(value)?,
        AttributeValue::BS(values) => validate_binary_set(values)?,
        AttributeValue::L(values) => {
            for value in values {
                validate_attribute_value(value, depth + 1, field)?;
            }
        }
        AttributeValue::M(values) => {
            for (name, value) in values.iter() {
                validate_item_attribute_name(name, || format!("{field} nested attribute name"))?;
                validate_attribute_value(value, depth + 1, field)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn validate_string_set(values: &[String]) -> Result<(), String> {
    if values.is_empty() {
        return Err(
            "One or more parameter values were invalid: An string set  may not be empty"
                .to_string(),
        );
    }
    if has_duplicate_members(values) {
        return Err(format!(
            "One or more parameter values were invalid: Input collection {} contains duplicates.",
            format_quoted_collection(values, ", ")
        ));
    }
    Ok(())
}

fn validate_number_set(values: &[String]) -> Result<(), String> {
    if values.is_empty() {
        return Err(
            "One or more parameter values were invalid: An number set  may not be empty"
                .to_string(),
        );
    }
    let mut seen = HashSet::with_capacity(values.len());
    for value in values {
        let key = crate::canonical_dynamodb_number(value)
            .map_err(|error| number_validation_error(error, value))?;
        if !seen.insert(key) {
            return Err(
                "One or more parameter values were invalid: Input collection contains duplicates."
                    .to_string(),
            );
        }
    }
    Ok(())
}

pub(crate) fn validate_number(value: &str) -> Result<(), String> {
    crate::dynamodb_number::validate_dynamodb_number(value)
        .map_err(|error| number_validation_error(error, value))
}

/// A malformed number is echoed back in the message.
fn number_validation_error(
    error: crate::dynamodb_number::DynamodbNumberError,
    value: &str,
) -> String {
    let kind = error.validation_kind();
    // An empty number has no spelling to echo.
    if matches!(kind, crate::StorageValidationKind::InvalidNumber) && !value.is_empty() {
        format!("{}: {value}", kind.message())
    } else {
        kind.message().to_string()
    }
}

/// Rewrite numbers and Base64 text to the form that is stored and returned.
/// Reports whether anything changed.
pub(crate) fn normalize_attribute_value_for_write(value: &mut AttributeValue) -> bool {
    match value {
        AttributeValue::B(text) => dynamodb_binary::pad_binary_text(text),
        AttributeValue::BS(values) => values.iter_mut().fold(false, |changed, text| {
            dynamodb_binary::pad_binary_text(text) | changed
        }),
        AttributeValue::N(number) => match normalize_dynamodb_number_for_write(number) {
            Cow::Borrowed(_) => false,
            Cow::Owned(normalized) => {
                *number = normalized;
                true
            }
        },
        AttributeValue::NS(values) => {
            let mut changed = false;
            for number in values {
                if let Cow::Owned(normalized) = normalize_dynamodb_number_for_write(number) {
                    *number = normalized;
                    changed = true;
                }
            }
            changed
        }
        AttributeValue::L(values) => values.iter_mut().fold(false, |changed, value| {
            normalize_attribute_value_for_write(value) | changed
        }),
        AttributeValue::M(values) => values.normalize_for_write(),
        _ => false,
    }
}

fn expand_scientific_number(value: &str) -> Option<String> {
    let (mantissa, exponent) = value.split_once(['e', 'E'])?;
    let exponent = exponent.parse::<i32>().ok()?;
    let negative = mantissa.starts_with('-');
    let mantissa = mantissa.trim_start_matches(['+', '-']);
    let (integer, fractional) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digit_count = integer.len() + fractional.len();
    if digit_count == 0
        || !integer
            .bytes()
            .chain(fractional.bytes())
            .all(|byte| byte.is_ascii_digit())
    {
        return None;
    }
    if integer
        .bytes()
        .chain(fractional.bytes())
        .all(|byte| byte == b'0')
    {
        // Zero is stored as `0` whatever its exponent.
        return Some("0".to_owned());
    }
    let point = integer.len() as i64 + i64::from(exponent);
    let prefix_zeroes = point.min(0).unsigned_abs() as usize;
    let suffix_zeroes = (point - digit_count as i64).max(0) as usize;
    let decimal_bytes = usize::from(point < digit_count as i64) + usize::from(point <= 0);
    let sign = negative && !(digit_count == 1 && point == 1 && mantissa.contains('0'));
    let output_bytes =
        digit_count + prefix_zeroes + suffix_zeroes + decimal_bytes + usize::from(sign);
    if output_bytes > DYNAMODB_WRITE_NUMBER_BYTES {
        return None;
    }
    let mut output = String::with_capacity(output_bytes);
    if sign {
        output.push('-');
    }
    if point <= 0 {
        output.push_str("0.");
        append_zero_padding(&mut output, prefix_zeroes);
    }
    append_decimal_digits(&mut output, integer, fractional, point);
    append_zero_padding(&mut output, suffix_zeroes);
    Some(output)
}

fn append_decimal_digits(output: &mut String, integer: &str, fractional: &str, point: i64) {
    for (index, byte) in integer.bytes().chain(fractional.bytes()).enumerate() {
        if index > 0 && index as i64 == point {
            output.push('.');
        }
        output.push(char::from(byte));
    }
}

fn append_zero_padding(output: &mut String, zeroes: usize) {
    for _ in 0..zeroes / DYNAMODB_NUMBER_ZERO_PADDING.len() {
        output.push_str(DYNAMODB_NUMBER_ZERO_PADDING);
    }
    // The ASCII padding and bounded remainder always form a valid string range.
    output.extend(
        DYNAMODB_NUMBER_ZERO_PADDING
            .chars()
            .take(zeroes % DYNAMODB_NUMBER_ZERO_PADDING.len()),
    );
}

fn validate_binary_set(values: &[String]) -> Result<(), String> {
    if values.is_empty() {
        return Err(
            "One or more parameter values were invalid: Binary sets should not be empty"
                .to_string(),
        );
    }
    if has_duplicate_members_by(values, dynamodb_binary::canonical_binary_text) {
        return Err(format!(
            "One or more parameter values were invalid: Input collection {}of type BS contains \
             duplicates.",
            format_quoted_collection(&binary_duplicate_members(values), ",")
        ));
    }
    for value in values {
        validate_binary(value)?;
    }
    Ok(())
}

pub(crate) fn validate_binary(value: &str) -> Result<(), String> {
    if dynamodb_binary::is_base64_text(value) {
        return Ok(());
    }
    // Only refused text pays for a decode, which names the bad byte.
    dynamodb_binary::decode_base64_string(value)
        .map(|_| ())
        .map_err(|err| format!("invalid base64 for DynamoDB binary field: {err}"))
}

fn has_duplicate_members(values: &[String]) -> bool {
    has_duplicate_members_by(values, |value| value)
}

/// `identity` is the text that two equal members share.
fn has_duplicate_members_by(values: &[String], identity: fn(&str) -> &str) -> bool {
    let prefix = &values[..values.len().min(SMALL_SET_DUPLICATE_SCAN_LIMIT)];
    let has_duplicate = prefix.iter().enumerate().any(|(index, value)| {
        prefix[..index]
            .iter()
            .any(|previous| identity(previous) == identity(value))
    });
    if has_duplicate || values.len() == prefix.len() {
        return has_duplicate;
    }
    let mut seen = HashSet::with_capacity(values.len());
    values.iter().any(|value| !seen.insert(identity(value)))
}

/// AWS names the distinct members seen before the first repeat in ascending
/// byte order, then the repeated member.
fn binary_duplicate_members(values: &[String]) -> Vec<String> {
    // AWS prints every member in its padded spelling.
    let padded = |value: &str| {
        dynamodb_binary::decode_base64_string(value).map_or_else(
            |_| value.to_owned(),
            |bytes| base64::engine::general_purpose::STANDARD.encode(bytes),
        )
    };
    let mut seen: Vec<String> = Vec::with_capacity(values.len());
    for value in values {
        let value = padded(value);
        if seen.contains(&value) {
            seen.sort_by_cached_key(|member| {
                dynamodb_binary::decode_base64_string(member).unwrap_or_default()
            });
            seen.push(value);
            break;
        }
        seen.push(value);
    }
    seen
}

fn format_quoted_collection<T: AsRef<str>>(values: &[T], separator: &str) -> String {
    let mut output = String::from("[");
    for (index, value) in values.iter().enumerate() {
        if index > 0 {
            output.push_str(separator);
        }
        output.push('"');
        output.push_str(value.as_ref());
        output.push('"');
    }
    output.push(']');
    output
}

/// Item-size bytes of a number: one byte per base-100 digit pair aligned to
/// the decimal point, a header byte and a sign byte; zero is one byte.
pub(crate) fn dynamodb_number_size(value: &str) -> usize {
    let (mantissa, exponent) = value
        .split_once(['e', 'E'])
        .map_or((value, 0), |(head, tail)| {
            (head, tail.parse::<i64>().unwrap_or(0))
        });
    let is_negative = mantissa.starts_with('-');
    let mantissa = mantissa.trim_start_matches(['+', '-']);
    let (integer, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));

    let mut first_significant = None;
    let mut last_significant = 0usize;
    for (index, byte) in integer.bytes().chain(fraction.bytes()).enumerate() {
        if byte != b'0' {
            if first_significant.is_none() {
                first_significant = Some(index);
            }
            last_significant = index;
        }
    }
    let Some(first_significant) = first_significant else {
        return 1;
    };

    // Power of ten of the digit at `index`.
    let power = |index: usize| integer.len() as i64 - 1 - index as i64 + exponent;
    let pairs = power(first_significant).div_euclid(2) - power(last_significant).div_euclid(2) + 1;
    pairs as usize + 1 + usize::from(is_negative)
}

fn projected_attribute_count(projection: &Projection) -> usize {
    if !matches!(projection.projection_type, Some(ProjectionType::Include)) {
        return 0;
    }
    projection.non_key_attributes.as_ref().map_or(0, Vec::len)
}
