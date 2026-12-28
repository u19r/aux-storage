use base64::{
    Engine as _,
    engine::general_purpose::{STANDARD, STANDARD_NO_PAD},
};

use super::{
    stored_reader::{MalformedItem, StoredReader},
    text::AttributeNames,
};
use crate::{
    AttributeValue,
    constants::MAX_ATTRIBUTE_NESTING_DEPTH,
    dynamodb_limits::{
        NESTING_LEVELS_MESSAGE, dynamodb_number_size, validate_attribute_value,
        validate_item_attribute_name, validate_number,
    },
    logical_item_size::{attribute_value_size, binary_size},
};

/// Counts an item's DynamoDB logical size straight from its stored bytes,
/// applying the write path's validation without building attribute values.
/// Values named in `captured_names` are also decoded into `captured`.
pub(crate) fn stored_item_size(
    bytes: &[u8],
    field: &str,
    excluded_names: &[&str],
    captured_names: &[&str],
    captured: &mut [Option<AttributeValue>],
) -> Result<u64, String> {
    let mut reader = StoredReader::new(bytes, 0);
    let mut names = AttributeNames::default();
    let mut size = 0_u64;
    reader.consume_byte(b'{').map_err(malformed)?;
    let mut is_first = true;
    while reader
        .next_member(std::mem::take(&mut is_first), b'}')
        .map_err(malformed)?
    {
        let name = reader.read_string().map_err(malformed)?;
        reader.consume_byte(b':').map_err(malformed)?;
        if !names.insert(name.clone()) {
            return Err("duplicate DynamoDB attribute name in wire item".to_owned());
        }
        if excluded_names.contains(&name.as_ref()) {
            reader.skip_value().map_err(malformed)?;
            continue;
        }
        validate_item_attribute_name(&name, || format!("{field} attribute name"))?;
        reader.peek().map_err(malformed)?;
        let start = reader.position();
        let value_size = value_size(&mut reader, 0, field)?;
        if let Some(index) = captured_names.iter().position(|captured| *captured == name) {
            captured[index] = Some(
                serde_json::from_slice(&bytes[start..reader.position()])
                    .map_err(|error| error.to_string())?,
            );
        }
        size = add(add(size, name.len())?, value_size)?;
    }
    if reader.peek().is_ok() {
        return Err(malformed(MalformedItem));
    }
    Ok(size)
}

fn value_size(reader: &mut StoredReader<'_>, depth: usize, field: &str) -> Result<u64, String> {
    // The attribute value itself is level one; the leaf counts as a level.
    if depth >= MAX_ATTRIBUTE_NESTING_DEPTH {
        return Err(NESTING_LEVELS_MESSAGE.to_owned());
    }
    let start = reader.position();
    reader.consume_byte(b'{').map_err(malformed)?;
    let tag = reader.read_string().map_err(malformed)?;
    reader.consume_byte(b':').map_err(malformed)?;
    let size = match tag.as_ref() {
        "S" => reader.read_string().map_err(malformed)?.len() as u64,
        "N" => {
            let number = reader.read_string().map_err(malformed)?;
            validate_number(&number)?;
            dynamodb_number_size(&number) as u64
        }
        "B" => {
            let binary = reader.read_string().map_err(malformed)?;
            validate_binary_text(&binary)?;
            binary_size(&binary).map_err(|error| error.to_string())?
        }
        "BOOL" => {
            reader.read_bool().map_err(malformed)?;
            1
        }
        "NULL" => {
            if !reader.read_bool().map_err(malformed)? {
                validate_attribute_value(&AttributeValue::NULL(false), depth, field)?;
            }
            1
        }
        "L" => {
            reader.consume_byte(b'[').map_err(malformed)?;
            let (mut size, mut count, mut is_first) = (3_u64, 0_usize, true);
            while reader
                .next_member(std::mem::take(&mut is_first), b']')
                .map_err(malformed)?
            {
                size = add(size, value_size(reader, depth + 1, field)?)?;
                count += 1;
            }
            add(size, count)?
        }
        "M" => {
            reader.consume_byte(b'{').map_err(malformed)?;
            let (mut size, mut count, mut is_first) = (3_u64, 0_usize, true);
            while reader
                .next_member(std::mem::take(&mut is_first), b'}')
                .map_err(malformed)?
            {
                let name = reader.read_string().map_err(malformed)?;
                reader.consume_byte(b':').map_err(malformed)?;
                validate_item_attribute_name(&name, || format!("{field} nested attribute name"))?;
                size = add(
                    add(size, name.len())?,
                    value_size(reader, depth + 1, field)?,
                )?;
                count += 1;
            }
            add(size, count)?
        }
        // Sets are rare; reuse the attribute validation and its exact errors.
        "SS" | "NS" | "BS" => {
            reader.set_position(start);
            reader.skip_value().map_err(malformed)?;
            let value = set_value(&tag, reader.slice(start))?;
            validate_attribute_value(&value, depth, field)?;
            return attribute_value_size(&value).map_err(|error| error.to_string());
        }
        _ => return Err(malformed(MalformedItem)),
    };
    reader
        .consume_byte(b'}')
        .map_err(|_| crate::attribute_value::ATTRIBUTE_VALUE_MULTIPLE_MESSAGE.to_owned())?;
    Ok(size)
}

#[cold]
#[inline(never)]
fn set_value(tag: &str, span: &[u8]) -> Result<AttributeValue, String> {
    let value: AttributeValue = serde_json::from_slice(span).map_err(|error| error.to_string())?;
    match (tag, &value) {
        ("SS", AttributeValue::SS(_))
        | ("NS", AttributeValue::NS(_))
        | ("BS", AttributeValue::BS(_)) => Ok(value),
        _ => Err(malformed(MalformedItem)),
    }
}

/// Base64 check without allocating: decode bounded chunks into a stack
/// buffer. Chunks hold whole 4-character groups, so they decode exactly as
/// the whole text would; on failure the allocating check reports the error.
fn validate_binary_text(text: &str) -> Result<(), String> {
    const CHUNK: usize = 1024;
    let decodes = |engine: &base64::engine::GeneralPurpose| {
        let mut buffer = [0_u8; CHUNK / 4 * 3];
        text.as_bytes()
            .chunks(CHUNK)
            .all(|chunk| engine.decode_slice(chunk, &mut buffer).is_ok())
    };
    if decodes(&STANDARD) || decodes(&STANDARD_NO_PAD) {
        return Ok(());
    }
    validate_attribute_value(&AttributeValue::B(text.to_owned()), 0, "")
}

fn add(left: u64, right: impl TryInto<u64>) -> Result<u64, String> {
    right
        .try_into()
        .ok()
        .and_then(|right| left.checked_add(right))
        .ok_or_else(|| "logical item size arithmetic overflowed".to_owned())
}

#[cold]
fn malformed(_: MalformedItem) -> String {
    "stored wire item is not valid DynamoDB JSON".to_owned()
}
