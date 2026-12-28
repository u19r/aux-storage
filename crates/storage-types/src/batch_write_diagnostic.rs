//! Request-dependent modeled list constraint diagnostic, returned only to its
//! caller.

use crate::{AttributeValue, TableName, WriteRequest};

pub(crate) fn format_oversized_batch(
    table: &TableName,
    requests: &[WriteRequest],
) -> Result<String, String> {
    let mut output = String::from("1 validation error detected: Value '{");
    output.push_str(table.as_ref());
    output.push_str("=[");
    for (index, request) in requests.iter().enumerate() {
        if index > 0 {
            output.push_str(", ");
        }
        output.push_str("WriteRequest(putRequest=");
        if let Some(put) = &request.put_request {
            let item = put
                .item
                .to_attribute_map()
                .map_err(|error| format!("Invalid request format: {error}"))?;
            output.push_str("PutRequest(item=");
            append_attributes(&mut output, item.iter());
            output.push_str(", workloadProfileName=null)");
        } else {
            output.push_str("null");
        }
        output.push_str(", deleteRequest=");
        if let Some(delete) = &request.delete_request {
            output.push_str("DeleteRequest(key=");
            append_attributes(&mut output, delete.key.iter());
            output.push_str(", workloadProfileName=null)");
        } else {
            output.push_str("null");
        }
        output.push(')');
    }
    output.push_str(
        "]}' at 'requestItems' failed to satisfy constraint: Map value must satisfy constraint: \
         [Member must have length less than or equal to 25, Member must have length greater than \
         or equal to 1]",
    );
    Ok(output)
}

fn append_attributes<'a>(
    output: &mut String,
    attributes: impl Iterator<Item = (&'a str, &'a AttributeValue)>,
) {
    let mut entries = attributes.collect::<Vec<_>>();
    // The captured Java map traverses hash buckets, rather than JSON member
    // order. Only borrowed entries are sorted; rendered values share output.
    let capacity = ((entries.len() * 4 / 3).max(16)).next_power_of_two();
    entries.sort_by_key(|(name, _)| {
        let hash = name.encode_utf16().fold(0_u32, |hash, unit| {
            hash.wrapping_mul(31).wrapping_add(u32::from(unit))
        });
        (hash ^ (hash >> 16)) as usize & (capacity - 1)
    });
    output.push('{');
    for (index, (name, value)) in entries.into_iter().enumerate() {
        if index > 0 {
            output.push_str(", ");
        }
        output.push_str(name);
        output.push('=');
        append_attribute(output, value);
    }
    output.push('}');
}

fn append_attribute(output: &mut String, value: &AttributeValue) {
    let member = match value {
        AttributeValue::S(_) => "s",
        AttributeValue::N(_) => "n",
        AttributeValue::B(_) => "b",
        AttributeValue::SS(_) => "sS",
        AttributeValue::NS(_) => "nS",
        AttributeValue::BS(_) => "bS",
        AttributeValue::M(_) => "m",
        AttributeValue::L(_) => "l",
        AttributeValue::NULL(_) => "nULL",
        AttributeValue::BOOL(_) => "bOOL",
    };
    output.push_str("AttributeValue(");
    for (index, field) in [
        "s",
        "n",
        "b",
        "iNT",
        "dECIMAL",
        "dOUBLE",
        "sS",
        "nS",
        "bS",
        "iNTSET",
        "dECIMALSET",
        "dOUBLESET",
        "m",
        "l",
        "nULL",
        "bOOL",
    ]
    .into_iter()
    .enumerate()
    {
        if index > 0 {
            output.push_str(", ");
        }
        output.push_str(field);
        output.push('=');
        if field == member {
            append_attribute_value(output, value);
        } else {
            output.push_str("null");
        }
    }
    output.push(')');
}

fn append_attribute_value(output: &mut String, value: &AttributeValue) {
    match value {
        AttributeValue::S(value) | AttributeValue::N(value) | AttributeValue::B(value) => {
            output.push_str(value)
        }
        AttributeValue::BOOL(value) | AttributeValue::NULL(value) => {
            output.push_str(if *value { "true" } else { "false" })
        }
        AttributeValue::SS(values) | AttributeValue::NS(values) | AttributeValue::BS(values) => {
            output.push('[');
            for (index, value) in values.iter().enumerate() {
                if index > 0 {
                    output.push_str(", ");
                }
                output.push_str(value);
            }
            output.push(']');
        }
        AttributeValue::M(values) => append_attributes(output, values.iter()),
        AttributeValue::L(values) => {
            output.push('[');
            for (index, value) in values.iter().enumerate() {
                if index > 0 {
                    output.push_str(", ");
                }
                append_attribute(output, value);
            }
            output.push(']');
        }
    }
}
