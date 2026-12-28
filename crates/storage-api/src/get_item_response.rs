use axum::response::Response as AxumResponse;
use storage_types::{GetItemResponse, WireItem};

use crate::raw_dynamodb_response::{
    json_response_bytes, serialization_error_response, write_field_name, write_wire_item,
};

pub fn into_http_response(response: GetItemResponse) -> AxumResponse {
    match into_json_bytes(response) {
        Ok(bytes) => json_response_bytes(bytes),
        Err(error) => serialization_error_response("GetItem", error),
    }
}

pub(crate) fn into_json_bytes(response: GetItemResponse) -> serde_json::Result<Vec<u8>> {
    // Room for the member name and braces around the item.
    let mut out = Vec::with_capacity(response.item.as_ref().map_or(0, WireItem::payload_len) + 32);
    out.push(b'{');
    let mut first = true;
    if let Some(item) = response.item {
        write_field_name(&mut out, &mut first, "Item")?;
        write_wire_item(&mut out, item)?;
    }
    if let Some(consumed_capacity) = &response.consumed_capacity {
        write_field_name(&mut out, &mut first, "ConsumedCapacity")?;
        serde_json::to_writer(&mut out, consumed_capacity)?;
    }
    out.push(b'}');
    Ok(out)
}
