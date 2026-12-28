//! Bodies of responses that return many items. Stored items are already
//! DynamoDB JSON, so their bytes are copied once into a body of known size.

use axum::response::Response as AxumResponse;
use storage_types::{BatchGetItemResponse, QueryResponse, ScanResponse, WireItem};

use crate::raw_dynamodb_response::{
    json_response_bytes, serialization_error_response, write_field_name, write_wire_item,
};

pub(crate) trait ItemPageResponse: serde::Serialize + Sized {
    const OPERATION: &'static str;
    /// The member that holds the items.
    const FIELD: &'static str;
    type Items;

    /// Take the items, leaving a response whose other members serde writes.
    fn take_items(&mut self) -> Option<Self::Items>;
    fn item_bytes(items: &Self::Items) -> usize;
    fn write_items(out: &mut Vec<u8>, items: Self::Items) -> serde_json::Result<()>;
}

pub(crate) fn into_http_response<R: ItemPageResponse>(response: R) -> AxumResponse {
    match into_json_bytes(response) {
        Ok(bytes) => json_response_bytes(bytes),
        Err(error) => serialization_error_response(R::OPERATION, error),
    }
}

pub(crate) fn into_json_bytes<R: ItemPageResponse>(mut response: R) -> serde_json::Result<Vec<u8>> {
    let Some(items) = response.take_items() else {
        return serde_json::to_vec(&response);
    };
    let others = serde_json::to_vec(&response)?;
    let mut out = Vec::with_capacity(R::item_bytes(&items) + others.len() + R::FIELD.len() + 8);
    out.push(b'{');
    write_field_name(&mut out, &mut true, R::FIELD)?;
    R::write_items(&mut out, items)?;
    // `others` is an object: continue it after the items.
    if others.len() > "{}".len() {
        out.push(b',');
    }
    out.extend_from_slice(&others[1..]);
    Ok(out)
}

fn list_bytes(items: &[WireItem]) -> usize {
    items
        .iter()
        .map(|item| item.payload_len() + 1)
        .sum::<usize>()
        + 2
}

fn write_list<T>(
    out: &mut Vec<u8>,
    items: Vec<T>,
    mut write: impl FnMut(&mut Vec<u8>, T) -> serde_json::Result<()>,
) -> serde_json::Result<()> {
    out.push(b'[');
    for (index, item) in items.into_iter().enumerate() {
        if index > 0 {
            out.push(b',');
        }
        write(out, item)?;
    }
    out.push(b']');
    Ok(())
}

macro_rules! range_page_response {
    ($($response:ident),+) => {$(
        impl ItemPageResponse for $response {
            type Items = Vec<WireItem>;

            const FIELD: &'static str = "Items";
            const OPERATION: &'static str = stringify!($response);

            fn take_items(&mut self) -> Option<Self::Items> {
                self.items.take()
            }

            fn item_bytes(items: &Self::Items) -> usize {
                list_bytes(items)
            }

            fn write_items(out: &mut Vec<u8>, items: Self::Items) -> serde_json::Result<()> {
                write_list(out, items, write_wire_item)
            }
        }
    )+};
}

range_page_response!(QueryResponse, ScanResponse);

impl ItemPageResponse for BatchGetItemResponse {
    type Items = storage_types::VecMap<storage_types::TableName, Vec<WireItem>>;

    const FIELD: &'static str = "Responses";
    const OPERATION: &'static str = "BatchGetItem";

    fn take_items(&mut self) -> Option<Self::Items> {
        self.responses.take()
    }

    fn item_bytes(items: &Self::Items) -> usize {
        items
            .iter()
            .map(|(table, items)| AsRef::<str>::as_ref(table).len() + 4 + list_bytes(items))
            .sum::<usize>()
            + 2
    }

    fn write_items(out: &mut Vec<u8>, items: Self::Items) -> serde_json::Result<()> {
        let mut first = true;
        out.push(b'{');
        for (table, items) in items {
            write_field_name(out, &mut first, table.as_ref())?;
            write_list(out, items, write_wire_item)?;
        }
        out.push(b'}');
        Ok(())
    }
}
