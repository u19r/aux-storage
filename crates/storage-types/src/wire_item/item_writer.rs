use serde::Serialize;

use super::{
    WireItem, WireScalar,
    attribute_serializer::{
        write_attribute, write_bool_attribute, write_json_string, write_number_attribute,
        write_string_attribute,
    },
};
use crate::{StorageError, StorageResult};

/// Builds a wire item's `DynamoDB` JSON in one buffer, writing each attribute
/// in place. Derived `TryIntoWireItem` implementations call it in wire-field
/// order.
pub struct WireItemWriter {
    data: Vec<u8>,
}

impl Default for WireItemWriter {
    fn default() -> Self {
        Self::new()
    }
}

impl WireItemWriter {
    #[must_use]
    pub fn new() -> Self {
        let mut data = Vec::with_capacity(256);
        data.push(b'{');
        Self { data }
    }

    fn name(&mut self, name: &str) {
        if self.data.len() > 1 {
            self.data.push(b',');
        }
        write_json_string(&mut self.data, name);
        self.data.push(b':');
    }

    pub fn scalar(&mut self, name: &str, value: WireScalar<'_>) {
        self.name(name);
        match value {
            WireScalar::String(text) => write_string_attribute(&mut self.data, text),
            WireScalar::Bool(value) => write_bool_attribute(&mut self.data, value),
            WireScalar::Number(number) => write_number_attribute(&mut self.data, number),
        }
    }

    /// Writes any serializable value in its stored attribute form.
    pub fn attribute<T: Serialize + ?Sized>(&mut self, name: &str, value: &T) -> StorageResult<()> {
        self.name(name);
        write_attribute(&mut self.data, value).map_err(|err| encode_field_error(name, &err))
    }

    /// Writes a value that already serializes as `DynamoDB` JSON, such as an
    /// `AttributeValue`.
    pub fn encoded<T: Serialize + ?Sized>(&mut self, name: &str, value: &T) -> StorageResult<()> {
        self.name(name);
        serde_json::to_writer(&mut self.data, value).map_err(|err| encode_field_error(name, &err))
    }

    #[must_use]
    pub fn finish(mut self) -> WireItem {
        self.data.push(b'}');
        WireItem::dynamo_json(self.data)
    }
}

#[cold]
#[inline(never)]
fn encode_field_error(name: &str, err: &dyn std::fmt::Display) -> StorageError {
    StorageError::internal(&format!("encode wire item field {name} failed: {err}"))
}
