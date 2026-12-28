mod attribute_serializer;
pub(crate) mod attributes;
pub mod dynamo_json;
mod item;
mod item_writer;
mod json_field;
pub(crate) mod projection;
mod scalar;
mod stored_reader;
mod stored_size;
pub(crate) mod text;
mod value_deserializer;
mod verified;
pub(crate) mod write;

pub use item::{
    BatchGetWireItemResponse, TryFromWireItem, TryIntoWireItem, WireAttributeDecode, WireItem,
    decode_wire_bool, encode_wire_attribute, require_key_values,
};
pub use item_writer::WireItemWriter;
pub use json_field::{decode_wire_field, decode_wire_field_json, decode_wire_serde_string};
pub use scalar::WireScalar;
pub(crate) use stored_size::stored_item_size;
pub use verified::VerifiedWireItem;

#[cfg(test)]
mod write_tests;

#[cfg(test)]
mod verified_tests;

#[cfg(test)]
mod item_tests;

#[cfg(test)]
mod value_deserializer_tests;

#[cfg(test)]
mod attribute_serializer_tests;

#[cfg(test)]
mod attributes_tests;

#[cfg(test)]
mod stored_size_tests;
