//! Scalar-compatible wire representation for secondary-index source-page keys.

use serde::{Deserialize, Serialize, ser::SerializeStruct as _};

use crate::{
    AttributeValue, IndexKey, IndexKeyPrefix, IndexKeyValues, IndexName, TableKey, TableName,
};

#[derive(Deserialize)]
#[serde(untagged)]
enum IndexKeyWireComponents {
    Tuple {
        values: IndexKeyValues,
    },
    Scalar {
        hash_key: AttributeValue,
        range_key: Option<AttributeValue>,
    },
}

impl IndexKeyWireComponents {
    fn into_values(self) -> IndexKeyValues {
        match self {
            Self::Tuple { values } => values,
            Self::Scalar {
                hash_key,
                range_key,
            } => IndexKeyValues::from_single(hash_key, range_key),
        }
    }
}

#[derive(Deserialize)]
struct IndexKeyWire {
    table_name: TableName,
    index_id: IndexName,
    #[serde(flatten)]
    components: IndexKeyWireComponents,
    table_key: TableKey,
}

impl Serialize for IndexKey {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let is_scalar = self.values.partition().len() == 1 && self.values.sort().len() <= 1;
        let mut state = serializer.serialize_struct("IndexKey", if is_scalar { 5 } else { 4 })?;
        state.serialize_field("table_name", &self.table_name)?;
        state.serialize_field("index_id", &self.index_id)?;
        if is_scalar {
            state.serialize_field("hash_key", &self.values.partition()[0])?;
            state.serialize_field("range_key", &self.values.sort().first())?;
        } else {
            state.serialize_field("values", &self.values)?;
        }
        state.serialize_field("table_key", &self.table_key)?;
        state.end()
    }
}

impl<'de> Deserialize<'de> for IndexKey {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let wire = IndexKeyWire::deserialize(deserializer)?;
        Ok(Self {
            table_name: wire.table_name,
            index_id: wire.index_id,
            values: wire.components.into_values(),
            table_key: wire.table_key,
        })
    }
}

#[derive(Deserialize)]
struct IndexKeyPrefixWire {
    table_name: TableName,
    index_id: IndexName,
    #[serde(flatten)]
    components: IndexKeyWireComponents,
    sort_key_count: Option<usize>,
}

impl Serialize for IndexKeyPrefix {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let is_scalar = self.values.partition().len() == 1 && self.sort_key_count <= 1;
        let mut state = serializer.serialize_struct("IndexKeyPrefix", 4)?;
        state.serialize_field("table_name", &self.table_name)?;
        state.serialize_field("index_id", &self.index_id)?;
        if is_scalar {
            state.serialize_field("hash_key", &self.values.partition()[0])?;
            state.serialize_field("range_key", &self.values.sort().first())?;
        } else {
            state.serialize_field("values", &self.values)?;
            state.serialize_field("sort_key_count", &self.sort_key_count)?;
        }
        state.end()
    }
}

impl<'de> Deserialize<'de> for IndexKeyPrefix {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let wire = IndexKeyPrefixWire::deserialize(deserializer)?;
        let values = wire.components.into_values();
        let count = wire.sort_key_count.unwrap_or(values.sort().len());
        Self::try_from_values(wire.table_name, wire.index_id, values, count)
            .map_err(serde::de::Error::custom)
    }
}
