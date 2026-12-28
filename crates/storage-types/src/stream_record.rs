use serde::{Deserialize, Serialize};

use crate::{AttributeMap, KeyAttributes, SystemStreamPosition, TableName};

#[derive(Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct StreamRecord {
    #[serde(skip)]
    pub cursor: Option<String>,
    /// Ordinary table name for a table stream, or the validated logical
    /// source table identity for a SystemStream record.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_table_name: Option<TableName>,
    pub keys: KeyAttributes,
    pub sequence_number: String,
    /// Resolved snapshot. Null is a delete marker addressed by Keys.
    #[serde(deserialize_with = "Option::deserialize")]
    pub item: Option<AttributeMap>,
    /// Logical shard, lineage, and opaque offset for a SystemStream record.
    /// Ordinary table-stream records leave this absent.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub system_position: Option<SystemStreamPosition>,
}
