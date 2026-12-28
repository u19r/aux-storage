use serde::{Deserialize, Serialize};

use crate::{
    IndexName, KeyAttributeType, KeyAttributes, KeySchemaElement, MaxIndexers, StorageError,
    StorageResult, StreamRetentionDuration, TableName, TimestampMillis, WireItem,
};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct StoredTableInfo {
    pub table_name: TableName,
    /// Resource owner captured at creation. Absent for historical
    /// default-account tables.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(value_type = Option<crate::MessagingIdentity>))]
    pub dynamodb_identity: Option<std::sync::Arc<crate::MessagingIdentity>>,
    pub table_status: TableStatus,
    #[cfg_attr(feature = "openapi", schema(value_type = i64, example = 1_700_000_000_000i64))]
    pub created_at: TimestampMillis,
    pub attribute_definitions: Vec<AttributeDefinition>,
    pub key_schema: Vec<KeySchemaElement>,
    pub max_indexers: MaxIndexers,
    pub global_secondary_indexes: Option<Vec<GlobalSecondaryIndex>>,
    pub table_size_bytes: u64,
    pub item_count: u64,
    pub stream_specification: Option<StreamSpecification>,
    /// The store-clock stamp of the latest stream enable: it names the stream
    /// (label and ARN). Disable keeps it; each enable issues a later one.
    /// `None` until the first enable.
    #[cfg_attr(feature = "openapi", schema(value_type = Option<i64>))]
    pub stream_enabled_at: Option<TimestampMillis>,
    #[serde(default = "default_table_stream_duration")]
    pub table_stream_duration: StreamRetentionDuration,
    #[serde(default)]
    pub deletion_protection_enabled: bool,
}

impl StoredTableInfo {
    pub fn table_arn(&self) -> String {
        self.dynamodb_identity
            .as_deref()
            .unwrap_or_else(|| crate::MessagingIdentity::dynamodb_default())
            .dynamodb_table_arn(&self.table_name)
    }

    /// Names and ARNs identify the same table only within its recorded owner.
    pub fn matches_table_name(&self, requested: &TableName) -> bool {
        if requested.as_ref().starts_with("arn:") {
            requested.as_ref() == self.table_arn()
        } else {
            requested == &self.table_name
        }
    }

    /// Extracts the complete primary key from a wire item in one bounded
    /// decode.
    pub fn table_key_from_wire(&self, item: &WireItem) -> StorageResult<KeyAttributes> {
        let fields = self
            .key_schema
            .iter()
            .map(|element| element.attribute_name.as_str())
            .collect::<smallvec::SmallVec<[&str; 2]>>();
        let values = item.select_attribute_values(&fields)?;
        let mut key = KeyAttributes::with_capacity(self.key_schema.len());
        for (element, value) in self.key_schema.iter().zip(values) {
            key.insert(
                element.attribute_name.clone(),
                value.ok_or_else(|| {
                    StorageError::internal("wire item is missing a table key attribute")
                })?,
            );
        }
        Ok(key)
    }

    /// A public stream or a temporary internal GSI build requires history.
    #[must_use]
    pub fn requires_stream_entry(&self) -> bool {
        self.has_public_stream_request()
    }

    #[must_use]
    pub fn has_public_stream_request(&self) -> bool {
        self.stream_specification
            .as_ref()
            .is_some_and(|spec| spec.stream_enabled)
    }

    #[must_use]
    pub fn has_enabled_stream(&self) -> bool {
        self.has_public_stream_request()
    }
}

fn default_table_stream_duration() -> StreamRetentionDuration {
    StreamRetentionDuration::DEFAULT_TABLE_STREAM_DURATION
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct AttributeDefinition {
    #[serde(rename = "AttributeName")]
    pub attribute_name: String,

    #[serde(rename = "AttributeType")]
    pub attribute_type: KeyAttributeType,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct GlobalSecondaryIndex {
    #[serde(rename = "IndexName")]
    pub index_name: IndexName,

    #[serde(rename = "KeySchema")]
    pub key_schema: Vec<KeySchemaElement>,

    #[serde(rename = "Projection")]
    pub projection: Projection,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct StreamSpecification {
    #[serde(rename = "StreamEnabled")]
    pub stream_enabled: bool,

    #[serde(rename = "StreamViewType", skip_serializing_if = "Option::is_none")]
    pub stream_view_type: Option<StreamViewType>,
}

impl StreamSpecification {
    /// The one view decision for every reader and writer of a stream. A typed
    /// caller can enable a stream without a view: it carries both images.
    #[must_use]
    pub fn effective_view(&self) -> Option<StreamViewType> {
        self.stream_view_type.clone().or_else(|| {
            self.stream_enabled
                .then_some(StreamViewType::NewAndOldImages)
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Projection {
    #[serde(rename = "ProjectionType", skip_serializing_if = "Option::is_none")]
    pub projection_type: Option<ProjectionType>,

    #[serde(rename = "NonKeyAttributes", skip_serializing_if = "Option::is_none")]
    pub non_key_attributes: Option<Vec<String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ProjectionType {
    KeysOnly,
    Include,
    All,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum StreamViewType {
    KeysOnly,
    NewImage,
    OldImage,
    NewAndOldImages,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub enum TableStatus {
    #[serde(rename = "CREATING")]
    Creating,
    #[serde(rename = "ACTIVE")]
    Active,
    #[serde(rename = "DELETING")]
    Deleting,
    #[serde(rename = "UPDATING")]
    Updating,
    #[serde(rename = "INACCESSIBLE_ENCRYPTION_CREDENTIALS")]
    InaccessibleEncryptionCredentials,
    #[serde(rename = "ARCHIVING")]
    Archiving,
    #[serde(rename = "ARCHIVED")]
    Archived,
    #[serde(rename = "REPLICATION_NOT_AUTHORIZED")]
    ReplicationNotAuthorized,
}

impl From<&str> for TableStatus {
    fn from(status: &str) -> Self {
        match status {
            "CREATING" => TableStatus::Creating,
            "DELETING" => TableStatus::Deleting,
            "UPDATING" => TableStatus::Updating,
            "INACCESSIBLE_ENCRYPTION_CREDENTIALS" => TableStatus::InaccessibleEncryptionCredentials,
            "ARCHIVING" => TableStatus::Archiving,
            "ARCHIVED" => TableStatus::Archived,
            "REPLICATION_NOT_AUTHORIZED" => TableStatus::ReplicationNotAuthorized,
            _ => TableStatus::Active, // Default to Active if unknown
        }
    }
}

impl From<TableStatus> for String {
    fn from(status: TableStatus) -> Self {
        match status {
            TableStatus::Creating => "CREATING".to_string(),
            TableStatus::Active => "ACTIVE".to_string(),
            TableStatus::Deleting => "DELETING".to_string(),
            TableStatus::Updating => "UPDATING".to_string(),
            TableStatus::InaccessibleEncryptionCredentials => {
                "INACCESSIBLE_ENCRYPTION_CREDENTIALS".to_string()
            }
            TableStatus::Archiving => "ARCHIVING".to_string(),
            TableStatus::Archived => "ARCHIVED".to_string(),
            TableStatus::ReplicationNotAuthorized => "REPLICATION_NOT_AUTHORIZED".to_string(),
        }
    }
}

impl From<&TableStatus> for String {
    fn from(status: &TableStatus) -> Self {
        match status {
            TableStatus::Creating => "CREATING".to_string(),
            TableStatus::Active => "ACTIVE".to_string(),
            TableStatus::Deleting => "DELETING".to_string(),
            TableStatus::Updating => "UPDATING".to_string(),
            TableStatus::InaccessibleEncryptionCredentials => {
                "INACCESSIBLE_ENCRYPTION_CREDENTIALS".to_string()
            }
            TableStatus::Archiving => "ARCHIVING".to_string(),
            TableStatus::Archived => "ARCHIVED".to_string(),
            TableStatus::ReplicationNotAuthorized => "REPLICATION_NOT_AUTHORIZED".to_string(),
        }
    }
}
