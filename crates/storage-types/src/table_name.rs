use compact_str::{CompactString, ToCompactString as _};
use serde::{Deserialize, Serialize};

use crate::errors::TableNameParseError;

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "openapi", schema(value_type = String))]
pub struct TableName(CompactString);

/// Borrowed components of an ARN used in a DynamoDB table-name field.
pub(crate) struct TableArnParts<'a> {
    pub partition: &'a str,
    pub service: &'a str,
    pub region: &'a str,
    pub account: &'a str,
    pub resource_name: &'a str,
}

impl<'a> TableArnParts<'a> {
    pub(crate) fn parse(arn: &'a str) -> Result<Self, &'static str> {
        const FORMAT: &str = "Valid ARN format is \
                              'arn:<awsPartition>:<vendor>:<region>:<subscriber>:resourceType/\
                              resourceName', where Resource name must have length less than or \
                              equal to 255, Resource name must have length greater than or equal \
                              to 3, Resource name must satisfy regular expression pattern: \
                              [a-zA-Z0-9_.-]+";
        if arn.len() > 1024 && arn.chars().nth(1024).is_some() {
            return Err("Member must have length less than or equal to 1024");
        }
        let mut parts = arn.splitn(6, ':');
        let (
            Some("arn"),
            Some(partition),
            Some(service),
            Some(region),
            Some(account),
            Some(resource),
        ) = (
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
        )
        else {
            return Err(FORMAT);
        };
        if partition.is_empty() || service.is_empty() || region.is_empty() || account.is_empty() {
            return Err(FORMAT);
        }
        let (kind, resource_name) = resource.split_once('/').ok_or(FORMAT)?;
        if kind != "table" {
            return Err("Invalid resource type");
        }
        if resource_name
            .split('/')
            .next()
            .is_some_and(|name| name.len() > 255 && name.chars().nth(255).is_some())
        {
            return Err("Table name of ARN must have length less than or equal to 255");
        }
        Ok(Self {
            partition,
            service,
            region,
            account,
            resource_name,
        })
    }
}

impl TableName {
    pub fn new(name: &(impl std::fmt::Display + ?Sized)) -> Self {
        Self(name.to_compact_string())
    }

    fn try_new(name: impl AsRef<str> + Into<CompactString>) -> Result<Self, TableNameParseError> {
        if name.as_ref().trim().is_empty() {
            return Err(TableNameParseError::Empty);
        }
        Ok(Self(name.into()))
    }

    #[must_use]
    pub fn dynamodb_resource_name(&self) -> &str {
        self.0
            .strip_prefix("arn:")
            .and_then(|_| self.0.split_once(":table/").map(|(_, name)| name))
            .and_then(|name| name.split('/').next())
            .filter(|name| !name.is_empty())
            .unwrap_or(&self.0)
    }

    /// The physical catalog is keyed by the table name. An ARN also requires
    /// an exact owner match against the table read in the same attempt.
    pub fn catalog_name(&self) -> std::borrow::Cow<'_, Self> {
        if self.0.starts_with("arn:") {
            std::borrow::Cow::Owned(Self::new(self.dynamodb_resource_name()))
        } else {
            std::borrow::Cow::Borrowed(self)
        }
    }

    /// Transactions name the action when an ARN addresses a different regional
    /// endpoint.
    pub fn validate_transaction_region(
        &self,
        endpoint: &crate::MessagingIdentity,
        position: usize,
        action: &str,
    ) -> crate::StorageResult<()> {
        if self.0.starts_with("arn:")
            && let Some((_, region, _)) = crate::messaging_identity::dynamodb_arn_owner(&self.0)
            && region != endpoint.region
        {
            return Err(crate::StorageError::raw_validation(format!(
                "1 validation error detected: Value '{}' at \
                 'transactItems.{position}.member.{action}.tableName' failed to satisfy \
                 constraint: Invalid AWS region",
                self.0
            )));
        }
        Ok(())
    }

    /// Returns a sanitized version of the table name, keeping only characters
    /// that match the pattern [a-zA-Z0-9_.-]+
    #[must_use]
    pub fn sanitized_name(&self) -> String {
        if self
            .0
            .as_bytes()
            .iter()
            .all(|byte| is_sanitized_table_name_byte(*byte))
        {
            return self.0.to_string();
        }

        let mut sanitized = String::with_capacity(self.0.len());
        for byte in self.0.as_bytes() {
            if is_sanitized_table_name_byte(*byte) {
                sanitized.push(char::from(*byte));
            }
        }
        sanitized
    }
}

impl TryFrom<String> for TableName {
    type Error = TableNameParseError;

    fn try_from(name: String) -> Result<Self, Self::Error> {
        Self::try_new(name)
    }
}

impl std::str::FromStr for TableName {
    type Err = TableNameParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::try_from(value)
    }
}

impl TryFrom<&str> for TableName {
    type Error = TableNameParseError;

    fn try_from(name: &str) -> Result<Self, Self::Error> {
        Self::try_new(name)
    }
}

fn is_sanitized_table_name_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'.' | b'-')
}

impl std::fmt::Display for TableName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}
impl AsRef<str> for TableName {
    fn as_ref(&self) -> &str {
        &self.0
    }
}
