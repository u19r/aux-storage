//! Deployment-owned partition, region and account for public AWS resource
//! identifiers.

use serde::{Deserialize, Serialize};

/// One value for the whole deployment, built once from configuration. The
/// defaults equal the constants that were used before the setting existed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct MessagingIdentity {
    pub partition: String,
    pub region: String,
    pub account_id: String,
}

impl Default for MessagingIdentity {
    fn default() -> Self {
        Self {
            partition: "aws".to_owned(),
            region: "us-east-1".to_owned(),
            account_id: "000000000000".to_owned(),
        }
    }
}

impl MessagingIdentity {
    /// DynamoDB historically used a separate default account from SNS and SQS.
    pub fn dynamodb_default() -> &'static Self {
        static IDENTITY: std::sync::LazyLock<MessagingIdentity> =
            std::sync::LazyLock::new(|| MessagingIdentity {
                account_id: "123456789012".to_owned(),
                ..MessagingIdentity::default()
            });
        &IDENTITY
    }

    pub fn dynamodb_table_arn(&self, name: &crate::TableName) -> String {
        format!(
            "arn:{}:dynamodb:{}:{}:table/{}",
            self.partition, self.region, self.account_id, name
        )
    }

    pub fn from_dynamodb_table_arn(arn: &str) -> Option<Self> {
        let (partition, region, account_id) = dynamodb_arn_owner(arn)?;
        Some(Self {
            partition: partition.to_owned(),
            region: region.to_owned(),
            account_id: account_id.to_owned(),
        })
    }
}

pub(crate) fn dynamodb_arn_owner(arn: &str) -> Option<(&str, &str, &str)> {
    let parts = crate::table_name::TableArnParts::parse(arn).ok()?;
    if parts.service != "dynamodb"
        || parts.account.len() != 12
        || !parts.account.bytes().all(|byte| byte.is_ascii_digit())
        || parts.resource_name.is_empty()
        || parts.resource_name.contains('/')
    {
        return None;
    }
    Some((parts.partition, parts.region, parts.account))
}
