//! Self-locating bearer tokens.

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use storage_types::MessagingIdentity;
use uuid::Uuid;

use crate::{PubsubError, PubsubResult, PubsubValidationKind, SubscriptionArn};

pub(crate) fn issue_token(arn: &SubscriptionArn) -> String {
    format!(
        "v1.{}.{}",
        URL_SAFE_NO_PAD.encode(arn.as_str()),
        storage_types::ambient::uuid_v4()
    )
}

/// Every token is a v1 token that carries its subscription address.
pub fn token_subscription(token: &str) -> PubsubResult<SubscriptionArn> {
    let mut parts = token.split('.');
    let invalid = || PubsubError::validation(PubsubValidationKind::InvalidToken);
    if parts.next() != Some("v1") {
        return Err(invalid());
    }
    let encoded = parts.next().ok_or_else(invalid)?;
    let secret = parts.next().ok_or_else(invalid)?;
    if parts.next().is_some()
        || !Uuid::parse_str(secret)
            .is_ok_and(|uuid| uuid.get_version_num() == 4 && uuid.to_string() == secret)
    {
        return Err(invalid());
    }
    let decoded = URL_SAFE_NO_PAD.decode(encoded).map_err(|_| invalid())?;
    if URL_SAFE_NO_PAD.encode(&decoded) != encoded {
        return Err(invalid());
    }
    let value = String::from_utf8(decoded).map_err(|_| invalid())?;
    let segments: Vec<_> = value.split(':').collect();
    if segments.len() != 7
        || segments[0] != "arn"
        || segments[2] != "sns"
        || segments[1].is_empty()
        || segments[3].is_empty()
        || segments[4].is_empty()
        || segments[5].is_empty()
        || !Uuid::parse_str(segments[6]).is_ok_and(|uuid| uuid.to_string() == segments[6])
    {
        return Err(invalid());
    }
    SubscriptionArn::new(value).map_err(|_| invalid())
}

pub fn validate_token_identity(token: &str, identity: &MessagingIdentity) -> PubsubResult<()> {
    let arn = token_subscription(token)?;
    let mut segments = arn.as_str().split(':');
    if segments.next() != Some("arn")
        || segments.next() != Some(identity.partition.as_str())
        || segments.next() != Some("sns")
        || segments.next() != Some(identity.region.as_str())
        || segments.next() != Some(identity.account_id.as_str())
    {
        return Err(PubsubError::validation(PubsubValidationKind::InvalidToken));
    }
    Ok(())
}
