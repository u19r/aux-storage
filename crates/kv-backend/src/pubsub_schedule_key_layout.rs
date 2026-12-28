//! Runtime rate windows use subscription ARNs, which are unique per membership.

use pubsub_provider::SubscriptionArn;

pub(crate) const HTTP_DELIVERY_WINDOW_PREFIX: &[u8] = b"\x7fp/h/";

pub(crate) fn http_delivery_window_key(arn: &SubscriptionArn) -> Vec<u8> {
    let mut key = HTTP_DELIVERY_WINDOW_PREFIX.to_vec();
    key.extend_from_slice(arn.as_str().as_bytes());
    key
}
