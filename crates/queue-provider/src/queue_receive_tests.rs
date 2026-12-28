//! Stored size of a message record (W7-A).

use std::collections::HashMap;

use crate::{MessageAttributeValue, QueueMessageBody, queue_receive::stored_record_bytes};

#[test]
fn given_binary_attribute_when_sized_then_stored_base64_length_counts() {
    let sized = QueueMessageBody {
        body: "x".to_owned(),
        trace_header: None,
        message_attributes: Some(HashMap::from([(
            "b".to_owned(),
            MessageAttributeValue {
                string_value: None,
                binary_value: Some("AAAA".to_owned()),
                data_type: "Binary".to_owned(),
            },
        )])),
    };
    assert_eq!(stored_record_bytes(&sized, None), 1 + 1 + 6 + 4);
}
