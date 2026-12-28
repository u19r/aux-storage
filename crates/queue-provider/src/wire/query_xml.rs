//! The SQS Query protocol output: XML results and the XML error shape.

use std::collections::HashMap;

use http_error::{HttpApiError, QueryXml};

use super::{QueueResponse, WireResponse};
use crate::{
    BatchResultErrorEntry, ChangeMessageVisibilityBatchResponse, CreateQueueResponse,
    DeleteMessageBatchResponse, GetQueueAttributesResponse, GetQueueUrlResponse,
    ListDeadLetterSourceQueuesResponse, ListQueueTagsResponse, ListQueuesResponse,
    MessageAttributeValue, ReceiveMessageResponse, SQS_NON_EXISTENT_QUEUE_ERROR_TYPE,
    SendMessageBatchResponse, SendMessageResponse,
};

const XML_CONTENT_TYPE: &str = "text/xml; charset=utf-8";
const QUEUE_NAMESPACE: &str = "http://queue.amazonaws.com/doc/2012-11-05/";
/// Probe 6: the Query text of a missing queue differs from the JSON text.
const QUERY_NON_EXISTENT_QUEUE_MESSAGE: &str =
    "The specified queue does not exist for this wsdl version.";

/// `<{Action}Response>` with `<{Action}Result>` only for an action that has
/// a result. Batch, receive, and tag shapes are documentation-derived, not
/// SDK-verified.
pub(super) fn encode_success(request_id: &str, response: &QueueResponse) -> WireResponse {
    let action = response.action().name();
    let mut xml = QueryXml::<true>::new("<?xml version=\"1.0\"?>");
    let response_tag = format!("{action}Response");
    xml.open_with_namespace(&response_tag, QUEUE_NAMESPACE);
    if let Some(result) = response.query_result() {
        let result_tag = format!("{action}Result");
        xml.open(&result_tag);
        result.write_result(&mut xml);
        xml.close(&result_tag);
    }
    xml.open("ResponseMetadata");
    xml.element("RequestId", request_id);
    xml.close("ResponseMetadata");
    xml.close(&response_tag);
    into_response(xml, 200)
}

/// The Query result elements of one response type.
pub(super) trait QueryResult {
    fn write_result(&self, xml: &mut QueryXml<true>);
}

impl QueryResult for CreateQueueResponse {
    fn write_result(&self, xml: &mut QueryXml<true>) {
        xml.element("QueueUrl", &self.queue_url);
    }
}

impl QueryResult for GetQueueUrlResponse {
    fn write_result(&self, xml: &mut QueryXml<true>) {
        xml.element("QueueUrl", &self.queue_url);
    }
}

impl QueryResult for ListQueuesResponse {
    fn write_result(&self, xml: &mut QueryXml<true>) {
        for queue_url in &self.queue_urls {
            xml.element("QueueUrl", queue_url);
        }
        xml.optional("NextToken", self.next_token.as_deref());
    }
}

impl QueryResult for ListDeadLetterSourceQueuesResponse {
    fn write_result(&self, xml: &mut QueryXml<true>) {
        for queue_url in &self.queue_urls {
            xml.element("QueueUrl", queue_url);
        }
        xml.optional("NextToken", self.next_token.as_deref());
    }
}

impl QueryResult for ListQueueTagsResponse {
    fn write_result(&self, xml: &mut QueryXml<true>) {
        for (key, value) in &self.tags {
            xml.open("Tag");
            xml.element("Key", key);
            xml.element("Value", value);
            xml.close("Tag");
        }
    }
}

impl QueryResult for GetQueueAttributesResponse {
    fn write_result(&self, xml: &mut QueryXml<true>) {
        write_attributes(xml, &self.attributes);
    }
}

impl QueryResult for SendMessageResponse {
    fn write_result(&self, xml: &mut QueryXml<true>) {
        xml.element("MD5OfMessageBody", &self.md5_of_body);
        xml.optional(
            "MD5OfMessageAttributes",
            self.md5_of_message_attributes.as_deref(),
        );
        xml.optional(
            "MD5OfMessageSystemAttributes",
            self.md5_of_message_system_attributes.as_deref(),
        );
        xml.element("MessageId", &self.message_id.to_string());
    }
}

impl QueryResult for SendMessageBatchResponse {
    fn write_result(&self, xml: &mut QueryXml<true>) {
        for entry in &self.successful {
            xml.open("SendMessageBatchResultEntry");
            xml.element("Id", &entry.id);
            xml.element("MessageId", &entry.message_id.to_string());
            xml.element("MD5OfMessageBody", &entry.md5_of_message_body);
            xml.optional(
                "MD5OfMessageAttributes",
                entry.md5_of_message_attributes.as_deref(),
            );
            xml.optional(
                "MD5OfMessageSystemAttributes",
                entry.md5_of_message_system_attributes.as_deref(),
            );
            xml.close("SendMessageBatchResultEntry");
        }
        write_failed(xml, &self.failed);
    }
}

impl QueryResult for DeleteMessageBatchResponse {
    fn write_result(&self, xml: &mut QueryXml<true>) {
        for entry in &self.successful {
            xml.open("DeleteMessageBatchResultEntry");
            xml.element("Id", &entry.id);
            xml.close("DeleteMessageBatchResultEntry");
        }
        write_failed(xml, &self.failed);
    }
}

impl QueryResult for ChangeMessageVisibilityBatchResponse {
    fn write_result(&self, xml: &mut QueryXml<true>) {
        for entry in &self.successful {
            xml.open("ChangeMessageVisibilityBatchResultEntry");
            xml.element("Id", &entry.id);
            xml.close("ChangeMessageVisibilityBatchResultEntry");
        }
        write_failed(xml, &self.failed);
    }
}

impl QueryResult for ReceiveMessageResponse {
    fn write_result(&self, xml: &mut QueryXml<true>) {
        for message in &self.messages {
            xml.open("Message");
            xml.element("MessageId", &message.message_id);
            xml.element("ReceiptHandle", &message.receipt_handle);
            xml.element("MD5OfBody", &message.md5_of_body);
            xml.element("Body", &message.body);
            if let Some(attributes) = &message.attributes {
                write_attributes(xml, attributes);
            }
            xml.optional(
                "MD5OfMessageAttributes",
                message.md5_of_message_attributes.as_deref(),
            );
            if let Some(attributes) = &message.message_attributes {
                write_message_attributes(xml, attributes);
            }
            xml.close("Message");
        }
    }
}

fn write_failed(xml: &mut QueryXml<true>, failed: &[BatchResultErrorEntry]) {
    for entry in failed {
        xml.open("BatchResultErrorEntry");
        xml.element("Id", &entry.id);
        xml.element(
            "SenderFault",
            if entry.sender_fault { "true" } else { "false" },
        );
        xml.element("Code", &entry.code);
        xml.element("Message", &entry.message);
        xml.close("BatchResultErrorEntry");
    }
}

fn write_message_attributes(
    xml: &mut QueryXml<true>,
    attributes: &HashMap<String, MessageAttributeValue>,
) {
    for (name, value) in sorted(attributes) {
        xml.open("MessageAttribute");
        xml.element("Name", name);
        xml.open("Value");
        xml.optional("StringValue", value.string_value.as_deref());
        xml.optional("BinaryValue", value.binary_value.as_deref());
        xml.element("DataType", &value.data_type);
        xml.close("Value");
        xml.close("MessageAttribute");
    }
}

/// Map entries in name order, so that one response always has the same bytes.
fn sorted<V>(map: &HashMap<String, V>) -> Vec<(&str, &V)> {
    let mut entries = map
        .iter()
        .map(|(name, value)| (name.as_str(), value))
        .collect::<Vec<_>>();
    entries.sort_unstable_by_key(|(name, _)| *name);
    entries
}

pub(super) fn encode_error(request_id: &str, error: &HttpApiError, fault: &str) -> WireResponse {
    let message = if error.error_type == SQS_NON_EXISTENT_QUEUE_ERROR_TYPE {
        QUERY_NON_EXISTENT_QUEUE_MESSAGE
    } else {
        error.message.as_str()
    };
    let mut xml = QueryXml::<true>::new("<?xml version=\"1.0\"?>");
    xml.open_with_namespace("ErrorResponse", QUEUE_NAMESPACE);
    xml.open("Error");
    xml.element("Type", fault);
    xml.element("Code", &error.error_type);
    xml.element("Message", message);
    xml.empty("Detail");
    xml.close("Error");
    xml.element("RequestId", request_id);
    xml.close("ErrorResponse");
    into_response(xml, error.status_code)
}

fn write_attributes(xml: &mut QueryXml<true>, attributes: &HashMap<String, String>) {
    for (name, value) in sorted(attributes) {
        xml.open("Attribute");
        xml.element("Name", name);
        xml.element("Value", value);
        xml.close("Attribute");
    }
}

fn into_response(xml: QueryXml<true>, status: u16) -> WireResponse {
    WireResponse {
        status,
        content_type: XML_CONTENT_TYPE,
        headers: Vec::new(),
        body: xml.into_string().into_bytes(),
    }
}
