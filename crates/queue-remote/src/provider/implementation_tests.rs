use std::collections::HashMap;

use httpmock::prelude::*;
use queue_provider::{
    MessageId, Queue, QueueError, QueueMessage, QueueOperations, QueueValidationKind, ReceiptHandle,
};

use super::{RemoteQueueProvider, implementation::classify_remote_error};
use crate::{RemoteCredentialStrategy, RemoteQueueSettings, RemoteSigv4Settings};

fn settings(endpoint: String) -> RemoteQueueSettings {
    RemoteQueueSettings {
        endpoint_urls: vec![endpoint],
        region: None,
        tls: false,
        credentials: RemoteCredentialStrategy::DefaultChain,
        timeouts: None,
        sigv4: RemoteSigv4Settings::default(),
    }
}

#[tokio::test]
async fn remote_send_batch_maps_ten_results_in_request_order_with_one_call() {
    let server = MockServer::start();
    let queue_url = format!("{}/123456789012/batch", server.base_url());
    let successful = (0..10)
        .rev()
        .filter(|index| *index != 3)
        .map(|index| {
            serde_json::json!({
                "Id": index.to_string(),
                "MessageId": format!("00000000-0000-0000-0000-{index:012x}"),
                "MD5OfMessageBody": "body"
            })
        })
        .collect::<Vec<_>>();
    let send = server.mock(|when, then| {
        when.method(POST)
            .header("x-amz-target", "AmazonSQS.SendMessageBatch");
        then.status(200).json_body_obj(&serde_json::json!({
            "Successful": successful,
            "Failed": [{
                "Id": "3",
                "SenderFault": false,
                "Code": "ServiceUnavailable",
                "Message": "retry later"
            }]
        }));
    });
    let provider = RemoteQueueProvider::new(settings(server.base_url()))
        .await
        .expect("provider");
    let messages = (0..10)
        .map(|index| QueueMessage {
            message_id: MessageId::default(),
            queue_url: queue_url.clone(),
            body: format!("message-{index}"),
            message_attributes: None,
            created_at: storage_types::TimestampMillis::now(),
            visibility_timestamp: None,
            ..Default::default()
        })
        .collect();

    let results = provider
        .send_messages(messages)
        .await
        .expect("batch response");

    assert_eq!(send.calls(), 1);
    assert_eq!(results.len(), 10);
    for (index, result) in results.iter().enumerate() {
        if index == 3 {
            assert!(matches!(
                result,
                Err(QueueError::BatchEntry {
                    sender_fault: false,
                    code,
                    message,
                }) if code == "ServiceUnavailable" && message == "retry later"
            ));
        } else {
            assert_eq!(
                result.as_ref().expect("successful message").to_string(),
                format!("00000000-0000-0000-0000-{index:012x}")
            );
        }
    }
}

#[tokio::test]
async fn remote_delete_and_visibility_batches_preserve_partial_result_order() {
    let server = MockServer::start();
    let queue_url = format!("{}/123456789012/batch", server.base_url());
    let delete = server.mock(|when, then| {
        when.method(POST)
            .header("x-amz-target", "AmazonSQS.DeleteMessageBatch");
        then.status(200).json_body_obj(&serde_json::json!({
            "Successful": [{"Id": "1"}],
            "Failed": [{
                "Id": "0",
                "SenderFault": true,
                "Code": "ReceiptHandleIsInvalid",
                "Message": "bad receipt"
            }]
        }));
    });
    let visibility = server.mock(|when, then| {
        when.method(POST)
            .header("x-amz-target", "AmazonSQS.ChangeMessageVisibilityBatch");
        then.status(200).json_body_obj(&serde_json::json!({
            "Successful": [{"Id": "1"}, {"Id": "0"}],
            "Failed": []
        }));
    });
    let provider = RemoteQueueProvider::new(settings(server.base_url()))
        .await
        .expect("provider");

    let delete_results = provider
        .delete_messages(
            &queue_url,
            vec![ReceiptHandle::from("bad"), ReceiptHandle::from("good")],
        )
        .await
        .expect("delete batch response");
    let visibility_results = provider
        .change_message_visibilities(
            &queue_url,
            vec![
                (ReceiptHandle::from("first"), 30_u32.into()),
                (ReceiptHandle::from("second"), 60_u32.into()),
            ],
        )
        .await
        .expect("visibility batch response");

    assert_eq!(delete.calls(), 1);
    assert_eq!(visibility.calls(), 1);
    assert!(matches!(
        &delete_results[0],
        Err(QueueError::BatchEntry {
            sender_fault: true,
            code,
            message,
        }) if code == "ReceiptHandleIsInvalid" && message == "bad receipt"
    ));
    assert!(delete_results[1].is_ok());
    assert!(visibility_results.iter().all(Result::is_ok));
}

#[tokio::test]
async fn empty_remote_batches_do_not_issue_requests() {
    let server = MockServer::start();
    let provider = RemoteQueueProvider::new(settings(server.base_url()))
        .await
        .expect("provider");

    assert!(
        provider
            .send_messages(Vec::new())
            .await
            .expect("send")
            .is_empty()
    );
    assert!(
        provider
            .delete_messages("unused", Vec::new())
            .await
            .expect("delete")
            .is_empty()
    );
    assert!(
        provider
            .change_message_visibilities("unused", Vec::new())
            .await
            .expect("visibility")
            .is_empty()
    );
}

#[tokio::test]
async fn create_queue_conflict_does_not_fetch_or_modify_the_existing_queue() {
    let server = MockServer::start();
    let create = server.mock(|when, then| {
        when.method(POST)
            .header("x-amz-target", "AmazonSQS.CreateQueue");
        then.status(400).json_body_obj(&serde_json::json!({
            "__type": "AWS.SimpleQueueService.QueueNameExists",
            "message": "queue already exists"
        }));
    });
    let followups = ["GetQueueUrl", "GetQueueAttributes", "SetQueueAttributes"].map(|action| {
        server.mock(|when, then| {
            when.method(POST)
                .header("x-amz-target", format!("AmazonSQS.{action}"));
            then.status(500);
        })
    });
    let provider = RemoteQueueProvider::new(settings(server.base_url()))
        .await
        .unwrap();
    let result = provider
        .create_queue(Queue {
            queue_name: "notifications-delivery".to_owned(),
            attributes: HashMap::from([("VisibilityTimeout".to_owned(), "45".to_owned())]),
            ..Default::default()
        })
        .await;
    assert!(matches!(result, Err(QueueError::ResourceExists { .. })));
    create.assert();
    for request in followups {
        assert_eq!(request.calls(), 0);
    }
}

#[tokio::test]
async fn remote_queue_url_lookup_does_not_fetch_attributes() {
    let server = MockServer::start();
    let url = format!("{}/123456789012/jobs", server.base_url());
    let lookup = server.mock(|when, then| {
        when.method(POST)
            .header("x-amz-target", "AmazonSQS.GetQueueUrl");
        then.status(200)
            .json_body_obj(&serde_json::json!({"QueueUrl": url}));
    });
    let attributes = server.mock(|when, then| {
        when.method(POST)
            .header("x-amz-target", "AmazonSQS.GetQueueAttributes");
        then.status(200).json_body_obj(&serde_json::json!({
            "Attributes": {"VisibilityTimeout": "30", "DelaySeconds": "0",
                "MaximumMessageSize": "262144", "MessageRetentionPeriod": "345600",
                "ReceiveMessageWaitTimeSeconds": "0"}
        }));
    });
    let provider = RemoteQueueProvider::new(settings(server.base_url()))
        .await
        .unwrap();
    assert_eq!(
        provider
            .get_queue_url_by_name("jobs")
            .await
            .unwrap()
            .as_deref(),
        Some(url.as_str())
    );
    assert_eq!((lookup.calls(), attributes.calls()), (1, 0));
    let queue = provider.get_queue_by_name("jobs").await.unwrap().unwrap();
    assert_eq!(queue.queue_url, url);
    assert_eq!(queue.attributes["VisibilityTimeout"], "30");
    assert_eq!((lookup.calls(), attributes.calls()), (2, 1));
}

#[test]
fn classify_json_queue_does_not_exist_as_resource_not_found() {
    let error = classify_remote_error(
        400,
        br#"{"__type":"com.amazonaws.sqs#QueueDoesNotExist","message":"The specified queue does not exist."}"#,
    );

    assert!(matches!(
        error,
        QueueError::ResourceNotFound {
            resource_type: "queue",
            ..
        }
    ));
}

#[test]
fn classify_query_queue_does_not_exist_as_resource_not_found() {
    let error = classify_remote_error(
        400,
        br#"{"__type":"AWS.SimpleQueueService.NonExistentQueue","message":"missing"}"#,
    );

    assert!(matches!(
        error,
        QueueError::ResourceNotFound {
            resource_type: "queue",
            ..
        }
    ));
}

#[tokio::test]
async fn remote_send_message_clamps_expired_visibility_to_zero_delay() {
    let server = MockServer::start();
    let queue_url = format!("{}/123456789012/expired", server.base_url());
    let send = server.mock(|when, then| {
        when.method(POST)
            .header("x-amz-target", "AmazonSQS.SendMessage")
            .json_body_obj(&serde_json::json!({
                "QueueUrl": queue_url,
                "MessageBody": "body",
                "DelaySeconds": 0,
            }));
        then.status(200).json_body_obj(&serde_json::json!({
            "MessageId": "018f1f61-2a6f-7ac3-b9b6-7f65bb2d91fd",
            "MD5OfMessageBody": "841a2d689ad86bd1611447453c22c6fc",
        }));
    });

    let provider = RemoteQueueProvider::new(settings(server.base_url()))
        .await
        .expect("provider");
    let message_id = provider
        .send_message(QueueMessage {
            message_id: MessageId::default(),
            queue_url,
            body: "body".to_string(),
            message_attributes: None,
            created_at: storage_types::TimestampMillis::now(),
            visibility_timestamp: Some(storage_types::TimestampMillis::now() - 1),
            ..Default::default()
        })
        .await
        .expect("send message");

    assert_eq!(
        message_id.to_string(),
        "018f1f61-2a6f-7ac3-b9b6-7f65bb2d91fd"
    );
    send.assert();
}

#[tokio::test]
async fn given_sqs_delivery_when_receiving_then_durable_attempt_and_original_age_are_requested() {
    let server = MockServer::start();
    let receive = server.mock(|when, then| {
        when.method(POST).header("x-amz-target", "AmazonSQS.ReceiveMessage")
            .json_body_includes(serde_json::json!({"MessageSystemAttributeNames": ["All"], "MessageAttributeNames": ["All"]}).to_string());
        then.status(200).json_body_obj(&serde_json::json!({"Messages": [{
            "MessageId": "message", "ReceiptHandle": "receipt", "MD5OfBody": "digest", "Body": "work",
            "Attributes": {"SentTimestamp": "1000", "ApproximateReceiveCount": "180", "DeadLetterQueueSourceArn": "arn:aws:sqs:eu-north-1:123456789012:source"}
        }]}));
    });
    let provider = RemoteQueueProvider::new(settings(server.base_url()))
        .await
        .unwrap();
    let messages = QueueOperations::receive_messages(
        &provider,
        "queue",
        1,
        Some(30u32.into()),
        Some(0u32.into()),
    )
    .await
    .unwrap()
    .messages;
    let attributes = messages[0].attributes.as_ref().unwrap();
    assert_eq!(attributes["ApproximateReceiveCount"], "180");
    assert_eq!(attributes["SentTimestamp"], "1000");
    assert_eq!(
        attributes["DeadLetterQueueSourceArn"],
        "arn:aws:sqs:eu-north-1:123456789012:source"
    );
    receive.assert_calls(1);
}

#[tokio::test]
async fn given_missing_queue_when_get_queue_by_name_then_none_after_one_request() {
    let server = MockServer::start();
    let get_queue_url = server.mock(|when, then| {
        when.method(POST)
            .header("x-amz-target", "AmazonSQS.GetQueueUrl");
        then.status(400).json_body_obj(&serde_json::json!({
            "__type": "AWS.SimpleQueueService.NonExistentQueue",
            "message": "missing"
        }));
    });
    let get_queue_attributes = server.mock(|when, then| {
        when.method(POST)
            .header("x-amz-target", "AmazonSQS.GetQueueAttributes");
        then.status(200)
            .json_body_obj(&serde_json::json!({"Attributes": {}}));
    });
    let provider = RemoteQueueProvider::new(settings(server.base_url()))
        .await
        .expect("provider");

    let queue = provider.get_queue_by_name("missing").await;

    assert!(matches!(queue, Ok(None)), "{queue:?}");
    assert_eq!(get_queue_url.calls(), 1);
    assert_eq!(get_queue_attributes.calls(), 0);
}

#[tokio::test]
async fn given_two_queue_urls_when_sending_a_batch_then_rejected_before_any_request() {
    let server = MockServer::start();
    let send = server.mock(|when, then| {
        when.method(POST)
            .header("x-amz-target", "AmazonSQS.SendMessageBatch");
        then.status(200)
            .json_body_obj(&serde_json::json!({"Successful": [], "Failed": []}));
    });
    let provider = RemoteQueueProvider::new(settings(server.base_url()))
        .await
        .expect("provider");
    let message = |url: &str| QueueMessage {
        message_id: MessageId::default(),
        queue_url: url.into(),
        body: "body".to_string(),
        message_attributes: None,
        created_at: storage_types::TimestampMillis::now(),
        visibility_timestamp: None,
        ..Default::default()
    };

    let result = provider
        .send_messages(vec![message("a"), message("b")])
        .await;

    assert!(
        matches!(
            result,
            Err(QueueError::Validation {
                kind: QueueValidationKind::InvalidParameterValue,
                ..
            })
        ),
        "{result:?}"
    );
    assert_eq!(send.calls(), 0);
}

#[tokio::test]
async fn given_receive_when_remote_answers_then_reply_is_drained_without_wake_or_due_time() {
    let server = MockServer::start();
    let receive = server.mock(|when, then| {
        when.method(POST)
            .header("x-amz-target", "AmazonSQS.ReceiveMessage");
        then.status(200).json_body_obj(&serde_json::json!({"Messages": [{
            "MessageId": "message", "ReceiptHandle": "receipt", "MD5OfBody": "digest", "Body": "work",
            "Attributes": {"SentTimestamp": "1000", "ApproximateReceiveCount": "1"}
        }]}));
    });
    let provider = RemoteQueueProvider::new(settings(server.base_url()))
        .await
        .unwrap();

    let received = QueueOperations::receive_messages(&provider, "queue", 1, None, None)
        .await
        .unwrap();

    assert_eq!(received.messages.len(), 1);
    assert_eq!(received.wait_time_seconds, 0);
    assert!(received.drained);
    assert!(received.next_due_in.is_none());
    assert!(received.moved_to.is_none());
    assert_eq!(receive.calls(), 1);
}

#[tokio::test]
async fn given_successful_delete_when_body_is_empty_or_not_json_then_response_is_accepted() {
    for body in ["", "not JSON"] {
        let server = MockServer::start();
        let queue_url = format!("{}/123456789012/delete", server.base_url());
        let delete = server.mock(|when, then| {
            when.method(POST)
                .header("x-amz-target", "AmazonSQS.DeleteQueue")
                .json_body_obj(&serde_json::json!({"QueueUrl": queue_url}));
            then.status(200).body(body);
        });
        let provider = RemoteQueueProvider::new(settings(server.base_url()))
            .await
            .expect("provider");

        provider
            .delete_queue(&queue_url)
            .await
            .expect("delete succeeds");

        assert_eq!(delete.calls(), 1);
    }
}

fn sent_message(queue_url: &str) -> QueueMessage {
    QueueMessage {
        queue_url: queue_url.to_owned(),
        body: "body".to_owned(),
        created_at: storage_types::TimestampMillis::now(),
        ..Default::default()
    }
}

/// Specular MC-10: the server may have applied a write that it answers with a
/// server error or with an answer that does not decode.
#[tokio::test]
async fn given_write_answer_that_proves_nothing_when_received_then_commit_is_unknown() {
    for (status, body, is_unknown) in [
        (500, r#"{"__type":"InternalError","message":"m"}"#, true),
        (502, "<html>bad gateway</html>", true),
        (200, r#"{"MessageId": "#, true),
        (
            503,
            r#"{"__type":"ServiceUnavailable","message":"m"}"#,
            false,
        ),
        (
            400,
            r#"{"__type":"InvalidParameterValue","message":"m"}"#,
            false,
        ),
    ] {
        let server = MockServer::start();
        let queue_url = format!("{}/123456789012/unknown", server.base_url());
        server.mock(|when, then| {
            when.method(POST);
            then.status(status).body(body);
        });
        let provider = RemoteQueueProvider::new(settings(server.base_url()))
            .await
            .expect("provider");
        let error = provider
            .send_message(sent_message(&queue_url))
            .await
            .expect_err("the send has no usable answer");
        assert_eq!(
            error.into_storage_error().is_commit_unknown(),
            is_unknown,
            "{status} {body}"
        );
        let read = provider
            .get_queue_url_by_name("unknown")
            .await
            .expect_err("the lookup has no usable answer");
        assert!(
            !read.into_storage_error().is_commit_unknown(),
            "a read changes nothing: {status} {body}"
        );
    }
}

/// Specular MC-10: a batch answer without every entry leaves the missing one
/// unknown.
#[tokio::test]
async fn given_batch_answer_without_an_entry_when_received_then_commit_is_unknown() {
    let server = MockServer::start();
    let queue_url = format!("{}/123456789012/partial", server.base_url());
    server.mock(|when, then| {
        when.method(POST);
        then.status(200)
            .json_body_obj(&serde_json::json!({"Successful": [{"Id": "0"}], "Failed": []}));
    });
    let provider = RemoteQueueProvider::new(settings(server.base_url()))
        .await
        .expect("provider");
    let error = provider
        .delete_messages(
            &queue_url,
            vec![ReceiptHandle::from("a"), ReceiptHandle::from("b")],
        )
        .await
        .expect_err("one entry has no result");
    assert!(error.into_storage_error().is_commit_unknown());
}

/// Specular CR-D-32: a delay in whole seconds is rounded up, so the message is
/// never visible before the requested time.
#[tokio::test]
async fn given_part_of_a_second_when_delay_is_sent_then_it_is_rounded_up() {
    let server = MockServer::start();
    let queue_url = format!("{}/123456789012/delay", server.base_url());
    let send = server.mock(|when, then| {
        when.method(POST)
            .json_body_includes(r#"{"DelaySeconds": 10}"#);
        then.status(200).json_body_obj(&serde_json::json!({
            "MessageId": MessageId::default().to_string(),
            "MD5OfMessageBody": "body"
        }));
    });
    let provider = RemoteQueueProvider::new(settings(server.base_url()))
        .await
        .expect("provider");
    let mut message = sent_message(&queue_url);
    // Under 10 s remain when the request is built.
    message.visibility_timestamp = Some(message.created_at + 10_000);
    provider.send_message(message).await.expect("send");
    assert_eq!(send.calls(), 1);
}

/// Specular CR-D-33: a checkpoint reaches the server, and its refusal reaches
/// the caller.
#[tokio::test]
async fn given_checkpoint_when_updated_then_the_server_stores_or_refuses_it() {
    let server = MockServer::start();
    let queue_url = format!("{}/123456789012/checkpoint", server.base_url());
    let update = |receipt: &str, status: u16, body: &'static str| {
        let request = serde_json::json!({
            "QueueUrl": queue_url,
            "ReceiptHandle": receipt,
            "CheckpointData": "half"
        });
        server.mock(move |when, then| {
            when.method(POST)
                .header("x-amz-target", "AmazonSQS.UpdateMessageSnapshot")
                .json_body(request);
            then.status(status).body(body);
        })
    };
    let stored = update("good", 200, "");
    let refused = update(
        "bad",
        400,
        r#"{"__type":"ReceiptHandleIsInvalid","message":"m"}"#,
    );
    let provider = RemoteQueueProvider::new(settings(server.base_url()))
        .await
        .expect("provider");
    provider
        .update_message_snapshot_checkpoint(&queue_url, "good".into(), "half".to_owned())
        .await
        .expect("stored");
    provider
        .update_message_snapshot_checkpoint(&queue_url, "bad".into(), "half".to_owned())
        .await
        .expect_err("refused");
    assert_eq!((stored.calls(), refused.calls()), (1, 1));
}
