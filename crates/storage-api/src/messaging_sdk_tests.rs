//! Unmodified SNS and SQS SDKs against both mounted endpoints of one store.
use std::sync::Arc;

use aws_sdk_sns::types::{MessageAttributeValue, PublishBatchRequestEntry};
use aws_sdk_sqs::types::{MessageSystemAttributeName, QueueAttributeName};
use tokio::net::TcpListener;

async fn queue(client: &aws_sdk_sqs::Client, name: &str) -> (String, String) {
    let created = client.create_queue().queue_name(name).send().await.unwrap();
    let url = created.queue_url().unwrap().to_owned();
    let attrs = client
        .get_queue_attributes()
        .queue_url(&url)
        .attribute_names(QueueAttributeName::QueueArn)
        .send()
        .await
        .unwrap();
    let arn = attrs.attributes().unwrap()[&QueueAttributeName::QueueArn].clone();
    (url, arn)
}

async fn receive(
    client: &aws_sdk_sqs::Client,
    url: &str,
    phase: &str,
) -> aws_sdk_sqs::types::Message {
    // Delivery runs asynchronously. Wait for the actual message and its
    // attributes.
    let before = client
        .get_queue_attributes()
        .queue_url(url)
        .attribute_names(QueueAttributeName::ApproximateNumberOfMessages)
        .send()
        .await
        .unwrap();
    let result = client
        .receive_message()
        .queue_url(url)
        .max_number_of_messages(10)
        .wait_time_seconds(2)
        .message_attribute_names("All")
        .message_system_attribute_names(MessageSystemAttributeName::All)
        .send()
        .await
        .unwrap();
    let [message] = result.messages() else {
        panic!(
            "expected one {phase} message at {url}, received {} (count before polling {:?})",
            result.messages().len(),
            before.attributes()
        )
    };
    message.clone()
}

/// AWS behavioral/sns__sqs/
/// check_publish_batch_entry_reserved_attribute_name_prefix_rejects_the_whole_batch.
/// py AWS behavioural:
/// check_json_message_structure_still_carries_message_attributes_to_a_raw_queue.
/// py
/// and check_publish_batch_json_structure_entry_without_default_key_fails_alone_while_a_keyed_sibling_delivers_its_sqs_value.py.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn given_two_subscribed_queues_when_publish_batch_is_consumed_then_the_sdks_observe_acceptance_time_settings()
 {
    use aws_config::{BehaviorVersion, Region, SdkConfig};
    use aws_sdk_sqs::config::{Credentials, SharedCredentialsProvider};

    let provider = std::env::var("STORAGE_TEST_BACKEND").unwrap_or_else(|_| "sqlite".to_owned());
    let directory = tempfile::tempdir().unwrap();
    let fixture = storage::NativeTestBackend::new(&provider, &directory.path().join("messaging"));
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let mut config = config::RootConfig::default();
        config.queue.enabled = true;
        config.pubsub.enabled = true;
        config.pubsub.public_base_url = Some(format!("http://{address}/pubsub"));
        config.features.backends = fixture.backends.clone();
        config.features.runtime.enable_background_workers = false;
        let runtime = storage::startup::RuntimeConfig::from_file(&config).unwrap();
        let db = Arc::new(runtime.open().await.unwrap());
        let state = Arc::new(
            crate::service_setup::prepare_app_state(db.clone(), &config, &address).unwrap(),
        );
        state.publish_startup_readiness();
        let router = crate::server_router(state.clone(), false);
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let local = |path: &str| {
            let credentials = Credentials::new("test", "test", None, None, "test");
            SdkConfig::builder()
                .behavior_version(BehaviorVersion::latest())
                .credentials_provider(SharedCredentialsProvider::new(credentials))
                .region(Region::new("us-east-1"))
                .endpoint_url(format!("http://{address}/{path}"))
                .build()
        };
        let sqs = aws_sdk_sqs::Client::new(&local("queue"));
        let sns = aws_sdk_sns::Client::new(&local("pubsub"));
        let (raw_url, raw_arn) = queue(&sqs, "raw-sdk-events").await;
        let (envelope_url, envelope_arn) = queue(&sqs, "envelope-sdk-events").await;
        let (queue_dlq_url, queue_dlq_arn) = queue(&sqs, "source-sdk-dlq").await;
        let (subscription_dlq_url, subscription_dlq_arn) =
            queue(&sqs, "subscription-sdk-dlq").await;
        let (removed_url, removed_arn) = queue(&sqs, "removed-sdk-events").await;
        sqs.set_queue_attributes()
            .queue_url(&raw_url)
            .attributes(
                QueueAttributeName::RedrivePolicy,
                serde_json::json!({"deadLetterTargetArn":queue_dlq_arn,"maxReceiveCount":"1"})
                    .to_string(),
            )
            .send()
            .await
            .unwrap();
        let topic = sns
            .create_topic()
            .name("sdk-events")
            .send()
            .await
            .unwrap()
            .topic_arn()
            .unwrap()
            .to_owned();
        let raw_subscription = sns
            .subscribe()
            .topic_arn(&topic)
            .protocol("sqs")
            .endpoint(raw_arn)
            .attributes("RawMessageDelivery", "true")
            .send()
            .await
            .unwrap()
            .subscription_arn()
            .unwrap()
            .to_owned();
        sns.subscribe()
            .topic_arn(&topic)
            .protocol("sqs")
            .endpoint(envelope_arn)
            .attributes("FilterPolicy", r#"{"event":["created"]}"#)
            .send()
            .await
            .unwrap();
        sns.subscribe()
            .topic_arn(&topic)
            .protocol("sqs")
            .endpoint(removed_arn)
            .attributes(
                "RedrivePolicy",
                serde_json::json!({"deadLetterTargetArn":subscription_dlq_arn}).to_string(),
            )
            .send()
            .await
            .unwrap();
        let event = MessageAttributeValue::builder()
            .data_type("String.kind")
            .string_value("created")
            .build()
            .unwrap();
        let make_entry =
            |id: &str, body: &str| PublishBatchRequestEntry::builder().id(id).message(body);
        let invalid_attribute = sns
            .publish_batch()
            .topic_arn(&topic)
            .publish_batch_request_entries(
                make_entry("sibling", "must not arrive").build().unwrap(),
            )
            .publish_batch_request_entries(
                make_entry("reserved", "must not arrive either")
                    .message_attributes("AWS.ReservedTag", event.clone())
                    .build()
                    .unwrap(),
            )
            .send()
            .await
            .unwrap_err();
        {
            use aws_sdk_sns::error::ProvideErrorMetadata as _;
            let failure = invalid_attribute.as_service_error().unwrap();
            assert_eq!(failure.code(), Some("ParameterValueInvalid"));
            assert_eq!(
                failure.message(),
                Some(
                    "Message attribute names starting with 'AWS.' or 'Amazon.' are reserved for \
                     use by Amazon."
                )
            );
        }
        let receipt = sns
            .publish_batch()
            .topic_arn(&topic)
            .publish_batch_request_entries(
                make_entry("valid", "héllo")
                    .message_group_id("one-group")
                    .message_attributes("event", event)
                    .build()
                    .unwrap(),
            )
            .publish_batch_request_entries(make_entry("invalid", "").build().unwrap())
            .send()
            .await
            .unwrap();
        assert_eq!(receipt.successful().len(), 1);
        assert_eq!(receipt.failed().len(), 1);
        assert_eq!(receipt.successful()[0].id(), Some("valid"));
        assert_eq!(receipt.failed()[0].id(), "invalid");
        let sns_id = receipt.successful()[0].message_id().unwrap();
        sns.set_subscription_attributes()
            .subscription_arn(&raw_subscription)
            .attribute_name("RawMessageDelivery")
            .attribute_value("false")
            .send()
            .await
            .unwrap();
        sqs.delete_queue()
            .queue_url(removed_url)
            .send()
            .await
            .unwrap();
        // A freshly assembled manager sees the stored snapshot before it sends.
        let resumed = crate::service_setup::prepare_app_state(db, &config, &address).unwrap();
        assert_eq!(
            resumed
                .pubsub_manager
                .as_ref()
                .unwrap()
                .process_due_deliveries(10)
                .await
                .unwrap(),
            3,
            "each accepted subscription must be settled"
        );
        let raw = receive(&sqs, &raw_url, "plain raw").await;
        assert_eq!(raw.body(), Some("héllo"));
        assert_eq!(
            raw.message_attributes().unwrap()["event"].data_type(),
            "String.kind"
        );
        assert_eq!(
            raw.attributes().unwrap()[&MessageSystemAttributeName::MessageGroupId],
            "one-group"
        );
        let envelope = receive(&sqs, &envelope_url, "plain envelope").await;
        let received: serde_json::Value = serde_json::from_str(envelope.body().unwrap()).unwrap();
        assert_eq!(received["MessageId"], sns_id);
        assert_eq!(received["Message"], "héllo");
        assert_eq!(
            received["MessageAttributes"]["event"]["Type"],
            "String.kind"
        );
        assert_ne!(envelope.message_id().unwrap(), sns_id);
        sqs.delete_message()
            .queue_url(&envelope_url)
            .receipt_handle(envelope.receipt_handle().unwrap())
            .send()
            .await
            .unwrap();

        let failed_notification = receive(&sqs, &subscription_dlq_url, "failed subscription").await;
        let failed: serde_json::Value =
            serde_json::from_str(failed_notification.body().unwrap()).unwrap();
        assert_eq!(failed["MessageId"], sns_id);
        assert_eq!(failed["Message"], "héllo");

        // Receiving the raw message again at maxReceiveCount moves it to the
        // source queue's DLQ.
        assert_ne!(raw.message_id().unwrap(), sns_id);
        sqs.change_message_visibility()
            .queue_url(&raw_url)
            .receipt_handle(raw.receipt_handle().unwrap())
            .visibility_timeout(0)
            .send()
            .await
            .unwrap();
        assert!(
            sqs.receive_message()
                .queue_url(&raw_url)
                .send()
                .await
                .unwrap()
                .messages()
                .is_empty()
        );
        let exhausted = receive(&sqs, &queue_dlq_url, "source redrive").await;
        assert_eq!(exhausted.body(), raw.body());
        assert_eq!(exhausted.message_id(), raw.message_id());
        assert_eq!(
            exhausted.attributes().unwrap()[&MessageSystemAttributeName::SentTimestamp],
            raw.attributes().unwrap()[&MessageSystemAttributeName::SentTimestamp]
        );

        // The raw SQS transport carries attributes even for JSON structure.
        sns.set_subscription_attributes()
            .subscription_arn(raw_subscription)
            .attribute_name("RawMessageDelivery")
            .attribute_value("true")
            .send()
            .await
            .unwrap();
        let attrib = MessageAttributeValue::builder()
            .data_type("String")
            .string_value("created")
            .build()
            .unwrap();
        let selected = "queue body with 日本語 and a newline\n";
        let json = serde_json::json!({"default":"fallback","http":"http override","sqs":selected})
            .to_string();
        let receipt = sns
            .publish_batch()
            .topic_arn(&topic)
            .publish_batch_request_entries(
                make_entry("json", &json)
                    .message_structure("json")
                    .message_attributes("event", attrib)
                    .build()
                    .unwrap(),
            )
            .publish_batch_request_entries(
                make_entry("missing_default", r#"{"sqs":"never"}"#)
                    .message_structure("json")
                    .build()
                    .unwrap(),
            )
            .send()
            .await
            .unwrap();
        assert_eq!(receipt.successful().len(), 1);
        assert_eq!(receipt.failed().len(), 1);
        assert_eq!(receipt.failed()[0].id(), "missing_default");
        assert_eq!(
            receipt.failed()[0].message(),
            Some("Invalid parameter: Message Structure - No default entry in JSON message body")
        );
        assert_eq!(
            resumed
                .pubsub_manager
                .as_ref()
                .unwrap()
                .process_due_deliveries(10)
                .await
                .unwrap(),
            3,
            "each accepted subscription must be settled"
        );
        let raw = receive(&sqs, &raw_url, "JSON raw").await;
        assert_eq!(raw.body(), Some(selected));
        assert_eq!(
            raw.message_attributes().unwrap()["event"].string_value(),
            Some("created")
        );
        let envelope = receive(&sqs, &envelope_url, "JSON envelope").await;
        let parsed: serde_json::Value = serde_json::from_str(envelope.body().unwrap()).unwrap();
        assert_eq!(parsed["Message"], selected);
        assert!(parsed.get("MessageAttributes").is_none());
        let invalid = sns
            .publish()
            .topic_arn(&topic)
            .message_structure("json")
            .message(r#"{"default":{}}"#)
            .send()
            .await
            .expect_err("a structured message needs a scalar default");
        assert!(
            invalid
                .as_service_error()
                .is_some_and(|e| e.is_invalid_parameter_exception())
        );

        for (structure, body, expected) in [
            (
                "json",
                r#"{"default":"one fallback","http":"another","sqs":null}"#,
                "one fallback",
            ),
            (
                "string",
                r#"{"default":"literal JSON"}"#,
                r#"{"default":"literal JSON"}"#,
            ),
        ] {
            let sent = sns
                .publish()
                .topic_arn(&topic)
                .message_structure(structure)
                .message(body)
                .send()
                .await
                .unwrap();
            assert!(sent.message_id().is_some());
            // This publish has no attribute to match the envelope subscription.
            assert_eq!(
                resumed
                    .pubsub_manager
                    .as_ref()
                    .unwrap()
                    .process_due_deliveries(10)
                    .await
                    .unwrap(),
                2
            );
            let received = receive(&sqs, &raw_url, "single publish").await;
            assert_eq!(received.body(), Some(expected));
            sqs.delete_message()
                .queue_url(&raw_url)
                .receipt_handle(received.receipt_handle().unwrap())
                .send()
                .await
                .unwrap();
        }
        server.abort();
        let _ = server.await;
    }
}
