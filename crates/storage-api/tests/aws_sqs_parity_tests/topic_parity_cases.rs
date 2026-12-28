use super::support_tests::*;

#[test]
#[ignore = "requires explicit AWS credentials and disposable topic prefix"]
fn given_guarded_aws_when_topic_lifecycle_runs_then_raw_fixtures_are_captured() {
    let config = AwsParityConfig::topics();
    let client = AwsCli::aws(&config);
    let topic_name = config.name("topic-lifecycle");
    let mut cleanup = AwsCleanup::new(&client);

    let create = client
        .sns(["create-topic", "--name", topic_name.as_str()])
        .capture(&config.fixture_dir, "topic-lifecycle-aws-create")
        .success();
    let topic_arn = extract_json_string_field(&create.stdout, "TopicArn");
    cleanup.track_topic(&topic_arn, &topic_name);

    client
        .sns(["get-topic-attributes", "--topic-arn", topic_arn.as_str()])
        .capture(&config.fixture_dir, "topic-lifecycle-aws-get-attributes")
        .success();

    client
        .sns([
            "set-topic-attributes",
            "--topic-arn",
            topic_arn.as_str(),
            "--attribute-name",
            "DisplayName",
            "--attribute-value",
            "Orders",
        ])
        .capture(&config.fixture_dir, "topic-lifecycle-aws-set-attributes")
        .success();

    client
        .sns([
            "list-topics",
            "--query",
            &format!("Topics[?TopicArn=='{topic_arn}']"),
        ])
        .capture(&config.fixture_dir, "topic-lifecycle-aws-list")
        .success();

    client
        .sns(["delete-topic", "--topic-arn", topic_arn.as_str()])
        .capture(&config.fixture_dir, "topic-lifecycle-aws-delete")
        .success();
    cleanup.topic = None;
}

#[tokio::test]
#[ignore = "requires explicit AWS credentials and disposable topic prefix"]
async fn given_guarded_aws_sdk_when_topic_publish_connectivity_check_runs_then_disposable_resource_is_cleaned_up()
 {
    let config = AwsParityConfig::topics();
    let topic_name = config.name("sdk-connectivity");

    let cli = AwsCli::aws(&config);
    let mut cleanup = AwsCleanup::new(&cli);
    let client = aws_sdk_sns::Client::new(&config.sdk().await);
    let created = client
        .create_topic()
        .name(&topic_name)
        .send()
        .await
        .unwrap();
    let arn = created.topic_arn().unwrap();
    cleanup.track_topic(arn, &topic_name);
    let attributes = client
        .get_topic_attributes()
        .topic_arn(arn)
        .send()
        .await
        .unwrap();
    assert_eq!(attributes.attributes().unwrap()["TopicArn"], arn);
    let publish = client
        .publish()
        .topic_arn(arn)
        .message("sdk-connectivity-message")
        .send()
        .await
        .unwrap();
    assert!(publish.message_id().is_some());
}

#[test]
#[ignore = "requires both live messaging guards and disposable prefixes"]
fn given_raw_and_wrapped_subscriptions_when_published_then_local_and_aws_deliver_the_same_fields() {
    let topics = AwsParityConfig::topics();
    let queues = AwsParityConfig::queues();
    let server = LocalQueueServer::start();
    for client in [
        AwsCli::local(&topics.region, &server.base_url),
        AwsCli::aws(&topics),
    ] {
        let mut cleanup = AwsCleanup::new(&client);
        let name = topics.name("notifications");
        let created = client.sns(["create-topic", "--name", &name]).success();
        let topic = extract_json_string_field(&created.stdout, "TopicArn");
        cleanup.track_topic(&topic, &name);
        let mut subscriptions = Vec::new();
        for (suffix, raw) in [("raw", true), ("wrapped", false)] {
            let queue = queues.name(suffix);
            let created = client
                .sqs(["create-queue", "--queue-name", &queue])
                .success();
            let url = extract_json_string_field(&created.stdout, "QueueUrl");
            cleanup.track_queue_url(url.clone(), &queue);
            let attrs = client
                .sqs([
                    "get-queue-attributes",
                    "--queue-url",
                    &url,
                    "--attribute-names",
                    "QueueArn",
                ])
                .success();
            let arn = extract_json_pointer_string(&attrs.stdout, "/Attributes/QueueArn");
            let policy = serde_json::json!({
                "Version":"2012-10-17", "Statement":[{
                    "Effect":"Allow","Principal":{"Service":"sns.amazonaws.com"},
                    "Action":"sqs:SendMessage","Resource":arn,
                    "Condition":{"ArnEquals":{"aws:SourceArn":topic}}
                }]
            });
            let attrs = serde_json::json!({"Policy":policy.to_string()}).to_string();
            client
                .sqs([
                    "set-queue-attributes",
                    "--queue-url",
                    &url,
                    "--attributes",
                    &attrs,
                ])
                .success();
            let response = client
                .sns([
                    "subscribe",
                    "--topic-arn",
                    &topic,
                    "--protocol",
                    "sqs",
                    "--notification-endpoint",
                    &arn,
                    "--attributes",
                    &format!("RawMessageDelivery={raw}"),
                ])
                .success();
            let subscription = extract_json_string_field(&response.stdout, "SubscriptionArn");
            assert!(subscription.starts_with(&format!("{topic}:")));
            subscriptions.push((url, raw, subscription));
        }
        let body = "Order №42";
        let published = client
            .sns([
                "publish",
                "--topic-arn",
                &topic,
                "--subject",
                "Order",
                "--message",
                body,
                "--message-attributes",
                r#"{"event":{"DataType":"String","StringValue":"created"}}"#,
            ])
            .success();
        let id = extract_json_string_field(&published.stdout, "MessageId");
        for (url, raw, subscription) in subscriptions {
            let response = client
                .sqs([
                    "receive-message",
                    "--queue-url",
                    &url,
                    "--wait-time-seconds",
                    "20",
                    "--message-attribute-names",
                    "All",
                ])
                .success();
            let messages: serde_json::Value =
                serde_json::from_str(&response.stdout).expect("expected an SNS delivery");
            let message = &messages["Messages"][0];
            let delivered = message["Body"].as_str().expect("missing notification body");
            assert_ne!(message["MessageId"], id);
            if raw {
                assert_eq!(delivered, body);
                assert_eq!(
                    message["MessageAttributes"]["event"],
                    serde_json::json!({"DataType":"String","StringValue":"created"})
                );
            } else {
                let envelope: serde_json::Value = serde_json::from_str(delivered).unwrap();
                assert_eq!(envelope["Type"], "Notification");
                assert_eq!(envelope["TopicArn"], topic);
                assert_eq!(envelope["MessageId"], id);
                assert_eq!(envelope["Subject"], "Order");
                assert_eq!(envelope["Message"], body);
                assert_eq!(
                    envelope["MessageAttributes"]["event"],
                    serde_json::json!({"Type":"String","Value":"created"})
                );
            }
            client
                .sns(["unsubscribe", "--subscription-arn", &subscription])
                .success();
        }
    }
}
