use std::time::Duration;

use super::support_tests::*;

#[test]
#[ignore = "requires explicit AWS credentials and disposable queue prefix"]
fn given_guarded_aws_and_local_when_queue_lifecycle_runs_then_shapes_match() {
    let config = AwsParityConfig::queues();
    let queue_name = config.name("create-get-list-delete");
    let aws_client = AwsCli::aws(&config);
    let local_server = LocalQueueServer::start();
    let local_client = AwsCli::local(&config.region, &local_server.base_url);
    let mut aws_cleanup = AwsCleanup::new(&aws_client);
    let mut local_cleanup = AwsCleanup::new(&local_client);

    let aws_create = aws_client
        .sqs(["create-queue", "--queue-name", queue_name.as_str()])
        .capture(&config.fixture_dir, "lifecycle-aws-create")
        .success();
    assert!(
        aws_create.stdout.contains("QueueUrl"),
        "aws create-queue output should include QueueUrl: {aws_create:?}"
    );
    let aws_queue_url = extract_json_string_field(&aws_create.stdout, "QueueUrl");
    aws_cleanup.track_queue_url(aws_queue_url, &queue_name);

    let local_create = local_client
        .sqs(["create-queue", "--queue-name", queue_name.as_str()])
        .capture(&config.fixture_dir, "lifecycle-local-create")
        .success();
    assert!(
        local_create.stdout.contains("QueueUrl"),
        "local create-queue output should include QueueUrl: {local_create:?}"
    );
    let local_queue_url = extract_json_string_field(&local_create.stdout, "QueueUrl");
    local_cleanup.track_queue_url(local_queue_url, &queue_name);

    let aws_get = aws_client
        .sqs(["get-queue-url", "--queue-name", queue_name.as_str()])
        .capture(&config.fixture_dir, "lifecycle-aws-get")
        .success();
    assert!(
        aws_get.stdout.contains("QueueUrl"),
        "aws get-queue-url output should include QueueUrl: {aws_get:?}"
    );

    let local_get = local_client
        .sqs(["get-queue-url", "--queue-name", queue_name.as_str()])
        .capture(&config.fixture_dir, "lifecycle-local-get")
        .success();
    assert!(
        local_get.stdout.contains("QueueUrl"),
        "local get-queue-url output should include QueueUrl: {local_get:?}"
    );

    // AWS can resolve a newly created queue before its listing catches up.
    // Only retry a successful remote listing that omitted this exact queue.
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        let listed = aws_client
            .sqs(["list-queues", "--queue-name-prefix", &config.prefix])
            .success();
        if listed.stdout.contains(&queue_name) {
            listed.capture(&config.fixture_dir, "lifecycle-aws-list");
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "missing created AWS queue in ListQueues"
        );
        std::thread::sleep(Duration::from_millis(250));
    }

    let local_list = local_client
        .sqs(["list-queues", "--queue-name-prefix", config.prefix.as_str()])
        .capture(&config.fixture_dir, "lifecycle-local-list")
        .success();
    assert!(
        local_list.stdout.contains(&queue_name),
        "local list-queues output should include created queue: {local_list:?}"
    );
}

#[tokio::test]
#[ignore = "requires explicit AWS credentials and disposable queue prefix"]
async fn given_guarded_aws_sdk_when_queue_connectivity_check_runs_then_disposable_resource_is_cleaned_up()
 {
    let config = AwsParityConfig::queues();
    let queue_name = config.name("sdk-connectivity");
    let cli = AwsCli::aws(&config);
    let mut cleanup = AwsCleanup::new(&cli);
    let client = aws_sdk_sqs::Client::new(&config.sdk().await);
    let created = client
        .create_queue()
        .queue_name(&queue_name)
        .send()
        .await
        .unwrap();
    let url = created.queue_url().unwrap();
    cleanup.track_queue_url(url.to_owned(), &queue_name);
    let sent = client
        .send_message()
        .queue_url(url)
        .message_body("sdk-connectivity-message")
        .send()
        .await
        .unwrap();
    let received = client
        .receive_message()
        .queue_url(url)
        .wait_time_seconds(10)
        .max_number_of_messages(1)
        .send()
        .await
        .unwrap();
    let [message] = received.messages() else {
        panic!("expected one SDK message")
    };
    assert!(sent.message_id().is_some());
    assert_eq!(message.message_id(), sent.message_id());
    assert_eq!(message.body(), Some("sdk-connectivity-message"));
}

#[test]
#[ignore = "requires explicit AWS credentials and disposable queue prefix"]
fn given_guarded_aws_and_local_when_message_attributes_are_sent_then_md5_matches() {
    let config = AwsParityConfig::queues();
    let queue_name = config.name("attribute-md5");
    let aws_client = AwsCli::aws(&config);
    let local_server = LocalQueueServer::start();
    let local_client = AwsCli::local(&config.region, &local_server.base_url);
    let mut aws_cleanup = AwsCleanup::new(&aws_client);
    let mut local_cleanup = AwsCleanup::new(&local_client);

    let aws_create = aws_client
        .sqs(["create-queue", "--queue-name", queue_name.as_str()])
        .capture(&config.fixture_dir, "md5-aws-create")
        .success();
    let aws_queue_url = extract_json_string_field(&aws_create.stdout, "QueueUrl");
    aws_cleanup.track_queue_url(aws_queue_url.clone(), &queue_name);

    let local_create = local_client
        .sqs(["create-queue", "--queue-name", queue_name.as_str()])
        .capture(&config.fixture_dir, "md5-local-create")
        .success();
    let local_queue_url = extract_json_string_field(&local_create.stdout, "QueueUrl");
    local_cleanup.track_queue_url(local_queue_url.clone(), &queue_name);

    let message_attributes = r#"{"kind":{"DataType":"String","StringValue":"blue"},"count":{"DataType":"Number.int","StringValue":"42"}}"#;
    let aws_send = aws_client
        .sqs([
            "send-message",
            "--queue-url",
            aws_queue_url.as_str(),
            "--message-body",
            "message-with-attributes",
            "--message-attributes",
            message_attributes,
        ])
        .capture(&config.fixture_dir, "md5-aws-send")
        .success();
    let local_send = local_client
        .sqs([
            "send-message",
            "--queue-url",
            local_queue_url.as_str(),
            "--message-body",
            "message-with-attributes",
            "--message-attributes",
            message_attributes,
        ])
        .capture(&config.fixture_dir, "md5-local-send")
        .success();

    assert_eq!(
        extract_json_string_field(&local_send.stdout, "MD5OfMessageAttributes"),
        extract_json_string_field(&aws_send.stdout, "MD5OfMessageAttributes")
    );
}

#[test]
#[ignore = "requires explicit AWS credentials and disposable queue prefix"]
fn given_guarded_aws_and_local_when_attributes_are_set_then_supported_values_match() {
    let config = AwsParityConfig::queues();
    let queue_name = config.name("attributes");
    let aws_client = AwsCli::aws(&config);
    let local_server = LocalQueueServer::start();
    let local_client = AwsCli::local(&config.region, &local_server.base_url);
    let mut aws_cleanup = AwsCleanup::new(&aws_client);
    let mut local_cleanup = AwsCleanup::new(&local_client);

    let aws_queue_url = create_tracked_queue(
        &aws_client,
        &mut aws_cleanup,
        &config.fixture_dir,
        "attributes-aws-create",
        &queue_name,
    );
    let local_queue_url = create_tracked_queue(
        &local_client,
        &mut local_cleanup,
        &config.fixture_dir,
        "attributes-local-create",
        &queue_name,
    );

    let attributes = "VisibilityTimeout=45,ReceiveMessageWaitTimeSeconds=0";
    aws_client
        .sqs([
            "set-queue-attributes",
            "--queue-url",
            aws_queue_url.as_str(),
            "--attributes",
            attributes,
        ])
        .capture(&config.fixture_dir, "attributes-aws-set")
        .success();
    local_client
        .sqs([
            "set-queue-attributes",
            "--queue-url",
            local_queue_url.as_str(),
            "--attributes",
            attributes,
        ])
        .capture(&config.fixture_dir, "attributes-local-set")
        .success();

    let aws_get = aws_client
        .sqs([
            "get-queue-attributes",
            "--queue-url",
            aws_queue_url.as_str(),
            "--attribute-names",
            "VisibilityTimeout",
            "ReceiveMessageWaitTimeSeconds",
        ])
        .capture(&config.fixture_dir, "attributes-aws-get")
        .success();
    let local_get = local_client
        .sqs([
            "get-queue-attributes",
            "--queue-url",
            local_queue_url.as_str(),
            "--attribute-names",
            "VisibilityTimeout",
            "ReceiveMessageWaitTimeSeconds",
        ])
        .capture(&config.fixture_dir, "attributes-local-get")
        .success();

    assert_eq!(
        extract_json_pointer_string(&local_get.stdout, "/Attributes/VisibilityTimeout"),
        extract_json_pointer_string(&aws_get.stdout, "/Attributes/VisibilityTimeout")
    );
    assert_eq!(
        extract_json_pointer_string(
            &local_get.stdout,
            "/Attributes/ReceiveMessageWaitTimeSeconds"
        ),
        extract_json_pointer_string(&aws_get.stdout, "/Attributes/ReceiveMessageWaitTimeSeconds")
    );
}

#[test]
#[ignore = "requires explicit AWS credentials and disposable queue prefix"]
fn given_guarded_aws_and_local_when_send_receive_delete_runs_then_message_shapes_match() {
    let config = AwsParityConfig::queues();
    let queue_name = config.name("send-receive-delete");
    let aws_client = AwsCli::aws(&config);
    let local_server = LocalQueueServer::start();
    let local_client = AwsCli::local(&config.region, &local_server.base_url);
    let mut aws_cleanup = AwsCleanup::new(&aws_client);
    let mut local_cleanup = AwsCleanup::new(&local_client);

    let aws_queue_url = create_tracked_queue(
        &aws_client,
        &mut aws_cleanup,
        &config.fixture_dir,
        "send-receive-delete-aws-create",
        &queue_name,
    );
    let local_queue_url = create_tracked_queue(
        &local_client,
        &mut local_cleanup,
        &config.fixture_dir,
        "send-receive-delete-local-create",
        &queue_name,
    );

    let body = "send-receive-delete-body";
    let aws_send = aws_client
        .sqs([
            "send-message",
            "--queue-url",
            aws_queue_url.as_str(),
            "--message-body",
            body,
        ])
        .capture(&config.fixture_dir, "send-receive-delete-aws-send")
        .success();
    let local_send = local_client
        .sqs([
            "send-message",
            "--queue-url",
            local_queue_url.as_str(),
            "--message-body",
            body,
        ])
        .capture(&config.fixture_dir, "send-receive-delete-local-send")
        .success();
    assert_eq!(
        extract_json_string_field(&local_send.stdout, "MD5OfMessageBody"),
        extract_json_string_field(&aws_send.stdout, "MD5OfMessageBody")
    );

    let aws_receive = aws_client
        .sqs([
            "receive-message",
            "--queue-url",
            aws_queue_url.as_str(),
            "--max-number-of-messages",
            "1",
            "--visibility-timeout",
            "30",
        ])
        .capture(&config.fixture_dir, "send-receive-delete-aws-receive")
        .success();
    let local_receive = local_client
        .sqs([
            "receive-message",
            "--queue-url",
            local_queue_url.as_str(),
            "--max-number-of-messages",
            "1",
            "--visibility-timeout",
            "30",
        ])
        .capture(&config.fixture_dir, "send-receive-delete-local-receive")
        .success();
    assert_eq!(
        extract_json_pointer_string(&local_receive.stdout, "/Messages/0/Body"),
        extract_json_pointer_string(&aws_receive.stdout, "/Messages/0/Body")
    );

    aws_client
        .sqs([
            "delete-message",
            "--queue-url",
            aws_queue_url.as_str(),
            "--receipt-handle",
            extract_json_pointer_string(&aws_receive.stdout, "/Messages/0/ReceiptHandle").as_str(),
        ])
        .capture(&config.fixture_dir, "send-receive-delete-aws-delete")
        .success();
    local_client
        .sqs([
            "delete-message",
            "--queue-url",
            local_queue_url.as_str(),
            "--receipt-handle",
            extract_json_pointer_string(&local_receive.stdout, "/Messages/0/ReceiptHandle")
                .as_str(),
        ])
        .capture(&config.fixture_dir, "send-receive-delete-local-delete")
        .success();
}

#[test]
#[ignore = "requires explicit AWS credentials and disposable queue prefix"]
fn given_guarded_aws_and_local_when_purge_runs_then_queues_are_empty() {
    let config = AwsParityConfig::queues();
    let queue_name = config.name("purge");
    let aws_client = AwsCli::aws(&config);
    let local_server = LocalQueueServer::start();
    let local_client = AwsCli::local(&config.region, &local_server.base_url);
    let mut aws_cleanup = AwsCleanup::new(&aws_client);
    let mut local_cleanup = AwsCleanup::new(&local_client);

    let aws_queue_url = create_tracked_queue(
        &aws_client,
        &mut aws_cleanup,
        &config.fixture_dir,
        "purge-aws-create",
        &queue_name,
    );
    let local_queue_url = create_tracked_queue(
        &local_client,
        &mut local_cleanup,
        &config.fixture_dir,
        "purge-local-create",
        &queue_name,
    );

    for (label, client, queue_url) in [
        ("purge-aws-send", &aws_client, aws_queue_url.as_str()),
        ("purge-local-send", &local_client, local_queue_url.as_str()),
    ] {
        client
            .sqs([
                "send-message",
                "--queue-url",
                queue_url,
                "--message-body",
                "purge-body",
            ])
            .capture(&config.fixture_dir, label)
            .success();
    }

    aws_client
        .sqs(["purge-queue", "--queue-url", aws_queue_url.as_str()])
        .capture(&config.fixture_dir, "purge-aws-purge")
        .success();
    local_client
        .sqs(["purge-queue", "--queue-url", local_queue_url.as_str()])
        .capture(&config.fixture_dir, "purge-local-purge")
        .success();

    let aws_receive = aws_client
        .sqs([
            "receive-message",
            "--queue-url",
            aws_queue_url.as_str(),
            "--max-number-of-messages",
            "1",
        ])
        .capture(&config.fixture_dir, "purge-aws-receive-empty")
        .success();
    let local_receive = local_client
        .sqs([
            "receive-message",
            "--queue-url",
            local_queue_url.as_str(),
            "--max-number-of-messages",
            "1",
        ])
        .capture(&config.fixture_dir, "purge-local-receive-empty")
        .success();
    assert_eq!(
        json_has_messages(&local_receive.stdout),
        json_has_messages(&aws_receive.stdout)
    );
}

#[test]
#[ignore = "requires explicit AWS credentials and disposable queue prefix"]
fn given_guarded_aws_and_local_when_batch_send_delete_runs_then_shapes_match() {
    let config = AwsParityConfig::queues();
    let queue_name = config.name("batch");
    let aws_client = AwsCli::aws(&config);
    let local_server = LocalQueueServer::start();
    let local_client = AwsCli::local(&config.region, &local_server.base_url);
    let mut aws_cleanup = AwsCleanup::new(&aws_client);
    let mut local_cleanup = AwsCleanup::new(&local_client);

    let aws_queue_url = create_tracked_queue(
        &aws_client,
        &mut aws_cleanup,
        &config.fixture_dir,
        "batch-aws-create",
        &queue_name,
    );
    let local_queue_url = create_tracked_queue(
        &local_client,
        &mut local_cleanup,
        &config.fixture_dir,
        "batch-local-create",
        &queue_name,
    );

    let entries =
        r#"[{"Id":"first","MessageBody":"batch-one"},{"Id":"second","MessageBody":"batch-two"}]"#;
    let aws_send = aws_client
        .sqs([
            "send-message-batch",
            "--queue-url",
            aws_queue_url.as_str(),
            "--entries",
            entries,
        ])
        .capture(&config.fixture_dir, "batch-aws-send")
        .success();
    let local_send = local_client
        .sqs([
            "send-message-batch",
            "--queue-url",
            local_queue_url.as_str(),
            "--entries",
            entries,
        ])
        .capture(&config.fixture_dir, "batch-local-send")
        .success();
    assert_eq!(
        json_array_len(&local_send.stdout, "Successful"),
        json_array_len(&aws_send.stdout, "Successful")
    );
    assert_eq!(
        json_array_len(&local_send.stdout, "Failed"),
        json_array_len(&aws_send.stdout, "Failed")
    );

    let aws_receive = aws_client
        .sqs([
            "receive-message",
            "--queue-url",
            aws_queue_url.as_str(),
            "--max-number-of-messages",
            "2",
            "--visibility-timeout",
            "30",
        ])
        .capture(&config.fixture_dir, "batch-aws-receive")
        .success();
    let local_receive = local_client
        .sqs([
            "receive-message",
            "--queue-url",
            local_queue_url.as_str(),
            "--max-number-of-messages",
            "2",
            "--visibility-timeout",
            "30",
        ])
        .capture(&config.fixture_dir, "batch-local-receive")
        .success();
    assert_eq!(
        json_array_len(&local_receive.stdout, "Messages"),
        json_array_len(&aws_receive.stdout, "Messages")
    );

    let aws_delete_entries = delete_batch_entries_json(&aws_receive.stdout);
    let local_delete_entries = delete_batch_entries_json(&local_receive.stdout);
    let aws_delete = aws_client
        .sqs([
            "delete-message-batch",
            "--queue-url",
            aws_queue_url.as_str(),
            "--entries",
            aws_delete_entries.as_str(),
        ])
        .capture(&config.fixture_dir, "batch-aws-delete")
        .success();
    let local_delete = local_client
        .sqs([
            "delete-message-batch",
            "--queue-url",
            local_queue_url.as_str(),
            "--entries",
            local_delete_entries.as_str(),
        ])
        .capture(&config.fixture_dir, "batch-local-delete")
        .success();
    assert_eq!(
        json_array_len(&local_delete.stdout, "Successful"),
        json_array_len(&aws_delete.stdout, "Successful")
    );
    assert_eq!(
        json_array_len(&local_delete.stdout, "Failed"),
        json_array_len(&aws_delete.stdout, "Failed")
    );
}

#[test]
#[ignore = "requires explicit AWS credentials and disposable queue prefix"]
fn given_guarded_aws_account_when_missing_queue_is_requested_then_error_shape_is_captured() {
    let config = AwsParityConfig::queues();
    let queue_name = config.name("missing-queue");
    let client = AwsCli::aws(&config);

    let output = client
        .sqs(["get-queue-url", "--queue-name", queue_name.as_str()])
        .capture(&config.fixture_dir, "missing-queue-aws-get")
        .failure();
    assert!(
        output
            .stderr
            .contains("AWS.SimpleQueueService.NonExistentQueue")
            || output.stderr.contains("NonExistentQueue"),
        "missing queue output should include SQS not-found code: {output:?}"
    );
}

#[test]
#[ignore = "requires explicit AWS credentials and disposable queue prefix"]
fn given_guarded_aws_and_local_when_validation_errors_are_triggered_then_error_text_matches() {
    let config = AwsParityConfig::queues();
    let queue_name = config.name("validation-errors");
    let aws_client = AwsCli::aws(&config);
    let local_server = LocalQueueServer::start();
    let local_client = AwsCli::local(&config.region, &local_server.base_url);
    let mut aws_cleanup = AwsCleanup::new(&aws_client);
    let mut local_cleanup = AwsCleanup::new(&local_client);

    let aws_invalid_name = aws_client
        .sqs(["create-queue", "--queue-name", "invalid.name"])
        .capture(&config.fixture_dir, "validation-errors-aws-invalid-name")
        .failure();
    let local_invalid_name = local_client
        .sqs(["create-queue", "--queue-name", "invalid.name"])
        .capture(&config.fixture_dir, "validation-errors-local-invalid-name")
        .failure();
    for output in [&aws_invalid_name, &local_invalid_name] {
        output.assert_stderr_contains("InvalidParameterValue");
        output.assert_stderr_contains(
            "Can only include alphanumeric characters, hyphens, or underscores. 1 to 80 in length",
        );
    }

    let aws_queue_url = create_tracked_queue(
        &aws_client,
        &mut aws_cleanup,
        &config.fixture_dir,
        "validation-errors-aws-create",
        &queue_name,
    );
    let local_queue_url = create_tracked_queue(
        &local_client,
        &mut local_cleanup,
        &config.fixture_dir,
        "validation-errors-local-create",
        &queue_name,
    );

    let duplicate_entries =
        r#"[{"Id":"dup","MessageBody":"one"},{"Id":"dup","MessageBody":"two"}]"#;
    let aws_duplicate = aws_client
        .sqs([
            "send-message-batch",
            "--queue-url",
            aws_queue_url.as_str(),
            "--entries",
            duplicate_entries,
        ])
        .capture(
            &config.fixture_dir,
            "validation-errors-aws-duplicate-batch-id",
        )
        .failure();
    let local_duplicate = local_client
        .sqs([
            "send-message-batch",
            "--queue-url",
            local_queue_url.as_str(),
            "--entries",
            duplicate_entries,
        ])
        .capture(
            &config.fixture_dir,
            "validation-errors-local-duplicate-batch-id",
        )
        .failure();
    for output in [&aws_duplicate, &local_duplicate] {
        output.assert_stderr_contains("BatchEntryIdsNotDistinct");
        output.assert_stderr_contains("Id dup repeated.");
    }

    let aws_invalid_receipt = aws_client
        .sqs([
            "delete-message",
            "--queue-url",
            aws_queue_url.as_str(),
            "--receipt-handle",
            "invalid",
        ])
        .capture(&config.fixture_dir, "validation-errors-aws-invalid-receipt")
        .failure();
    let local_invalid_receipt = local_client
        .sqs([
            "delete-message",
            "--queue-url",
            local_queue_url.as_str(),
            "--receipt-handle",
            "invalid",
        ])
        .capture(
            &config.fixture_dir,
            "validation-errors-local-invalid-receipt",
        )
        .failure();
    for output in [&aws_invalid_receipt, &local_invalid_receipt] {
        output.assert_stderr_contains("ReceiptHandleIsInvalid");
        output.assert_stderr_contains(
            "The input receipt handle \"invalid\" is not a valid receipt handle.",
        );
    }
}

fn json_has_messages(json: &str) -> bool {
    if json.trim().is_empty() {
        return false;
    }
    let value: serde_json::Value =
        serde_json::from_str(json).unwrap_or_else(|err| panic!("invalid aws cli json: {err}"));
    value
        .get("Messages")
        .and_then(serde_json::Value::as_array)
        .is_some_and(|messages| !messages.is_empty())
}

fn json_array_len(json: &str, field: &str) -> usize {
    let value: serde_json::Value =
        serde_json::from_str(json).unwrap_or_else(|err| panic!("invalid aws cli json: {err}"));
    value
        .get(field)
        .and_then(serde_json::Value::as_array)
        .map_or(0, Vec::len)
}

fn delete_batch_entries_json(receive_json: &str) -> String {
    let value: serde_json::Value = serde_json::from_str(receive_json)
        .unwrap_or_else(|err| panic!("invalid receive json: {err}"));
    let messages = value
        .get("Messages")
        .and_then(serde_json::Value::as_array)
        .unwrap_or_else(|| panic!("receive json missing Messages: {receive_json}"));
    let entries: Vec<_> = messages
        .iter()
        .enumerate()
        .map(|(index, message)| {
            serde_json::json!({
                "Id": format!("delete-{index}"),
                "ReceiptHandle": message
                    .get("ReceiptHandle")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or_else(|| panic!("receive message missing ReceiptHandle: {message}")),
            })
        })
        .collect();
    serde_json::to_string(&entries).expect("delete batch entries json")
}
