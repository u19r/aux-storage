//! W14 SQS API compatibility on the provider that `STORAGE_TEST_BACKEND`
//! selects. Each request goes through the JSON wire decode,
//! `QueueManager::dispatch`, and the JSON encode, as `storage-api` runs it.

use queue::{QueueEndpoint, QueueManager};
use serde_json::{Value, json};

use super::{
    queue_wire_test_support::{BASE_URL, create_named as create, manager, ok, sqs, unique},
    test_support::TestStore,
    transaction_test_support::probed_store,
};

/// A public receive with an immediately expired lease can exercise repeated
/// delivery and redrive without advancing the test clock.
async fn receive_with_zero_visibility(manager: &QueueManager, url: &str) -> Value {
    ok(
        manager,
        "ReceiveMessage",
        json!({"QueueUrl": url, "VisibilityTimeout": 0}),
    )
    .await
}

fn assert_missing_queue((status, body): &(u16, Value)) {
    assert_eq!(*status, 400, "{body}");
    assert_eq!(
        body["__type"], "com.amazonaws.sqs#QueueDoesNotExist",
        "{body}"
    );
    assert!(body.get("Successful").is_none() && body.get("Failed").is_none());
}

/// W14-L2 and probe 7: no names select nothing; an unknown name is
/// `InvalidAttributeName`.
#[tokio::test]
async fn given_queue_with_messages_when_attributes_are_selected_then_only_named_ones_return() {
    let store = TestStore::new().await;
    let manager = manager(&store);
    let url = create(&manager, &unique("orders"), json!({})).await;
    for body in ["one", "two", "three"] {
        let sent = json!({"QueueUrl": url, "MessageBody": body});
        ok(&manager, "SendMessage", sent).await;
    }

    let (status, none) = sqs(&manager, "GetQueueAttributes", json!({"QueueUrl": url})).await;
    assert_eq!((status, &none), (200, &json!({})));
    let empty = json!({"QueueUrl": url, "AttributeNames": []});
    assert_eq!(ok(&manager, "GetQueueAttributes", empty).await, none);
    // The fixture clock can differ from the send time, so count every state.
    let count = json!({"QueueUrl": url, "AttributeNames": [
        "ApproximateNumberOfMessages",
        "ApproximateNumberOfMessagesDelayed",
        "ApproximateNumberOfMessagesNotVisible"]});
    let counted = ok(&manager, "GetQueueAttributes", count).await;
    let total = counted["Attributes"]
        .as_object()
        .unwrap()
        .values()
        .map(|value| value.as_str().unwrap().parse::<u64>().unwrap())
        .sum::<u64>();
    assert_eq!(
        (counted["Attributes"].as_object().unwrap().len(), total),
        (3, 3)
    );
    let bogus = json!({"QueueUrl": url, "AttributeNames": ["Bogus"]});
    let (status, error) = sqs(&manager, "GetQueueAttributes", bogus).await;
    assert_eq!(status, 400);
    assert_eq!(error["__type"], "com.amazonaws.sqs#InvalidAttributeName");
    assert_eq!(error["message"], "Unknown Attribute Bogus.");
    store.finish().await;
}

/// W14-L3 and W14-L4: a paged listing continues with its token; a token that
/// does not decode is rejected.
#[tokio::test]
async fn given_three_queues_when_listed_two_at_a_time_then_token_continues_the_listing() {
    let store = TestStore::new().await;
    let manager = manager(&store);
    let prefix = unique("p");
    let mut urls = Vec::new();
    for suffix in ["-a", "-b", "-c"] {
        urls.push(create(&manager, &format!("{prefix}{suffix}"), json!({})).await);
    }

    let first = json!({"QueueNamePrefix": prefix, "MaxResults": 2});
    let (status, page) = sqs(&manager, "ListQueues", first).await;
    assert_eq!(status, 200, "{page}");
    assert_eq!(page["QueueUrls"], json!(urls[..2]));
    let token = page["NextToken"].as_str().expect("NextToken").to_owned();
    let second = json!({"QueueNamePrefix": prefix, "MaxResults": 2, "NextToken": token});
    let page = ok(&manager, "ListQueues", second).await;
    assert_eq!(page["QueueUrls"], json!(urls[2..]));
    assert!(page.get("NextToken").is_none(), "{page}");
    let unbounded = json!({"QueueNamePrefix": prefix});
    let page = ok(&manager, "ListQueues", unbounded).await;
    assert_eq!(page["QueueUrls"], json!(urls));
    assert!(page.get("NextToken").is_none(), "{page}");

    for (body, message) in [
        (
            json!({"NextToken": "garbage"}),
            "Invalid or expired next token.",
        ),
        (
            json!({"QueueNamePrefix": "other", "NextToken": token}),
            "Invalid or expired next token.",
        ),
        (
            json!({"MaxResults": 1001}),
            "Value for parameter MaxResults is invalid. Reason: MaxResults must be an integer \
             between 1 and 1000.",
        ),
    ] {
        let (status, error) = sqs(&manager, "ListQueues", body).await;
        assert_eq!(status, 400, "{error}");
        assert_eq!(error["message"], message);
    }
    store.finish().await;
}

/// Native calls: an attribute read with no names is one catalog read, as a
/// read of a stored attribute; a count read adds the count scan. A paged
/// listing is one native read when the page fits the byte bound.
#[tokio::test]
async fn given_attribute_and_list_requests_when_measured_then_native_calls_stay_bounded() {
    let (store, probe) = probed_store().await;
    let manager = manager(&store);
    let url = create(&manager, &unique("measure"), json!({})).await;

    let mut calls = Vec::new();
    for body in [
        json!({"QueueUrl": url}),
        json!({"QueueUrl": url, "AttributeNames": ["VisibilityTimeout"]}),
        json!({"QueueUrl": url, "AttributeNames": ["All"]}),
    ] {
        probe.reset();
        ok(&manager, "GetQueueAttributes", body).await;
        calls.push(probe.calls());
    }
    probe.reset();
    ok(&manager, "ListQueues", json!({"MaxResults": 5})).await;
    let list_calls = probe.calls();
    eprintln!("native calls: attributes none/named/All = {calls:?}, ListQueues = {list_calls}");
    assert_eq!(calls[0], calls[1]);
    assert!(calls[0] < calls[2], "{calls:?}");
    store.finish().await;
}

/// W14-A1 (without tags) and probes 7 and 12: stored attributes read back
/// unchanged, with the computed timestamps and the `SqsManagedSseEnabled`
/// default.
#[tokio::test]
async fn given_terraform_attributes_when_queue_is_created_then_they_read_back_unchanged() {
    let store = TestStore::new().await;
    let manager = manager(&store);
    let policy = r#"{"Version":"2012-10-17"}"#;
    let url = create(
        &manager,
        &unique("tf"),
        json!({"Attributes": {
            "SqsManagedSseEnabled": "false",
            "Policy": policy,
            "KmsMasterKeyId": "alias/x",
            "KmsDataKeyReusePeriodSeconds": "300"}}),
    )
    .await;
    let plain = create(&manager, &unique("plain"), json!({})).await;

    let all = json!({"QueueUrl": url, "AttributeNames": ["All"]});
    let (status, read) = sqs(&manager, "GetQueueAttributes", all).await;
    assert_eq!(status, 200, "{read}");
    let attributes = &read["Attributes"];
    assert_eq!(attributes["SqsManagedSseEnabled"], "false");
    assert_eq!(attributes["Policy"], policy);
    assert_eq!(attributes["KmsMasterKeyId"], "alias/x");
    assert_eq!(attributes["KmsDataKeyReusePeriodSeconds"], "300");
    let created = attributes["CreatedTimestamp"].as_str().unwrap();
    assert_eq!(created.len(), 10, "{created}");
    assert_eq!(attributes["LastModifiedTimestamp"], created);
    let sse = json!({"QueueUrl": plain, "AttributeNames": ["SqsManagedSseEnabled"]});
    let plain_read = ok(&manager, "GetQueueAttributes", sse).await;
    assert_eq!(plain_read["Attributes"]["SqsManagedSseEnabled"], "true");

    let removal = json!({"QueueUrl": url, "Attributes": {"Policy": ""}});
    ok(&manager, "SetQueueAttributes", removal).await;
    let policy_read = json!({"QueueUrl": url, "AttributeNames": ["Policy"]});
    let read = ok(&manager, "GetQueueAttributes", policy_read).await;
    assert_eq!(read, json!({}));
    store.finish().await;
}

/// W14-A3 (rows without tags or the trace header): accepted, ignored, and
/// rejected parameters.
#[tokio::test]
async fn given_parameters_that_aws_accepts_or_rejects_when_sent_then_aux_answers_the_same() {
    let store = TestStore::new().await;
    let manager = manager(&store);
    let name = unique("orders");
    let url = create(&manager, &name, json!({})).await;

    let receive = json!({"QueueUrl": url, "ReceiveRequestAttemptId": "r1"});
    ok(&manager, "ReceiveMessage", receive).await;
    let group = json!({"QueueUrl": url, "MessageBody": "x", "MessageGroupId": "g1"});
    ok(&manager, "SendMessage", group).await;
    let dedup = json!({"QueueUrl": url, "MessageBody": "x", "MessageDeduplicationId": "d"});
    let (status, error) = sqs(&manager, "SendMessage", dedup).await;
    assert_eq!(status, 400);
    assert_eq!(
        error["message"],
        "Value d for parameter MessageDeduplicationId is invalid. Reason: The request include \
         parameter that is not valid for this queue type."
    );
    for (attribute, expected) in [
        ("Bogus", "Unknown Attribute Bogus."),
        ("QueueArn", "Unknown Attribute QueueArn."),
    ] {
        let set = json!({"QueueUrl": url, "Attributes": {attribute: "1"}});
        let (status, error) = sqs(&manager, "SetQueueAttributes", set).await;
        assert_eq!(status, 400, "{error}");
        assert_eq!(error["__type"], "com.amazonaws.sqs#InvalidAttributeName");
        assert_eq!(error["message"], expected);
    }
    for (attribute, value) in [("FifoQueue", "true")] {
        let set = json!({"QueueUrl": url, "Attributes": {attribute: value}});
        let (status, error) = sqs(&manager, "SetQueueAttributes", set).await;
        assert_eq!(status, 400, "{error}");
        assert_eq!(
            error["__type"],
            "com.amazon.coral.service#InvalidParameterValueException"
        );
    }
    let owner = json!({"QueueName": name, "QueueOwnerAWSAccountId": "111111111111"});
    assert_missing_queue(&sqs(&manager, "GetQueueUrl", owner).await);
    let own = json!({"QueueName": name, "QueueOwnerAWSAccountId": "000000000000"});
    ok(&manager, "GetQueueUrl", own).await;
    store.finish().await;
}

/// W14-A4 (without tags; the Terraform sequence is from memory of the
/// provider, not verified): apply, read back, destroy, and poll the URL.
#[tokio::test]
async fn given_terraform_sequence_when_applied_and_destroyed_then_every_value_reads_back() {
    let store = TestStore::new().await;
    let manager = manager(&store);
    let name = unique("tf2");
    let sent = json!({
        "DelaySeconds": "0",
        "MaximumMessageSize": "262144",
        "MessageRetentionPeriod": "345600",
        "ReceiveMessageWaitTimeSeconds": "0",
        "VisibilityTimeout": "30",
        "KmsDataKeyReusePeriodSeconds": "300"});
    let url = create(&manager, &name, json!({"Attributes": sent})).await;

    let all = json!({"QueueUrl": url, "AttributeNames": ["All"]});
    let read = ok(&manager, "GetQueueAttributes", all).await;
    for (attribute, value) in sent.as_object().unwrap() {
        assert_eq!(&read["Attributes"][attribute], value, "{attribute}");
    }
    ok(&manager, "DeleteQueue", json!({"QueueUrl": url})).await;
    assert_missing_queue(&sqs(&manager, "GetQueueUrl", json!({"QueueName": name})).await);
    store.finish().await;
}

/// W14 item 08, probes 2 and 3 (C11): a handle whose visibility timeout
/// ended, and whose message was not received again, still changes the
/// visibility and still deletes the message.
#[tokio::test]
async fn given_expired_handle_not_received_again_when_used_then_visibility_and_delete_apply() {
    let store = TestStore::new().await;
    let manager = manager(&store);
    let url = create(&manager, &unique("expired"), json!({})).await;
    let sent = json!({"QueueUrl": url, "MessageBody": "x"});
    ok(&manager, "SendMessage", sent).await;
    let receive = json!({"QueueUrl": url, "VisibilityTimeout": 0});
    let received = ok(&manager, "ReceiveMessage", receive.clone()).await;
    let handle = received["Messages"][0]["ReceiptHandle"]
        .as_str()
        .unwrap()
        .to_owned();

    let hide = json!({"QueueUrl": url, "ReceiptHandle": handle, "VisibilityTimeout": 5});
    let (status, body) = sqs(&manager, "ChangeMessageVisibility", hide).await;
    assert_eq!(status, 200, "{body}");
    let hidden = ok(&manager, "ReceiveMessage", receive).await;
    assert!(
        hidden
            .get("Messages")
            .is_none_or(|messages| messages == &json!([])),
        "{hidden}"
    );
    let delete = json!({"QueueUrl": url, "ReceiptHandle": handle});
    ok(&manager, "DeleteMessage", delete).await;
    let counts = json!({"QueueUrl": url, "AttributeNames": ["All"]});
    let read = ok(&manager, "GetQueueAttributes", counts).await;
    for name in [
        "ApproximateNumberOfMessages",
        "ApproximateNumberOfMessagesNotVisible",
        "ApproximateNumberOfMessagesDelayed",
    ] {
        assert_eq!(read["Attributes"][name], "0", "{name}");
    }
    store.finish().await;
}

fn trace(value: &str) -> Value {
    json!({"AWSTraceHeader": {"DataType": "String", "StringValue": value}})
}

/// W14-A2 and probe 12: the trace header is stored, answered with its MD5,
/// and returned by a receive that names it (both name lists together).
#[tokio::test]
async fn given_trace_header_when_sent_then_receive_returns_it() {
    let store = TestStore::new().await;
    let manager = manager(&store);
    let url = create(&manager, &unique("orders"), json!({})).await;

    let sent = json!({"QueueUrl": url, "MessageBody": "x",
        "MessageSystemAttributes": trace("Root=1-abc")});
    let (status, response) = sqs(&manager, "SendMessage", sent).await;
    assert_eq!(status, 200, "{response}");
    assert_eq!(
        response["MD5OfMessageSystemAttributes"],
        queue_provider::md5_of_trace_header("Root=1-abc")
    );
    let batch = json!({"QueueUrl": url, "Entries": [{"Id": "a", "MessageBody": "y",
        "MessageSystemAttributes": trace("Root=1-def")}]});
    let batch = ok(&manager, "SendMessageBatch", batch).await;
    assert!(
        batch["Successful"][0]["MD5OfMessageSystemAttributes"].is_string(),
        "{batch}"
    );

    let receive = json!({"QueueUrl": url, "MaxNumberOfMessages": 10,
        "AttributeNames": ["SentTimestamp"],
        "MessageSystemAttributeNames": ["AWSTraceHeader"]});
    let (status, received) = sqs(&manager, "ReceiveMessage", receive).await;
    assert_eq!(status, 200, "{received}");
    let mut headers = received["Messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|message| {
            assert!(message["Attributes"]["SentTimestamp"].is_string());
            message["Attributes"]["AWSTraceHeader"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect::<Vec<_>>();
    headers.sort();
    assert_eq!(headers, ["Root=1-abc", "Root=1-def"]);

    let foo = json!({"QueueUrl": url, "MessageBody": "x",
        "MessageSystemAttributes": {"Foo": {"DataType": "String", "StringValue": "x"}}});
    let (status, error) = sqs(&manager, "SendMessage", foo).await;
    assert_eq!(status, 400);
    assert_eq!(
        error["message"],
        "Message system attribute name 'Foo' is invalid."
    );
    store.finish().await;
}

/// W14-T1, W14-T2, and the tag parts of W14-A1, A3, and A4.
#[tokio::test]
async fn given_queue_tags_when_tagged_untagged_and_recreated_then_the_merged_set_is_kept() {
    let store = TestStore::new().await;
    let manager = manager(&store);
    let name = unique("orders");
    let url = create(&manager, &name, json!({"tags": {"a": "1"}})).await;
    let list = || json!({"QueueUrl": url});

    let tag = json!({"QueueUrl": url, "Tags": {"b": "2"}});
    ok(&manager, "TagQueue", tag).await;
    let untag = json!({"QueueUrl": url, "TagKeys": ["a", "unknown"]});
    ok(&manager, "UntagQueue", untag).await;
    let tags = ok(&manager, "ListQueueTags", list()).await;
    assert_eq!(tags, json!({"Tags": {"b": "2"}}));

    // CreateQueue of the existing queue with the same tags keeps them; other
    // tags are a name clash.
    let again = json!({"QueueName": name, "tags": {"b": "2"}});
    ok(&manager, "CreateQueue", again).await;
    let different = json!({"QueueName": name, "tags": {"c": "3"}});
    assert_eq!(sqs(&manager, "CreateQueue", different).await.0, 400);
    assert_eq!(ok(&manager, "ListQueueTags", list()).await, tags);

    let many = (0..49)
        .map(|index| (format!("k{index}"), json!("v")))
        .collect::<serde_json::Map<_, _>>();
    let fill = json!({"QueueUrl": url, "Tags": many});
    ok(&manager, "TagQueue", fill).await;
    let over = json!({"QueueUrl": url, "Tags": {"new": "x"}});
    let (status, error) = sqs(&manager, "TagQueue", over).await;
    assert_eq!(status, 400, "{error}");
    assert_eq!(
        error["__type"],
        "com.amazon.coral.service#InvalidParameterValueException"
    );
    let kept = ok(&manager, "ListQueueTags", list()).await;
    assert_eq!(kept["Tags"].as_object().unwrap().len(), 50);

    let capital = unique("capital");
    let capital_url = create(&manager, &capital, json!({"Tags": {"env": "dev"}})).await;
    let none = ok(&manager, "ListQueueTags", json!({"QueueUrl": capital_url})).await;
    assert_eq!(none, json!({}));
    let ghost = json!({"QueueUrl": format!("{BASE_URL}/000000000000/{}", unique("ghost"))});
    assert_missing_queue(&sqs(&manager, "ListQueueTags", ghost.clone()).await);
    let ghost_tag = json!({"QueueUrl": ghost["QueueUrl"], "Tags": {"a": "1"}});
    assert_missing_queue(&sqs(&manager, "TagQueue", ghost_tag).await);
    store.finish().await;
}

/// Native calls: tags and a trace header add no native call.
#[tokio::test]
async fn given_tags_or_trace_header_when_measured_then_native_calls_do_not_grow() {
    let (store, probe) = probed_store().await;
    let manager = manager(&store);
    let mut calls = Vec::new();
    for extra in [json!({}), json!({"tags": {"env": "dev"}})] {
        probe.reset();
        create(&manager, &unique("measure"), extra).await;
        calls.push(probe.calls());
    }
    let url = create(&manager, &unique("send"), json!({})).await;
    // Unmeasured warm-up: both measured sends then run with a catalog hint.
    let warm = json!({"QueueUrl": url, "MessageBody": "warm"});
    ok(&manager, "SendMessage", warm).await;
    for extra in [
        json!({}),
        json!({"MessageSystemAttributes": trace("Root=1-abc")}),
    ] {
        let mut body = json!({"QueueUrl": url, "MessageBody": "x"});
        body.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        probe.reset();
        ok(&manager, "SendMessage", body).await;
        calls.push(probe.calls());
    }
    eprintln!("native calls: create plain/tags, send plain/trace = {calls:?}");
    assert_eq!((calls[0], calls[2]), (calls[1], calls[3]));
    store.finish().await;
}

/// Review finding 2: nodes with different base URLs share one store. A queue
/// created through node A is found through node B from A's URL, from B's URL,
/// and from a bare name; a changed base URL finds it too.
#[tokio::test]
async fn given_queue_created_on_one_node_when_another_base_url_uses_it_then_it_is_found() {
    let store = TestStore::new().await;
    let node_a = manager(&store);
    let node_b = QueueManager::new(store.queue_operations.clone()).with_endpoint(QueueEndpoint {
        public_base_url: "http://10.0.0.6:3001/queue/".to_owned(),
    });
    let name = unique("shared");
    let url_a = create(&node_a, &name, json!({})).await;
    assert_eq!(url_a, format!("{BASE_URL}/000000000000/{name}"));

    let (status, found) = sqs(&node_b, "GetQueueUrl", json!({"QueueName": name})).await;
    let url_b = format!("http://10.0.0.6:3001/queue/000000000000/{name}");
    assert_eq!(
        (status, found["QueueUrl"].as_str()),
        (200, Some(url_b.as_str()))
    );
    let (status, listed) = sqs(&node_b, "ListQueues", json!({"QueueNamePrefix": name})).await;
    assert_eq!((status, &listed["QueueUrls"]), (200, &json!([url_b])));

    for (index, address) in [url_a.clone(), format!("{url_a}/"), name.clone()]
        .into_iter()
        .enumerate()
    {
        let body = format!("m{index}");
        let sent = json!({"QueueUrl": address, "MessageBody": body});
        ok(&node_b, "SendMessage", sent).await;
        let receive = json!({"QueueUrl": address, "WaitTimeSeconds": 1});
        let (status, received) = sqs(&node_b, "ReceiveMessage", receive).await;
        assert_eq!(status, 200, "{received}");
        assert_eq!(received["Messages"][0]["Body"], body.as_str());
        let handle = received["Messages"][0]["ReceiptHandle"].clone();
        let delete = json!({"QueueUrl": address, "ReceiptHandle": handle});
        ok(&node_b, "DeleteMessage", delete).await;
    }
    let foreign = format!("http://10.0.0.6:3001/queue/999999999999/{name}");
    assert_missing_queue(&sqs(&node_b, "GetQueueAttributes", json!({"QueueUrl": foreign})).await);

    // A changed base URL: the same store, a new endpoint, the old URL.
    let moved = QueueManager::new(store.queue_operations.clone()).with_endpoint(QueueEndpoint {
        public_base_url: "https://sqs.aux.example".to_owned(),
    });
    let attributes = json!({"QueueUrl": url_a, "AttributeNames": ["QueueArn"]});
    ok(&moved, "GetQueueAttributes", attributes).await;
    ok(&moved, "DeleteQueue", json!({"QueueUrl": url_b})).await;
    assert_missing_queue(&sqs(&node_a, "GetQueueAttributes", json!({"QueueUrl": url_a})).await);
    store.finish().await;
}

/// Review L8: `CreateQueue` of an existing queue compares effective
/// attributes, so a default value equals an omitted one; another value is
/// `QueueAlreadyExists`.
#[tokio::test]
async fn given_existing_queue_when_created_with_default_values_then_it_is_the_same_queue() {
    let store = TestStore::new().await;
    let manager = manager(&store);
    let name = unique("defaults");
    let url = create(&manager, &name, json!({})).await;
    let defaults = json!({"Attributes": {"VisibilityTimeout": "30", "DelaySeconds": "0"}});
    assert_eq!(create(&manager, &name, defaults).await, url);
    let other = json!({"QueueName": name, "Attributes": {"VisibilityTimeout": "31"}});
    let (status, body) = sqs(&manager, "CreateQueue", other).await;
    assert_eq!(status, 400, "{body}");
    assert_eq!(
        body["__type"], "com.amazonaws.sqs#QueueNameExists",
        "{body}"
    );
    store.finish().await;
}

#[tokio::test]
async fn given_destination_allow_policy_when_sources_attach_then_only_permitted_new_assignments_are_stored()
 {
    let store = TestStore::new().await;
    let manager = manager(&store);
    let target = create(&manager, &unique("allow_target"), json!({})).await;
    let absent = ok(
        &manager,
        "GetQueueAttributes",
        json!({"QueueUrl": target, "AttributeNames": ["RedriveAllowPolicy"]}),
    )
    .await;
    assert_eq!(absent, json!({}));
    let attrs = ok(
        &manager,
        "GetQueueAttributes",
        json!({"QueueUrl": target, "AttributeNames": ["QueueArn"]}),
    )
    .await;
    let target_arn = attrs["Attributes"]["QueueArn"].as_str().unwrap();
    let source_name = unique("allowed_source");
    let source_arn =
        queue_provider::QueueArn::of(&storage_types::MessagingIdentity::default(), &source_name)
            .to_string();
    let allow =
        json!({"redrivePermission": "byQueue", "sourceQueueArns": [source_arn]}).to_string();
    ok(
        &manager,
        "SetQueueAttributes",
        json!({"QueueUrl": target, "Attributes": {"RedriveAllowPolicy": allow}}),
    )
    .await;
    let policy = json!({"deadLetterTargetArn": target_arn, "maxReceiveCount": 3}).to_string();
    let source = create(
        &manager,
        &source_name,
        json!({"Attributes": {"RedrivePolicy": policy}}),
    )
    .await;
    let denied_name = unique("denied_source");
    let (status, denied) = sqs(
        &manager,
        "CreateQueue",
        json!({"QueueName": denied_name, "Attributes": {"RedrivePolicy": policy}}),
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(
        denied["__type"],
        "com.amazon.coral.service#InvalidParameterValueException"
    );
    assert!(
        denied["message"]
            .as_str()
            .unwrap()
            .contains("dead-letter queue's RedriveAllowPolicy")
    );
    assert_missing_queue(&sqs(&manager, "GetQueueUrl", json!({"QueueName": denied_name})).await);
    let other = create(
        &manager,
        &unique("existing_denied"),
        json!({"Attributes": {"DelaySeconds": "1"}}),
    )
    .await;
    assert_eq!(
        sqs(
            &manager,
            "SetQueueAttributes",
            json!({"QueueUrl": other, "Attributes": {"RedrivePolicy": policy, "DelaySeconds": "9"}})
        )
        .await
        .0,
        400
    );
    let unchanged = ok(
        &manager,
        "GetQueueAttributes",
        json!({"QueueUrl": other, "AttributeNames": ["RedrivePolicy", "DelaySeconds"]}),
    )
    .await;
    assert_eq!(unchanged, json!({"Attributes": {"DelaySeconds": "1"}}));
    let listed = ok(
        &manager,
        "ListDeadLetterSourceQueues",
        json!({"QueueUrl": target}),
    )
    .await;
    assert_eq!(listed, json!({"queueUrls": [source]}));
    ok(&manager, "SetQueueAttributes", json!({"QueueUrl": target, "Attributes": {"RedriveAllowPolicy": "{\"redrivePermission\":\"denyAll\"}"}})).await;
    let updated_policy =
        json!({"deadLetterTargetArn": target_arn, "maxReceiveCount": 2}).to_string();
    assert_eq!(
        sqs(
            &manager,
            "SetQueueAttributes",
            json!({"QueueUrl": source, "Attributes": {"RedrivePolicy": updated_policy}})
        )
        .await
        .0,
        400
    );
    let retained = ok(
        &manager,
        "GetQueueAttributes",
        json!({"QueueUrl": source, "AttributeNames": ["RedrivePolicy"]}),
    )
    .await;
    assert_eq!(
        serde_json::from_str::<Value>(retained["Attributes"]["RedrivePolicy"].as_str().unwrap())
            .unwrap(),
        serde_json::from_str::<Value>(&policy).unwrap()
    );
    assert_eq!(
        create(
            &manager,
            &source_name,
            json!({"Attributes": {"RedrivePolicy": policy}})
        )
        .await,
        source
    );
    let listed = ok(
        &manager,
        "ListDeadLetterSourceQueues",
        json!({"QueueUrl": target}),
    )
    .await;
    assert_eq!(listed, json!({"queueUrls": [source]}));
    ok(
        &manager,
        "SetQueueAttributes",
        json!({"QueueUrl": source, "Attributes": {"RedrivePolicy": ""}}),
    )
    .await;
    assert_eq!(
        sqs(
            &manager,
            "SetQueueAttributes",
            json!({"QueueUrl": source, "Attributes": {"RedrivePolicy": policy}})
        )
        .await
        .0,
        400
    );
    assert_eq!(
        ok(
            &manager,
            "ListDeadLetterSourceQueues",
            json!({"QueueUrl": target})
        )
        .await,
        json!({})
    );
    store.finish().await;
}

#[tokio::test]
async fn given_allow_policy_validation_when_changed_then_invalid_or_foreign_sources_preserve_previous_attributes()
 {
    let store = TestStore::new().await;
    let manager = manager(&store);
    let target = create(
        &manager,
        &unique("allow_validation"),
        json!({"Attributes": {"RedriveAllowPolicy": "{\"redrivePermission\":\"allowAll\"}"}}),
    )
    .await;
    let explicit_default = ok(
        &manager,
        "GetQueueAttributes",
        json!({"QueueUrl": target, "AttributeNames": ["RedriveAllowPolicy"]}),
    )
    .await;
    assert_eq!(
        serde_json::from_str::<Value>(
            explicit_default["Attributes"]["RedriveAllowPolicy"]
                .as_str()
                .unwrap()
        )
        .unwrap(),
        json!({"redrivePermission": "allowAll"})
    );
    let good = json!({"redrivePermission": "byQueue", "sourceQueueArns": (0..10).map(|index| format!("arn:aws:sqs:us-east-1:000000000000:source{index}")).collect::<Vec<_>>()});
    ok(
        &manager,
        "SetQueueAttributes",
        json!({"QueueUrl": target, "Attributes": {"RedriveAllowPolicy": good.to_string()}}),
    )
    .await;
    let invalid: Value = serde_json::from_str(include_str!(
        "../fixtures/sqs_redrive_allow_policy_rejections.json"
    ))
    .unwrap();
    for example in invalid.as_array().unwrap() {
        let policy = example["policy"].to_string();
        let (status, error) = sqs(
            &manager,
            "SetQueueAttributes",
            json!({"QueueUrl": target, "Attributes": {
                "RedriveAllowPolicy": policy, "DelaySeconds": "7"
            }}),
        )
        .await;
        assert_eq!(status, 400, "{}: {error}", example["case"]);
        assert_eq!(error["__type"], example["type"], "{}", example["case"]);
    }
    let attributes = ok(
        &manager,
        "GetQueueAttributes",
        json!({"QueueUrl": target, "AttributeNames": ["RedriveAllowPolicy", "DelaySeconds"]}),
    )
    .await;
    assert_eq!(attributes["Attributes"]["DelaySeconds"], "0");
    assert_eq!(
        serde_json::from_str::<Value>(
            attributes["Attributes"]["RedriveAllowPolicy"]
                .as_str()
                .unwrap()
        )
        .unwrap(),
        good
    );
    store.finish().await;
}

#[tokio::test]
async fn given_combined_self_assignment_and_deny_policy_when_set_then_neither_attribute_is_written()
{
    let store = TestStore::new().await;
    let manager = manager(&store);
    let source_name = unique("self_permission");
    let source = create(&manager, &source_name, json!({})).await;
    let source_arn =
        queue_provider::QueueArn::of(&storage_types::MessagingIdentity::default(), &source_name)
            .to_string();
    let policy = json!({"deadLetterTargetArn": source_arn, "maxReceiveCount": 3}).to_string();
    let (status, _) = sqs(&manager, "SetQueueAttributes", json!({"QueueUrl": source, "Attributes": {"RedrivePolicy": policy, "RedriveAllowPolicy": "{\"redrivePermission\":\"denyAll\"}"}})).await;
    assert_eq!(status, 400);
    assert_eq!(
        ok(
            &manager,
            "GetQueueAttributes",
            json!({"QueueUrl": source, "AttributeNames": ["RedrivePolicy", "RedriveAllowPolicy"]})
        )
        .await,
        json!({})
    );
    ok(
        &manager,
        "SetQueueAttributes",
        json!({"QueueUrl": source, "Attributes": {"RedrivePolicy": policy}}),
    )
    .await;
    store.finish().await;
}

#[tokio::test]
async fn given_persisted_destination_denial_when_restarted_and_recreated_then_messages_stay_until_allow_all_is_restored()
 {
    let store = TestStore::new_durable().await;
    let manager = QueueManager::new(store.queue_operations.clone()).with_endpoint(QueueEndpoint {
        public_base_url: BASE_URL.to_owned(),
    });
    let target_name = unique("allow_restart_target");
    let target = create(&manager, &target_name, json!({})).await;
    let attrs = ok(
        &manager,
        "GetQueueAttributes",
        json!({"QueueUrl": target, "AttributeNames": ["QueueArn"]}),
    )
    .await;
    let target_arn = attrs["Attributes"]["QueueArn"].as_str().unwrap().to_owned();
    let policy = json!({"deadLetterTargetArn": target_arn, "maxReceiveCount": 1}).to_string();
    let source = create(
        &manager,
        &unique("allow_restart_source"),
        json!({"Attributes": {"RedrivePolicy": policy}}),
    )
    .await;
    ok(
        &manager,
        "SendMessage",
        json!({"QueueUrl": source, "MessageBody": "retained-source"}),
    )
    .await;
    store.set_time(storage_types::TimestampMillis::now());
    let first = receive_with_zero_visibility(&manager, &source).await;
    assert_eq!(first["Messages"][0]["Body"], "retained-source");
    let deny = "{\"redrivePermission\":\"denyAll\"}";
    ok(
        &manager,
        "SetQueueAttributes",
        json!({"QueueUrl": target, "Attributes": {"RedriveAllowPolicy": deny}}),
    )
    .await;
    drop(manager);
    let store = store.reopen().await;
    let manager = QueueManager::new(store.queue_operations.clone()).with_endpoint(QueueEndpoint {
        public_base_url: BASE_URL.to_owned(),
    });
    let persisted = ok(
        &manager,
        "GetQueueAttributes",
        json!({"QueueUrl": target, "AttributeNames": ["RedriveAllowPolicy"]}),
    )
    .await;
    assert_eq!(persisted["Attributes"]["RedriveAllowPolicy"], deny);
    assert_eq!(
        sqs(
            &manager,
            "CreateQueue",
            json!({"QueueName": unique("restart_denied"), "Attributes": {"RedrivePolicy": policy}})
        )
        .await
        .0,
        400
    );
    ok(&manager, "DeleteQueue", json!({"QueueUrl": target})).await;
    let missing_target = receive_with_zero_visibility(&manager, &source).await;
    assert_eq!(missing_target["Messages"][0]["Body"], "retained-source");
    store.advance_time(std::time::Duration::from_secs(60));
    let target = create(
        &manager,
        &target_name,
        json!({"Attributes": {"RedriveAllowPolicy": deny}}),
    )
    .await;
    let listed = ok(
        &manager,
        "ListDeadLetterSourceQueues",
        json!({"QueueUrl": target}),
    )
    .await;
    assert_eq!(listed, json!({"queueUrls": [source]}));
    assert_eq!(sqs(&manager, "CreateQueue", json!({"QueueName": unique("recreated_denied"), "Attributes": {"RedrivePolicy": policy}})).await.0, 400);
    for _ in 0..4 {
        let retained = receive_with_zero_visibility(&manager, &source).await;
        assert_eq!(retained["Messages"][0]["Body"], "retained-source");
        assert_eq!(
            retained["Messages"][0]["MessageId"],
            first["Messages"][0]["MessageId"]
        );
    }
    assert_eq!(
        receive_with_zero_visibility(&manager, &target).await,
        json!({})
    );
    ok(&manager, "SetQueueAttributes", json!({"QueueUrl": target, "Attributes": {"RedriveAllowPolicy": "{\"redrivePermission\":\"allowAll\"}"}})).await;
    assert_eq!(
        receive_with_zero_visibility(&manager, &source).await,
        json!({})
    );
    let moved = receive_with_zero_visibility(&manager, &target).await;
    assert_eq!(moved["Messages"][0]["Body"], "retained-source");
    assert_eq!(
        moved["Messages"][0]["MessageId"],
        first["Messages"][0]["MessageId"]
    );
    drop(manager);
    store.finish().await;
}

#[tokio::test]
async fn given_allow_to_deny_racing_attachment_when_both_complete_then_source_policy_matches_the_accepted_result()
 {
    let store = TestStore::new().await;
    let manager = manager(&store);
    let target = create(&manager, &unique("racing_allow_target"), json!({})).await;
    let attrs = ok(
        &manager,
        "GetQueueAttributes",
        json!({"QueueUrl": target, "AttributeNames": ["QueueArn"]}),
    )
    .await;
    let policy =
        json!({"deadLetterTargetArn": attrs["Attributes"]["QueueArn"], "maxReceiveCount": 3})
            .to_string();
    let source_name = unique("racing_allow_source");
    let (denied, attached) = tokio::join!(
        sqs(
            &manager,
            "SetQueueAttributes",
            json!({"QueueUrl": target, "Attributes": {"RedriveAllowPolicy": "{\"redrivePermission\":\"denyAll\"}"}})
        ),
        sqs(
            &manager,
            "CreateQueue",
            json!({"QueueName": source_name, "Attributes": {"RedrivePolicy": policy}})
        ),
    );
    assert_eq!(denied.0, 200);
    let listed = ok(
        &manager,
        "ListDeadLetterSourceQueues",
        json!({"QueueUrl": target}),
    )
    .await;
    if attached.0 == 200 {
        assert_eq!(listed, json!({"queueUrls": [attached.1["QueueUrl"]]}));
        let stored = ok(
            &manager,
            "GetQueueAttributes",
            json!({"QueueUrl": attached.1["QueueUrl"], "AttributeNames": ["RedrivePolicy"]}),
        )
        .await;
        assert!(stored["Attributes"]["RedrivePolicy"].is_string());
    } else {
        assert_eq!(attached.0, 400, "{}", attached.1);
        assert_eq!(listed, json!({}));
        assert_missing_queue(
            &sqs(&manager, "GetQueueUrl", json!({"QueueName": source_name})).await,
        );
    }
    store.finish().await;
}

#[tokio::test]
async fn given_already_attached_sources_when_by_queue_permission_changes_then_only_listed_source_moves()
 {
    let store = TestStore::new().await;
    let manager = QueueManager::new(store.queue_operations.clone()).with_endpoint(QueueEndpoint {
        public_base_url: BASE_URL.to_owned(),
    });
    let target = create(&manager, &unique("by_queue_data_target"), json!({})).await;
    let target_attrs = ok(
        &manager,
        "GetQueueAttributes",
        json!({"QueueUrl": target, "AttributeNames": ["QueueArn"]}),
    )
    .await;
    let policy = json!({"deadLetterTargetArn": target_attrs["Attributes"]["QueueArn"], "maxReceiveCount": 1}).to_string();
    let allowed = create(
        &manager,
        &unique("by_queue_data_allowed"),
        json!({"Attributes": {"RedrivePolicy": policy}}),
    )
    .await;
    let denied = create(
        &manager,
        &unique("by_queue_data_denied"),
        json!({"Attributes": {"RedrivePolicy": policy}}),
    )
    .await;
    let source_attrs = ok(
        &manager,
        "GetQueueAttributes",
        json!({"QueueUrl": allowed, "AttributeNames": ["QueueArn"]}),
    )
    .await;
    let permission = json!({"redrivePermission": "byQueue", "sourceQueueArns": [source_attrs["Attributes"]["QueueArn"]]}).to_string();
    ok(
        &manager,
        "SetQueueAttributes",
        json!({"QueueUrl": target, "Attributes": {"RedriveAllowPolicy": permission}}),
    )
    .await;
    for (url, body) in [(&allowed, "listed-body"), (&denied, "unlisted-body")] {
        ok(
            &manager,
            "SendMessage",
            json!({"QueueUrl": url, "MessageBody": body}),
        )
        .await;
    }
    store.set_time(storage_types::TimestampMillis::now());
    assert_eq!(
        receive_with_zero_visibility(&manager, &allowed).await["Messages"][0]["Body"],
        "listed-body"
    );
    assert_eq!(
        receive_with_zero_visibility(&manager, &allowed).await,
        json!({})
    );
    for _ in 0..4 {
        assert_eq!(
            receive_with_zero_visibility(&manager, &denied).await["Messages"][0]["Body"],
            "unlisted-body"
        );
    }
    let moved = ok(
        &manager,
        "ReceiveMessage",
        json!({"QueueUrl": target, "VisibilityTimeout": 30}),
    )
    .await;
    assert_eq!(moved["Messages"].as_array().unwrap().len(), 1);
    assert_eq!(moved["Messages"][0]["Body"], "listed-body");
    let stored = ok(
        &manager,
        "GetQueueAttributes",
        json!({"QueueUrl": denied, "AttributeNames": ["RedrivePolicy"]}),
    )
    .await;
    assert!(stored["Attributes"]["RedrivePolicy"].is_string());
    let listed = ok(
        &manager,
        "ListDeadLetterSourceQueues",
        json!({"QueueUrl": target}),
    )
    .await;
    assert_eq!(listed["queueUrls"].as_array().unwrap().len(), 2);
    ok(&manager, "SetQueueAttributes", json!({"QueueUrl": target, "Attributes": {"RedriveAllowPolicy": "{\"redrivePermission\":\"allowAll\"}"}})).await;
    assert_eq!(
        receive_with_zero_visibility(&manager, &denied).await,
        json!({})
    );
    assert_eq!(
        receive_with_zero_visibility(&manager, &target).await["Messages"][0]["Body"],
        "unlisted-body"
    );
    store.finish().await;
}

/// Destination permission rides the existing protected redrive read, including
/// after a cutover; checking it does not add a native lookup to each receive.
#[tokio::test]
async fn given_wired_source_when_destination_permission_changes_then_receive_read_cost_is_unchanged()
 {
    let census = super::native_census_test_support::NativeCensus::new();
    let store = TestStore::new_with_census(census.clone()).await;
    let manager = manager(&store);
    let target = create(&manager, &unique("cost_target"), json!({})).await;
    let attrs = ok(
        &manager,
        "GetQueueAttributes",
        json!({"QueueUrl": target, "AttributeNames": ["QueueArn"]}),
    )
    .await;
    let policy =
        json!({"deadLetterTargetArn": attrs["Attributes"]["QueueArn"], "maxReceiveCount": 100})
            .to_string();
    let source = create(
        &manager,
        &unique("cost_source"),
        json!({"Attributes": {"RedrivePolicy": policy}}),
    )
    .await;
    ok(
        &manager,
        "SendMessage",
        json!({"QueueUrl": source, "MessageBody": "kept"}),
    )
    .await;
    let request = json!({"QueueUrl": source, "VisibilityTimeout": 0});
    for _ in 0..2 {
        ok(&manager, "ReceiveMessage", request.clone()).await;
    }
    census.reset();
    ok(&manager, "ReceiveMessage", request.clone()).await;
    let allowed = census.snapshot();
    ok(&manager, "SetQueueAttributes", json!({"QueueUrl": target, "Attributes": {"RedriveAllowPolicy": "{\"redrivePermission\":\"denyAll\"}"}})).await;
    // Warm any catalog invalidation before comparing the same hinted path.
    ok(&manager, "ReceiveMessage", request.clone()).await;
    census.reset();
    let received = ok(&manager, "ReceiveMessage", request).await;
    assert_eq!(received["Messages"].as_array().unwrap().len(), 1);
    let denied = census.snapshot();
    eprintln!(
        "redrive permission backend={} allow={allowed} deny={denied}",
        TestStore::selected_backend()
    );
    assert_eq!(
        (
            allowed.waves,
            allowed.statements,
            allowed.keys,
            allowed.ranges
        ),
        (denied.waves, denied.statements, denied.keys, denied.ranges)
    );
    if TestStore::selected_backend() == "postgres" {
        assert!(denied.locks.for_share > 0, "{denied}");
    }
    drop(manager);
    store.finish().await;
}
