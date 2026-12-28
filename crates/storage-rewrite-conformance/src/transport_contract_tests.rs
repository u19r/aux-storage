use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use pubsub_provider::{
    ListSubscriptionsRequest, PublishRequest, SubscribeRequest, SubscriptionProtocol,
};
use stream_provider::{
    SubscriptionMessage, SubscriptionMessageSender, SubscriptionSendFuture, SubscriptionSendOutcome,
};

use super::test_support::TestStore;

#[derive(Default)]
struct RecordingSender {
    messages: Mutex<Vec<SubscriptionMessage>>,
}

impl RecordingSender {
    fn messages(&self) -> Vec<SubscriptionMessage> {
        self.messages.lock().unwrap().clone()
    }
}

impl SubscriptionMessageSender for RecordingSender {
    fn send_subscription_message<'a>(
        &'a self,
        message: SubscriptionMessage,
    ) -> SubscriptionSendFuture<'a> {
        Box::pin(async move {
            self.messages.lock().unwrap().push(message);
            Ok(SubscriptionSendOutcome::AcceptedForDelivery)
        })
    }
}

#[tokio::test]
async fn given_manager_when_custom_sender_then_extra_json_preserved() -> anyhow::Result<()> {
    let fixture = TestStore::new().await;
    fixture.use_system_time();
    let outcome = async {
        let provider = fixture.pubsub_provider.clone();
        let sender = Arc::new(RecordingSender::default());
        let manager = pubsub::PubsubManager::builder()
            .provider(provider.clone())
            .subscription_message_sender(sender.clone())
            .build()
            .map_err(|err| anyhow::anyhow!("manager build failed: {err:?}"))?;
        let topic = manager
            .create_topic("mgr-custom")
            .await
            .map_err(|err| anyhow::anyhow!("create topic failed: {err:?}"))?;
        let repeated = manager.create_topic("mgr-custom").await?;
        anyhow::ensure!(
            topic.topic_arn == repeated.topic_arn,
            "idempotent create changed ARN"
        );
        manager
            .subscribe(SubscribeRequest {
                topic_arn: topic.topic_arn.clone(),
                protocol: SubscriptionProtocol::Https,
                endpoint: "https://example.com/hook".to_string(),
                attributes: HashMap::new(),
                extra_json: serde_json::json!({"token_ref":"secret/oauth/orders"}),
            })
            .await
            .map_err(|err| anyhow::anyhow!("subscribe failed: {err:?}"))?;
        // Confirm the pending HTTPS subscription.
        let subscription = provider
            .list_subscriptions(ListSubscriptionsRequest {
                topic_arn: Some(topic.topic_arn.clone()),
                next_token: None,
            })
            .await
            .map_err(|err| anyhow::anyhow!("list failed: {err:?}"))?
            .subscriptions
            .into_iter()
            .next()
            .ok_or_else(|| anyhow::anyhow!("subscription missing"))?;
        let token = subscription
            .confirmation
            .token()
            .ok_or_else(|| anyhow::anyhow!("subscription lacks token"))?
            .to_string();
        manager
            .confirm_subscription(pubsub_provider::ConfirmSubscriptionRequest {
                topic_arn: topic.topic_arn.clone(),
                token,
            })
            .await
            .map_err(|err| anyhow::anyhow!("confirm failed: {err:?}"))?;
        manager
            .publish(PublishRequest {
                message_group_id: None,
                topic_arn: topic.topic_arn,
                message: "created".to_string(),
                subject: Some("order".to_string()),
                message_attributes: HashMap::from([(
                    "event".to_string(),
                    "created".to_string().into(),
                )]),
            })
            .await
            .map_err(|err| anyhow::anyhow!("publish failed: {err:?}"))?;
        anyhow::ensure!(
            sender.messages().is_empty(),
            "manager delivered before processing due deliveries"
        );
        let processed = manager
            .process_due_deliveries(10)
            .await
            .map_err(|err| anyhow::anyhow!("process failed: {err:?}"))?;
        anyhow::ensure!(processed >= 1, "manager processed nothing");
        let messages = sender.messages();
        anyhow::ensure!(messages.len() == 1, "expected 1 custom delivery");
        anyhow::ensure!(messages[0].payload == b"created", "custom payload changed");
        anyhow::ensure!(
            messages[0].destination.extra_json["token_ref"] == "secret/oauth/orders",
            "custom extra_json lost"
        );
        anyhow::ensure!(
            messages[0].attributes.get("event") == Some(&"created".to_string()),
            "custom attributes lost"
        );
        Ok(())
    }
    .await;
    fixture.finish().await;
    outcome
}

#[tokio::test]
async fn given_receive_attribute_prefix_when_projected_then_names_and_digest_match()
-> anyhow::Result<()> {
    let fixture = TestStore::new().await;
    fixture.use_system_time();
    let result = async {
        let manager = queue::QueueManager::new(fixture.queue_operations.clone());
        let url = manager
            .create_queue(queue_provider::CreateQueueRequest {
                queue_name: "receive-projection".to_owned(),
                attributes: None,
                ..Default::default()
            })
            .await?
            .queue_url;
        let attributes = ["bar.one", "barley", "other"]
            .into_iter()
            .map(|name| {
                (
                    name.to_owned(),
                    queue_provider::MessageAttributeValue {
                        data_type: "String".to_owned(),
                        string_value: Some(name.to_owned()),
                        binary_value: None,
                    },
                )
            })
            .collect();
        manager
            .send_message(queue_provider::SendMessageRequest {
                queue_url: url.clone(),
                message_body: "body".to_owned(),
                delay_seconds: None,
                message_attributes: Some(attributes),
                ..Default::default()
            })
            .await?;
        let request: queue_provider::ReceiveMessageRequest =
            serde_json::from_value(serde_json::json!({
                "QueueUrl": url, "MessageSystemAttributeNames": ["SentTimestamp"],
                "MessageAttributeNames": ["bar.*"], "VisibilityTimeout": 0,
                "WaitTimeSeconds": 1,
            }))?;
        let response = manager.receive_message(request).await?;
        let message = &response.messages[0];
        let projected = message.message_attributes.as_ref().unwrap();
        anyhow::ensure!(
            projected.len() == 2
                && projected.contains_key("bar.one")
                && projected.contains_key("barley")
        );
        let subset_digest = message.md5_of_message_attributes.clone();
        anyhow::ensure!(
            message.md5_of_message_attributes
                == queue_provider::md5_of_message_attributes(projected)
        );
        let system = message.attributes.as_ref().unwrap();
        anyhow::ensure!(system.len() == 1 && system.contains_key("SentTimestamp"));
        let request: queue_provider::ReceiveMessageRequest =
            serde_json::from_value(serde_json::json!({
                "QueueUrl": url, "MessageAttributeNames": [".*"], "VisibilityTimeout": 0,
                "WaitTimeSeconds": 1,
            }))?;
        let response = manager.receive_message(request).await?;
        anyhow::ensure!(response.messages[0].md5_of_message_attributes != subset_digest);
        anyhow::ensure!(
            response.messages[0].md5_of_message_attributes
                == queue_provider::md5_of_message_attributes(
                    response.messages[0].message_attributes.as_ref().unwrap()
                )
        );
        anyhow::ensure!(
            response.messages[0]
                .message_attributes
                .as_ref()
                .unwrap()
                .len()
                == 3
        );
        Ok(())
    }
    .await;
    fixture.finish().await;
    result
}
