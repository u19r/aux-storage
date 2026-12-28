# Amazon SNS compatibility

Aux Storage implements 17 of the 42 Amazon SNS operations for standard topics with SQS, HTTP and HTTPS subscriptions through the SNS Query protocol.

## Topic types and access

| Feature | Support | Compatibility notes |
| --- | --- | --- |
| Standard topics | Supported | Delivery is asynchronous. Messages can arrive more than once or out of order. |
| FIFO topics | Unsupported | Aux rejects `.fifo` names, `FifoTopic=true` and `MessageDeduplicationId`. |
| IAM and request signing | Unsupported | Aux does not authenticate requests, verify AWS signatures or isolate callers by AWS account. |
| Notification signatures | Unsupported | The standalone service leaves `Signature` and `SigningCertURL` empty. Subscribers that verify Amazon SNS signatures reject these messages. |
| Server-side encryption | Unsupported | Topics do not support AWS KMS keys. |
| CloudWatch | Unsupported | Aux does not publish SNS metrics or delivery status logs to CloudWatch. |

## Topic management

| Operation | Support | Compatibility notes |
| --- | --- | --- |
| `CreateTopic` | **Partial** | Standard topics only. A conflicting display name or supplied tag set fails. Aux ignores `DataProtectionPolicy`. |
| `ListTopics` | Supported | Returns up to 100 topic ARNs per page with `NextToken` when more remain. |
| `GetTopicAttributes` | **Partial** | Returns topic settings, subscription counts and the effective HTTP delivery policy. IAM, KMS and FIFO settings are absent. |
| `SetTopicAttributes` | **Partial** | Accepts `DisplayName`, `MaximumMessageSize` and `DeliveryPolicy`. Other attributes are rejected. |
| `DeleteTopic` | Supported | Removes the topic and its subscriptions. Deleting a missing topic succeeds. |

## Publishing

| Operation | Support | Compatibility notes |
| --- | --- | --- |
| `Publish` | **Partial** | Accepts a topic ARN in either `TopicArn` or `TargetArn`. Direct delivery to a phone number or mobile endpoint is unavailable. |
| `PublishBatch` | **Partial** | Up to ten entries with distinct IDs. A malformed attribute rejects the whole batch. Invalid bodies can fail individually. |

| Feature | Compatibility notes |
| --- | --- |
| Topic names | 1–256 ASCII letters, digits, hyphens or underscores. |
| Message size | The default is 256 KiB, including attributes. The same limit applies to the whole batch. |
| Custom size limit | Aux allows `MaximumMessageSize` from 1,024 bytes to 1 MiB. Above 256 KiB, a topic can have at most 100 SQS subscriptions. |
| Subject | Up to 100 characters. Empty, whitespace-only and multiline subjects are rejected. |
| Message attributes | `String`, `String.Array`, `Number` and `Binary` are available, including custom type suffixes. Raw SQS delivery has additional limits. |
| Message groups | `MessageGroupId` reaches SQS subscribers. It carries no ordering guarantee. |
| Protocol-specific messages | With `MessageStructure=json`, the `sqs`, `http` or `https` value overrides `default`. Only raw SQS deliveries retain message attributes in this mode. |
| Publication timing | Success means the topic accepted the message. Only subscriptions confirmed at that point are eligible. Later filter changes or removal cannot recall an accepted message. |

## Subscriptions

| Operation | Support | Compatibility notes |
| --- | --- | --- |
| `Subscribe` | **Partial** | Accepts `sqs`, `http` and `https`. A repeat request with conflicting attributes fails. |
| `ConfirmSubscription` | **Partial** | Accepts the token from the confirmation message. Aux ignores `AuthenticateOnUnsubscribe`. |
| `ListSubscriptions` | Supported | Pages contain up to 100 subscriptions. A short page can still include `NextToken`. |
| `ListSubscriptionsByTopic` | Supported | Lists confirmed and pending subscriptions. A missing topic returns `NotFound`. |
| `GetSubscriptionAttributes` | **Partial** | Returns delivery and filter settings. `ConfirmationWasAuthenticated` and `SubscriptionRoleArn` are absent. |
| `SetSubscriptionAttributes` | **Partial** | Accepts raw delivery, filter policy and scope, dead-letter policy and HTTP delivery policy. |
| `Unsubscribe` | **Partial** | A missing subscription returns success. A subscription awaiting confirmation cannot be removed this way. |

### Delivery destinations

| Destination | Support | Compatibility notes |
| --- | --- | --- |
| SQS | **Partial** | A queue ARN confirms immediately. Delivery requires a standard queue in the same Aux deployment and region. |
| HTTP and HTTPS | **Partial** | Delivery starts after confirmation. Unconfirmed subscriptions expire after 48 hours. |
| Email and SMS | Unsupported | The `email`, `email-json` and `sms` protocols are unavailable. |
| Mobile push | Unsupported | The `application` protocol is unavailable. |
| Lambda and Firehose | Unsupported | The `lambda` and `firehose` protocols are unavailable. |

### Notification formats

| Format | Message body | Message attributes |
| --- | --- | --- |
| Default SQS or HTTP(S) | JSON notification with the message in `Message` and an optional `Subject` | Inside the notification |
| Raw SQS | Original message without the subject | Up to ten SQS attributes. Numeric values are normalised. |
| Raw HTTP(S) | Original message with the `x-amz-sns-rawdelivery` header set to `true` | Omitted |

### Subscription filters

| Feature | Compatibility notes |
| --- | --- |
| Filter scope | `MessageAttributes` is the default. `MessageBody` matches a JSON object and supports nested fields. Unmatched messages skip delivery and dead-letter handling. |
| Filter conditions | Exact values, `prefix`, `suffix`, `equals-ignore-case`, `anything-but`, `numeric`, `exists`, `wildcard`, `cidr` and `$or`. |
| Attribute matching | Binary attributes count as absent. An attribute filter never matches a message with no attributes, even with `exists: false`. |
| Filter limits | Up to five keys, 150 combinations and 256 KiB per policy. |

### Delivery policies and failures

| Feature | Compatibility notes |
| --- | --- |
| Confirmation links | `SubscribeURL` and `UnsubscribeURL` are empty unless the service has a public SNS endpoint configured. |
| HTTP responses | A 2xx response succeeds. Timeouts, network errors, 429 and 5xx responses trigger retries. Other responses, including redirects, end delivery. |
| HTTP retry policy | The default retry window is one hour. An explicitly empty retry section selects three retries with a 20-second delay target. |
| HTTP overrides | Topic defaults and subscription overrides control retries, request content type and send rate. `EffectiveDeliveryPolicy` shows the resulting settings. |
| SQS retries | Temporary failures have a 23-day retry window. A missing queue is a permanent failure. |
| SQS message size | Topic deliveries can exceed a queue's smaller direct-send limit. The complete queue message, including any wrapper, must fit in 1 MiB. |
| Raw SQS failures | More than ten attributes or non-ASCII attribute names can pass publication and fail delivery. A dead-letter queue can reject the same attributes. |
| Dead-letter queues | A subscription's `RedrivePolicy` names a queue in the same region. Permanent failures and exhausted retries go there. Without a usable queue the notification is lost. |

## Tags, permissions and data protection

| Operation | Support | Compatibility notes |
| --- | --- | --- |
| `TagResource` | Supported | Adds or replaces tags, up to 50 per topic. The `aws:` prefix is reserved. |
| `UntagResource` | Supported | Missing tag keys are ignored. |
| `ListTagsForResource` | Supported | Returns the topic's tag keys and values. |
| `AddPermission` | Unsupported | Aux cannot grant access through a topic policy. |
| `RemovePermission` | Unsupported | Aux cannot revoke access through a topic policy. |
| `GetDataProtectionPolicy` | Unsupported | SNS data protection policies are unavailable. |
| `PutDataProtectionPolicy` | Unsupported | Aux does not apply SNS data protection policies. |

## Mobile push

| Operation | Support | Compatibility notes |
| --- | --- | --- |
| `CreatePlatformApplication` | Unsupported | Registering a mobile push provider |
| `GetPlatformApplicationAttributes` | Unsupported | Reading application settings |
| `SetPlatformApplicationAttributes` | Unsupported | Changing provider credentials or delivery settings |
| `ListPlatformApplications` | Unsupported | Listing registered applications |
| `DeletePlatformApplication` | Unsupported | Removing an application |
| `CreatePlatformEndpoint` | Unsupported | Registering a device token |
| `GetEndpointAttributes` | Unsupported | Reading device settings |
| `SetEndpointAttributes` | Unsupported | Updating a device token or its delivery status |
| `ListEndpointsByPlatformApplication` | Unsupported | Listing devices for an application |
| `DeleteEndpoint` | Unsupported | Removing a device registration |

## SMS and phone numbers

| Operation | Support | Compatibility notes |
| --- | --- | --- |
| `GetSMSAttributes` | Unsupported | Reading account-level SMS settings |
| `SetSMSAttributes` | Unsupported | Changing sender details or spending limits |
| `ListOriginationNumbers` | Unsupported | Listing numbers available to send SMS |
| `CheckIfPhoneNumberIsOptedOut` | Unsupported | Checking a recipient's opt-out status |
| `ListPhoneNumbersOptedOut` | Unsupported | Listing recipients who opted out |
| `OptInPhoneNumber` | Unsupported | Restoring delivery to a recipient |
| `GetSMSSandboxAccountStatus` | Unsupported | Checking SMS sandbox status |
| `CreateSMSSandboxPhoneNumber` | Unsupported | Registering a sandbox number |
| `VerifySMSSandboxPhoneNumber` | Unsupported | Verifying a sandbox number |
| `ListSMSSandboxPhoneNumbers` | Unsupported | Listing sandbox numbers |
| `DeleteSMSSandboxPhoneNumber` | Unsupported | Removing a sandbox number |
