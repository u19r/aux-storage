# Amazon SQS compatibility

Aux Storage implements 18 of the 23 Amazon SQS operations for standard queues through the SQS JSON and Query protocols.

## Queue types and access

| Feature | Support | Compatibility notes |
| --- | --- | --- |
| Standard queues | Supported | Delivery is at least once. Messages can arrive more than once or out of order. |
| Message groups | **Partial** | `MessageGroupId` helps share capacity across customers. Messages in one group can be in progress together. |
| FIFO queues | Unsupported | Aux rejects `.fifo` names, FIFO settings and `MessageDeduplicationId`. |
| IAM and request signing | Unsupported | Aux does not authenticate requests, verify AWS signatures or isolate callers by AWS account. |
| Queue access policies | Unsupported | Aux stores and returns `Policy` without enforcing it. |
| Server-side encryption | Unsupported | KMS settings are stored as metadata. A queue can report `SqsManagedSseEnabled=true` without encrypting messages. |
| CloudWatch | Unsupported | Aux does not publish queue metrics to CloudWatch. |

## Queue management

| Operation | Support | Compatibility notes |
| --- | --- | --- |
| `CreateQueue` | **Partial** | Standard queues only. A repeat request returns the existing URL unless supplied settings or tags conflict. |
| `GetQueueUrl` | **Partial** | Only the configured account is available. Another owner ID returns a missing-queue error. |
| `ListQueues` | Supported | Supports name prefixes and pages of up to 1,000 queues. Pagination requires `MaxResults`. |
| `GetQueueAttributes` | **Partial** | Returns requested settings, queue ARN, timestamps and approximate counts. An empty selection returns no attributes. |
| `SetQueueAttributes` | **Partial** | Updates the supplied settings. FIFO options are rejected. Policy and encryption settings have the limits above. |
| `PurgeQueue` | **Partial** | Existing messages become inaccessible immediately. Another purge within 60 seconds fails. |
| `DeleteQueue` | Supported | A missing queue returns an error. The name becomes available again after 60 seconds. |

### Queue settings

| Setting | Default | Range or behaviour |
| --- | --- | --- |
| `QueueName` | Required | 1–80 ASCII letters, digits, hyphens or underscores |
| `DelaySeconds` | 0 seconds | 0–900 seconds |
| `VisibilityTimeout` | 30 seconds | 0–43,200 seconds |
| `ReceiveMessageWaitTimeSeconds` | 0 seconds | 0–20 seconds |
| `MessageRetentionPeriod` | 4 days | 60 seconds to 14 days. Shortening retention can permanently expire existing messages. |
| `MaximumMessageSize` | 1 MiB | 1,024–1,048,576 bytes, including message attributes |

## Sending and receiving

| Operation | Support | Compatibility notes |
| --- | --- | --- |
| `SendMessage` | **Partial** | Standard messages only. A per-message delay of zero overrides the queue delay. Repeated sends create separate messages. |
| `SendMessageBatch` | **Partial** | Up to 1 MiB across all bodies and attributes. An invalid body or a message over the queue limit can fail individually. |
| `ReceiveMessage` | **Partial** | Returns up to ten messages, one by default. Short polls can return nothing while work remains. Aux ignores `ReceiveRequestAttemptId`. |
| `ChangeMessageVisibility` | **Partial** | The latest receipt remains valid after timeout until the next receive. A replaced receipt returns `InvalidParameterValue`. |
| `ChangeMessageVisibilityBatch` | **Partial** | The same receipt and timeout rules apply independently to each entry. |
| `DeleteMessage` | **Partial** | Only the latest receipt handle deletes the message. An older handle can return success and leave the message on the queue. |
| `DeleteMessageBatch` | **Partial** | An entry with a replaced handle can appear in `Successful` without deleting its message. |

### Message limits and delivery behaviour

| Feature | Compatibility notes |
| --- | --- |
| Batch requests | 1–10 entries with distinct IDs. Duplicate IDs or a missing queue fail the whole request. HTTP 200 can include both `Successful` and `Failed`. |
| Message attributes | Up to ten `String`, `Number` or `Binary` attributes, including custom type suffixes. Names use ASCII. |
| Checksums | MD5 covers the body and requested attributes separately. Numeric values are normalised before storage and checksum calculation. |
| Trace headers | `AWSTraceHeader` is the only system attribute a sender can set. Aux retains a string containing a `Root=` segment. |
| Receive attributes | Available system fields include the send time, first receive time, receive count, group ID, trace header and dead-letter source ARN. |
| Long polling | The request's `WaitTimeSeconds` overrides the queue default. The maximum wait is 20 seconds. |
| Visibility changes | The new timeout starts at the change and must end within 12 hours of the receive. Zero releases the message immediately. |
| Redelivery | By default, a message becomes eligible for redelivery 500 milliseconds after a nonzero visibility timeout expires. |
| Queue depth | Visible, delayed and in-flight counts are approximate. Large queues can report the last completed count. |

## Dead-letter queues

| Operation | Support | Compatibility notes |
| --- | --- | --- |
| `ListDeadLetterSourceQueues` | **Partial** | A short page can include `NextToken`, even when the request omitted `MaxResults`. |
| `StartMessageMoveTask` | Unsupported | No managed replay from a dead-letter queue. |
| `ListMessageMoveTasks` | Unsupported | No replay task history. |
| `CancelMessageMoveTask` | Unsupported | No replay tasks to cancel. |

| Automatic transfer | Compatibility notes |
| --- | --- |
| `RedrivePolicy` | The destination must exist in the same account and region. The allowed `maxReceiveCount` is 1–1,000. |
| Transfer timing | The next receive that finds an available message at its limit moves it. A visibility timeout alone does not trigger a move. |
| `RedriveAllowPolicy` | The destination can allow all sources, deny all or allow up to ten named queues. |
| Missing or denied destination | The source continues delivering the message and incrementing its receive count. |
| Message history | The message keeps its ID, body, attributes, original send time and receive count. `DeadLetterQueueSourceArn` identifies the last source. |
| Retention | The destination's retention period starts at the original send. A message already past that limit expires on transfer. |

## Tags and permissions

| Operation | Support | Compatibility notes |
| --- | --- | --- |
| `TagQueue` | Supported | Adds or replaces tags, up to 50 per queue. The `aws:` prefix is reserved. |
| `UntagQueue` | Supported | Missing tag keys are ignored. |
| `ListQueueTags` | Supported | Returns the queue's tag keys and values. |
| `AddPermission` | Unsupported | Aux cannot grant access through a queue policy. |
| `RemovePermission` | Unsupported | Aux cannot revoke access through a queue policy. |
