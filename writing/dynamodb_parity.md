# Amazon DynamoDB compatibility

Aux Storage implements 18 of the 62 Amazon DynamoDB operations and all four DynamoDB Streams operations through the AWS JSON protocol, with the limits below.

## Storage and access

| Feature | Support | Compatibility notes |
| --- | --- | --- |
| Storage providers | Supported | SQLite, Turso, PostgreSQL, RocksDB and FoundationDB. |
| DynamoDB Accelerator (DAX) | Unsupported | No DAX cluster or caching API. |
| IAM and request signing | Unsupported | Aux does not authenticate requests, verify AWS signatures or isolate callers by AWS account. |
| Resource policies | Unsupported | AWS resource policies do not restrict access to tables or streams. |
| Server-side encryption | Unsupported | DynamoDB encryption settings do not control storage encryption or AWS KMS keys. |
| CloudWatch | Unsupported | Aux exposes Prometheus metrics separately. |

## Tables and endpoints

| Operation | Support | Compatibility notes |
| --- | --- | --- |
| `CreateTable` | **Partial** | Tables start in `CREATING`. Local secondary index definitions are checked, but no local index is created. |
| `DescribeTable` | **Partial** | Always reports `PAY_PER_REQUEST` and omits provisioned throughput. |
| `ListTables` | Supported | Lists table names with pagination. |
| `UpdateTable` | **Partial** | Supports global secondary indexes, streams, deletion protection and a second region. Throughput settings have no effect. |
| `DeleteTable` | **Partial** | The name stays reserved during `DELETING`. A repeat request returns `ResourceInUseException`. |
| `DescribeEndpoints` | Supported | When discovery is configured, the endpoint address has a 60-minute cache lifetime. |
| `DescribeLimits` | Unsupported | No AWS account or table capacity quotas to report. |

## Items and queries

| Operation | Support | Compatibility notes |
| --- | --- | --- |
| `GetItem` | **Partial** | Supports strongly consistent reads and attribute selection. Reported capacity use is zero. |
| `PutItem` | **Partial** | Supports conditional writes. Rejects `Expected` and `ConditionalOperator`. |
| `UpdateItem` | **Partial** | Supports update and condition expressions. Rejects `AttributeUpdates`, `Expected` and `ConditionalOperator`. |
| `DeleteItem` | **Partial** | Supports conditional deletes. Rejects `Expected` and `ConditionalOperator`. |
| `Query` | **Partial** | Supports key and filter expressions. Rejects `KeyConditions`, `QueryFilter` and `ConditionalOperator`. |
| `Scan` | **Partial** | Supports sequential scans with filter expressions. Rejects parallel scans, `ScanFilter` and `ConditionalOperator`. |

| Feature | Support | Compatibility notes |
| --- | --- | --- |
| Item size | Supported | Up to 400 KiB per item, including attribute names. |
| Numbers | Supported | Equivalent values have one spelling in responses. For example, `1e3` returns as `1000`. |
| Attribute selection | Supported | Both `ProjectionExpression` and `AttributesToGet` are available. |
| Strongly consistent reads | Supported | Available on the table itself. Global secondary indexes reject `ConsistentRead` when set to `true`. |
| Page size | **Partial** | `Query` and `Scan` stop before the item that would take the page over 1 MiB. Page boundaries can differ from DynamoDB. |
| Pagination | Supported | An empty page can still have a `LastEvaluatedKey` when a filter removes every item. |

## Batches and transactions

| Operation | Support | Compatibility notes |
| --- | --- | --- |
| `BatchGetItem` | **Partial** | Up to 100 keys per request. Reported capacity use is zero. |
| `BatchWriteItem` | **Partial** | Up to 25 puts or deletes. Distinct writes under both a table name and its ARN all apply on success. |
| `TransactGetItems` | **Partial** | Up to 100 reads. Responses over 4 MiB fail as a whole. Reported capacity use is zero. |
| `TransactWriteItems` | **Partial** | Up to 100 actions and 4 MiB of items commit together in one region. Item collection metrics are incomplete. |

## Secondary indexes

| Feature | Support | Compatibility notes |
| --- | --- | --- |
| Global secondary indexes | Supported | An active index reflects a successful write immediately in the same region. |
| Multi-attribute index keys | Supported | One to four partition key attributes and up to four sort key attributes. |
| Index queries | Supported | Every partition key attribute requires equality. Sort conditions follow key order, with any range condition last. |
| Index creation | Supported | Writes continue while the index builds. Existing items with the wrong index key type are skipped. |
| Index build restrictions | Supported | Table deletion is blocked during a build. The build can be cancelled once copying existing items begins. |
| Index deletion | **Partial** | A deleted index's key attributes can remain in `AttributeDefinitions`. |
| Index projections | Supported | An index returns only attributes included in its projection. |
| Index filters | Supported | `Query` rejects filters on attributes missing from the projection. `Scan` treats those attributes as absent. |
| Local secondary indexes | Unsupported | A successful `CreateTable` request can include a local index definition, but the index is unavailable for reads. |

## Time to live

| Operation | Support | Compatibility notes |
| --- | --- | --- |
| `UpdateTimeToLive` | Supported | Changes to the expiry policy must be at least one hour apart. Expired items are removed in the background. |
| `DescribeTimeToLive` | Supported | Returns the expiry attribute and current status. |

## DynamoDB Streams

| Operation | Support | Compatibility notes |
| --- | --- | --- |
| `ListStreams` | Supported | Lists up to 100 streams per page, optionally filtered by table. |
| `DescribeStream` | Supported | Lists shards by page and supports filtering by parent shard. |
| `GetShardIterator` | **Partial** | Supports `TRIM_HORIZON`, `LATEST`, `AT_SEQUENCE_NUMBER` and `AFTER_SEQUENCE_NUMBER`. A sequence number inside the shard's range that names no record starts at the next record, as on AWS. No timestamp-based start. |
| `GetRecords` | Supported | Returns up to 1,000 records in shard order. The last page of a closed shard has no next iterator. |

| Feature | Support | Compatibility notes |
| --- | --- | --- |
| Stream views | Supported | Keys only, old item, new item or both item versions. |
| Change records | Supported | Failed conditions and writes that leave an item unchanged produce no record. |
| Shard iterator lifetime | Supported | Each iterator expires after 15 minutes. |
| Stream closure | Supported | A closed stream remains readable under its original ARN for 24 hours. |
| Stream reactivation | Supported | Each new stream starts empty with a new label and ARN. |

## Replication

| Feature | Support | Compatibility notes |
| --- | --- | --- |
| [Multi-region replication](multi-region-replication.md) | **Partial** | `UpdateTable` supports adding or removing one replica through `ReplicaUpdates`. Both regions accept writes. |
| Consistency across regions | **Partial** | Changes arrive asynchronously. A strong read sees the latest committed state in its own region. |
| Transactions across regions | **Partial** | A transaction commits in one region. The other region can see its items arrive separately. |
| Regional settings | **Partial** | Indexes, time to live and stream settings are independent in each region. |
| Multi-region strong consistency | Unsupported | No synchronous replication or witness region. |
| Cross-account global tables | Unsupported | Replicas cannot span AWS accounts. |

| Operation | Support | Compatibility notes |
| --- | --- | --- |
| `CreateGlobalTable` | Unsupported | The legacy global table API is unavailable. |
| `DescribeGlobalTable` | Unsupported | `DescribeTable` reports the paired region and its status. |
| `ListGlobalTables` | Unsupported | No separate list of global tables. |
| `UpdateGlobalTable` | Unsupported | Replica changes are part of `UpdateTable`. |
| `DescribeGlobalTableSettings` | Unsupported | No global settings shared between regions. |
| `UpdateGlobalTableSettings` | Unsupported | No simultaneous settings changes across regions. |
| `DescribeTableReplicaAutoScaling` | Unsupported | No replica scaling policies to report. |
| `UpdateTableReplicaAutoScaling` | Unsupported | No automatic scaling of replica capacity. |

## Capacity and table settings

| Feature | Support | Compatibility notes |
| --- | --- | --- |
| Deletion protection | Supported | Protected tables reject deletion. |
| Table and index statistics | Supported | Item counts and sizes start at zero and refresh about every six hours. |
| Billing mode and provisioned throughput | Unsupported | Valid settings are accepted but do not provision or throttle reads and writes. |
| On-demand limits and warm throughput | Unsupported | These settings do not control table or index performance. |
| Consumed capacity | **Partial** | All operations that accept `ReturnConsumedCapacity` report zero units when requested. |
| Item collection metrics | **Partial** | Writes do not report the full DynamoDB size estimates for items sharing a partition key. |
| Table classes | Unsupported | No storage class selection. |

## PartiQL, vector search and bulk writes

| Operation | Support | Compatibility notes |
| --- | --- | --- |
| `ExecuteStatement` | Unsupported | No PartiQL statements. |
| `BatchExecuteStatement` | Unsupported | No batches of PartiQL statements. |
| `ExecuteTransaction` | Unsupported | No PartiQL transactions. |
| `SearchVectors` | Unsupported | No vector indexes or similarity search. |
| `StartBulkPutItems` | Unsupported | No bulk writes from Amazon S3. |
| `DescribeBulkOperation` | Unsupported | No bulk write status. |
| `ListBulkOperations` | Unsupported | No bulk write history. |
| `CancelBulkOperation` | Unsupported | No bulk write cancellation. |

## Backups, recovery and data transfer

| Operation | Support | Compatibility notes |
| --- | --- | --- |
| `CreateBackup` | Unsupported | Backups depend on the storage provider. |
| `DescribeBackup` | Unsupported | No DynamoDB backup metadata. |
| `ListBackups` | Unsupported | No DynamoDB backup catalogue. |
| `DeleteBackup` | Unsupported | No DynamoDB backup deletion. |
| `RestoreTableFromBackup` | Unsupported | Restores depend on the storage provider. |
| `DescribeContinuousBackups` | Unsupported | No DynamoDB recovery window to report. |
| `UpdateContinuousBackups` | Unsupported | Returns a validation error. |
| `RestoreTableToPointInTime` | Unsupported | No point-in-time recovery through the DynamoDB API. |
| `ExportTableToPointInTime` | Unsupported | No table export to Amazon S3. |
| `DescribeExport` | Unsupported | No export status. |
| `ListExports` | Unsupported | No export history. |
| `ImportTable` | Unsupported | No table import from Amazon S3. |
| `DescribeImport` | Unsupported | No import status. |
| `ListImports` | Unsupported | No import history. |

## Resource policies and tags

| Operation | Support | Compatibility notes |
| --- | --- | --- |
| `GetResourcePolicy` | Unsupported | No stored AWS resource policy. |
| `PutResourcePolicy` | Unsupported | No resource policy enforcement. |
| `DeleteResourcePolicy` | Unsupported | No resource policy removal. |
| `TagResource` | Unsupported | No AWS resource tags. |
| `UntagResource` | Unsupported | No tag removal. |
| `ListTagsOfResource` | Unsupported | No tag listing. |

## Monitoring and streaming integrations

| Operation | Support | Compatibility notes |
| --- | --- | --- |
| `DescribeContributorInsights` | Unsupported | No CloudWatch Contributor Insights status. |
| `ListContributorInsights` | Unsupported | No Contributor Insights reports for tables or indexes. |
| `UpdateContributorInsights` | Unsupported | No CloudWatch Contributor Insights settings. |
| `EnableKinesisStreamingDestination` | Unsupported | No delivery to Amazon Kinesis Data Streams. |
| `DescribeKinesisStreamingDestination` | Unsupported | No Kinesis destination status. |
| `UpdateKinesisStreamingDestination` | Unsupported | No Kinesis destination settings. |
| `DisableKinesisStreamingDestination` | Unsupported | No Kinesis destination to disable. |
