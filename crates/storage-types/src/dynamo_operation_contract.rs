//! Shared wire metadata for the mechanical Dynamo HTTP and remote operations.
//! Native execution, request validation, and failed-attempt decisions stay with
//! their existing owners. Targets outside this packet keep explicit adapters.

#[macro_export]
macro_rules! dynamo_operation_contract {
    ($consumer:ident) => {
        $consumer! {
            ListTables: "DynamoDB_20120810.ListTables",
                list_tables, list_tables, ListTablesRequest, ListTablesResponse,
                convert, "list_tables", Repeatable, RangeRead;
            DeleteTable: "DynamoDB_20120810.DeleteTable",
                delete_table_endpoint, delete_table_request, DeleteTableRequest, DeleteTableResponse,
                table, "delete_table", SendOnce, Write;
            DescribeTable: "DynamoDB_20120810.DescribeTable",
                describe_table, describe_table, DescribeTableRequest, DescribeTableResponse,
                table, "describe_table", Repeatable, PointRead;
            PutItem: "DynamoDB_20120810.PutItem",
                put_item, put_item_request, PutItemRequest, PutItemResponse,
                dynamo, "put_item", SendOnce, Custom;
            GetItem: "DynamoDB_20120810.GetItem",
                get_item, get_item_request, GetItemRequest, GetItemResponse,
                dynamo, "get_item", Repeatable, Custom;
            DeleteItem: "DynamoDB_20120810.DeleteItem",
                delete_item, delete_item_request, DeleteItemRequest, DeleteItemResponse,
                dynamo, "delete_item", SendOnce, Custom;
            UpdateItem: "DynamoDB_20120810.UpdateItem",
                update_item, update_item_request, UpdateItemRequest, UpdateItemResponse,
                dynamo, "update_item", SendOnce, Custom;
            Query: "DynamoDB_20120810.Query",
                query, query, QueryRequest, QueryResponse,
                dynamo, "query", Repeatable, Custom;
            Scan: "DynamoDB_20120810.Scan",
                scan, scan, ScanRequest, ScanResponse,
                dynamo, "scan", Repeatable, Custom;
            BatchWriteItem: "DynamoDB_20120810.BatchWriteItem",
                batch_write_item, batch_write_item, BatchWriteItemRequest, BatchWriteItemResponse,
                batch_write, "batch_write_item", SendOnce, Custom;
            BatchGetItem: "DynamoDB_20120810.BatchGetItem",
                batch_get_item, batch_get_item, BatchGetItemRequest, BatchGetItemResponse,
                dynamo, "batch_get_item", Repeatable, Custom;
            TransactWriteItems: "DynamoDB_20120810.TransactWriteItems",
                transact_write_items, transact_write_items_request, TransactWriteItemsRequest, TransactWriteItemsResponse,
                transact_write, "transact_write_items", SendOnce, Custom;
            TransactGetItems: "DynamoDB_20120810.TransactGetItems",
                transact_get_items, transact_get_items, TransactGetItemsRequest, TransactGetItemsResponse,
                dynamo, "transact_get_items", Repeatable, Custom;
            ReadSequence: "DynamoDB_20120810.ReadSequence",
                read_sequence, read_sequence, ReadSequenceRequest, ReadSequenceResponse,
                read_sequence, "unknown", Repeatable, Custom;
            UpdateTimeToLive: "DynamoDB_20120810.UpdateTimeToLive",
                update_time_to_live, update_time_to_live, UpdateTimeToLiveRequest, UpdateTimeToLiveResponse,
                json, "update_time_to_live", SendOnce, Custom;
            DescribeTimeToLive: "DynamoDB_20120810.DescribeTimeToLive",
                describe_time_to_live, describe_time_to_live_request, DescribeTimeToLiveRequest, DescribeTimeToLiveResponse,
                json, "describe_time_to_live", Repeatable, PointRead;
            ListStreams: "DynamoDBStreams_20120810.ListStreams",
                list_streams, list_streams, ListStreamsRequest, ListStreamsResponse,
                convert, "list_streams", Repeatable, RangeRead;
            DescribeStream: "DynamoDBStreams_20120810.DescribeStream",
                describe_stream, describe_stream, DescribeStreamRequest, DescribeStreamResponse,
                convert, "describe_stream", Repeatable, RangeRead;
            GetShardIterator: "DynamoDBStreams_20120810.GetShardIterator",
                get_shard_iterator, get_shard_iterator, GetShardIteratorRequest, GetShardIteratorResponse,
                convert, "get_shard_iterator", Repeatable, RangeRead;
            GetRecords: "DynamoDBStreams_20120810.GetRecords",
                get_records, get_records, GetRecordsRequest, GetRecordsResponse,
                convert, "get_records", Repeatable, Custom;
        }
    };
}
