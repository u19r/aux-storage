# DynamoDB API extensions

A customer opens their order history. You want to show the order they just placed, list
the invoices for earlier orders and keep enough history to explain a change to the bill.
Aux Storage gives you a few ways to do that.

| What you need | What to use |
| --- | --- |
| Find a new order through an index immediately | A standard `Query` on an active global secondary index |
| Read orders and their invoices in one request | [ReadSequence](#read-orders-and-their-invoices-together) |
| Keep changes for a week or longer | [AuxStreamDurationHours](#choose-how-long-to-keep-history) |
| See the item after each change | [GetStreamRecords](#follow-changes-to-orders) |

The index behaviour is automatic. The extra fields and operations require an endpoint
that supports them. If you also send requests to AWS, see the
[DynamoDB compatibility guide](dynamodb_parity.md) for the operations you can share.

## Find a new order through an index

Suppose `Orders` uses `order_id` as its primary key. A global secondary index called
`ByCustomer` groups orders by `customer_id` and sorts them by `placed_at`. It includes
all the order attributes.

Write the order with `PutItem`.

```json
{
  "TableName": "Orders",
  "Item": {
    "order_id": { "S": "order-1001" },
    "customer_id": { "S": "customer-42" },
    "placed_at": { "S": "2026-06-09T09:00:00Z" },
    "invoice_id": { "S": "invoice-301" }
  }
}
```

As soon as that write succeeds, you can use `Query` in the same region to list the
customer's ten most recent orders.

```json
{
  "TableName": "Orders",
  "IndexName": "ByCustomer",
  "KeyConditionExpression": "customer_id = :customer",
  "ExpressionAttributeValues": { ":customer": { "S": "customer-42" } },
  "ScanIndexForward": false,
  "Limit": 10
}
```

Aux Storage updates each active index as part of the write. Leave `ConsistentRead`
off for index queries. If you add an index to an existing table, wait until its status
is `ACTIVE` before querying it.

Every index you change adds work to the write. If you only need order numbers, dates
and invoice IDs, you can keep the index smaller by including just those attributes.
Include every attribute you need to read or filter on.

## Read orders and their invoices together

If you already know the invoice keys, use `BatchGetItem`. Use `ReadSequence` when you
need to look up the orders first to discover those keys. For example, the request below
reads the latest ten orders and looks up each available invoice in an `Invoices` table
keyed by `invoice_id`.

Send the request to the Aux Storage endpoint. A remote endpoint also needs to support
`ReadSequence` because it receives the whole request.

```http
POST /storage
x-amz-target: DynamoDB_20120810.ReadSequence
content-type: application/x-amz-json-1.0
```

```json
{
  "Nodes": [
    {
      "Name": "orders",
      "Operation": {
        "Query": {
          "TableName": "Orders",
          "IndexName": "ByCustomer",
          "KeyConditionExpression": "customer_id = :customer",
          "ExpressionAttributeValues": { ":customer": { "S": "customer-42" } },
          "ScanIndexForward": false,
          "Limit": 10
        }
      }
    },
    {
      "Name": "invoices",
      "Operation": {
        "Get": {
          "TableName": "Invoices",
          "Key": { "invoice_id": { "FromInput": "invoice" } }
        }
      },
      "Inputs": {
        "invoice": {
          "From": { "Node": "orders", "Select": "$.Query.Items[*].invoice_id" },
          "Cardinality": "MANY",
          "OnMissing": "SKIP"
        }
      },
      "Iterate": "invoice"
    }
  ],
  "Outputs": ["orders", "invoices"]
}
```

Each named step is a node. The `orders` node runs first because `invoices` uses its
results. `Select` picks out the invoice IDs, and `Iterate` runs a `Get` for each distinct ID.
An order without an invoice ID stays in the order list and triggers no invoice lookup.

If three orders have different invoice IDs and a fourth has none, this takes one query
and three lookups in one client request. The response groups results by node. Each
invoice result has an `InputRefs` field that identifies the first order that supplied the ID.
If several orders share an invoice, use the invoice ID to match it to all of them.

### Choose how to pass a value between steps

- `FromInput` keeps the original DynamoDB type. A number stays a number.
- `StringTemplate` builds a string from string inputs. For example,
  `{"StringTemplate": "invoice#{number}"}` turns the string `301` into `invoice#301`.
- Set `Cardinality` to `ONE` for a single value. Use `MANY` with `Iterate` to repeat
  a step. A step can iterate over one input and use other single values alongside it.
- For missing values, `SKIP` omits the lookup. Use `ERROR` if the step requires an
  input. For a single value you can also use `NULL` where the operation accepts a null.

### Choose consistency and page size

| `ReadConsistency` | What you get |
| --- | --- |
| `EVENTUAL` | The default. You can read tables and global secondary indexes. |
| `STRONG` | Strongly consistent reads on the tables themselves. A request that reads an index is rejected. |
| `TRANSACTIONAL` | One snapshot for the whole page where supported. Use table reads for this mode. |

A sequence can combine `Get`, `BatchGet` and `Query`. By default it allows eight
steps, up to 100 lookups per step, 512 items read in total and a 4 MiB response.
Set `MaxFanoutPerStep` to limit how many lookups one step can trigger and
`MaxTotalReadItems` to limit how many items the sequence can read.

If the response includes `NextSequenceToken`, send the same request again with that
field set to the returned value. Keep the token unchanged. A transactional snapshot
covers one page. Data can change between pages.

### Optional indexers for related items

If you often use a string attribute as the key for a later read, you can declare it
as an indexer. You can still read the attribute normally. To search by that attribute
with `Query`, you need a table or secondary index that uses it as a key.

For the orders example, set `MaxIndexers` to `1` on `CreateTable` or `UpdateTable`.
Add `"Indexers": ["invoice_id"]` alongside `Item` in the `PutItem` request.
The first position is zero. To refer to that position, add
`"MappedKeySource": {"AttributeName": "invoice_id", "Indexer": 0}` alongside
`From` in the `invoice` input.

The table limit starts at zero and can only increase, up to 32. Each item can use
its own ordered list. A named attribute may be absent. If present, it must be a
non-empty, top-level string.

A replacement put without `Indexers` clears the list. An update without `Indexers`
preserves it. Supply a new list to replace it or `[]` to clear it while keeping
the attributes. In batches and transactions, put the list inside the individual
`PutRequest`, `Put` or `Update` action.

## Choose how long to keep history

Suppose the billing team needs a week to investigate an order. Enable a stream and
set `AuxStreamDurationHours` to `168` on `CreateTable` or `UpdateTable`. For a table
with a stream already enabled, send this `UpdateTable` request.

```json
{
  "TableName": "Orders",
  "AuxStreamDurationHours": 168
}
```

The default is 72 hours. Choose between 24 and 61,320 hours, or use `-1` to keep
history indefinitely. Longer windows use more storage. Extending the window cannot
recover changes that have already expired.

The same window applies to the table and its item history. Time to live (TTL)
controls when a live order expires. Its earlier versions and the record of its
deletion can remain readable after that. Saving a consumer's position does not
extend the window.

## Follow changes to orders

Use `GetStreamRecords` to see the complete item after each write. Start with the
oldest available records by sending just the table name and a page size.

```http
POST /storage
x-amz-target: DynamoDB_20120810.GetStreamRecords
content-type: application/x-amz-json-1.0
```

```json
{
  "TableName": "Orders",
  "Limit": 100
}
```

Each record includes `Keys`, `SequenceNumber` and `Item`. A deletion has a null
`Item`, so use `Keys` to identify the order. If you need the versions before and
after a change together, choose the `NEW_AND_OLD_IMAGES` view and use the standard
[DynamoDB Streams operations](dynamodb_parity.md#dynamodb-streams).

For table history, request 1 to 1,000 records at a time. A page can end earlier to
stay within the 8 MiB response limit.

1. Process the page and save the returned `LastEvaluatedKey`. Pass it back unchanged
   in the next request. Sequence numbers apply within a shard, so they cannot tell
   you where to resume across the whole table.
2. An empty page means you're caught up for now. Keep any key it returns so you can
   poll for new changes later.
3. If history expires before you catch up, reconcile the missing period before you
   resume. Deleting and recreating a table also starts a new history, even if you
   reuse the name.

### Follow several tables

The system stream keeps 24 hours of history across tables. Connect directly
to the Aux Storage service that owns the tables. The remote provider cannot
serve this stream.

Call `DynamoDB_20120810.DescribeSystemStream` with `{}` to obtain `SourceScope`.
Send that value to `GetStreamRecords` with `SystemStream` set to `true` and omit
`TableName`. Each record identifies its source in `SourceTableName`.

Save the returned `Checkpoint` with its `SourceScope` and supply both on the next
request. You can request up to 8,192 records. If you need to go back further than
24 hours, read the individual table's stream within its configured history window.
