# Why run the DynamoDB API on another database?

Suppose your shop already uses DynamoDB. When a customer opens an order, you look it up by
order number. When a warehouse asks what to pack next, you query an index of open orders.
You know the questions your application asks and the keys it needs to answer them.

Now you want to run the shop in a customer's own data centre. You can keep those requests
and change where the data lives. Aux Storage accepts DynamoDB requests and stores the data
in a database you choose.

## What can you keep?

You can keep using familiar operations such as `GetItem`, `Query` and `UpdateItem`. The same
condition that lets a warehouse mark an order as packed only if it's still open can travel
with the application. For supported requests, point your existing client at the Aux Storage
endpoint.

The appeal of this model is that you can see what a common request will read. Looking up
one order needs one key. Listing open orders for an account needs an index and a page size.
If a screen is slow, you can start by counting the pages and items it reads.

This works best when you know the questions in advance. If people regularly need to combine
data in new ways, SQL may suit them better. Choosing PostgreSQL as the storage engine still
gives the application a DynamoDB API.

## Where do you want to run it?

| What you need | A place to start |
| --- | --- |
| A self-contained copy of the application for a laptop or a single server | SQLite, Turso or RocksDB |
| A database managed by a team that already operates PostgreSQL | PostgreSQL |
| Storage distributed across several machines | FoundationDB |

The choice affects how you back up data, recover from a failure and handle load. Moving
between databases still takes a data migration. Keeping the same requests lets you plan
that work separately from changes to the application.

If you also use queues or notifications, check the [SQS](sqs_parity.md) and
[SNS](sns_parity.md) compatibility guides. Those services are optional.

## Is it worth operating yourself?

A managed service can be a good deal even when the bill looks high. With Aux Storage,
your team takes responsibility for controlling access, keeping backups, testing recovery,
monitoring performance and responding to outages. Include that time in the comparison.

For a busy service, start with a representative hour of traffic. Count the reads and writes,
the items in each batch and the indexes each write changes. Measure how long customers wait
during the busiest minutes. Price a deployment that can still meet those needs when a machine
fails. The [benchmark results](benchmarks.md) illustrate how much the mix of reads and
writes matters.

## What should you check before moving?

1. Compare the operations and options you use with the [DynamoDB compatibility guide](dynamodb_parity.md).
   Pay particular attention to conditions, transactions and streams.
2. Try one complete customer journey. For the shop, place an order, find it in the list of
   open orders, cancel it from a second session and check what happens when the warehouse
   tries to pack it.
3. Decide which requests must also work on AWS. Keep those requests within the shared API.
   [Aux Storage extensions](extensions.md) offer additional ways to read related records and
   retain history.
4. If you need writes in two regions, review [how replication handles conflicts](multi-region-replication.md).
   A check that prevents two people packing the same order in one region can succeed in both
   regions before either sees the other's update.
