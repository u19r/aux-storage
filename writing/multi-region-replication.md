# Using a table in two regions

You can pair a DynamoDB table with a copy in a second region. Once the pair is active,
applications can read and write in either region. Each region saves a write and the change
it needs to send together, then delivers that change in the background.

**A successful write can take time to appear in the other region.** If a customer places an
order in one region and immediately opens the confirmation page in the other, the order may
be missing. For an immediate confirmation, read from the region that accepted the order.

Pairing is optional for each table. Other tables, SQS queues and SNS topics stay regional.

## What can the application rely on?

| Question | What happens |
| --- | --- |
| Will a strongly consistent read show the latest change from either region? | It shows what has committed in the region you read. A change from the other region may still be on its way. |
| Can the same conditional update succeed twice? | Yes. Each region checks its own copy. |
| Will all the items in a transaction appear together? | They commit together in the region that accepts the transaction. The other region can see the items separately. |
| What if a change arrives twice? | The receiving region recognises a repeat and avoids applying the same change twice. |
| What if the client times out? | The write may have committed. Check the outcome in the original region. Transaction tokens only protect retries in that region. |

## When both regions change the same order

Suppose two warehouses see order 1001 as open. One marks it as packed while the other
cancels it. Both updates can pass a condition that checks for an open order.

The regions eventually agree on **one complete version** of the order. They keep the
version with the later timestamp, using the higher configured region rank to break a tie.
Even if the warehouses changed different fields, the winning version replaces the whole
item. Two independent increments of a counter from 4 to 5 can therefore leave you with 5.

If packing and cancellation must be mutually exclusive, send both decisions for a given
order to the same region and make them conditional on the order still being open.

### Why clocks matter

Say the clock in region A is 100 milliseconds ahead of region B and delivery takes
30 milliseconds. Region A updates an order. Ten milliseconds later, before that change
arrives, region B updates the same order. A's timestamp is still 90 milliseconds ahead,
so A's version wins even though B wrote later in real time.

Once B has received A's version, a new update in B to that version gets a later timestamp
even if B's clock is still behind. Keeping the clocks close reduces the risk of surprising
outcomes when the regions write independently.

A delete also competes with writes. An older change arriving late cannot bring a deleted
item back. A newer write can recreate it. When an item expires, the deletion applies to
the expired version and leaves a newer version intact.

## Pair a table

1. Configure both regions with the same two region names, addresses and distinct positive
   ranks. In each region, select its own name and listening address. Restrict access to the
   replication connection to the trusted peer.
2. Enable a stream on the source table and wait for it to become active. The table must
   have no existing replica, and the destination must have no table with the same name.
3. Send `UpdateTable` to the source region. In this example the destination is named `west`.

```json
{
  "TableName": "Orders",
  "ReplicaUpdates": [
    { "Create": { "RegionName": "west" } }
  ]
}
```

Use `DescribeTable` to check the destination under `Replicas`. During `CREATING`, the source
copies existing orders and records changes made while the copy runs. Reads in the
destination can report that the table does not exist until the replica is `ACTIVE`.
The table reports `EVENTUAL` for `MultiRegionConsistency`.

Later changes to global secondary indexes, time to live (TTL) settings and stream views
apply only in the region where you make them. Configure each region separately. A TTL
deletion travels to the other region like any other deletion.

## If replication falls behind

There is no fixed delivery deadline. During an outage each region keeps retrying and holds
the history its peer still needs. Watch available storage as the backlog grows. A long
outage does not automatically separate the tables.

The `storage.regional.lag_ms` metric shows the age in milliseconds of the oldest unsent
change across the pairs recently handled on that connection. The `regional.lag.alert`
message names the table when the delay exceeds `lag_alert_ms`. Look for
`regional.lag.recovered` when the delay falls back below the threshold.

## Separate the tables

Both tables keep their data and become independent. The region you name in the
`Delete` request determines which changes can still arrive.

**For a planned separation**, send `UpdateTable` with the other region's name.
For example, send this request from `east` to remove `west`.

```json
{
  "TableName": "Orders",
  "ReplicaUpdates": [
    { "Delete": { "RegionName": "west" } }
  ]
}
```

The other region must be reachable. It stops accepting writes and finishes sending its
changes to the requesting region. Changes still waiting to travel in the opposite
direction can be lost from the other copy. If you need matching copies, pause writes and
check both tables before separating them. `DescribeTable` shows `DELETING` during removal.

**To force separation**, name the region receiving your request. For example, send the
request to `east` with `RegionName` set to `east`. This immediately ends replication there.
**Pending changes in either direction can be lost.** If the other region was unreachable,
it stays paired and keeps retaining history. Force separation there too when it returns.

After restoring a paired table from a backup, end the restored pairing before reopening
traffic. To start a new pair, choose which copy to keep as the source and make sure the
destination name is available.
