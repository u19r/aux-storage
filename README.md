# Aux Storage

Aux Storage serves DynamoDB, SQS and SNS APIs from one process. Applications can
also use the Rust libraries directly. Choose SQLite, Turso, PostgreSQL, RocksDB
or FoundationDB as the backing store.

Check the compatibility tables before switching an existing application.

| Service | Default route | What the table covers |
| --- | --- | --- |
| [DynamoDB and Streams](writing/dynamodb_parity.md) | `/storage` | Tables, indexes, transactions, expressions, streams and limits |
| [SQS](writing/sqs_parity.md) | `/queue` | Standard queues, visibility, polling, dead letters and batches |
| [SNS](writing/sns_parity.md) | `/pubsub` | Standard topics, subscriptions, filtering and delivery |

## Quick start

With Rust and `just` installed, run a local SQLite service on port 3000.
The example binds to loopback and enables all three routes.

```sh
just run-local -- --storage sqlite --db-path ./storage.sqlite \
  --overrides 'http.bind_addr=127.0.0.1:3000,queue.enabled=true,pubsub.enabled=true'
```

From a second terminal, list the tables in the new database.

```sh
curl -sS http://127.0.0.1:3000/storage \
  -H 'Content-Type: application/x-amz-json-1.0' \
  -H 'X-Amz-Target: DynamoDB_20120810.ListTables' \
  -d '{}'
```

The response includes an empty `TableNames` array. The same settings can be
saved as `storage-api.json` and loaded with `just run-local -- --config storage-api.json`.

```json
{
  "http": { "bind_addr": "127.0.0.1:3000" },
  "features": { "backends": { "sqlite": { "db_path": "./storage.sqlite" } } },
  "queue": { "enabled": true },
  "pubsub": { "enabled": true }
}
```

## Configuration

The default build includes SQLite. For a different backend, select the feature
before `--` and pass the server options after it. The configuration guide has
a [PostgreSQL example](CONFIGURATION.md#runtime-service).

The three routes share the backend selected by `features.backends`. Queue and
topic routes default to off. The `remote` feature connects to another Aux
Storage service. It cannot host the queue or topic routes.

See [configuration](CONFIGURATION.md) for backend settings, secrets, limits and
configuration precedence. See [observability](OBSERVABILITY.md) for health checks
and metrics. Run `just --list` to see the commands available in this checkout.

## Networking security boundary

Aux Storage accepts requests without authenticating the caller. The default
listener binds to `0.0.0.0:8080` and exposes `/metrics`. Restrict access to
trusted clients using private networking, security groups or an authenticating
proxy. Disable metrics with `features.metrics.enabled=false` if the endpoint
cannot be protected.

Replication peers and HTTP subscription endpoints can use private addresses and
plain HTTP. Restrict who may configure these destinations and where the service
can connect. Enforce transport security at the network boundary.

## Extensions and deployment

- [DynamoDB extensions](writing/extensions.md) explains how to retrieve an item's
  key alongside a projection, combine dependent reads and choose stream retention.
- [Multi-region replication](writing/multi-region-replication.md) covers what
  happens when two regions change the same item.
- [Benchmarks](writing/benchmarks.md) compares latency and throughput under
  different mixes of reads and writes.

## Embedding in Rust

Applications can depend on the [storage library](crates/storage/README.md),
[HTTP API](crates/storage-api/README.md), queue or pubsub crate directly. For
a local checkout alongside the application, use path dependencies.

```toml
[dependencies]
storage = { path = "../aux-storage/crates/storage" }
queue = { path = "../aux-storage/crates/queue" }
pubsub = { path = "../aux-storage/crates/pubsub" }
```
