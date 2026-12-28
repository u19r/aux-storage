# Configuration Examples

This directory is reserved for checked-in storage service configuration examples.

Keep examples here focused on:

- standalone `storage-api` processes;
- queue and stream service configuration where those services need files;
- backend selection for SQLite, Turso, Postgres, RocksDB, and FoundationDB;
- local development and container examples used by this repository's tests.

Do not add downstream application configuration here.

## Local durable execution with FoundationDB

[The execution example](dev/foundationdb/execution.json) uses loopback listeners and
a dedicated local database. Set `cluster_file` to the path of its cluster file.
The example uses the `bench/` prefix. Use a fresh database for each comparison.

The [benchmark profile](dev/foundationdb/execution.json)
starts at 1,020 concurrent storage attempts and permits 1,024 queued attempts.
The 40,800 operations/s setting initializes the controller for a sudden load.
It is not a throughput measurement. The 25 ms latency estimate sets the initial
congestion threshold at 30 ms. The queue wait remains bounded at 25 ms.
Adaptive backoff and four recovery slots remain active. These settings apply
to every workload sharing this connection. Use a dedicated benchmark database.

For an HTTP/2 endpoint that distributes connections across four worker processes,
set `execution.endpoint_http2_connections` to `4` and start the benchmark app
with `NODE_PROCESSES=4`. The default is one. Each endpoint rotates requests
across independent clients, capped by `endpoint_in_flight`. All clients share
that limit. More clients use extra sockets and TLS state. A single worker
can still saturate its event loop regardless of the number of connections.

### Multiple FoundationDB client threads in one process

For a dedicated Linux server with the FoundationDB 7.4 client, set these
environment variables on the Aux service before startup. Adjust the path to
the installed, trusted client library matching the linked library.

```sh
FDB_NETWORK_OPTION_EXTERNAL_CLIENT_LIBRARY=/usr/lib/libfdb_c.so
FDB_NETWORK_OPTION_CLIENT_THREADS_PER_VERSION=4
```

FoundationDB loads an external client for each worker. Aux opens a database
handle per worker and checks the active thread indexes before serving requests.
It distributes native attempts across those handles. All reads and writes in
one attempt stay on the chosen handle. Watches and inspection use the first
handle. All workers share the process's admission limits. Each additional
client has its own connections and caches, so check CPU and memory under load.
Omit both settings for the default single client.
