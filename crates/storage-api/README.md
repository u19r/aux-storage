# storage-api

`storage-api` exposes DynamoDB-compatible operations at `POST /storage`. With
`queue.enabled` or `pubsub.enabled`, the [service host](src/service_host.rs) also mounts
SQS at `/queue` or SNS at `/pubsub` on the same backend.

## Request flow

The [router](src/router.rs) mounts the configured paths. The
[DynamoDB route](src/routes/dynamodb/endpoint.rs) selects an operation from `x-amz-target`,
decodes the request and calls [DatabaseManager](../storage/src/database_manager/mod.rs).
It maps the result or error to the service protocol.

Keep request types, route behavior, OpenAPI annotations, and response tests consistent.
The generated OpenAPI contracts are [JSON](openapi-storage-api.json) and
[YAML](openapi-storage-api.yaml).

## Configuration and access

See the workspace [configuration guide](../../CONFIGURATION.md) for launch settings.
Inbound API and metrics requests have no application-layer authentication. Restrict access
with private ingress, security groups, or an authenticating proxy.

Route tests exercise operation dispatch and protocol errors. Integration tests exercise
complete HTTP flows against configured native and remote providers.
