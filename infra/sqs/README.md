# Local SQS transport

The API still stores jobs and results in PostgreSQL. Setting `JOB_QUEUE_TRANSPORT=sqs-local` in a verified disposable stack writes a small notification alongside each accepted job in the same database transaction. The relay copies the notification to ElasticMQ. The SQS worker uses it to find and claim the job in PostgreSQL. The default worker continues to claim jobs submitted through the PostgreSQL route.

## Verify locally

From the repository root, use a local Docker context with Buildx and Compose V2.

```sh
uv run --locked --no-sync python -B -m scripts.test_sqs_stack --platform linux/arm64
```

Use `linux/amd64` on an amd64 Docker host. The runner uses the Dockerfile's `OPERATIONS_SQS=1` build argument to install the pinned `sqs` extra. It checks ownership, database identity, the migration result and the internal Docker network before starting the relevant services. The runner creates a source queue and dead-letter queue per test run. The broker has a read-only image, runs as a non-root user, and has CPU, memory and PID limits. The runner supplies fixed synthetic SDK credentials, one fixed private broker endpoint, and the disposable database configuration. It leaves the development Compose file and PostgreSQL volumes outside the test.

## What happens during failures

| Failure | Recovery |
| --- | --- |
| PostgreSQL rejects an API transaction | The job and its notification both roll back. |
| The relay crashes while publishing | Its database reservation expires. Another relay may send the same event again. |
| A worker loses its lease | A relay or SQS worker sweeps expired PostgreSQL claims even if the old message is missing. The job retries with a new dispatch generation or ends in `failed` when it has used all three job attempts. |
| The worker commits and dies before deleting the message | Another worker checks the committed job state before acknowledging the redelivery. A stale claim cannot overwrite a committed result. |
| Broker sends keep failing | The relay backs off and parks the event after eight attempts. An operator can rearm the event without increasing the job's attempt budget. |
| A delivery is malformed or unknown | The worker leaves it for broker redrive to the dead-letter queue after eight receives. |

The PostgreSQL job lease is 30 seconds. Broker visibility is 60 seconds. PostgreSQL checks the claim token, dispatch generation, and current database time before writing an outcome. The worker acknowledges a delivery after the database confirms a new outcome or confirms that the delivery is obsolete.

The disposable migration role owns the schema and grants application access during the migration transaction. The runtime can read the committed revision and update jobs and outbox records with explicit grants. The relay and consumer verify the schema revision on the guarded database before each sweep and broker operation.

## Inspect local monitoring

The release recovery runner enables the private SQS monitoring profile. Prometheus discovers each consumer and the relay on the run-owned network. The singleton sampler caches the count and age of due outbox events, parked events, and approximate source and dead-letter depths. Scrapes do not query PostgreSQL or the broker. Unavailable data is omitted and reported separately from an empty queue.

Look for `SqsDispatchStalled` when dispatch stops, `SqsOutboxParked` when the send budget is exhausted, `SqsDeadLetterNonempty` when a delivery needs inspection, and `SqsTelemetryUnavailable` when one of the samples is missing or stale. Alerts evaluate locally in the collector. The profile publishes no host ports and sends no notifications outside the stack.

## Inspect and recover a disposable run

Run these commands only inside an ownership-verified application container for that run. The CLI requires the disposable PostgreSQL identity before database operations.

```sh
python -m cloud_native_operations_platform.sqs_transport status
python -m cloud_native_operations_platform.sqs_transport rearm <event-uuid>
python -m cloud_native_operations_platform.sqs_transport transfer <job-id>
```

`status` reports outbox states, the age of the oldest due notification, eligible event IDs, and the broker's approximate dead-letter depth when available. Fix or reprovision the local broker before rearming. You can rearm an eligible parked event or a sent event whose pending job has been waiting at least two minutes. Each event allows three manual replays. If the broker restarts and loses its queues, run the guarded CLI with `provision` to restore the source and dead-letter queues before replaying eligible notifications.

To move a pending job back to PostgreSQL, pause the relay and consumers and let in-flight claims settle. Keep a recovery process running long enough to sweep expired claims. Then run `transfer` for each pending job and use the PostgreSQL worker. Transfer preserves the scheduled availability and the attempt count. Any later delivery for the old SQS generation is obsolete. The migration refuses to downgrade while outbox data or SQS jobs exist.

## Scope

The implementation tests Standard SQS behavior on ElasticMQ. Broker queues and dead-letter contents are disposable. The database keeps the durable job and outbox records, and replay is operator-driven. The worker fences writes to PostgreSQL; a future handler that calls another system would need its own idempotency strategy. The tested configuration uses synthetic credentials and private local networking. The default transport uses PostgreSQL. The separate AWS exercise verified the managed SQS success path and redrive configuration. Deliberate dead-letter redrive and cloud failure recovery are outside that exercise. [AWS acceptance results](../../docs/local-release.md#sydney-live-aws-acceptance--9-december-2026)

The [local release runbook](../../docs/local-release.md) covers restoring jobs and outbox history into a new disposable cluster. A restored database needs its own broker and replay decisions.
