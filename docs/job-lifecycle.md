# Job submission and lifecycle history

## Submit and retry

Send the same optional `Idempotency-Key` with every retry of one logical `POST /jobs`. Use an opaque random key for each new request. Keys are case-sensitive and allow 1–128 ASCII characters, starting with a letter or digit. Later characters can also include periods, underscores, colons and hyphens. Omit the header to submit a new job each time.

```http
POST /jobs
Content-Type: application/json
Idempotency-Key: example-submission-key

{"payload":{"operation":"synthetic-check","stages":[1,2]}}
```

The first accepted request returns `201 Created`. A retry with the same key and equivalent payload returns `201` with the original response body, including the original `pending` status and timestamps. Use `GET /jobs/{job_id}` for current status. Each HTTP request still gets its own correlation ID.

PostgreSQL compares payloads using JSONB equality. Object order and whitespace are immaterial, and equal JSON numbers such as `1` and `1.0` match. Array order and JSON value types matter. Key reuse with a different payload returns `409`. A malformed or repeated key header returns `400`. Job submission has a one-second database lock limit and a three-second limit per database statement. A database failure returns `503`. Retrying that request with the same key handles uncertain commit outcomes.

The database stores a key digest, job reference, and original acceptance metadata. Keys are retained with their jobs and have no automatic expiry. The API has no tenant or caller identity. Keys are scoped to job creation in this deployment and confer no authorization. Application logs and metrics omit the key and digest. PostgreSQL's unique constraint decides concurrent submissions. A rolled-back candidate can leave a gap in the job ID sequence.

## Read history

Use `GET /jobs/{job_id}/history?limit=20&after=0`. The endpoint accepts limits from 1 to 100. Results are ordered by event ID. Pass the returned `next_after` value to read the next page. A null cursor means there are no further events at the time of the query. An unknown job returns `404`. Jobs that predate the migration can have an empty history until their next recorded event.

Events cover acceptance, claims, success, retries, terminal failures, lease recovery, and successful SQS rearm or transfer back to PostgreSQL. Each state change and its event commit together. SQS retry dispatch is included in that transaction. Duplicate deliveries and stale completions add no events. Broker sends and dead-letter activity remain visible in the existing outbox and monitoring.

History omits job payloads, exception text, claim tokens, and receipt handles. The runtime can append history through its database role. The API can read it. Runtime roles cannot edit or delete existing entries. Database administrators remain inside the trust boundary.

## Migrate and verify

Revision `724a8fa945bd` adds two tables and leaves existing job and outbox rows intact. Stop writers before applying the migration. Verify the committed revision and grants, then start the matching API and workers. The existing readiness gates require the exact migration head. A downgrade is permitted only while both new tables are empty. After recording jobs or events, keep the schema and use a forward fix.

Run the focused checks only with the disposable runners.

```sh
.venv/bin/python -B -m scripts.test_disposable_postgres --suite job-lifecycle
.venv/bin/python -B -m scripts.test_sqs_stack --platform linux/arm64
.venv/bin/python -B -m scripts.test_release_local --suite recovery
```

The restore drill verifies replay and history against a second PostgreSQL cluster and a fresh local broker. The database backup contains the idempotency and history records. A retry can create a job again if it refers to an acceptance that occurred after the restored snapshot. External handlers still need their own idempotency for side effects, and this local drill does not establish live AWS behavior.
