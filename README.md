# Cloud-Native Operations Platform

A background-job service built with FastAPI, PostgreSQL, and independent workers. It demonstrates how to accept a job durably, retry a submission after an interrupted request, recover abandoned work, and trace the outcome through an append-only history.

**Example use case.** An internal data-import service can accept a request immediately and fingerprint its metadata in the background. The sample worker counts the top-level JSON fields and computes a SHA-256 digest. Operators can check progress and inspect the committed result, and callers can retry a submission using the same idempotency key.

[Quick start](#quick-start) · [Architecture](#architecture) · [Engineering evidence](#engineering-evidence) · [Documentation](#documentation) · [Licensing](#licensing)

## Quick start

Use Python 3.14, uv, Docker Compose V2, and curl. Start from a fresh checkout with ports 5432 and 8000 free. Use synthetic data and keep the API on loopback.

### 1. Start PostgreSQL and the API

From the repository root in the first terminal, sync dependencies and prepare the local configuration.

```sh
uv sync --locked
test -e .env || cp .env.example .env
```

Before starting PostgreSQL, replace `change-me` in both `POSTGRES_PASSWORD` and `DATABASE_URL` in `.env` with the same local-only, URL-safe password. The example uses a dedicated Compose project and the default PostgreSQL queue. Use the same checkout in both terminals and clear any inherited database or queue settings that would override `.env`.

```sh
docker compose -p operations-portfolio up -d --wait db &&
uv run --locked --no-sync alembic upgrade head &&
uv run --locked --no-sync uvicorn cloud_native_operations_platform.main:app \
  --host 127.0.0.1 --port 8000 --no-access-log
```

### 2. Submit and process one job

In a second terminal at the repository root, confirm readiness and submit synthetic import metadata. The response contains a job ID and the initial `pending` status. Reuse the same key if you retry that submission.

```sh
api=http://127.0.0.1:8000
curl -fsS "$api/ready"

key=$(uv run --locked --no-sync python -c 'from uuid import uuid4; print(uuid4())')
accepted=$(curl -fsS "$api/jobs" \
  -H 'Content-Type: application/json' \
  -H "Idempotency-Key: $key" \
  --data '{"payload":{"source":"inventory-demo","records":42}}')
printf '%s\n' "$accepted"
job_id=$(printf '%s\n' "$accepted" | \
  uv run --locked --no-sync python -c 'import json, sys; print(json.load(sys.stdin)["id"])')

uv run --locked --no-sync python -m cloud_native_operations_platform.worker --once
```

On the fresh queue, the worker claims the submitted job, commits the summary, and exits. `--once` processes at most one eligible job.

### 3. Check status, history, and the result

```sh
curl -fsS "$api/jobs/$job_id"
curl -fsS "$api/jobs/$job_id/history"
```

Expect `status: succeeded` and a history showing acceptance, claim, and success. The API returns status and the original payload. The computed result is stored in PostgreSQL. Read it using the Compose database container’s built-in `psql`.

```sh
docker compose -p operations-portfolio exec -T db sh -c \
  'exec psql -X -qAt -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v job_id="$1"' \
  sh "$job_id" <<'SQL'
BEGIN READ ONLY;
SELECT result FROM public.jobs WHERE id = :'job_id' AND status = 'succeeded';
COMMIT;
SQL
```

The stored result for this payload is equivalent to the following JSON.

```json
{
  "key_count": 2,
  "sha256": "41abfd4cc7a6bce7a4ebbafbeddae01d21cab2e11f9edb2b62bbcaa8e6947d9a"
}
```

To stop the demo, press Ctrl+C in the API terminal and run `docker compose -p operations-portfolio stop db`. The database volume keeps the job and its history. For port conflicts and disposable test commands, see the [local development guide](docs/local-development.md).

## Architecture

```mermaid
flowchart TD
    Client["Client"] -->|"Submit or read a job"| API["FastAPI"]
    API -->|"Commit acceptance"| DB[("PostgreSQL<br/>Jobs, idempotency keys, history, outbox")]
    DB <-->|"Claim and commit"| Direct["PostgreSQL worker<br/>Default"]
    DB -->|"Read committed outbox"| Relay["Outbox relay"]
    Relay -->|"Publish notification"| Queue["Optional SQS transport<br/>Local ElasticMQ or managed SQS"]
    Queue -->|"Deliver notification"| Consumer["SQS consumer"]
    Consumer -->|"Claim and commit"| DB
```

PostgreSQL commits acceptance, the idempotency key, history, and any outbox notification in one transaction. A worker lease allows recovery after a process stops, and only the current claim can commit an outcome. With SQS enabled, a consumer acknowledges a notification after it verifies that the outcome committed or the notification is obsolete. Structured logs, private Prometheus metrics, and optional local traces expose what happened. [Job lifecycle](docs/job-lifecycle.md) · [Observability](docs/local-development.md#observe-the-api-worker-and-queue) · [Distributed tracing](docs/distributed-tracing.md)

## Engineering evidence

![Recorded PostgreSQL, Terraform and managed SQS verification, with local benchmark throughput](docs/assets/validation-summary.svg)

| Exercise | Recorded result |
| --- | --- |
| Hosted validation for the AWS-tested revision | 118 PostgreSQL checks, 19 Terraform mock plans, and 83 managed SQS tests passed. |
| Local ARM64 benchmark, 2 December 2026 | 8,880 synthetic jobs completed. At concurrency 16 with two workers, median throughput was 13.34 jobs/s on PostgreSQL and 15.01 jobs/s on ElasticMQ. |
| Local recovery and Kubernetes | Compose verified readiness through a database restart, and the recovery drill verified backup, restore, and replay. Helm lint, rendering, and all three Kubernetes functional cases passed. The final Docker inventory guard failed after the built-in bridge network ID changed. Its cause remains unconfirmed. |
| Sydney AWS acceptance, 9 December 2026 | A digest-pinned ARM64 image on ECS Fargate used private RDS PostgreSQL with hostname-verified TLS and managed SQS. One synthetic job committed on its first attempt. SQS recorded one send, receive, and delete. Cleanup removed 46 resources and left empty Terraform state. |

[Validation methods and measurements](docs/local-release.md) · [AWS release sequence and acceptance limits](docs/local-release.md#sydney-live-aws-acceptance--9-december-2026)

### Scope and limits

The API is intended for trusted synthetic workloads. It has no authentication, authorization, or rate limiting. The 30-second lease can let a handler run again after a stall. Handlers with external side effects need their own idempotency controls.

The benchmark measures local synthetic work. The AWS exercise covered a successful job and verified redrive configuration. Cloud failure recovery, deliberate dead-letter redrive, and production capacity require separate validation. Recorded image findings remain open. [Worker limits](docs/local-development.md#worker-limitations-and-rollout-checks) · [Security and acceptance limits](docs/local-release.md#security-and-acceptance-limits)

## Documentation

| Topic | Guide |
| --- | --- |
| Local setup, disposable tests, and metrics | [Local development](docs/local-development.md) |
| API contract and history | [Job lifecycle](docs/job-lifecycle.md) |
| Alternative queue and deployment | [Local SQS](infra/sqs/README.md) · [Local Kubernetes](infra/kubernetes/README.md) |
| Cloud configuration and release controls | [AWS demo design](infra/terraform/demo/README.md) · [Gated release delivery](docs/release-delivery.md) |

## Licensing

Copyright © 2026 Kanishka Abeygunawardena. All rights reserved for project-owned material. Third-party material remains subject to its own license terms. [Licensing and distribution](docs/licensing.md) · [Third-party notices](THIRD_PARTY_NOTICES.md)
