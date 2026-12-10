# Local development and verification

Start with the [quick start](../README.md#quick-start) for one synthetic job. Use this guide to configure local development or exercise the disposable integration profiles.

## Local setup and port conflicts

Use Python 3.14, uv, and Docker Compose. From the repository root, sync the locked dependencies and create a local configuration only if one is missing.

```sh
uv sync --locked
test -e .env || cp .env.example .env
```

Set the local PostgreSQL credentials in `.env`. The app's `DATABASE_URL` should use the `postgresql+psycopg` driver and point to the local `operations` database. Keep the file private.

Start a dedicated development database with `docker compose -p operations-portfolio up -d --wait db`. This binds PostgreSQL to `127.0.0.1:5432`. If another service owns that port, choose a different host port in Compose and update your local `DATABASE_URL` to match. Verify the connection points to the database for this checkout before applying migrations.

```sh
uv run --locked --no-sync alembic current
uv run --locked --no-sync alembic upgrade head
uv run --locked --no-sync uvicorn cloud_native_operations_platform.main:app --host 127.0.0.1 --no-access-log
```

Open `http://127.0.0.1:8000/docs` to use the API. `GET /health` checks process liveness and `GET /ready` checks that PostgreSQL is reachable at the expected migration revision.

## Run the Jobs API integration tests

Use the disposable runner for integration tests. It creates an isolated `operations_test` database and applies the migrations through a verified connection.

```sh
uv run --locked --no-sync python -B -m scripts.test_disposable_postgres --suite rollback
```

Each test uses a connection-local temporary copy of the migrated `jobs` table with its own identity sequence, leaving existing rows and the permanent sequence untouched. The FastAPI database dependency uses a new savepoint-backed SQLAlchemy session per request, so a create can be read through a subsequent request. The outer transaction rolls back at test teardown. HTTPX sends requests directly to the FastAPI app through ASGI.

## Verify durable PostgreSQL commits

With Docker running in a local Unix-socket context, run the disposable suite from the repository root.

```sh
uv sync --locked
uv run --locked --no-sync python -B -m scripts.test_disposable_postgres --suite durable
```

The runner creates a fresh PostgreSQL 18 container, bridge network, and volume. It generates credentials for each run, publishes a Docker-assigned IPv4 loopback port distinct from 5432, and verifies Docker ownership and the live PostgreSQL cluster identifier. Alembic migrates through the verified connection. A fresh connection confirms the migration is committed before pytest starts. The tests verify a real API commit in `public.jobs` after the writer connection closes, and confirm that a rolled-back insert stays absent from a separate connection.

The runner removes only the container, network, and volume whose IDs and labels it verifies as belonging to its run. If cleanup reports an ownership or Docker error, inspect the reported run name and its labels before removing anything. Keep existing databases and their Docker volumes outside the test run.

An early validation checkpoint passed 21 API tests and 16 disposable PostgreSQL tests locally and in GitHub Actions. The durable suite covers connection closure and rollback. PostgreSQL restart and crash recovery are outside its scope.

## Verify the background worker

The API inserts a job and immediately returns its original `pending` snapshot. A separate Python worker claims eligible jobs from PostgreSQL. The existing API fields and endpoints stay the same, and reads also report `running`, `succeeded`, or `failed`.

The worker summarizes the payload by counting its top-level keys and computing a SHA-256 fingerprint. It processes at most 1 MiB of PostgreSQL JSON text per job. It stores the result with the success status in one transaction. A claim expires after 30 seconds. Temporary failures and expired claims use up an attempt and can retry after 5 and 10 seconds. After the third unsuccessful attempt, or a permanent failure, the job stays in `failed` with an error code. A stalled worker can repeat the calculation, and only the current claim can save an outcome.

The worker entry point is `python -m cloud_native_operations_platform.worker`. It uses a migrated database specified by the application configuration. `--once` checks for expired claims and handles at most one job. For local verification, use the commands below and keep persistent databases outside the disposable suite.

```sh
uv run --locked --no-sync python -m cloud_native_operations_platform.worker --help
uv run --locked --no-sync python -B -m scripts.test_disposable_postgres --suite worker
```

The worker stops claiming new jobs on SIGINT or SIGTERM and finishes a claimed job if it can. Abandoned claims can be picked up after expiry. PostgreSQL limits lock waits to 1 second, statements to 3 seconds, and idle queue transactions to 5 seconds. Structured worker logs include job IDs, attempts, and outcomes.

The crash-recovery test sends SIGKILL after the first worker commits its claim. A second process waits for PostgreSQL to expire the original lease, retries the job, and saves one successful outcome. A later worker pass confirms the completed row stays unchanged.

### Worker limitations and rollout checks

- **Fixed lease.** The 30-second lease has no renewal. If a job runs longer, another worker can repeat the work after expiry. Only the current claim can save the outcome. The sample handler is bounded and has no external side effects.
- **Downgrade data loss.** Downgrading revision `8d931afb0c42` keeps the original job columns but drops results, attempt counts, retry and lease state, error codes, and completion timestamps. Stop workers and save that metadata before any approved downgrade.
- **Default CLI configuration.** The disposable Compose smoke test uses the normal worker CLI and its own configured connection. Production network and credential configuration require separate deployment verification.

GitHub Actions uses locked Python 3.14 dependencies and a fresh loopback PostgreSQL instance for each of the rollback, durable, and worker suites. The worker suite also upgrades a seeded job on another verified disposable instance. All suites run with warnings treated as errors.

## Verify the containerized API and worker

The Dockerfile builds one non-root image for the API, worker, and one-shot Alembic migrator. It pins Python and uv by multi-architecture image digest and installs production dependencies from `uv.lock`. The runtime contains the installed app and migrations. The build context allowlist keeps local configuration, Git data, tests, and caches out of the image.

Run the smoke test from the repository root with Docker running in a local context.

```sh
uv run --locked --no-sync python -B -m scripts.test_container_stack --platform linux/arm64
```

Use `linux/amd64` on an amd64 Docker host. The runner loads the image into the local Docker engine, reports its architecture, size, and build times, and starts a separate stack defined in `compose.integration.yaml`. It generates runtime credentials and verifies the project, network, volume, and loopback ports. All application containers require the expected PostgreSQL system identifier, database name, and role. The identity probe uses autocommit for its read so Alembic can start and commit its own migration transaction. Generated credentials stay out of build layers and are never printed. Docker daemon administrators can inspect runtime environment variables.

The runner explicitly selects the current Docker context's Buildx builder. It requires one running node with the Docker driver, the same local Unix socket or context endpoint, and support for the requested platform.

The runner starts PostgreSQL with plain `docker compose start db` and checks the verified container's health for up to 30 seconds. This works with Compose 2.38.2, which lacks the wait flags on `start`. On failure, the runner reports only the exit code or normalized container and health states.

The smoke test runs the migrator once, posts a job by HTTP, and verifies that the normal worker container commits its result. It stops the worker and confirms a clean exit. It also stops and restarts the disposable database to check `/ready` before, during, and after an outage. `/health` continues to report that the API is alive. Separate negative runs confirm that a missing or wrong database identity and a rejected password block application startup after migration fails. A separate test starts the API and worker directly with the wrong database identity on a migrated cluster. The API rejects database requests, the worker exits, and the queued job stays unchanged. Another test changes only the disposable database's migration revision marker and verifies that `/ready` rejects it until the expected marker is restored.

## Observe the API, worker, and queue

The API and worker emit JSON events with UTC timestamps. Start with the API response's `X-Request-ID`. Find the corresponding `job_accepted` event, then use its `job_id` to find worker events. Acceptance, claim, retry, completion, and lease recovery events follow the database commit. A lost lease or an unconfirmed write has its own outcome. Request paths are route templates, and failure events use fixed error codes. Keep the Uvicorn access log disabled when starting the API.

Run the local demo with the same ownership-checked disposable runner used for the container smoke tests:

```bash
uv run --locked --no-sync python -B -m scripts.test_container_stack --platform linux/arm64 --observability
```

Use `linux/amd64` on AMD64. The demo submits and completes a job, stops and restarts disposable PostgreSQL, and verifies readiness and alert recovery. It runs `promtool`, reports point-in-time container resource usage, and shuts down the API, worker, sampler, and collector. The overlay publishes only the Prometheus UI on an assigned loopback port. Metrics on container port 9100 stay on the run-owned network. The collector has a 0.5 CPU, 512 MiB memory, 64 PID, and 256 MiB temporary storage limit. Its retention targets are 24 hours or 128 MB, and the temporary storage is discarded at teardown. App and monitoring container logs use bounded non-blocking Docker logging in the overlay.

| To investigate | Look at |
| --- | --- |
| Slow or failing job requests | `operations_http_duration_seconds` and `operations_http_requests_total` grouped by route, method, or status class |
| A job that was retried or lost its lease | `operations_worker_claims_total`, `operations_worker_outcomes_total`, and `operations_worker_expired_leases_total`. A recovered lease may also produce a retry or failure, so view these counters independently. |
| Slow queue progress | `operations_queue_jobs` and `operations_queue_oldest_runnable_seconds`. Delayed retries are separate from work that is currently runnable. |
| A database or sampler outage | `operations_database_available`, `operations_queue_sample_available`, and `operations_queue_last_success_timestamp_seconds`. An empty snapshot has zeros. Unavailable or stale snapshots omit the queue values. |

The API and worker each expose process-local counters when their private listener is enabled with `METRICS_PORT`. The listener binds to loopback outside guarded Compose mode. Run one application process per container and scale by adding containers. Prometheus discovers each container so rates can be summed across replicas after calculating them per process. Queue gauges are exposed by exactly one separately named sampler per disposable project. It verifies the disposable database identity, uses a read-only connection and PostgreSQL time, and refreshes the cached snapshot every 15 seconds. Scrapes serve memory only. The sampler omits expired snapshots after 45 seconds and uses bounded connection, statement, and lock timeouts. The named sampler is intentionally a singleton when the API or worker scales.

Each private metrics listener serves one connection at a time. A client that keeps sending an incomplete request can delay other scrapes. An idle connection times out after one second, and listener shutdown closes an active connection. Job processing continues independently.

Collector alerts cover unreachable targets, verified database outage, unavailable queue samples, and old runnable work. They are visible locally without an external notification service. With low traffic, counters and age are better context than percentages alone. A process crash can lose metrics since the last scrape. PostgreSQL remains the source of truth for committed outcomes. Exact queue counts can get more expensive with a large active queue. The current sampler is restricted to the verified disposable stack. For ECS or Kubernetes, use private scrape targets and plan one explicitly managed sampler per database.

Cleanup starts only after the runner verifies that the project and image tag are unused. If that check finds existing resources or cannot finish, the runner leaves those resources alone. It removes only Docker resources that it can attribute to its own run. It leaves `compose.yaml`, its named volume, and both existing databases outside the test. The local smoke run loads images into Docker without publishing them. The runner supports Linux AMD64 as well.

## Additional profiles

- [Local SQS with ElasticMQ](../infra/sqs/README.md)
- [Local Kubernetes with kind and Helm](../infra/kubernetes/README.md)
- [Recovery, benchmark, and release validation](local-release.md)
- [Job API and history](job-lifecycle.md)
