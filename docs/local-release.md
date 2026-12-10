# Engineering validation results

The API commits accepted jobs to PostgreSQL. The default worker claims them directly. In the disposable SQS profile, job creation commits a notification to the outbox in the same transaction. The relay publishes it to ElasticMQ, and the consumer claims and finishes the job in PostgreSQL. The consumer acknowledges a delivery after confirming the committed outcome or confirming that the delivery is obsolete.

Fencing protects the committed result. A fixed 30-second lease still permits a handler to run again after a stall. Handlers with external side effects need their own idempotency controls. Outbox history is retained and replay is operator-driven.

```mermaid
flowchart LR
    Client["Synthetic client"] --> API["FastAPI"]
    API --> PG["PostgreSQL jobs and outbox"]
    PG --> Default["Default PostgreSQL worker"]
    Default --> PG
    PG --> Relay["Optional SQS relay"]
    Relay --> Broker["ElasticMQ"]
    Broker --> Worker["Optional SQS worker"]
    Worker --> PG
    PG -. "cached queue sample" .-> Monitoring["Private Prometheus"]
    Broker -. "cached broker sample" .-> Monitoring
```

## Sydney live AWS acceptance — 9 December 2026

The live exercise verified the managed SQS path in Sydney (`ap-southeast-2`) with one synthetic job and HTTP over loopback within its ECS task. Hosted validation of the application revision used for the exercise passed 118 PostgreSQL checks, 19 Terraform mock plans, and 83 managed SQS tests, plus launcher, release adapter, and disposable database checks. The local and ECR image index, ARM64 manifest, and config were matched by digest before launch.

Both images passed the runtime guard as UID/GID `10001:10001` in network-disabled, read-only containers. All five revision scripts and three supporting files matched the source. The migration directory was readable and the only Alembic head was `c9a70f16b842`. All six Debian pins and 39 locked Python runtime packages matched. The overlay’s three RDS CA fingerprints matched, and strict Docker inventory verification passed.

| Live acceptance criterion | Observed result |
| --- | --- |
| Scoped foundation | Terraform added 42 run-owned resources with zero changes or destroys. Live checks verified private RDS with TLS required, no inbound task security group rules, scoped IAM, and both encrypted HTTPS-only queues. EC2 verified that a stray subnet entry in the tag index did not correspond to an existing resource. |
| Immutable publication and scan | The first push timed out awaiting a response while committing a layer. Before retry, authenticated registry access succeeded, ten of thirteen layer digests were available, including the layer that timed out, and ECR listed zero manifests. One separately approved retry published the same verified overlay. The remote index, ARM64 manifest, and config matched within 137.631 seconds of the ten-minute publication window. |
| Bootstrap, migration, and credential handling | Bootstrap and migration exited zero. The migration task reported committed head `c9a70f16b842`; its receipt gated app and broker registration. Five empty application secret containers were populated through a private ephemeral pipe outside Terraform. |
| Broker-first gate | The broker schema gate and both relay and consumer readiness events passed in 43.464 seconds against a 90-second limit. Both processes validated the source queue and DLQ under the broker task role before the app launched. |
| Durable job and acknowledgement | The same-task smoke client submitted job `1` once and observed success through the loopback API. The consumer logged one claim and one committed success on attempt one. Queue-specific SQS metrics recorded one send, one receive, and one delete. Both queues reported zero visible, delayed, and in-flight messages afterward. |
| Bounded cleanup | All four tasks were verified stopped. The approved cleanup removed three ECR manifests and destroyed 46 Terraform resources with zero additions or changes. Terraform state is empty. The default VPC was preserved. An automated RDS snapshot briefly remained visible and later disappeared without a separate deletion. Independent service checks found no residual billable resources in the run scope. Five application secret entries are scheduled for deletion, and the RDS-managed master secret is absent. |

### Release sequence

![AWS acceptance sequence from migration and broker readiness to one committed job and verified cleanup](assets/sydney-acceptance.svg)

```mermaid
sequenceDiagram
    participant O as Operator
    participant T as Terraform
    participant R as ECR
    participant E as ECS tasks
    O->>T: Apply reviewed foundation plan
    T-->>O: Return foundation outputs
    Note over O: Verify standard queues and private RDS
    O->>R: Publish the approved ARM64 overlay
    R-->>O: Return manifest identity and scan results
    O->>T: Register bootstrap and migration tasks
    O->>E: Run bootstrap, then migrate
    E-->>O: Confirm committed schema and migration receipt
    O->>T: Register broker and app tasks
    O->>E: Launch the broker first
    E-->>O: Schema gate and both readiness events pass
    O->>E: Launch app and submit one synthetic job
    E-->>O: Report committed job success
    Note over O: Confirm SQS send, receive, and delete
    O->>E: Stop broker and confirm task shutdown
    O->>R: Remove the run-owned manifests
    O->>T: Apply approved cleanup and verify empty state
```

### Security and acceptance limits

The offline Trivy scan of the accepted overlay with the reviewed December 9 database matched the baseline at 47 HIGH findings across 11 CVEs and zero CRITICAL. ECR Basic scanning reported four HIGH and three MEDIUM findings with zero CRITICAL. Each HIGH CVE was already in the reviewed baseline. The scanner results use different coverage. The underlying findings remain open.

The residual review found setuid `mount`, `nsenter`, `infocmp`, and affected SQLite and ACL libraries in the image. The approved task settings run as non-root with a read-only root filesystem, all capabilities dropped, and no mounts. The application review found no path from normal requests to the affected utilities or SQLite inputs. The affected `systemd-homed` service and Perl `Archive::Tar` module were absent. Fargate was assessed without relying on the local Docker `no-new-privileges` setting. A compromised broker process could still access its injected database credentials and shared task-role permissions. Risk acceptance was limited to the synthetic exercise.

The live exercise covered the successful managed SQS path and verified redrive configuration. Deliberate DLQ redrive, cloud failure recovery, scaling, and production availability were outside its acceptance criteria. Queue alarms stayed off. Separate local recovery and benchmark evidence remains in its dated sections below. GitHub OIDC publication and deployment jobs remain disabled, and the release CLI live gate remains closed. [Operator runbook](../infra/terraform/demo/README.md) · [Release delivery gates](release-delivery.md)

## Sydney managed SQS startup correction

The live Sydney diagnostic confirmed that both standard queues rejected an explicit `FifoQueue` request with `InvalidAttributeName`. Each `All` response omitted `FifoQueue`. The other individually requested attributes were accepted, and the dead-letter queue (DLQ) omitted `RedrivePolicy` as expected. The disposable foundation was removed and cleanup was verified.

The startup verifier omits `FifoQueue` from its bounded attribute requests. It still requires the exact standard-queue identities, rejects any returned FIFO indication, and checks encryption, HTTPS-only policies, visibility, retention, and redrive settings. Regression tests reproduce the observed response shapes with synthetic queue identities. The corrected verifier passed the broker task-role gate during live acceptance. [Sydney run evidence](#sydney-live-aws-acceptance--9-december-2026)

## AWS demo acceptance checkpoint — 9 December 2026

This historical checkpoint records the earlier local candidate. [Subsequent live acceptance](#sydney-live-aws-acceptance--9-december-2026)

This checkpoint preceded the live acceptance run. The ARM64 candidate used the FastAPI 0.165.2 pin. Its local results are recorded separately from the December 2 and December 1 measurements.

### Completed local validation

- Managed SQS startup reports whether the source or dead-letter queue attribute request failed. The event contains a fixed operation and category, plus an allowlisted service code when applicable. It omits raw errors, queue URLs, credentials, and response bodies. The broker still fails closed on verification errors.
- Terraform uses a database security group description without an apostrophe. ECS task definitions explicitly serialize empty mount, port, system-control, inherited-volume, and capability-add arrays so the definition has a stable representation. PostgreSQL ingress remains restricted to the run's task security group. The shared ECS settings retain a non-root user, a read-only root filesystem, and all capabilities dropped.
- The ARM64 application image built and passed local runtime verification. Installed package checks confirmed `openssl`, `libssl3t64`, and `openssl-provider-legacy` at `3.5.10-1~deb13u1`, `libzstd1` at `1.5.7+dfsg-1+deb13u1`, and `libc6` and `libc-bin` at `2.41-12+deb13u6`. The saved image metadata identifies `linux/arm64` and user `10001:10001`.

| Local checks | Passed |
| --- | ---: |
| AWS launcher | 33 |
| Managed SQS | 64 |
| Release delivery | 37 |
| Observability and tracing | 21 |
| Terraform mock plans from the prior checkpoint | 19 |
| **Total recorded at the checkpoint** | **174** |

The Docker inventory retained both original containers, the named volume, and all existing image references. The built-in bridge network ID changed. The cause is unconfirmed.

### Residual security risk

The saved December 9 ARM64 image scans report 56 HIGH and zero CRITICAL findings for the original image and 47 HIGH and zero CRITICAL findings for the final image. All 47 remaining HIGH findings are in Debian packages. No remaining finding has a fixed version listed in the saved final scan. That scan is a point-in-time result, and missing fixed versions establish only what the scanner reported. The findings remain open and this checkpoint records no risk acceptance. Review the remaining findings before a release decision.

### Previous AWS exercise and outstanding acceptance

The previous AWS exercise provided partial validation and left live managed SQS acceptance open. The evidence supplied for this checkpoint covers the local runs. It contains no pass records for individual AWS stages or for the corrected candidate on AWS.

A separately authorized live run must still demonstrate that the broker verifies both queues under the intended ECS task role, the app submits a synthetic job, and the relay and consumer publish and complete it through managed SQS. Verify the committed outcome and task cleanup. The OIDC publication and deployment jobs remain disabled, the release CLI live gate is closed, and CloudWatch alarm actions remain off. [Operator runbook](../infra/terraform/demo/README.md) · [Release delivery gates](release-delivery.md)

## Current application evidence — 2 December 2026

Migration head was `c9a70f16b842`. Results in the December 1 report describe an earlier revision.

### Test results

```mermaid
flowchart LR
    Client["Trusted synthetic client"] --> API["FastAPI"]
    API --> PG["PostgreSQL: jobs, history, keys, outbox"]
    PG --> PW["PostgreSQL worker"]
    PW --> PG
    PG --> Relay["Optional outbox relay"]
    Relay --> SQS["Local ElasticMQ"]
    SQS --> SW["SQS worker"]
    SW --> PG
    API -. "metrics / logs" .-> Obs["Private observability"]
    PW -. "metrics / logs" .-> Obs
    Relay -. "metrics / logs" .-> Obs
    SW -. "metrics / logs" .-> Obs
    PG -. "read-only queue sampler" .-> Obs
```

| Evidence | Result |
| --- | --- |
| Hosted candidate PostgreSQL checks | 118 passed |
| Hosted candidate Terraform checks | 126 passed |
| Local SQS integration and recovery (4 + 3) | 7 passed |
| Cross-process tracing (PostgreSQL and local SQS) | 2 passed |
| Local Kubernetes functional cases | 3 passed |
| **Total distinct recorded check/scenario executions on reviewed tree** | **256** |

Two subsequent hosted validation runs also passed and are outside the check totals above. Repeated Kubernetes scenarios count once.

Helm lint/render and all three Kubernetes tests passed in both runs (168.60s and 171.60s). The disposable clusters were removed. The final inventory guard failed both times. Exact before/after inventory in the second run showed identical original stopped containers including mount metadata, the sole named PostgreSQL volume, four network IDs and all six image references. The previously identified built-in bridge ID changed while the other network IDs matched. Historical event and daemon log inspection yielded no causal evidence. Root cause is unconfirmed; database contents were not inspected. Functional acceptance is recorded with this environment limitation, not a green runner exit or an unchanged network inventory. The preservation guard remains intact.

### Current-schema local benchmark (tracing disabled)

8,880 committed jobs: 7,200 measured steady-state jobs, 1,200 warm-up jobs, 480 burst jobs. Each of four configurations verified 2,220 distinct successful outcomes with one attempt per job and a result, zero unexpected HTTP errors. Three repetitions of 300 measured jobs after 50 warm-ups per steady-state case.

| Queue | Workers | Concurrency | Median jobs/s (range) | Median submit p50 / p95 / p99 ms | Median completion p50 / p95 / p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL | 1 | 4 | 3.97 (3.89–4.06) | 75.9 / 204.0 / 288.6 | 1009.3 / 1214.7 / 1303.8 |
| PostgreSQL | 1 | 16 | 11.02 (10.75–11.04) | 606.7 / 1082.1 / 1400.0 | 1393.8 / 2320.5 / 2813.4 |
| PostgreSQL | 2 | 4 | 7.48 (6.58–7.50) | 82.0 / 202.9 / 285.8 | 506.4 / 913.2 / 1099.7 |
| PostgreSQL | 2 | 16 | 13.34 (12.62–13.57) | 595.2 / 989.8 / 1193.0 | 1193.2 / 1705.7 / 1997.0 |
| Local SQS | 1 | 4 | 7.62 (7.53–7.65) | 12.7 / 115.6 / 201.9 | 520.4 / 619.3 / 710.3 |
| Local SQS | 1 | 16 | 15.00 (14.42–15.14) | 501.5 / 920.7 / 1088.7 | 1008.6 / 1590.0 / 1800.6 |
| Local SQS | 2 | 4 | 7.48 (7.46–7.55) | 28.1 / 191.4 / 205.1 | 527.5 / 635.0 / 717.5 |
| Local SQS | 2 | 16 | 15.01 (14.78–15.06) | 501.8 / 985.6 / 1104.9 | 1003.6 / 1593.8 / 1892.7 |

All 12 low-load repetitions met the 5s p95 and 10s p99 ceilings. Four 120-job bursts drained in 4.209, 3.594, 3.188 and 3.893s respectively (120s limit). Application image sizes were 309,275,095 bytes and 361,351,009 bytes (SQS extra); cached rebuilds took 0.16/0.17s with identical filesystem layers. At concurrency 4, two PostgreSQL workers improved median throughput by 88.4%; at concurrency 16 by 21.1%. Local SQS throughput changed little with a second worker. The client shares the API container CPU allocation, and HTTP completion polling adds delay. Sampled resource peaks are not guarantees; these are synthetic ARM64 local comparisons.

### Focused tracing comparison

One worker and concurrency 16, three repetitions per transport, same workload and resource limits. Tracing enabled verified 2,100 distinct committed jobs (1,800 measured, 300 warm-up), one attempt and result per job. PostgreSQL 103/1,050 sampled jobs; local SQS 94/1,050. Both emitted trace_span records.

| Transport | Median jobs/s off → on | Observed throughput change | Median completion p95 off → on | Observed latency change |
| --- | ---: | ---: | ---: | ---: |
| PostgreSQL | 11.02 → 11.49 | +4.3% | 2320.5 → 2096.1 ms | −9.7% |
| Local SQS | 15.00 → 13.60 | −9.3% | 1590.0 → 1699.0 ms | +6.9% |

Sequential matched-configuration trials, not randomized paired experiments. Do not infer a causal speedup from the PostgreSQL variation or extrapolate the SQS overhead to production.

### Current recovery exercise

| Exercise | Observed |
| --- | ---: |
| Archive | 16,243 bytes |
| Dump | 0.40 s |
| Restore to readiness | 17.52 s |
| Replay to committed outcomes | 5.24 s |
| Backlog alert | 64.71 s |
| Backlog clear | 11.39 s |
| Stalled poll shutdown | 7.60 s |
| Broker recovery to outcome | 60.94 s |
| Database restart to readiness | 2.21 s |

All three recovery tests passed. The 60.94s broker recovery is within the test's 80s deadline; the test documents the possible 60s visibility delay after an interrupted receive. The actual cause of this timing was not independently established. Archive/restore was disposable and did not establish scheduled backups or PITR.

### Current security disposition

The bounded review on December 2 used the prior November 30 vulnerability database and December 1 scanner evidence, current advisory research and review of the changed runtime configuration, tracing implementation and API. No fresh comprehensive scan of current application images is claimed. Historical scanner findings remain open for exposure changes.

- [FastAPI GHSA-f56c-v883-vx8r](https://github.com/fastapi/fastapi/security/advisories/GHSA-f56c-v883-vx8r): locked 0.141.1 affected; advisory identifies 0.163.2 as patched. High-severity denial of service; query-parameter routes are present. **Block AWS deployment and untrusted exposure until a reviewed patched dependency and targeted regression checks are complete.** Keep the local demo trusted, loopback/internal and synthetic. Review compatibility before upgrading, do not silently weaken gates.
- [OpenTelemetry GHSA-mf5v-w3w3-f6cg](https://github.com/advisories/GHSA-mf5v-w3w3-f6cg): pinned API 1.45.2 includes the reviewed fix. The application ignores inbound trace headers, uses canonical stored trace context, allowlists exported values, and rejects tracing in the managed SQS profile.
- [Mako GHSA-5639-2j2p-m4mx](https://github.com/advisories/GHSA-5639-2j2p-m4mx): reviewed Windows-only issue in 1.4.1 is outside the Linux runtime and owned migration templates.
- [Certifi GHSA-6q48-6c7w-9gw2](https://github.com/advisories/GHSA-6q48-6c7w-9gw2): locked 2026.10.18 addresses the reviewed advisory.
- The application container runs non-root; guarded Compose profiles use read-only filesystems, dropped capabilities and no-new-privileges. Local database/API published ports are loopback only; local SQS removes them and uses an internal network. No public API authentication, authorization or rate limiting is implemented.

At the December 2 checkpoint the cloud path was still pending. See the December 9 AWS acceptance section for the later live results. The OIDC workflows remain disabled and the optional CloudWatch alarms default to off.

## Historical December 1 validation report


## Reproduce the local evidence

Run from the repository root with native ARM64 Docker Desktop and the locked Python environment.

```sh
python -B -m scripts.test_release_local --suite recovery
python -B -m scripts.test_release_local --suite benchmark
```

Run these commands sequentially from the project's activated environment. The runner checks the local Docker builder and free disk space before starting. It uses synthetic data, new Docker project names and generated credentials. PostgreSQL writes require a verified container, volume, role and server identity. The release runner keeps aggregate benchmark limits below 6 CPU cores and 4 GiB RAM. The API gets 0.5 CPU and 384 MiB to accommodate its test guests. Each worker and relay gets 0.5 CPU and 256 MiB. The database gets 1.5 CPU and 1 GiB. The broker gets 0.5 CPU and 256 MiB. Prometheus gets 0.5 CPU and 512 MiB. The sampler gets 0.25 CPU and 192 MiB. It removes only resources verified to belong to the run.

Each benchmark case measures 300 jobs after 50 warm-up jobs, with three repetitions. The benchmark compares one and two worker processes at concurrency 4 and 16 for both transports. The client submits each job and polls its HTTP result about every 80 ms. The reported completion time includes that polling delay and local client overhead. The client shares the API container's CPU allocation. The resource sampler records Docker stats and oldest eligible job age at intervals, so sampled peaks can miss short spikes. Treat the results as a comparison on one local machine with small synthetic jobs.

### Benchmark measurements

Measured on December 1, 2026 on an Apple Silicon host with 24 GiB RAM. The Docker VM had 10 vCPUs and 7.75 GiB RAM. The optional collector was excluded from the benchmark and exercised separately by the alert tests. All 8,880 jobs committed successfully, including 7,200 measured steady-state jobs, 1,200 warm-up jobs and 480 burst jobs. The database confirmed one attempt and a saved result per job. There were no HTTP errors or unexpected retries.

| Queue | Workers | Concurrency | Jobs/s median (range) | Submit p50 / p95 / p99 ms | Completion p50 / p95 / p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| PostgreSQL | 1 | 4 | 4.00 (3.90–4.06) | 72.7 / 200.3 / 290.0 | 1001.5 / 1283.0 / 1323.1 |
| PostgreSQL | 1 | 16 | 11.67 (11.28–11.81) | 601.5 / 999.3 / 1201.6 | 1302.3 / 2197.7 / 2407.8 |
| PostgreSQL | 2 | 4 | 6.96 (6.34–7.11) | 45.6 / 198.2 / 294.8 | 595.2 / 1021.3 / 1116.4 |
| PostgreSQL | 2 | 16 | 13.33 (12.00–13.40) | 515.6 / 901.6 / 1092.6 | 1105.6 / 1902.0 / 2297.5 |
| SQS | 1 | 4 | 7.63 (7.51–7.83) | 20.3 / 195.0 / 203.2 | 517.9 / 618.9 / 691.3 |
| SQS | 1 | 16 | 15.21 (14.99–15.62) | 496.2 / 806.9 / 995.1 | 1002.5 / 1588.6 / 1786.9 |
| SQS | 2 | 4 | 7.69 (7.58–7.74) | 17.2 / 189.3 / 202.7 | 512.7 / 622.8 / 710.6 |
| SQS | 2 | 16 | 15.53 (14.85–15.87) | 491.0 / 894.0 / 1096.4 | 997.8 / 1593.4 / 1799.2 |

Latency values are medians of three per-run percentiles. All 12 low-load repetitions met the 5-second p95 and 10-second p99 goals. Burst drain runs from the last accepted POST to the last observed completion.

| Queue and workers | API peak CPU and RAM | Highest worker peak CPU and RAM | DB peak CPU and RAM | Broker and relay peak CPU and RAM | Oldest due age | Burst drain |
| --- | --- | --- | --- | --- | ---: | ---: |
| PostgreSQL, 1 | 54.78% / 276.4 MiB | 49.37% / 64.8 MiB | 15.98% / 122.2 MiB | — | 1.320 s | 3.982 s |
| PostgreSQL, 2 | 54.64% / 271.2 MiB | 49.89% / 65.7 MiB | 15.69% / 68.9 MiB | — | 1.038 s | 4.198 s |
| SQS, 1 | 54.10% / 263.5 MiB | 49.88% / 95.3 MiB | 17.81% / 72.6 MiB | 5.39% / 140.7 MiB and 13.33% / 95.1 MiB | 1.849 s | 3.820 s |
| SQS, 2 | 55.88% / 266.5 MiB | 50.14% / 95.9 MiB | 24.48% / 75.5 MiB | 9.20% / 59.6 MiB and 19.99% / 96.6 MiB | 1.843 s | 4.207 s |

The second PostgreSQL worker improved median throughput by 74% at concurrency 4 and 14% at concurrency 16. The SQS improvement was under 3% at both levels. At low load the observed latencies are consistent with the PostgreSQL worker's 0.8–1.2 second idle polling versus the SQS relay's 0.5-second idle pause and the consumer's long poll. At higher concurrency the API shared its 0.5 CPU with the client and the sampled usage approached that allocation. These measurements do not isolate a single bottleneck. The SQS profiles include additional broker and relay resources.

## Restore and replay

The recovery runner creates a full custom-format dump using `pg_dump` inside its verified source container. It restores into a different, empty disposable cluster with `pg_restore --single-transaction` and the dedicated migrator role. It verifies the revision, job and outbox fingerprint, restored sequence and rollback boundary, then grants the runtime the required privileges. The restored database gets a fresh, private broker. The drill completes restored pending and manually rearmed work and verifies the previously completed job still has one outcome.

The archive contains the PostgreSQL snapshot. Jobs committed after the snapshot and messages held only by the broker are outside that boundary. Fix the broker before replay. Inspect eligible outbox events and use the explicit replay procedure in the [local SQS runbook](../infra/sqs/README.md). A scheduled backup, point-in-time recovery and retaining an archive require a separate operational design.

### Recovery and alert measurements

| Exercise | Observed |
| --- | ---: |
| Custom-format archive | 9,766 bytes |
| Dump | 0.36 s |
| Fresh cluster creation, restore and API readiness | 18.42 s |
| Replayed jobs reaching committed outcomes | 4.56 s |
| All three backlog alerts firing after fault injection | 81.70 s |
| Backlog alerts clearing after recovery | 25.22 s |
| Worker shutdown during a stalled broker poll | 13.11 s |
| Job completion after broker resumed | 2.56 s |
| API readiness after database restart began | 2.09 s |

The runtime role was denied DDL. Both SQS processes refused to operate with the wrong migration revision and resumed with the correct revision. With the broker paused, its depth metrics disappeared and the telemetry alert fired. The remaining worker completed a job while the sampler was stopped. All tests used a private disposable stack.

## Regression evidence

| Check | Passed |
| --- | ---: |
| Observability and cloud launcher unit tests | 34 |
| PostgreSQL rollback, durable and worker tests | 54 |
| Disposable PostgreSQL TLS and role-permission test | 1 |
| Docker Compose and monitoring regressions | 21 |
| Kind and Helm regressions | 3 |
| Mock Terraform plans | 9 |
| Existing SQS acceptance scenarios | 4 |
| Additional live release scenarios | 3 |
| **Total** | **129** |

Python tests treated warnings as errors. The 34 unit tests were also verified with the patched certifi in a temporary locked environment. `promtool` checked the existing and SQS configurations and alert timing. Terraform formatting and validation passed with a local provider process, mocked plans, no credentials, and the AWS endpoint disabled. The ARM64 Kind run verified live network policies and database, API and worker recovery. The AMD64 replacement manifests were checked in the registry. Runtime results are from ARM64. No hosted CI run was started.

The final Docker inventory matched the baseline for existing containers, the persistent PostgreSQL volume, project networks and image references. The development database container stayed stopped. Docker's daemon restarted and regenerated its built-in bridge network during the validation window. The test runners removed their owned Docker stacks and left the verified replacement PostgreSQL image in the local cache.

## Security evidence

The disposable deployment uses PostgreSQL 18.7, Python 3.14.10 and uv 0.13.10. The image references are pinned to registry digests with ARM64 and AMD64 manifests. The lock update changes certifi to 2026.10.18. Gitleaks 8.30.1 scanned the reachable Git history and the candidate patch with redaction enabled. OSV checked the 45 locked distributions. The remaining package advisory applies to Mako 1.4.1's Windows template-loading path, outside the supported Linux runtime and repository-owned migration templates.

Verified registry index digests and macOS ARM64 tool archive checksums are recorded below. The registry manifests and published checksums were checked before use.

```text
postgres:18.7-alpine        sha256:0115267ab5a509022df9319c77be365cef335adb71556c75f60f5360ee247e71
python:3.14.10-slim-trixie   sha256:f57c4c23b985d95deea5bc5249e2f9c8a512b4cc9d5d3fd31900cbd2f5f0a604
astral-sh/uv:0.13.10        sha256:a3ea1357342c1a4bf9a0c53a3deb1b55379aefa037338d8113d5771efa01774f
Trivy v0.76.2 archive       sha256:ae7ea358326960406b703c77b2ac490190797d80b306b5b50c2a27221da0a5b8
Gitleaks v8.30.1 archive    sha256:b40ab0ae55c505963e365f271a8d3846efbc170aa17f2607f13df610a9aeb6a5
uv 0.13.10 archive          sha256:e419bf07533bdbf48795fc793601c834dd79db57a8c49ce8e25cfe3a8639958d
```

Trivy 0.76.2 scanned local ARM64 image archives using its November 30, 2026 UTC vulnerability database. The first scan found vulnerable Python packages bundled with pip. The runtime image now excludes pip and its bootstrap module. The rescan removed five high-severity package findings per application image. The SQS SDK still includes its separately locked urllib3 version. The built ARM64 images were 306,616,446 bytes for PostgreSQL and 358,693,257 bytes with the optional SQS SDK.

| Image | Critical | High | Disposition for the tested profile |
| --- | ---: | ---: | --- |
| API and worker, each image variant | 0 | 54 | Remaining flags are in Debian packages. The application uses HTTP/1 for local ingress and exposes no QUIC, compression, system utility, or local DB-file interface. Reassess the OS findings for an externally exposed deployment. |
| PostgreSQL 18.7 Alpine | 1 | 32 | The critical finding is Go certificate handling in the startup-only gosu privilege switcher. The local application handles JSON and does not pass user input to SQL XML processing. Keep the instance private and synthetic. |
| Prometheus 3.13.5 | 0 | 2 | The configured collector receives trusted scrape data and uses neither an xDS server nor untrusted HTML parsing. |
| ElasticMQ 1.7.1 native | 2 | 20 | Both critical package flags refer to the same OpenSSL advisory for 32-bit certificate processing. This broker runs ARM64 with private HTTP and synthetic traffic. Reassess the image before changing its exposure or architecture. |
| Kind node, Kubernetes 1.36.7 | 5 | 186 | Critical flags cover Brotli, Perl, and a bundled containerd fuse snapshotter. The node is disposable and handles verified artifacts and trusted local workloads. Running test containers used overlayfs. The registered fuse proxy used a node-local Unix endpoint with no fuse TCP listener. Reassess before running untrusted workloads. |

Scanner counts are advisory and package pairs. One vulnerability can appear under more than one installed package. The reviewed configuration restricts reachability. The scans leave open the wider deployment and binary inventory review.

## Deployment gates

The [AWS demo runbook](../infra/terraform/demo/README.md) is operator-driven. Obtain separate approval for authentication and for each live plan, apply, image publication, task run and destroy. Confirm the account, region, limits, budget, cleanup owner, backup decision, deadline, image digest and current CA before provisioning. Use a private database, scoped execution roles, and TLS with hostname verification. Populate secret values through the approved secret-store path outside Terraform state. Confirm bootstrap and migration independently and record the verified migration receipt before the bounded same-task smoke test.

After running the demo, verify that the tasks and owned resources are removed, review the snapshot and scheduled secret-deletion decisions, and check billing when usage posts. The local validation does not establish managed SQS behavior, real AWS IAM or TLS, public API security, production capacity or high availability.
