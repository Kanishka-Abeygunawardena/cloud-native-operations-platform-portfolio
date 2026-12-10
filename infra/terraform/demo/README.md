# Temporary AWS demo

This Terraform module defines a private RDS PostgreSQL database and a short-lived ECS Fargate demo. The task definitions cover bootstrap, migration, broker, and application smoke testing. The API listens on loopback within the app task. A live run requires an operator to launch each task, verify its result, and clean up AWS resources.

The December 9 Sydney exercise verified the managed SQS path, one committed synthetic job, acknowledgement, and cleanup. [Acceptance evidence and scope](../../../docs/local-release.md#sydney-live-aws-acceptance--9-december-2026)

## Local review

Use Terraform 1.17.2 and the signed AWS provider 6.74.0 locked for macOS ARM64 and Linux ARM64/AMD64. Set `tf_bin` to the verified side-by-side executable. The shell function below clears inherited variables, bypasses local CLI and AWS credential files, disables metadata lookup, and directs any future accidental SDK request to loopback.

```sh
tf_bin="$HOME/.local/opt/terraform/1.17.2/terraform"
tf_demo() {
  env -i PATH=/usr/bin:/bin CHECKPOINT_DISABLE=1 TF_CLI_CONFIG_FILE=/dev/null \
    AWS_CONFIG_FILE=/dev/null AWS_SHARED_CREDENTIALS_FILE=/dev/null \
    AWS_EC2_METADATA_DISABLED=true AWS_ENDPOINT_URL=http://127.0.0.1:1 \
    "$tf_bin" -chdir=infra/terraform/demo "$@"
}
tf_demo fmt -check -recursive
tf_demo init -backend=false -lockfile=readonly -input=false
tf_demo validate
tf_demo test -filter=tests/security.tftest.hcl
uv run --locked --no-sync python -B -m pytest -p no:cacheprovider -q -W error tests/test_aws_demo.py
uv run --locked --no-sync python -B -m scripts.test_disposable_postgres --suite aws-demo
# In a locked environment already synced with --extra sqs
DATABASE_URL=postgresql+psycopg://127.0.0.1:1/unused \
  python -B -m pytest -p no:cacheprovider -q -W error tests/test_managed_sqs.py
```

Initialization uses the public provider registry. The tests use a mocked AWS provider and run only mock plans. They verify private database routing, TLS, scoped roles, immutable images, migration receipts, the runtime schema dependency, and the same-task smoke configuration. A live plan can contact AWS. It, apply, image publication, task execution, and destroy each require separate approval. Local state, variable files, and binary plans stay out of Git. A shared state backend needs its own approval and a separate design for encryption, versioning, access, and locking.

The PostgreSQL test uses local Docker and OpenSSL to create a run-owned cluster on a dynamic loopback port and a temporary localhost certificate. It verifies bootstrap, SCRAM, full TLS, migration rollback and commit, and permissions for the API, default worker, relay, and consumer. It also exercises managed HTTP acceptance, exact idempotent replay, outbox publishing, lease recovery, and append-only history using the verified connection. The managed SDK tests inject temporary credentials and stub queue operations. The live Sydney exercise covered RDS, Fargate, broker task-role access, queue settings, and teardown. Deliberate DLQ redrive remains outside the live acceptance evidence.

The Terraform CI workflow verifies the pinned Linux Terraform archive against the published checksum, installs the provider from the read-only lock file, and uses mock plans only. It also runs both AWS launcher test suites. Its GitHub token has read-only repository permissions.

## Live release sequence

1. Confirm the sandbox account ID, region, budget, cleanup owner, and deadline. Confirm the selected two zone IDs, ARM64 support in the task zone, and PostgreSQL 18.7 availability for `db.t4g.micro`. The provider rejects a different account. Start from reviewed values based on `demo.tfvars.example`. Use 3–18 lowercase letters, digits, or hyphens for the run ID. Start with a letter, end with a letter or digit, and avoid consecutive hyphens. Its timestamp tags the run and cannot stop billing. Allocate time for database creation and teardown inside the approved window.
2. Review a foundation plan with `image_digest` and `migration_receipt` unset. It creates the VPC, private encrypted Single-AZ database, secret references, ECR repository, ECS cluster, execution roles, and a three-day CloudWatch log group. Terraform has no ECS service to keep tasks running. The task subnet has a public route for outbound calls, and the task security group has no ingress. Its egress allows HTTPS and PostgreSQL to the database security group. The database has its own isolated route table and accepts 5432 only from the task group.
3. Build the repository's normal ARM64 image locally, then prepare the [private overlay context](#prepare-the-rds-trust-bundle) and build it with the reviewed base image as `APP_IMAGE`. When staging a source archive, scope `umask 0022` to extraction inside a private scratch directory, then restore the private umask. Check both final images as the configured non-root user in network-disabled, read-only containers. Require the complete byte-matched source migration inventory, a readable `0755` revisions directory, and the single approved Alembic head. The overlay verifies the CA bundle at build time. After separate publication approval, publish to the run's private ECR repository and verify the remote index, ARM64 manifest, and config against the reviewed artifact. Review the ARM64 scan results before registering tasks. Supply the verified immutable digest to register the bootstrap and migration task definitions.
4. Populate the three empty Secrets Manager secrets through an approved secure operator path with distinct strong random password strings. Keep the values out of Terraform, files, command arguments, logs, and receipts. RDS generates the master secret. The bootstrap task receives it and the three password values by reference. It verifies TLS and database identity and creates the three new roles in one transaction. The task refuses to adopt an existing role. Investigate task and database state before a retry. Only bootstrap can retrieve the master secret. Bootstrap creates role verifiers using SCRAM, and the RDS parameter group suppresses statement text in ordinary errors.
5. Start bootstrap and migration separately, using the outputs' network configuration and AWS Fargate Linux platform version 1.4.0. Use count one. Wait for each task to stop and verify the named container's exit code before starting the next. Verify the task belongs to this run's cluster and uses the expected task definition and image digest. Migration runs Alembic on a verified TLS connection and commits its table grants with the schema changes. It checks the revision again on a fresh connection. The API gets job read and insert permissions, sequence usage, and read access to the schema revision. The worker gets job read and update permissions. Only the migration role receives schema creation rights.
6. Record migration evidence only after verifying the stopped task through ECS and the committed revision in that task's sanitized log. Set `migration_receipt` to the task ARN, task-definition ARN, image digest, schema revision, and migration exit code. Terraform checks the receipt against this release. The receipt records an operator verification and does not independently authenticate the stopped task. The app task also has a runtime schema gate that checks the live verified database. A failed gate prevents both API and worker startup.
7. Launch one app task with the same approved network configuration, keeping ECS Exec disabled. The API binds to `127.0.0.1`. The worker and API wait for the schema check, and the smoke container waits for process health. It calls `/ready`, submits one synthetic job, and waits for the worker to finish it. It uses only loopback, follows no redirects, and has a 75-second wall-clock limit. An ambiguous POST is a failure and is never retried. The essential smoke container exiting stops the task. Verify its exit code and check clean sibling shutdown, allowing the API's graceful SIGTERM exit. Set an outer five-minute operator deadline for pending startup and explicitly stop the task if that deadline expires.

For Sydney, set `region = "ap-southeast-2"` and choose two distinct IDs from `apse2-az1`, `apse2-az2` and `apse2-az3`. Put the ARM64 task zone first, for example `zone_ids = ["apse2-az1", "apse2-az2"]`. Use Sydney consistently in the release manifest and deployment settings. Confirm PostgreSQL 18.7 availability on `db.t4g.micro` with gp3, ARM64 capacity, and the relevant service quotas for your account.

The database launcher builds its URL from the explicit RDS hostname, regional CA, role, and injected password, with `verify-full`. It rejects a preexisting connection URL and either persistent local database name. RDS also requires TLS. The separately acquired image bundle pins three regional `rds-ca-rsa2048-g1` roots. Verify new roots and the RDS CA identifier together before rotating them. [AWS RDS certificate authorities](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/UsingWithRDS.SSL.html)

| Official root bundle | SHA-256 fingerprint |
| --- | --- |
| [N. Virginia](https://truststore.pki.rds.amazonaws.com/us-east-1/us-east-1-bundle.pem) | `e4ce41d069f4bdcdb714259058961ee42ed18cf2bf627a3d647aff25437d4b68` |
| [Mumbai](https://truststore.pki.rds.amazonaws.com/ap-south-1/ap-south-1-bundle.pem) | `ff6a599c9e966b146a57725e1d9a19c72f5f08407f0a2d3350aa9ae9212339b8` |
| [Sydney](https://truststore.pki.rds.amazonaws.com/ap-southeast-2/ap-southeast-2-bundle.pem) | `742db53f2f8970ec4c7801784763c519d5485b197023ec4bb55526125469654a` |

The Sydney root matches the AWS-reported SHA-1 thumbprint `6946d79e4c5b015ebc5fbd4c2b9e24d0e07ec528`. The complete PEM file has SHA-256 `c3a593c70d5b4e020aae0902696cf32f056f6319c5783e377bfa28ee7b306588`, checked by the overlay build.

Task execution roles are scoped to this account and region, log group, image repository, and the secrets needed by that task. The wildcard for the ECR authorization-token operation is required by AWS. Containers run as non-root and have read-only filesystems. The app and setup tasks have no task IAM role. The app's AWS metrics listeners stay disabled. The existing Prometheus listener binds to loopback outside disposable Compose, serves one connection at a time, and can be delayed by a client keeping an incomplete request open. The existing queue sampler remains disposable-only. Use CloudWatch for sanitized demo logs.

### Prepare the RDS trust bundle

The source export excludes the RDS PEM. For a separately approved private overlay build, use Python 3.14 and curl from the repository root to fetch the three regional bundles from the public AWS trust store.

```sh
overlay_scratch=$(mktemp -d)
python3 -B -m scripts.rds_ca "$overlay_scratch/context"
```

The helper requires a new output directory outside the source tree. It uses bounded HTTPS requests without redirects or AWS credentials, selects exactly one pinned root per region by DER SHA-256, and checks the complete PEM checksum before creating the context. That context contains only the overlay Dockerfile and the verified PEM. The Dockerfile checks the same checksum again. Use `"$overlay_scratch/context"` as the overlay build context and discard the scratch directory after the private build. Keep the resulting overlay out of public image distribution.

A missing, altered, or duplicate pinned root stops staging. Review official root fingerprints, the selected RDS CA identifier, and both checksum pins together before rotation. Keep hostname verification and `sslmode=verify-full` in the launcher. [AWS RDS trust store](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/UsingWithRDS.SSL.html)

### Managed SQS option

Keep `enable_managed_sqs` at its default to use PostgreSQL. Choose `enable_managed_sqs = true` before foundation and bootstrap for an approved managed run, and keep that mode for the life of the database. In step 3 build the locked ARM64 base with `--build-arg OPERATIONS_SQS=1` before applying the RDS CA overlay. In step 4 populate the extra `relay` and `consume` database secret references. The API can insert outbox rows. The relay can read dispatchable jobs and publish outbox rows. The consumer can claim and recover jobs, insert new outbox rows and append history. Migrations and grants commit on the same verified connection. Neither broker DB role can read request keys, change the schema, or delete history.

Terraform creates two encrypted standard queues and denies plaintext requests. The source has a 60-second visibility timeout, a four-day retention period and an eight-receive redrive limit. Only that source may redrive into the 14-day DLQ. One broker task role grants source message send, receive, delete and visibility changes, and attribute reads for both queues. Fargate shares that union of permissions across the broker task's containers, including its schema gate. The API, smoke and setup tasks have no broker IAM role. Each broker process validates its TLS database role and revision, uses temporary credentials from the fixed ECS task-role endpoint, and verifies the canonical queue identities and settings before starting. A broker permission failure is a failed demo.

Use the same bounded queue attribute requests as the application during the foundation check. AWS rejected `FifoQueue` when requested on the standard queues. The corrected requests omit it, retain the exact standard-queue identity checks, and expect the DLQ to omit outgoing `RedrivePolicy`. After a publication timeout, inventory the run-owned repository and verify the manifest and layer state before requesting approval for any additional attempt. Uploaded layers alone leave publication unverified.

Replace step 7 with this sequence for managed runs:

1. Check the `broker_task_definition`, `app_task_definition`, `managed_sqs_queues` and `task_network` outputs against the approved run. Keep ECS Exec off. Launch one broker task and record its full task ARN as soon as the launch returns. Start a five-minute operator timer at launch. Use the run's cluster and recorded ARN for every observation and stop request.
2. Confirm the broker schema gate exited zero and both the relay and consumer logged `managed_broker_ready` for that exact task. If startup fails, ends early, or takes over 90 seconds, skip the app and stop the broker. Each broker process stops accepting work after five minutes and has a 330-second watchdog after launcher startup. Pending ECS startup still requires operator intervention.
3. Launch one app task and record its ARN. Its own schema gate must exit zero and its loopback API must become healthy. Smoke submits a single synthetic request and waits at most 75 seconds for success through the separate relay and consumer. Use each task's container exit codes and sanitized logs as evidence. Stop a pending app if the outer timer expires.
4. Explicitly stop the recorded broker task after **either** smoke outcome, any launch error, cancellation, or timer expiry. Verify both recorded tasks are `STOPPED`. If the launch result was ambiguous, locate only tasks belonging to the approved cluster and exact task definitions before deciding what to stop. Clean up even if smoke never started, then follow the end-of-run checklist.

SQS can deliver notifications more than once. PostgreSQL still owns attempts, fencing, committed history, and retry scheduling. An acknowledgement follows a confirmed database outcome. A lost response can produce a redelivery. The demo cannot promise exactly-once external side effects. The DLQ is an operator diagnostic. Keep it read-only from the broker, with no automatic redrive or purge.

Use the approved migration task definition for explicit, one-shot database-only operator actions, overriding the launcher command with `sqs-status`, `rearm <event UUID>`, or `transfer <job ID>` in place of `migrate`. Check the matching cluster, image and schema first. These actions keep the migration execution role and no task role. Rearm only an eligible outbox row. Transfer only a pending job and plan separately for a PostgreSQL worker to process it. Neither action grants queue administration. Decide on retained queue messages before approved Terraform teardown and verify both queues and broker roles are removed.

## Itemized regional estimate

Run the offline model for any supported region and reviewed duration.

```sh
python3 -B infra/terraform/demo/cost.py us-east-1 24
python3 -B infra/terraform/demo/cost.py ap-south-1 24
python3 -B infra/terraform/demo/cost.py ap-southeast-2 8 --broker-minutes 7 --jobs 1 --cloudwatch-alarms
```

| Active hours, PostgreSQL transport | N. Virginia | Mumbai | Sydney |
| --- | ---: | ---: | ---: |
| 8 | $0.47 | $0.48 | $0.60 |
| 24 | $1.21 | $1.22 | $1.55 |
| 168 | $7.85 | $7.90 | $10.16 |
| 730 | $34.27 | $34.59 | $44.35 |

Base rates for N. Virginia and Mumbai were reviewed on 2026-11-30. Sydney rates and the standard SQS and CloudWatch alarm rates for all three regions were checked on 2026-12-07. The estimator conservatively budgets full-window app compute even though the actual smoke task is one-shot, and allows an hour each for bootstrap and migration. It assumes a 730-hour month for estimates. AWS prorates alarms by hours in the actual billing month. No free-tier allowances, credits, or tax are applied. Retained resources, extra backups, and T4g CPU credit use can add charges. [AWS Price List](https://docs.aws.amazon.com/awsaccountbilling/latest/aboutv2/price-changes.html) · [CloudWatch billing and proration](https://aws.amazon.com/cloudwatch/pricing/)

An eight-hour Sydney managed run with a seven-minute broker, one successful job, and three opted-in alarms has the following pre-tax budget:

| Item | USD |
| --- | ---: |
| App, bootstrap and migration Fargate | $0.213165 |
| Public IPv4 for app and setup | $0.050000 |
| Single-AZ PostgreSQL RDS and 20 GB gp3 | $0.230247 |
| ECR storage | $0.000548 |
| Six Secrets Manager secrets and 1,000 API requests | $0.031301 |
| CloudWatch log ingestion and archival allowance | $0.070300 |
| Internet and cross-AZ transfer allowances | $0.012400 |
| Managed broker compute and public IPv4 | $0.003347 |
| 49 standard SQS requests at $0.40 per million | $0.000020 |
| Three standard CloudWatch alarms at $0.10 per alarm metric-month | $0.003288 |
| **Total, rounded** | **$0.61** |

The SQS model allows four startup attribute reads, six empty long polls per broker minute, and one send, receive and delete per small successful job. Retries, DLQ inspection and larger messages can increase usage. Check rates and allowances again during approved preflight. [Sydney Fargate](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonECS/current/ap-southeast-2/index.json) · [RDS](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonRDS/current/ap-southeast-2/index.json) · [VPC](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonVPC/current/ap-southeast-2/index.json) · [ECR](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonECR/current/ap-southeast-2/index.json) · [Secrets Manager](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AWSSecretsManager/current/ap-southeast-2/index.json) · [SQS](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AWSQueueService/current/ap-southeast-2/index.json) · [CloudWatch](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonCloudWatch/current/ap-southeast-2/index.json) · [Data Transfer](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AWSDataTransfer/current/ap-southeast-2/index.json)

## End the run

Stop any owned tasks and verify they are stopped. Decide explicitly whether the synthetic data can be discarded. This demo configures one-day backups while it runs, skips the final snapshot at approved deletion, and removes automated backups. Use separate approval for retaining or restoring data. Clear owned ECR images before deleting the repository, then review the destroy plan. Check for retained snapshots, task networking and IPs, log groups, ECR images, and scheduled secret deletions after cleanup. Review billing when usage posts. Budget alerts can lag, and stopping RDS alone still leaves storage charges.

The temporary ECS demo defaults to PostgreSQL. Disposable local ElasticMQ remains separate from the opt-in managed queues. See the deployment gates in the [local release report](../../../docs/local-release.md).

The production reference is a separate review. It requires authenticated HTTPS ingress, independent multi-zone API and worker services, a Multi-AZ database, backup and restore tests, and a budget that covers their idle costs.
