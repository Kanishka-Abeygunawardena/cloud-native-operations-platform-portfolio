# Gated release delivery

The offline contract is in `scripts/release_delivery.py`. It validates release identity,
canonical manifest fingerprints, exact task definition revisions and image digests, migration
receipts, scoped role policy proposals, compatible rollback and bounded orchestration with an
injected driver. Run `python -B -m unittest discover -s tests -p test_release_delivery.py -v`.
These tests create no AWS clients, Docker resources or database connections.

## Current boundary

The contract and AWS CLI adapter are implemented, with two manual-dispatch workflow candidates.
Both jobs are deliberately disabled by a literal false condition, and the Python entry point
also rejects all live actions with LIVE_ENABLED=False. No automatic event triggers or deployed
OIDC provider/roles exist from this work. The targeted offline checks run in Terraform demo validation.
The policy dictionaries remain proposals pending separate authorization.

The Sydney acceptance exercise verified the manual publication and deployment sequence. The
GitHub OIDC workflows and the live CLI use a separate release path that remains disabled. [Sydney live acceptance](local-release.md#sydney-live-aws-acceptance--9-december-2026)

## Release contract

An operator-approved manifest includes account, region, run ID, source commit, schema,
transport and immutable image digest; exact task definition ARN plus canonical JSON
SHA-256 of the returned taskDefinition object; one reviewed subnet/security group,
public-IP mode; and the verified migration receipt. The manifest SHA-256 must be supplied
from a separately reviewed record. Hashes provide integrity, not signatures or independent
authorization. The adapter verifies account, role, exact task definitions, image identity, migration task and
sanitized completion log before launch. The reviewed Terraform network and security group
configuration must also be checked independently at activation.

The orchestration core uses an injected preflight/launch/observe/reached/find/stop driver,
one task per launch, deterministic request tokens and unique startedBy markers.
It does not repeat ambiguous RunTask requests. It reconciles only exact task identities,
records owned task ARNs and fails closed when cleanup cannot be verified. The AWS CLI adapter bounds individual calls and discovery, checks stopped smoke and schema-gate
exit codes, image digests, broker readiness and exact log streams, and rejects conflicting active tasks. Runner loss/cancellation still needs operator cleanup; the
in-process deadlines are not AWS budget guarantees.

## Authorization and rollback

Use separate publisher and deployer roles, exact audience, reviewed subject, immutable
owner/repository/actor IDs, main ref, workflow name and time-limited trust. Subject format
and actual AWS condition support must be verified at activation; no settings are changed
by this code. The role policy proposals do not allow task registration, bootstrap/migration
role pass, secret reads, service modification, infrastructure apply/destroy or queue
administration. Read-only DescribeTaskDefinition requires wildcard access; review ListTasks
and log scoping in live preflight. RunTask can accept overrides and repeated calls:
IAM alone cannot enforce every field or bound total cost. Protect the release branch and
verify independent authorization before activation. The included repository name and zero-valued
repository and owner IDs are synthetic inputs for offline policy tests.

Rollback is a separately approved replay of a previously successful, different image
with the same account, run, region, schema, queue mode and network. An operator-trusted
success record must match the previous manifest fingerprint. Recheck that exact task
definitions and image still exist and that the receipt and live schema are valid;
a stopped migration task may no longer be observable, in which case stop and recertify
the release separately. Never downgrade schema, delete data or trigger automatic paid
rollback. This disposable demo has no continuous service or traffic switch.

See the existing [AWS runbook](../infra/terraform/demo/README.md) for separately approved
foundation, secret population, bootstrap, migration, cost review, live smoke and teardown.

## Workflow candidates

- `.github/workflows/publish-release.yml`: manual dispatch, exact reviewed main checkout,
  native ARM64 runner, locked base and RDS overlay, network-disabled schema check, then pinned
  OIDC action and immutable ECR upload/digest verification. The runner ARM64 and AWS CLI/Docker
  toolchain must be verified before activation. Before building, the CLI downloads and
  verifies the RDS roots in a temporary overlay context outside the checkout. This uses the
  public AWS trust store over HTTPS without AWS credentials. [Certificate acquisition](../infra/terraform/demo/README.md#prepare-the-rds-trust-bundle)
- `.github/workflows/deploy-release.yml`: manual dispatch of a reviewed deploy/rollback bundle,
  temporary deployer credentials, exact task preflight, broker readiness then app smoke, cleanup.
  Shared workflow concurrency group does not cancel an active run. GitHub can cancel pending jobs;
  it is not a durable queue or cost guard.

The request hash is canonical JSON SHA-256, not file byte hash. The publish request has
account_id, region, run_id, commit, schema and mode (no digest yet). The deploy request is
{operation: deploy, target: manifest}; rollback additionally has current and previous_evidence.
The independent reviewer must compare the complete bundle against the trusted release records
before providing its hash. Repository variables OPS_PUBLISH_REQUEST_SHA256 and
OPS_DEPLOY_REQUEST_SHA256 are not a security boundary. They are not set by this work.

Run both targeted standard-library test files with:

    python -B -m unittest discover -s tests -p 'test_release_*.py' -v

No live workflow dispatch or AWS CLI invocation is needed for these tests. Before enabling a workflow,
verify actual GitHub OIDC claims and AWS IAM service authorization, role existence and maximum
session, exact account/region/task network, IAM simulation, runner compatibility, release
manifest provenance, deadline and separate budget. Never print OIDC tokens or AWS credentials.
The current adapter verifies migration logs while they remain available; it does not create
migration receipts or handle Terraform state or secret population. It never automatically
reruns a failed publish or an ambiguous launch. If the runner is killed, use the exact recorded
run marker and task ARN in the existing cleanup runbook; verify stop and resource teardown.

Both the disabled job condition and `LIVE_ENABLED=False` prevent live execution. The
trust proposal matches the workflow name, and IAM cannot constrain every task override or
launch count. A live deployment would need independent authorization and a review of these limits.

Offline review helpers (no AWS calls):

    python -B -m scripts.release_cli fingerprint --manifest request.json
    python -B -m scripts.release_cli validate-manifest --manifest manifest.json
    python -B -m scripts.release_cli policy --manifest manifest.json --purpose deploy --subject REVIEWED_SUBJECT --starts REVIEWED_START_UTC --ends REVIEWED_END_UTC

For publisher policy generation use the pre-image request JSON and --purpose publish.
Replace the uppercase placeholders with independently reviewed values; do not use the
output to install a role until actual claims, permissions, account and time window are
approved. Policy output is marked review_only. This is not an AWS policy validation API.
