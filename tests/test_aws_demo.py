import json
import runpy
import ssl
import time
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock
from urllib.error import URLError

import pytest

from cloud_native_operations_platform import aws_demo
from cloud_native_operations_platform import managed_sqs
from scripts import rds_ca, release_cli


BASELINE_HEAD = "c9a70f16b842"


@pytest.fixture
def database_environment(monkeypatch, tmp_path):
    certificate = tmp_path / "test-ca.pem"
    certificate.touch()
    monkeypatch.setattr(aws_demo, "RDS_CA", certificate)
    return {
        "DEMO_DB_HOST": "ops-demo-review.abcdef123456.us-east-1.rds.amazonaws.com",
        "DEMO_DB_REGION": "us-east-1",
        "DEMO_DB_NAME": "operations_demo",
        "DEMO_DB_USER": "demo_api",
        "DEMO_DB_PASSWORD": "synthetic @:/?+#password",
    }


@pytest.mark.parametrize("region", ["us-east-1", "ap-south-1", "ap-southeast-2"])
def test_database_url_requires_full_tls_verification(database_environment, region):
    host = f"ops-demo-review.abcdef123456.{region}.rds.amazonaws.com"
    url = aws_demo.database_url("api", database_environment | {"DEMO_DB_HOST": host, "DEMO_DB_REGION": region})
    assert url.host == host
    assert url.query["sslmode"] == "verify-full"
    assert url.query["sslrootcert"] == str(aws_demo.RDS_CA)
    assert url.port == 5432 and url.database == "operations_demo"
    assert url.password == database_environment["DEMO_DB_PASSWORD"]
    assert "synthetic" not in str(url)


@pytest.mark.parametrize("overrides", [
    {"DEMO_DB_HOST": "127.0.0.1"},
    {"DEMO_DB_REGION": "ap-south-1"},
    {"DEMO_DB_REGION": "ap-southeast-2"},
    {"DEMO_DB_NAME": "operations_test"},
    {"DEMO_DB_NAME": "operations"},
    {"DEMO_DB_USER": "demo_admin"},
    {"DATABASE_URL": "unused"},
    {"REQUIRE_DISPOSABLE_DB": "true"},
])
def test_database_target_guard_rejects_other_databases(database_environment, overrides):
    with pytest.raises(aws_demo.DemoFailure, match="Invalid demo database configuration"):
        aws_demo.database_url("api", database_environment | overrides)


def test_rds_pins_match_the_release_context():
    dockerfile = rds_ca.OVERLAY_DOCKERFILE
    assert not dockerfile.with_name("rds-ca.pem").exists()
    assert list(rds_ca.ROOT_SHA256.values()) == [
        "e4ce41d069f4bdcdb714259058961ee42ed18cf2bf627a3d647aff25437d4b68",
        "ff6a599c9e966b146a57725e1d9a19c72f5f08407f0a2d3350aa9ae9212339b8",
        "742db53f2f8970ec4c7801784763c519d5485b197023ec4bb55526125469654a",
    ]
    assert f"'{rds_ca.BUNDLE_SHA256}  {aws_demo.RDS_CA}'" in dockerfile.read_text()


@pytest.fixture
def rds_fixtures(monkeypatch):
    # Use synthetic bytes for hash-selection tests. These are never loaded into a trust store.
    regions = tuple(rds_ca.ROOT_SHA256)
    der = {region: f"test-root-{region}".encode() for region in regions}
    pem = {region: ssl.DER_cert_to_PEM_cert(der[region]).encode() for region in regions}
    extra = ssl.DER_cert_to_PEM_cert(b"unselected").encode()
    allowed = {region: sha256(der[region]).hexdigest() for region in regions}
    bundle = b"".join(pem.values())
    replies = {region: extra + cert for region, cert in pem.items()}
    monkeypatch.setattr(rds_ca, "ROOT_SHA256", allowed)
    monkeypatch.setattr(rds_ca, "BUNDLE_SHA256", sha256(bundle).hexdigest())
    monkeypatch.setattr(rds_ca, "download_region", replies.__getitem__)
    return bundle, pem, replies


def test_private_overlay_context_uses_only_pinned_roots(tmp_path, rds_fixtures):
    bundle, _, _ = rds_fixtures
    destination = tmp_path / "overlay"
    rds_ca.prepare_context(destination)
    certificate = destination / "rds-ca.pem"
    assert certificate.read_bytes() == bundle
    assert certificate.stat().st_mode & 0o777 == 0o444
    assert destination.stat().st_mode & 0o077 == 0
    assert sorted(file.name for file in destination.iterdir()) == ["Dockerfile", "rds-ca.pem"]
    assert (destination / "Dockerfile").read_bytes() == rds_ca.OVERLAY_DOCKERFILE.read_bytes()


@pytest.mark.parametrize("fault, message", [
    ("missing", "exactly one pinned"),
    ("changed", "exactly one pinned"),
    ("duplicate", "exactly one pinned"),
    ("bad encoding", "Invalid AWS RDS certificate encoding"),
    ("wrong checksum", "bundle checksum mismatch"),
])
def test_invalid_rds_bundle_cannot_create_a_build_context(tmp_path, monkeypatch, rds_fixtures, fault, message):
    _, pem, replies = rds_fixtures
    region = "ap-southeast-2"
    if fault == "wrong checksum":
        monkeypatch.setattr(rds_ca, "BUNDLE_SHA256", "0" * 64)
    else:
        replies[region] = {
            "missing": b"",
            "changed": ssl.DER_cert_to_PEM_cert(b"altered root").encode(),
            "duplicate": pem[region] * 2,
            "bad encoding": b"-----BEGIN CERTIFICATE-----\n????\n-----END CERTIFICATE-----\n",
        }[fault]

    destination = tmp_path / "overlay"
    with pytest.raises(rds_ca.CertificateError, match=message):
        rds_ca.prepare_context(destination)
    assert not destination.exists()


def test_rds_acquisition_rejects_source_and_existing_destinations(tmp_path, monkeypatch):
    fetch = MagicMock()
    monkeypatch.setattr(rds_ca, "verified_bundle", fetch)
    for destination in (rds_ca.SOURCE_ROOT / "unexpected-overlay", tmp_path):
        with pytest.raises(rds_ca.CertificateError, match="new overlay context"):
            rds_ca.prepare_context(destination)
    fetch.assert_not_called()


@pytest.mark.parametrize("status", [b"200", b"302"])
def test_rds_download_is_bounded_and_uses_the_official_endpoint(monkeypatch, status):
    run = MagicMock(return_value=SimpleNamespace(stdout=b"sample-body\n" + status))
    monkeypatch.setattr(rds_ca.subprocess, "run", run)
    if status == b"200":
        assert rds_ca.download_region("ap-southeast-2") == b"sample-body"
    else:
        with pytest.raises(rds_ca.CertificateError, match="Unexpected AWS RDS bundle response"):
            rds_ca.download_region("ap-southeast-2")
    args = run.call_args.args[0]
    assert args[:2] == ["curl", "--disable"]
    assert args[-1] == "https://truststore.pki.rds.amazonaws.com/ap-southeast-2/ap-southeast-2-bundle.pem"
    assert not {"--location", "--insecure"}.intersection(args)
    assert run.call_args.kwargs["timeout"] == 35


def test_release_build_uses_the_private_overlay_context(monkeypatch):
    prepare = MagicMock()
    command = MagicMock()
    monkeypatch.setattr(rds_ca, "prepare_context", prepare)
    monkeypatch.setattr(release_cli, "command", command)
    monkeypatch.setattr(release_cli, "inspect_image", MagicMock())

    release_cli.build({"mode": "sqs-aws", "commit": "0" * 40, "schema": BASELINE_HEAD})

    context = prepare.call_args.args[0]
    assert not context.is_relative_to(rds_ca.SOURCE_ROOT)
    assert command.call_args_list[1].args[0][-1] == str(context)
    assert not context.parent.exists()


def test_sydney_managed_sqs_identity_uses_only_the_regional_endpoint():
    region = "ap-southeast-2"
    assert managed_sqs.queue_identity(region, "000000000000", "review") == (
        "https://sqs.ap-southeast-2.amazonaws.com", "ops-demo-review-jobs",
    )
    env = {"AWS_EXECUTION_ENV": "AWS_ECS_FARGATE", "AWS_REGION": region}
    assert managed_sqs.ecs_environment(env, region, task_role=False) is None
    with pytest.raises(ValueError, match="Unexpected managed SQS environment"):
        managed_sqs.ecs_environment(env | {"AWS_DEFAULT_REGION": "ap-south-1"}, region, task_role=False)


@pytest.mark.parametrize("identity", [
    ("operations_demo", "demo_api", False),
    ("operations_test", "demo_api", True),
    ("operations_demo", "demo_admin", True),
])
def test_database_connection_must_match_tls_identity(identity):
    connection = MagicMock()
    connection.execute.return_value.one.return_value = identity
    with pytest.raises(aws_demo.DemoFailure, match="identity or TLS"):
        aws_demo.verify_database(connection, "gate")


def test_migration_uses_verified_connection_and_rechecks_after_commit(monkeypatch, database_environment):
    from alembic import command

    url = aws_demo.database_url("migrate", database_environment | {"DEMO_DB_USER": "demo_migrator"})
    engine = MagicMock()
    transaction = engine.begin.return_value
    migrating = transaction.__enter__.return_value
    observing = engine.connect.return_value.__enter__.return_value
    config = MagicMock(attributes={})
    verify = MagicMock()
    schema = MagicMock()
    grant = MagicMock()
    upgrade = MagicMock()
    calls = MagicMock()
    for name, call in {
        "verify": verify, "schema": schema, "grant": grant, "upgrade": upgrade,
        "leave_transaction": transaction.__exit__,
    }.items():
        calls.attach_mock(call, name)
    monkeypatch.setattr("sqlalchemy.create_engine", lambda *_args, **_kwargs: engine)
    monkeypatch.setattr(aws_demo, "alembic_schema", lambda: (config, BASELINE_HEAD))
    monkeypatch.setattr(aws_demo, "verify_database", verify)
    monkeypatch.setattr(aws_demo, "verify_schema", schema)
    monkeypatch.setattr(aws_demo, "grant_application_access", grant)
    monkeypatch.setattr(command, "upgrade", upgrade)

    assert aws_demo.setup_database("migrate", url) == BASELINE_HEAD
    assert config.attributes["connection"] is migrating
    assert [call[0] for call in calls.mock_calls] == [
        "verify", "upgrade", "schema", "grant", "leave_transaction", "verify", "schema",
    ]
    verify.assert_called_with(observing, "migrate")
    schema.assert_called_with(observing, BASELINE_HEAD)
    engine.dispose.assert_called_once()


def test_bootstrap_uses_scram_verifiers_and_separates_ddl_access():
    connection = MagicMock()
    driver = connection.connection.driver_connection
    driver.pgconn.encrypt_password.return_value = b"SCRAM-SHA-256$synthetic_verifier"
    password = "synthetic raw text"
    aws_demo.bootstrap_roles(connection, {
        f"DEMO_{role}_PASSWORD": password for role in ("API", "WORKER", "MIGRATE")
    })
    statements = [call.args[0] for call in connection.exec_driver_sql.call_args_list]
    assert all(password not in statement for statement in statements)
    assert sum(statement.startswith("CREATE ROLE") for statement in statements) == 3
    assert [statement for statement in statements if statement.startswith("GRANT CREATE")] == [
        'GRANT CREATE ON SCHEMA public TO "demo_migrator"',
    ]
    assert all(call.args[2] == b"scram-sha-256" for call in driver.pgconn.encrypt_password.call_args_list)


def test_schema_gate_refuses_wrong_revision():
    connection = MagicMock()
    connection.exec_driver_sql.return_value.scalars.return_value.all.return_value = ["f0c54f3ad450"]
    with pytest.raises(aws_demo.DemoFailure, match="migration head"):
        aws_demo.verify_schema(connection, BASELINE_HEAD)


def test_smoke_waits_for_readiness_and_writes_only_once(monkeypatch):
    payload = {"demo": "ecs-fargate"}
    request = MagicMock(side_effect=[
        URLError("temporarily unavailable"), {"status": "ready"},
        {"id": 1, "status": "pending", "payload": payload},
        {"id": 1, "status": "running", "payload": payload},
        {"id": 1, "status": "succeeded", "payload": payload},
    ])
    monkeypatch.setattr(aws_demo, "request_json", request)
    monkeypatch.setattr(aws_demo, "sleep", lambda _seconds: None)
    opener = object()
    aws_demo.smoke_check(opener)
    assert [call.args[1] for call in request.call_args_list] == [
        "/ready", "/ready", "/jobs", "/jobs/1", "/jobs/1",
    ]
    assert request.call_args_list[2].kwargs == {"status": 201}


def test_smoke_does_not_retry_an_ambiguous_post(monkeypatch):
    request = MagicMock(side_effect=[{"status": "ready"}, TimeoutError("synthetic response")])
    monkeypatch.setattr(aws_demo, "request_json", request)
    with pytest.raises(TimeoutError):
        aws_demo.smoke_check(object())
    assert [call.args[1] for call in request.call_args_list] == ["/ready", "/jobs"]


def test_smoke_rejects_redirects_and_hides_error_details(monkeypatch, capsys):
    assert aws_demo.NoRedirect().redirect_request(None, None, 302, "", {}, "https://example.invalid") is None
    monkeypatch.setattr(aws_demo, "main", MagicMock(side_effect=RuntimeError("synthetic secret")))
    assert aws_demo.cli(["migrate"]) == 1
    result = capsys.readouterr()
    assert result.out == ""
    assert json.loads(result.err) == {"event": "demo_failed", "step": "migrate"}


def test_deadline_interrupts_stalled_operation():
    with pytest.raises(aws_demo.DemoFailure, match="time limit"), aws_demo.time_limit(0.05):
        time.sleep(2)


@pytest.mark.parametrize("region, hours, total", [
    ("us-east-1", 8, "0.47"),
    ("us-east-1", 24, "1.21"),
    ("us-east-1", 168, "7.85"),
    ("us-east-1", 730, "34.27"),
    ("ap-south-1", 8, "0.48"),
    ("ap-south-1", 24, "1.22"),
    ("ap-south-1", 168, "7.90"),
    ("ap-south-1", 730, "34.59"),
    ("ap-southeast-2", 8, "0.60"),
])
def test_reviewed_cost_matrix(region, hours, total):
    calculator = Path(__file__).resolve().parents[1] / "infra/terraform/demo/cost.py"
    items = runpy.run_path(str(calculator))["line_items"](region, hours)
    assert sum(quantity * rate for _, quantity, rate in items).quantize(Decimal("0.01")) == Decimal(total)


def test_sydney_eight_hour_cost_includes_sqs_and_hourly_alarm_allowance():
    calculator = Path(__file__).resolve().parents[1] / "infra/terraform/demo/cost.py"
    items = runpy.run_path(str(calculator))["line_items"](
        "ap-southeast-2", 8, broker_minutes=7, jobs=1, cloudwatch_alarms=True,
    )
    costs = {label: quantity * rate for label, quantity, rate in items}
    assert costs["Standard SQS requests (first paid tier)"] == Decimal("0.0000196")
    assert costs["CloudWatch standard alarm metric-months"] == Decimal("24") / 730 * Decimal("0.10")
    assert sum(costs.values()).quantize(Decimal("0.01")) == Decimal("0.61")
