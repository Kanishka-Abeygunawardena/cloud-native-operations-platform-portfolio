import json
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import UUID

import pytest
from botocore.exceptions import CredentialRetrievalError
from botocore.stub import Stubber
from pydantic import ValidationError

from cloud_native_operations_platform import aws_demo, managed_sqs, sqs_transport
from cloud_native_operations_platform.config import Settings
from cloud_native_operations_platform.job_queue import DispatchMessage


REGION = "us-east-1"
ACCOUNT = "000000000000"
RUN = "review"
ENDPOINT = "https://sqs.us-east-1.amazonaws.com"
NAME = "ops-demo-review-jobs"
SOURCE = f"{ENDPOINT}/{ACCOUNT}/{NAME}"
ARN = f"arn:aws:sqs:{REGION}:{ACCOUNT}:{NAME}"
PATH = "/v2/credentials/11111111-2222-3333-4444-555555555555"
ENV = {"AWS_EXECUTION_ENV": "AWS_ECS_FARGATE", "AWS_REGION": REGION, managed_sqs.ECS_URI: PATH}
IDENTITY = {
    "job_queue_transport": "sqs-aws", "sqs_aws_region": REGION, "sqs_aws_account_id": ACCOUNT,
    "sqs_aws_run_id": RUN, "sqs_aws_source_url": SOURCE, "sqs_aws_dlq_url": f"{SOURCE}-dlq",
}


@pytest.fixture(autouse=True)
def deny_network(monkeypatch):
    def unexpected_connection(*_args, **_kwargs):
        pytest.fail("Managed SDK tests must not connect to any network endpoint.")

    monkeypatch.setattr("socket.socket.connect", unexpected_connection)
    monkeypatch.setattr("socket.socket.connect_ex", unexpected_connection)


def configuration(**overrides):
    return Settings(_env_file=None, database_url="postgresql+psycopg://127.0.0.1:1/unused",
                    **(IDENTITY | overrides))


def credentials(**overrides):
    return {
        "RoleArn": f"arn:aws:iam::{ACCOUNT}:role/ops-demo-{RUN}-broker-task",
        "AccessKeyId": "synthetic-key", "SecretAccessKey": "synthetic-secret", "Token": "synthetic-token",
        "Expiration": (datetime.now(UTC) + timedelta(hours=1)).isoformat(),
    } | overrides


def queue_attributes(arn):
    return {
        "QueueArn": arn, "SqsManagedSseEnabled": "true", "MessageRetentionPeriod": "345600",
        "Policy": json.dumps({"Version": "2012-10-17", "Statement": [{
            "Effect": "Deny", "Action": "sqs:*", "Principal": "*", "Resource": arn,
            "Condition": {"Bool": {"aws:SecureTransport": "false"}},
        }]}),
    }


@pytest.mark.parametrize("overrides", [
    {"job_queue_transport": "postgres"},
    {"job_queue_transport": "sqs-local", "require_disposable_db": True, "expected_db_system_id": "1",
     "sqs_run_id": "prometheus-stack-" + "a" * 24},
    {"sqs_run_id": "prometheus-stack-" + "a" * 24},
    {"require_disposable_db": True, "expected_db_system_id": "1"},
    {"sqs_aws_account_id": "bad"},
    {"sqs_aws_region": "us-west-2"},
    {"sqs_aws_run_id": "review--other"},
    {"sqs_aws_source_url": SOURCE.replace("https:", "http:")},
    {"sqs_aws_source_url": SOURCE.replace("sqs.", "sqs.example.invalid/")},
    {"sqs_aws_source_url": SOURCE.replace(ACCOUNT, "111111111111")},
    {"sqs_aws_source_url": SOURCE.replace("us-east-1", "ap-south-1")},
    {"sqs_aws_source_url": SOURCE + "?override=true"},
    {"sqs_aws_source_url": SOURCE + ".fifo"},
    {"sqs_aws_dlq_url": SOURCE},
    {"sqs_aws_dlq_url": SOURCE + "-dlq.fifo"},
    {"sqs_aws_dlq_url": None},
])
def test_configuration_requires_matching_managed_identity(overrides):
    assert configuration().job_queue_transport == "sqs-aws"
    with pytest.raises(ValidationError):
        configuration(**overrides)


@pytest.mark.parametrize("override", [
    {"AWS_EXECUTION_ENV": "AWS_ECS_EC2"},
    {"AWS_REGION": "ap-south-1"},
    {"AWS_DEFAULT_REGION": "ap-south-1"},
    {"AWS_EC2_METADATA_DISABLED": "false"},
    {"AWS_PROFILE": "synthetic"},
    {"AWS_ACCESS_KEY_ID": "synthetic"},
    {"AWS_WEB_IDENTITY_TOKEN_FILE": "/synthetic"},
    {"AWS_CONTAINER_CREDENTIALS_FULL_URI": "http://example.invalid"},
    {"AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE": "/synthetic"},
    {"AWS_ENDPOINT_URL_SQS": "https://example.invalid"},
    {"AWS_CA_BUNDLE": "/synthetic"},
    {"SQS_AWS_ENDPOINT_URL": "https://example.invalid"},
    {managed_sqs.ECS_URI: "/v2/credentials/../../invalid"},
    {managed_sqs.ECS_URI: "//example.invalid"},
])
def test_rejects_ambient_credentials_endpoints_and_tls_overrides(override):
    factory = Mock()
    with pytest.raises(ValueError, match="managed SQS environment|credential path"):
        sqs_transport.ManagedBroker(configuration(), ENV | override, session_factory=factory)
    factory.assert_not_called()


def test_api_and_setup_do_not_accept_broker_credentials():
    with pytest.raises(ValueError, match="without a task role"):
        managed_sqs.ecs_environment(ENV, REGION, task_role=False)
    unprivileged = {key: value for key, value in ENV.items() if key != managed_sqs.ECS_URI}
    assert managed_sqs.ecs_environment(unprivileged, REGION, task_role=False) is None
    with pytest.raises(ValueError, match="credential path"):
        managed_sqs.ecs_environment(unprivileged, REGION, task_role=True)


def test_credential_chain_is_exclusive_and_refreshes_temporary_credentials():
    fetch = Mock(side_effect=[
        credentials(Expiration=(datetime.now(UTC) + timedelta(minutes=1)).isoformat()),
        credentials(Token="synthetic-renewed"),
    ])
    session = managed_sqs.task_session(REGION, ACCOUNT, RUN, PATH, fetch=fetch)
    assert [provider.METHOD for provider in session.get_component("credential_provider").providers] == ["ecs-task-role"]
    loader = session.get_component("data_loader")
    assert loader.search_paths == [loader.BUILTIN_DATA_PATH]
    assert session.get_config_variable("config_file") == session.get_config_variable("credentials_file") == "/dev/null"
    assert session.get_credentials().get_frozen_credentials().token == "synthetic-renewed"
    assert [call.args for call in fetch.call_args_list] == [(PATH,), (PATH,)]


@pytest.mark.parametrize("override", [
    {"RoleArn": "arn:aws:iam::000000000000:role/other"},
    {"Expiration": "2000-01-01T00:00:00Z"},
    {"Token": ""},
])
def test_credential_delivery_rejects_wrong_role_expiry_and_missing_token(override):
    session = managed_sqs.task_session(REGION, ACCOUNT, RUN, PATH, fetch=lambda _path: credentials(**override))
    with pytest.raises(CredentialRetrievalError, match="Unavailable or invalid credentials") as failed:
        session.get_credentials()
    assert "synthetic" not in str(failed.value)


def test_credential_delivery_uses_fixed_host_and_never_follows_redirects(monkeypatch):
    http = Mock()
    connection = http.return_value
    connection.getresponse.return_value.status = 302
    monkeypatch.setattr(managed_sqs.http.client, "HTTPConnection", http)
    with pytest.raises(ValueError, match="delivery failed"):
        managed_sqs.fetch_task_credentials(PATH)
    http.assert_called_once_with("169.254.170.2", timeout=2)
    connection.request.assert_called_once_with("GET", PATH)
    connection.close.assert_called_once()


class Stubs:
    def __init__(self):
        self.clients = []
        self.stubs = []
        self.session = managed_sqs.task_session(REGION, ACCOUNT, RUN, PATH, fetch=lambda _path: credentials())
        # Requested fields from the Sydney standard-queue responses with synthetic ARNs.
        # Neither response included FifoQueue, and the DLQ omitted RedrivePolicy.
        self.source = queue_attributes(ARN) | {
            "VisibilityTimeout": "60",
            "RedrivePolicy": json.dumps({"deadLetterTargetArn": f"{ARN}-dlq", "maxReceiveCount": 8}),
        }
        self.dead = queue_attributes(f"{ARN}-dlq") | {
            "MessageRetentionPeriod": "1209600",
            "RedriveAllowPolicy": json.dumps({"redrivePermission": "byQueue", "sourceQueueArns": [ARN]}),
        }

    def create_client(self, service, **kwargs):
        assert service == "sqs"
        config = kwargs["config"]
        assert kwargs["endpoint_url"] == ENDPOINT and kwargs["region_name"] == REGION and kwargs["verify"] is True
        assert config.proxies == {} and config.retries == {"total_max_attempts": 1}
        assert config.connect_timeout == 2 and config.read_timeout == (4, 13)[len(self.clients)]
        client = self.session.create_client(service, **kwargs)
        stub = Stubber(client)
        stub.activate()
        self.clients.append(client)
        self.stubs.append(stub)
        if len(self.clients) == 1:
            names = ["QueueArn", "SqsManagedSseEnabled", "MessageRetentionPeriod", "RedrivePolicy", "Policy"]
            stub.add_response("get_queue_attributes", {"Attributes": self.source},
                              {"QueueUrl": SOURCE, "AttributeNames": [*names, "VisibilityTimeout"]})
            stub.add_response("get_queue_attributes", {"Attributes": self.dead},
                              {"QueueUrl": f"{SOURCE}-dlq", "AttributeNames": [*names, "RedriveAllowPolicy"]})
        return client

    def broker(self):
        return sqs_transport.ManagedBroker(configuration(), ENV, session_factory=lambda *_args: self)


def test_managed_broker_accepts_standard_queue_response_shapes():
    factory = Stubs()
    broker = factory.broker()
    try:
        for stub in factory.stubs:
            stub.assert_no_pending_responses()
    finally:
        broker.close()


@pytest.mark.parametrize(("queue", "field", "value"), [
    ("source", "QueueArn", ARN + "-other"),
    ("source", "QueueArn", ARN + ".fifo"),
    ("dead", "QueueArn", ARN),
    ("source", "FifoQueue", "true"),
    ("dead", "FifoQueue", "true"),
    ("source", "VisibilityTimeout", "30"),
    ("source", "RedrivePolicy", json.dumps({"deadLetterTargetArn": f"{ARN}-dlq", "maxReceiveCount": 9})),
    ("dead", "SqsManagedSseEnabled", "false"),
    ("dead", "MessageRetentionPeriod", "345600"),
    ("dead", "RedriveAllowPolicy", '{"redrivePermission":"allowAll"}'),
    ("dead", "RedrivePolicy", json.dumps({"deadLetterTargetArn": ARN, "maxReceiveCount": 8})),
    ("source", "Policy", '{"Statement":[]}'),
    ("dead", "Policy", queue_attributes(f"{ARN}-dlq")["Policy"].replace('"false"', '"true"')),
])
def test_managed_queue_checks_fail_closed(queue, field, value):
    factory = Stubs()
    getattr(factory, queue)[field] = value
    with pytest.raises(sqs_transport.BrokerUnavailable, match="identity or attributes"):
        factory.broker()
    for stub in factory.stubs:
        stub.assert_no_pending_responses()


@pytest.mark.parametrize(("queue", "field"), [
    ("source", "QueueArn"),
    ("source", "SqsManagedSseEnabled"),
    ("source", "MessageRetentionPeriod"),
    ("source", "RedrivePolicy"),
    ("source", "Policy"),
    ("source", "VisibilityTimeout"),
    ("dead", "QueueArn"),
    ("dead", "SqsManagedSseEnabled"),
    ("dead", "MessageRetentionPeriod"),
    ("dead", "Policy"),
    ("dead", "RedriveAllowPolicy"),
])
def test_managed_queue_checks_reject_missing_required_attributes(queue, field):
    factory = Stubs()
    del getattr(factory, queue)[field]
    with pytest.raises(sqs_transport.BrokerUnavailable, match="identity or attributes"):
        factory.broker()
    for stub in factory.stubs:
        stub.assert_no_pending_responses()


def test_broker_only_operates_on_source_and_reports_sanitized_errors():
    factory = Stubs()
    broker = factory.broker()
    actions, polls = factory.stubs
    message = DispatchMessage(UUID(int=1), 7, 1)
    body = sqs_transport.message_body(message)
    receipt = "synthetic-receipt"
    delivery = {"Body": body, "ReceiptHandle": receipt}
    try:
        with pytest.raises(sqs_transport.BrokerUnavailable, match="provisioning is disabled"):
            broker.provision()
        actions.add_response("send_message", {"MessageId": "test"}, {"QueueUrl": SOURCE, "MessageBody": body})
        broker.send(message)
        polls.add_response("receive_message", {"Messages": [delivery]},
                           {"QueueUrl": SOURCE, "MaxNumberOfMessages": 1, "WaitTimeSeconds": 10})
        assert broker.receive(10) == delivery
        actions.add_response("change_message_visibility", {},
                             {"QueueUrl": SOURCE, "ReceiptHandle": receipt, "VisibilityTimeout": 10})
        broker.defer(receipt)
        actions.add_response("delete_message", {}, {"QueueUrl": SOURCE, "ReceiptHandle": receipt})
        broker.acknowledge(receipt)
        actions.add_response("get_queue_attributes", {"Attributes": {"ApproximateNumberOfMessages": "2"}},
                             {"QueueUrl": SOURCE + "-dlq", "AttributeNames": ["ApproximateNumberOfMessages"]})
        assert broker.dlq_depth() == 2
        actions.add_client_error("send_message", "AccessDenied", "synthetic-sensitive-service-detail")
        with pytest.raises(sqs_transport.BrokerUnavailable, match="operation failed") as failed:
            broker.send(message)
        assert "synthetic" not in str(failed.value)
        assert failed.value.__suppress_context__
        actions.assert_no_pending_responses()
        polls.assert_no_pending_responses()
    finally:
        broker.close()


@pytest.mark.parametrize("completed", [True, False])
def test_managed_smoke_reports_outcome_after_a_single_post(monkeypatch, capsys, completed):
    payload = {"demo": "ecs-fargate"}
    send = Mock(side_effect=[
        {"status": "ready"}, {"id": 1, "payload": payload, "status": "pending"},
        {"id": 1, "payload": payload, "status": "succeeded" if completed else "failed"},
    ])
    monkeypatch.setattr(aws_demo, "request_json", send)
    assert aws_demo.cli(["smoke"]) == (0 if completed else 1)
    output = capsys.readouterr()
    assert json.loads(output.out if completed else output.err) == {
        "event": "demo_completed" if completed else "demo_failed", "step": "smoke",
    }
    assert [call.args[1] for call in send.call_args_list] == ["/ready", "/jobs", "/jobs/1"]


def test_broker_verifies_database_before_starting_or_resolving_credentials(monkeypatch):
    import cloud_native_operations_platform.config as config

    monkeypatch.setattr(config, "settings", configuration())
    run = Mock()
    engine = Mock()
    engine.connect.side_effect = aws_demo.DemoFailure("Database rejected")
    monkeypatch.setattr(sqs_transport, "managed_run", run)
    monkeypatch.setattr(aws_demo, "runtime_database", lambda *_args: engine)
    monkeypatch.setattr(aws_demo, "alembic_schema", lambda: (None, "synthetic-head"))
    with pytest.raises(aws_demo.DemoFailure, match="Database rejected"):
        aws_demo.broker_task("consume", SimpleNamespace())
    run.assert_not_called()
    engine.dispose.assert_called_once()


@pytest.mark.parametrize("action,recovers", [("relay", False), ("consume", True)])
def test_managed_broker_stops_at_deadline_and_consumer_owns_recovery(monkeypatch, action, recovers):
    loop = Mock(return_value=0)
    monkeypatch.setattr(sqs_transport, "run_loop", loop)
    monkeypatch.setattr(sqs_transport, "monotonic", lambda: 300)
    settings = configuration()
    assert sqs_transport.broker_loop(action, Mock(), Mock(), Mock(), settings, deadline=300) == 0
    assert loop.call_args.args[4]()
    assert loop.call_args.kwargs == {"once": False, "recover": recovers}


@pytest.mark.parametrize("stage", ["source_queue", "dead_letter_queue"])
@pytest.mark.parametrize(("error_kind", "category", "service_code"), [
    ("access_denied", "service_error", "AccessDenied"),
    ("unknown_service", "service_error", "other"),
    ("tls", "tls_error", None),
    ("connect_timeout", "connect_timeout", None),
    ("read_timeout", "read_timeout", None),
    ("endpoint", "endpoint_connection", None),
    ("credentials", "credential_error", None),
    ("validation", "parameter_validation", None),
])
def test_queue_failure_diagnostics_are_sanitized(
    stage, error_kind, category, service_code, capsys
):
    from botocore import exceptions

    secret = "synthetic-sensitive-detail"

    if error_kind in ("access_denied", "unknown_service"):
        error = exceptions.ClientError(
            {"Error": {
                "Code": "AccessDenied" if error_kind == "access_denied" else secret,
                "Message": secret,
            }},
            "GetQueueAttributes",
        )
    else:
        error = {
            "tls": lambda: exceptions.SSLError(endpoint_url=secret, error=secret),
            "connect_timeout": lambda: exceptions.ConnectTimeoutError(endpoint_url=secret),
            "read_timeout": lambda: exceptions.ReadTimeoutError(endpoint_url=secret),
            "endpoint": lambda: exceptions.EndpointConnectionError(endpoint_url=secret),
            "credentials": lambda: exceptions.CredentialRetrievalError(
                provider=secret, error_msg=secret
            ),
            "validation": lambda: exceptions.ParamValidationError(report=secret),
        }[error_kind]()

    broker = object.__new__(sqs_transport.Broker)
    broker.source = SOURCE
    broker.dead_letter = SOURCE + "-dlq"
    broker.actions = Mock()

    operation = broker.actions.get_queue_attributes
    operation.side_effect = (
        [error] if stage == "source_queue"
        else [{"Attributes": {}}, error]
    )

    with pytest.raises(sqs_transport.BrokerUnavailable) as failed:
        sqs_transport.verify_queues(broker, REGION, ACCOUNT, NAME)

    captured = capsys.readouterr()
    assert secret not in captured.out
    assert secret not in captured.err
    assert secret not in str(failed.value)
    assert failed.value.__suppress_context__

    expected = {
        "event": "managed_queue_verification_failed",
        "stage": stage,
        "operation": "GetQueueAttributes",
        "category": category,
    }

    if service_code is not None:
        expected["service_code"] = service_code

    assert json.loads(captured.out) == expected
    assert operation.call_count == (
        1 if stage == "source_queue" else 2
    )
