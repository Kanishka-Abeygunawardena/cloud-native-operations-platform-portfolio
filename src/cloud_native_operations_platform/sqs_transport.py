"""Opt-in SQS transports. All durable job decisions happen in PostgreSQL."""

import argparse
import json
import os
import re
from time import monotonic, sleep
from uuid import UUID, uuid4

from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import sessionmaker

from cloud_native_operations_platform.database import DatabaseIdentityError, create_database_engine
from cloud_native_operations_platform.job_queue import DispatchMessage, JobQueue
from cloud_native_operations_platform.kind_demo import UnexpectedSchemaRevision
from cloud_native_operations_platform.managed_sqs import ecs_environment, queue_identity, task_session
from cloud_native_operations_platform.observability import metrics_listener, sqs_event, worker_metrics
from cloud_native_operations_platform.tracing import mark_outcome, span, trace_runtime
from cloud_native_operations_platform.outbox import Outbox
from cloud_native_operations_platform.worker import log_event, process_claim, stop_on_signals, summarize_payload


ENDPOINT = "http://sqs:9324"
REGION = "us-east-1"
ACCOUNT = "000000000000"
VISIBILITY_SECONDS = 60
RECEIVE_LIMIT = 8
INT_LIMIT = 2**31 - 1


class BrokerUnavailable(RuntimeError):
    pass


def message_body(message):
    return json.dumps(
        {"version": 1, "event_id": str(message.event_id), "job_id": message.job_id, "generation": message.generation},
        separators=(",", ":"),
    )


def unique_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("Duplicate envelope fields.")
    return fields


def parse_message(body) -> DispatchMessage | None:
    if not isinstance(body, str) or len(body) > 1024:
        return None
    try:
        fields = json.loads(body, object_pairs_hook=unique_fields)
        if not isinstance(fields, dict) or fields.keys() != {"version", "event_id", "job_id", "generation"}:
            return None
        version, job_id, generation = (fields[key] for key in ("version", "job_id", "generation"))
        if (type(version) is not int or version != 1 or type(job_id) is not int
                or type(generation) is not int or not 0 < job_id <= INT_LIMIT or not 0 < generation <= INT_LIMIT
                or not isinstance(fields["event_id"], str)):
            return None
        identifier = UUID(fields["event_id"])
        if str(identifier) == fields["event_id"]:
            return DispatchMessage(identifier, job_id, generation)
    except (ValueError, RecursionError):
        pass
    return None


def local_client(*, read_timeout):
    import boto3
    from botocore.config import Config
    from botocore.session import Session

    # Replace the profile provider so a missing ambient profile cannot block the local client.
    isolated = Session(session_vars={"profile": (None, None, None, None)})
    isolated.set_config_variable("config_file", "/dev/null")
    isolated.set_config_variable("credentials_file", "/dev/null")
    isolated.set_config_variable("data_path", "")
    return boto3.session.Session(
        botocore_session=isolated, aws_access_key_id="local", aws_secret_access_key="local", region_name=REGION,
    ).client(
        "sqs", endpoint_url=ENDPOINT,
        config=Config(connect_timeout=2, read_timeout=read_timeout, retries={"total_max_attempts": 1},
                      proxies={}, defaults_mode="standard", ignore_configured_endpoint_urls=True),
    )


class Broker:
    def __init__(self, run_id, *, action_timeout=4):
        if not re.fullmatch(r"prometheus-stack-[0-9a-f]{24}", run_id or ""):
            raise ValueError("Invalid disposable queue name.")
        self.name = run_id
        self.source = f"{ENDPOINT}/{ACCOUNT}/{run_id}"
        self.dead_letter = f"{self.source}-dlq"
        self.actions = local_client(read_timeout=action_timeout)
        self.polls = local_client(read_timeout=13)

    def close(self):
        self.actions.close()
        self.polls.close()

    def provision(self):
        redrive_policy = {
            "deadLetterTargetArn": f"arn:aws:sqs:{REGION}:{ACCOUNT}:{self.name}-dlq",
            "maxReceiveCount": RECEIVE_LIMIT,
        }
        for name, url, attributes in (
            (f"{self.name}-dlq", self.dead_letter, {}),
            (self.name, self.source, {
                "VisibilityTimeout": str(VISIBILITY_SECONDS),
                "RedrivePolicy": json.dumps(redrive_policy),
            }),
        ):
            result = self.call(self.actions.create_queue, QueueName=name, Attributes=attributes)
            if result.get("QueueUrl") != url:
                raise BrokerUnavailable("The local broker returned an unexpected queue URL.")
            actual = self.call(self.actions.get_queue_attributes, QueueUrl=url, AttributeNames=["QueueArn"])
            if actual.get("Attributes", {}).get("QueueArn") != f"arn:aws:sqs:{REGION}:{ACCOUNT}:{name}":
                raise BrokerUnavailable("The local broker returned an unexpected queue identity.")

    @staticmethod
    def call(action, *, diagnostic_stage=None, **kwargs):
        from botocore.exceptions import BotoCoreError, ClientError

        try:
            return action(**kwargs)
        except (BotoCoreError, ClientError) as error:
            if diagnostic_stage in ("source_queue", "dead_letter_queue"):
                report_queue_failure(diagnostic_stage, error)
            raise BrokerUnavailable("Message broker operation failed.") from None

    def send(self, message):
        response = self.call(self.actions.send_message, QueueUrl=self.source, MessageBody=message_body(message))
        if not response.get("MessageId"):
            raise BrokerUnavailable("The broker did not confirm the send.")

    def receive(self, wait):
        messages = self.call(
            self.polls.receive_message, QueueUrl=self.source, MaxNumberOfMessages=1, WaitTimeSeconds=wait,
        ).get("Messages", [])
        return messages[0] if messages else None

    def acknowledge(self, receipt):
        self.call(self.actions.delete_message, QueueUrl=self.source, ReceiptHandle=receipt)

    def defer(self, receipt):
        self.call(self.actions.change_message_visibility, QueueUrl=self.source,
                  ReceiptHandle=receipt, VisibilityTimeout=10)

    def dlq_depth(self):
        response = self.call(self.actions.get_queue_attributes, QueueUrl=self.dead_letter,
                             AttributeNames=["ApproximateNumberOfMessages"])
        return int(response["Attributes"]["ApproximateNumberOfMessages"])

    def depths(self):
        fields = ["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"]
        source = self.call(self.actions.get_queue_attributes, QueueUrl=self.source, AttributeNames=fields)
        return (*(int(source["Attributes"][field]) for field in fields), self.dlq_depth())


def https_only(policy, arn):
    policy = json.loads(policy, object_pairs_hook=unique_fields)
    [statement] = policy["Statement"]
    return (
        statement["Effect"] == "Deny" and statement["Action"] in ("sqs:*", ["sqs:*"])
        and statement["Principal"] in ("*", {"AWS": "*"})
        and statement["Resource"] in (arn, [arn])
        and statement["Condition"] == {"Bool": {"aws:SecureTransport": "false"}}
    )


def report_queue_failure(stage, error):
    from botocore import exceptions

    event = {
        "event": "managed_queue_verification_failed",
        "stage": stage,
        "operation": "GetQueueAttributes",
    }

    if isinstance(error, exceptions.ClientError):
        allowed_codes = {
            "AccessDenied", "AccessDeniedException",
            "InvalidSecurity", "InvalidAttributeName",
            "InvalidAttributeValue", "InvalidParameterValue",
            "InvalidAddress", "QueueDoesNotExist",
            "AWS.SimpleQueueService.NonExistentQueue",
            "ExpiredToken", "ExpiredTokenException",
            "InvalidClientTokenId", "SignatureDoesNotMatch",
            "RequestThrottled", "ThrottlingException",
            "UnsupportedOperation", "InternalError",
            "ServiceUnavailable",
        }
        code = error.response.get("Error", {}).get("Code")
        event["category"] = "service_error"
        event["service_code"] = (
            code if isinstance(code, str) and code in allowed_codes
            else "other"
        )
    else:
        categories = (
            (exceptions.SSLError, "tls_error"),
            (exceptions.ConnectTimeoutError, "connect_timeout"),
            (exceptions.ReadTimeoutError, "read_timeout"),
            (exceptions.EndpointConnectionError, "endpoint_connection"),
            (exceptions.CredentialRetrievalError, "credential_error"),
            (exceptions.NoCredentialsError, "credential_error"),
            (exceptions.PartialCredentialsError, "credential_error"),
            (exceptions.ParamValidationError, "parameter_validation"),
        )
        event["category"] = next(
            (category for kind, category in categories
             if isinstance(error, kind)),
            "sdk_error",
        )

    print(json.dumps(event), flush=True)


def verify_queues(broker, region, account, name):
    source_arn = f"arn:aws:sqs:{region}:{account}:{name}"
    # AWS rejects FifoQueue as a requested attribute on these standard queues.
    common = ["QueueArn", "SqsManagedSseEnabled", "MessageRetentionPeriod", "RedrivePolicy", "Policy"]
    try:
        source = broker.call(broker.actions.get_queue_attributes, diagnostic_stage="source_queue",
                             QueueUrl=broker.source,
                             AttributeNames=[*common, "VisibilityTimeout"])["Attributes"]
        dead = broker.call(broker.actions.get_queue_attributes, diagnostic_stage="dead_letter_queue",
                             QueueUrl=broker.dead_letter,
                           AttributeNames=[*common, "RedriveAllowPolicy"])["Attributes"]
        redrive = json.loads(source["RedrivePolicy"], object_pairs_hook=unique_fields)
        count = redrive["maxReceiveCount"]
        if (
            source["QueueArn"] == source_arn and dead["QueueArn"] == f"{source_arn}-dlq"
            and all(attrs.get("FifoQueue", "false") == "false" and attrs["SqsManagedSseEnabled"] == "true"
                    and https_only(attrs["Policy"], attrs["QueueArn"])
                    for attrs in (source, dead))
            and source["VisibilityTimeout"] == str(VISIBILITY_SECONDS)
            and redrive["deadLetterTargetArn"] == dead["QueueArn"]
            and ((type(count) is int and count == RECEIVE_LIMIT) or count == str(RECEIVE_LIMIT))
            and 0 < int(source["MessageRetentionPeriod"]) < int(dead["MessageRetentionPeriod"])
            and "RedrivePolicy" not in dead
            and json.loads(dead["RedriveAllowPolicy"], object_pairs_hook=unique_fields)
            == {"redrivePermission": "byQueue", "sourceQueueArns": [source_arn]}
        ):
            return
    except (KeyError, ValueError, TypeError, RecursionError):
        pass
    raise BrokerUnavailable("Managed queue identity or attributes did not match.")


class ManagedBroker(Broker):
    def __init__(self, settings, env, *, session_factory=task_session):
        from botocore.config import Config

        region, account, run_id = settings.sqs_aws_region, settings.sqs_aws_account_id, settings.sqs_aws_run_id
        endpoint, name = queue_identity(region, account, run_id)
        self.source = f"{endpoint}/{account}/{name}"
        self.dead_letter = f"{self.source}-dlq"
        if (settings.sqs_aws_source_url, settings.sqs_aws_dlq_url) != (self.source, self.dead_letter):
            raise BrokerUnavailable("Managed queue URLs did not match.")
        path = ecs_environment(env, region, task_role=True)
        session = session_factory(region, account, run_id, path)

        def client(timeout):
            return session.create_client(
                "sqs", region_name=region, endpoint_url=endpoint, verify=True,
                config=Config(connect_timeout=2, read_timeout=timeout, retries={"total_max_attempts": 1},
                              proxies={}, defaults_mode="standard", ignore_configured_endpoint_urls=True),
            )

        self.actions = client(4)
        try:
            self.polls = client(13)
            try:
                verify_queues(self, region, account, name)
            except BaseException:
                self.polls.close()
                raise
        except BaseException:
            self.actions.close()
            raise

    def provision(self):
        raise BrokerUnavailable("Managed queue provisioning is disabled.")


def publish_one(outbox, broker):
    publication = outbox.reserve()
    if publication is None:
        return False
    with span("sqs.publish", parent=getattr(publication, "traceparent", None), root=True, kind="producer"):
        try:
            broker.send(publication.message)
        except BrokerUnavailable:
            outcome = outbox.finish(publication, sent=False)
            mark_outcome("parked" if outcome == "parked" else "publish_failed")
            sqs_event("publish_parked" if outcome == "parked" else "publish_failed")
        else:
            if outbox.finish(publication, sent=True) == "sent":
                mark_outcome("published")
                sqs_event("published")
            else:
                mark_outcome("unconfirmed")
    return True


def consume_one(queue, broker, worker_id, should_stop, *, wait, handler=summarize_payload):
    delivery = broker.receive(wait)
    if delivery is None or should_stop():
        return
    message = parse_message(delivery.get("Body"))
    receipt = delivery.get("ReceiptHandle")
    if message is None or not isinstance(receipt, str) or not receipt:
        sqs_event("poison")
        return
    decision = queue.claim_event(message)
    if decision == "poison":
        sqs_event("poison")
    elif decision == "defer":
        broker.defer(receipt)
        sqs_event("deferred")
    elif decision == "ack":
        sqs_event("duplicate")
        broker.acknowledge(receipt)
        sqs_event("acknowledged")
    elif process_claim(queue, decision, worker_id, handler) is not None:
        # The job transaction has returned successfully, including a retry's new outbox row.
        broker.acknowledge(receipt)
        sqs_event("acknowledged")


def run_loop(action, queue, outbox, broker, should_stop, *, once=False, recover=True):
    worker_id = uuid4().hex
    while not should_stop():
        try:
            # Recovery is DB-driven and runs even if the old broker notification was lost.
            for recovered in queue.recover_expired(transport="sqs") if recover else ():
                log_event("lease_expired", worker_id, job_id=recovered.job_id,
                          attempt=recovered.attempt_count, outcome=recovered.status)
            if should_stop():
                break
            if action == "relay":
                if not publish_one(outbox, broker) and not once:
                    sleep(0.5)
            else:
                consume_one(queue, broker, worker_id, should_stop, wait=0 if once else 10)
        except (DatabaseIdentityError, UnexpectedSchemaRevision):
            sqs_event("configuration_rejected")
            return 1
        except SQLAlchemyError:
            sqs_event("database_unavailable")
            if once:
                return 1
            sleep(2)
        except BrokerUnavailable:
            sqs_event("broker_unavailable")
            if once:
                return 1
            sleep(2)
        if once:
            break
    return 0


def broker_loop(action, sessions, store, broker, settings, *, once=False, deadline=None):
    with trace_runtime(getattr(settings, "trace_local", False), action), stop_on_signals() as interrupted, metrics_listener(
        worker_metrics.registry, settings.metrics_port, host=settings.metrics_host, component="sqs",
    ):
        def should_stop():
            return interrupted() or (deadline is not None and monotonic() >= deadline)

        return run_loop(action, JobQueue(sessions), store, broker, should_stop, once=once,
                        recover=deadline is None or action == "consume")


def managed_run(action, engine, settings, *, once=False):
    # The launcher verifies the pinned database identity before opening the broker.
    deadline = monotonic() + 300
    sessions = sessionmaker(engine)
    broker = ManagedBroker(settings, os.environ)
    try:
        print(json.dumps({"event": "managed_broker_ready", "step": action}), flush=True)
        return broker_loop(action, sessions, Outbox(sessions), broker, settings, once=once, deadline=deadline)
    finally:
        broker.close()


def main():
    from cloud_native_operations_platform.config import settings

    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="action", required=True)
    for action in ("relay", "consume"):
        actions.add_parser(action).add_argument("--once", action="store_true")
    for action in ("provision", "status"):
        actions.add_parser(action)
    actions.add_parser("rearm").add_argument("event_id", type=UUID)
    actions.add_parser("transfer").add_argument("job_id", type=int)
    args = parser.parse_args()
    if settings.job_queue_transport != "sqs-local" or not settings.require_disposable_db:
        sqs_event("configuration_rejected")
        return 1

    engine = create_database_engine(pool_size=1, max_overflow=0)
    sessions = sessionmaker(engine)
    store = Outbox(sessions)
    broker = None
    try:
        if args.action == "rearm":
            return 0 if store.rearm(args.event_id) else 1
        if args.action == "transfer":
            return 0 if 0 < args.job_id <= INT_LIMIT and store.transfer_to_postgres(args.job_id) else 1
        broker = Broker(settings.sqs_run_id)
        if args.action == "provision":
            deadline = monotonic() + 15
            while True:
                try:
                    broker.provision()
                    break
                except BrokerUnavailable:
                    if monotonic() >= deadline:
                        raise
                    sleep(0.3)
        elif args.action == "status":
            report = store.report()
            try:
                report["dlq_depth"] = broker.dlq_depth()
            except BrokerUnavailable:
                report["dlq_depth"] = None
            print(json.dumps(report))
        else:
            return broker_loop(args.action, sessions, store, broker, settings, once=args.once)
        return 0
    finally:
        if broker is not None:
            broker.close()
        engine.dispose()


if __name__ == "__main__":
    try:
        result = main()
    except Exception:
        sqs_event("configuration_rejected")
        result = 1
    raise SystemExit(result)
