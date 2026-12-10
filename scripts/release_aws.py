"""AWS CLI adapter for the reviewed one-shot release contract.

Construction and invocation are deliberately gated by release_cli. Tests inject calls.
"""
import json
import os
import re
import subprocess
from time import sleep

from scripts import release_delivery as r


class AwsError(r.ReleaseError):
    def __init__(self, code):
        super().__init__("AWS operation failed.")
        self.code = code


class AwsCli:
    def __init__(self, region):
        r.require(region in r.REGIONS, "Unexpected AWS region.")
        self.region = region
        # Accept only the explicit short-lived credentials issued by the reviewed OIDC action.
        keys = ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN")
        r.require(all(os.environ.get(k) for k in keys), "Temporary credentials required.")
        self.env = {k: os.environ[k] for k in keys}
        self.env.update(PATH=os.environ["PATH"], HOME=os.environ["HOME"], AWS_CONFIG_FILE="/dev/null",
                        AWS_SHARED_CREDENTIALS_FILE="/dev/null", AWS_EC2_METADATA_DISABLED="true",
                        AWS_MAX_ATTEMPTS="1", AWS_RETRY_MODE="standard", AWS_PAGER="", AWS_CLI_AUTO_PROMPT="off")

    def __call__(self, service, operation, payload):
        try:
            result = subprocess.run(
                ["aws", service, operation, "--region", self.region, "--output", "json",
                 "--no-cli-pager", "--no-paginate", "--cli-connect-timeout", "3", "--cli-read-timeout", "8",
                 "--cli-input-json", json.dumps(payload, separators=(",", ":"))],
                env=self.env, capture_output=True, text=True, timeout=12, check=False)
        except (OSError, subprocess.TimeoutExpired):
            raise AwsError("TransportError") from None
        if result.returncode != 0:
            code = re.search(r"An error occurred \(([A-Za-z0-9]+)\)", result.stderr)
            raise AwsError(code.group(1) if code else "UnknownError")
        try:
            value = json.loads(result.stdout)
            r.require(type(value) is dict, "Unexpected AWS response.")
            return value
        except (ValueError, TypeError):
            raise AwsError("InvalidResponse") from None


def verify_caller(call, release, purpose, session):
    r.require(purpose in r.WORKFLOWS and r.matches(r"rel-[0-9]{1,16}-[0-9]{1,4}", session),
              "Invalid release session.")
    n = r.names(release)
    actual = call("sts", "get-caller-identity", {})
    expected = f"arn:aws:sts::{release['account_id']}:assumed-role/{n['name']}-{purpose}/{session}"
    r.require(actual.get("Account") == release["account_id"] and actual.get("Arn") == expected,
              "Unexpected caller identity.")


def verify_image(call, release):
    response = call("ecr", "describe-images", {"repositoryName": r.names(release)["name"],
                                             "imageIds": [{"imageDigest": release["digest"]}]})
    images = response.get("imageDetails", [])
    r.require(len(images) == 1 and images[0].get("imageDigest") == release["digest"]
              and release["commit"] in images[0].get("imageTags", []), "Approved image not found.")


def container_map(task):
    containers = task.get("containers", [])
    result = {c.get("name"): c for c in containers}
    r.require(len(result) == len(containers), "Duplicate container identity.")
    return result


class Driver:
    def __init__(self, value, call, session, *, pause=sleep):
        self.value = r.manifest(value)
        self.release = value["release"]
        self.n = r.names(self.release)
        self.call, self.session, self.pause = call, session, pause

    def owned_arn(self, arn):
        r.require(r.matches(re.escape(self.n["task_prefix"]) + r"[0-9a-f]{32}", arn),
                  "Unexpected task ARN.")
        return arn

    def list_tasks(self, **filters):
        result = self.call("ecs", "list-tasks", {"cluster": self.n["cluster"], **filters})
        r.require(not result.get("nextToken"), "Task inventory incomplete.")
        return [self.owned_arn(arn) for arn in result.get("taskArns", [])]

    def observe(self, arn):
        self.owned_arn(arn)
        for attempt in range(3):
            response = self.call("ecs", "describe-tasks", {"cluster": self.n["cluster"], "tasks": [arn]})
            tasks = response.get("tasks", [])
            if len(tasks) == 1 and not response.get("failures"):
                task = tasks[0]
                r.require(task.get("taskArn") == arn and task.get("clusterArn") == self.n["cluster"],
                          "Unexpected task identity.")
                return task
            r.require(not tasks and all(f.get("reason") == "MISSING" for f in response.get("failures", [])),
                      "Unexpected task observation.")
            if attempt < 2:
                self.pause(2)
        raise r.ReleaseError("Task observation incomplete.")

    def event(self, arn, container, expected):
        self.owned_arn(arn)
        r.require(container in {"migrate", "relay", "consume", "smoke"}, "Unexpected log stream.")
        stream = f"demo/{container}/{arn.rsplit('/', 1)[1]}"
        payload = {"logGroupName": self.n["log_group"], "logStreamName": stream,
                   "startFromHead": True, "limit": 100}
        for _ in range(3):
            try:
                result = self.call("logs", "get-log-events", payload)
            except AwsError as exc:
                if exc.code == "ResourceNotFoundException":
                    return False
                raise
            for item in result.get("events", []):
                try:
                    entry = json.loads(item["message"])
                except (ValueError, TypeError, KeyError):
                    continue
                if isinstance(entry, dict) and all(entry.get(k) == v for k, v in expected.items()):
                    return True
            token = result.get("nextForwardToken")
            if not token or token == payload.get("nextToken"):
                return False
            payload["nextToken"] = token
        return False

    def preflight(self, value):
        r.require(value == self.value, "Driver manifest mismatch.")
        verify_caller(self.call, self.release, "deploy", self.session)
        verify_image(self.call, self.release)
        r.require(not self.list_tasks(desiredStatus="RUNNING"), "Conflicting tasks exist.")
        for kind, expected in value["task_definitions"].items():
            result = self.call("ecs", "describe-task-definition", {"taskDefinition": expected["arn"]})
            r.verify_definition(value, kind, result["taskDefinition"])
        receipt = value["migration"]
        task = self.observe(receipt["task_arn"])
        migrate = container_map(task).get("migrate", {})
        r.require(task.get("taskDefinitionArn") == receipt["task_definition_arn"]
                  and task.get("lastStatus") == "STOPPED"
                  and migrate.get("lastStatus") == "STOPPED" and migrate.get("exitCode") == 0
                  and migrate.get("imageDigest") == receipt["image_digest"], "Migration task not verified.")
        r.require(self.event(receipt["task_arn"], "migrate",
                            {"event": "demo_completed", "step": "migrate",
                             "schema_revision": receipt["schema_revision"]}), "Migration log not verified.")
        # Network and receipt were reviewed from Terraform outputs; no network overrides are accepted.
        # Live VPC/security-group and authorization review remains an independent operator gate.

    def launch(self, request):
        response = self.call("ecs", "run-task", request)
        tasks = response.get("tasks", [])
        r.require(len(tasks) == 1 and not response.get("failures"), "Ambiguous task launch.")
        return tasks[0]

    def find(self, marker):
        r.require(r.matches(r"rel-[0-9]{1,16}-[0-9]{1,4}-(app|broker)", marker), "Unexpected launch marker.")
        for attempt in range(3):
            arns = self.list_tasks(startedBy=marker)
            if arns:
                return [self.observe(arn) for arn in arns]
            if attempt < 2:
                self.pause(2)
        return []

    def reached(self, value, kind, task, goal):
        r.require(value == self.value, "Driver manifest mismatch.")
        expected = ({"broker-schema-gate", "relay", "consume"} if kind == "broker" else
                    {"schema-gate", "api", "smoke"} | ({"worker"} if self.release["mode"] == "postgres" else set()))
        containers = container_map(task)
        if not expected.issubset(containers):
            return False
        r.require(set(containers) == expected, "Unexpected task containers.")
        if not all(containers[k].get("imageDigest") == self.release["digest"] for k in expected):
            if task.get("lastStatus") == "STOPPED":
                raise r.ReleaseError("Task image digest not verified.")
            return False
        if kind == "broker" and goal == "ready":
            gate = containers["broker-schema-gate"]
            return (task.get("lastStatus") == "RUNNING" and gate.get("lastStatus") == "STOPPED"
                    and gate.get("exitCode") == 0
                    and all(containers[k].get("lastStatus") == "RUNNING"
                            and self.event(task["taskArn"], k, {"event": "managed_broker_ready", "step": k})
                            for k in ("relay", "consume")))
        r.require(kind == "app" and goal == "smoke", "Unexpected observation goal.")
        if task.get("lastStatus") != "STOPPED":
            return False
        r.require(all(c.get("lastStatus") == "STOPPED" for c in containers.values())
                  and containers["schema-gate"].get("exitCode") == 0
                  and containers["smoke"].get("exitCode") == 0
                  and containers["api"].get("exitCode") in (0, 143)
                  and ("worker" not in containers or containers["worker"].get("exitCode") == 0),
                  "Smoke or sibling shutdown failed.")
        return self.event(task["taskArn"], "smoke", {"event": "demo_completed", "step": "smoke"})

    def stop(self, arn):
        self.owned_arn(arn)
        self.call("ecs", "stop-task", {"cluster": self.n["cluster"], "task": arn,
                                     "reason": "Approved bounded release cleanup"})
