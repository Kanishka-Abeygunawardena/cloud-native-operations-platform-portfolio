"""Offline release contract and bounded task orchestration. No AWS client is constructed here."""
import hashlib
import json
import re
from datetime import UTC, datetime, timedelta


# Synthetic values for offline policy tests. GitHub never issues zero-valued IDs.
REPOSITORY = "example-owner/cloud-native-operations-platform-portfolio"
OWNER_ID = "0"
REPOSITORY_ID = "0"
OIDC = "token.actions.githubusercontent.com"
WORKFLOWS = {"publish": "Publish approved release", "deploy": "Deploy approved release"}
REGIONS = ("us-east-1", "ap-south-1", "ap-southeast-2")


class ReleaseError(RuntimeError):
    pass


def require(condition, message):
    if not condition:
        raise ReleaseError(message)


def fields(value, names):
    require(type(value) is dict and set(value) == set(names.split()), "Unexpected release fields.")


def matches(pattern, value):
    return isinstance(value, str) and re.fullmatch(pattern, value) is not None


def sha256(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"),
                                     ensure_ascii=True, allow_nan=False).encode()).hexdigest()


def identity(value):
    fields(value, "account_id region run_id commit schema mode digest")
    require(matches(r"[0-9]{12}", value["account_id"]), "Invalid account.")
    require(value["region"] in REGIONS, "Invalid region.")
    require(matches(r"[a-z][a-z0-9-]{1,16}[a-z0-9]", value["run_id"])
            and "--" not in value["run_id"], "Invalid run.")
    require(matches(r"[0-9a-f]{40}", value["commit"]), "Invalid commit.")
    require(matches(r"[0-9a-f]{12}", value["schema"]), "Invalid schema.")
    require(value["mode"] in ("postgres", "sqs-aws"), "Invalid transport.")
    require(matches(r"sha256:[0-9a-f]{64}", value["digest"]), "Invalid image digest.")
    return value


def names(release):
    identity(release)
    account, region = release["account_id"], release["region"]
    name = "ops-demo-" + release["run_id"]
    ecs = f"arn:aws:ecs:{region}:{account}"
    return {
        "name": name, "cluster": f"{ecs}:cluster/{name}",
        "task_prefix": f"{ecs}:task/{name}/", "definition_prefix": f"{ecs}:task-definition/{name}-",
        "repository_arn": f"arn:aws:ecr:{region}:{account}:repository/{name}",
        "repository_url": f"{account}.dkr.ecr.{region}.amazonaws.com/{name}",
        "role_prefix": f"arn:aws:iam::{account}:role/{name}-",
        "log_group": f"/ecs/{name}",
        "log_prefix": f"arn:aws:logs:{region}:{account}:log-group:/ecs/{name}:log-stream:demo/",
    }


def manifest(value):
    fields(value, "release task_definitions network migration")
    release = identity(value["release"])
    n = names(release)
    kinds = "app broker" if release["mode"] == "sqs-aws" else "app"
    fields(value["task_definitions"], kinds)
    for kind, definition in value["task_definitions"].items():
        fields(definition, "arn sha256")
        require(matches(re.escape(n["definition_prefix"] + kind + ":") + r"[1-9][0-9]*", definition["arn"]),
                "Unexpected task definition revision.")
        require(matches(r"[0-9a-f]{64}", definition["sha256"]), "Invalid definition fingerprint.")
    network = value["network"]
    fields(network, "subnets securityGroups assignPublicIp")
    for key, prefix in (("subnets", "subnet-"), ("securityGroups", "sg-")):
        ids = network[key]
        require(type(ids) is list and len(ids) == 1
                and matches(prefix + r"(?:[0-9a-f]{8}|[0-9a-f]{17})", ids[0]), "Invalid demo network.")
    require(network["assignPublicIp"] == "ENABLED", "Unexpected demo network mode.")
    receipt = value["migration"]
    fields(receipt, "task_arn task_definition_arn image_digest schema_revision exit_code")
    require(matches(re.escape(n["task_prefix"]) + r"[0-9a-f]{32}", receipt["task_arn"]),
            "Unexpected migration task.")
    require(matches(re.escape(n["definition_prefix"] + "migrate:") + r"[1-9][0-9]*",
                    receipt["task_definition_arn"]), "Unexpected migration definition.")
    require(receipt["image_digest"] == release["digest"] and receipt["schema_revision"] == release["schema"]
            and type(receipt["exit_code"]) is int and receipt["exit_code"] == 0, "Invalid migration receipt.")
    return value


def approved_manifest(value, expected_hash):
    manifest(value)
    require(matches(r"[0-9a-f]{64}", expected_hash) and sha256(value) == expected_hash,
            "Manifest is not the reviewed manifest.")
    return value


def rollback_target(current, previous, evidence):
    manifest(current)
    manifest(previous)
    fields(evidence, "outcome manifest_sha256")
    require(evidence["outcome"] == "success" and evidence["manifest_sha256"] == sha256(previous),
            "No verified previous release.")
    for key in ("account_id", "region", "run_id", "schema", "mode"):
        require(current["release"][key] == previous["release"][key], "Incompatible rollback target.")
    require(current["network"] == previous["network"], "Rollback network changed.")
    require(sha256(current) != sha256(previous)
            and current["release"]["digest"] != previous["release"]["digest"], "No distinct previous image.")
    return previous


def trust_policy(release, purpose, subject, starts, ends):
    n = names(release)
    require(purpose in WORKFLOWS, "Invalid role purpose.")
    legacy = f"repo:{REPOSITORY}:ref:refs/heads/main"
    owner, repo = REPOSITORY.split("/")
    immutable = f"repo:{owner}@{OWNER_ID}/{repo}@{REPOSITORY_ID}:ref:refs/heads/main"
    require(subject in (legacy, immutable), "Unreviewed OIDC subject.")
    require(isinstance(starts, datetime) and isinstance(ends, datetime)
            and starts.tzinfo is not None and ends.tzinfo is not None
            and timedelta(0) < ends - starts <= timedelta(minutes=30), "Invalid authorization window.")
    iso = lambda dt: dt.astimezone(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")
    return {"Version": "2012-10-17", "Statement": [{
        "Effect": "Allow", "Action": "sts:AssumeRoleWithWebIdentity",
        "Principal": {"Federated": f"arn:aws:iam::{release['account_id']}:oidc-provider/{OIDC}"},
        "Condition": {
            "StringEquals": {f"{OIDC}:aud": "sts.amazonaws.com", f"{OIDC}:sub": subject,
                             f"{OIDC}:repository_id": REPOSITORY_ID,
                             f"{OIDC}:repository_owner_id": OWNER_ID, f"{OIDC}:actor_id": OWNER_ID,
                             f"{OIDC}:ref": "refs/heads/main", f"{OIDC}:workflow": WORKFLOWS[purpose]},
            "DateGreaterThanEquals": {"aws:CurrentTime": iso(starts)},
            "DateLessThan": {"aws:CurrentTime": iso(ends)},
        },
    }]}


def allow(actions, resources, condition=None):
    result = {"Effect": "Allow", "Action": actions, "Resource": resources}
    if condition is not None:
        result["Condition"] = condition
    return result


def publish_policy(release):
    n = names(release)
    return {"Version": "2012-10-17", "Statement": [
        allow(["ecr:GetAuthorizationToken"], "*"),
        allow(["ecr:BatchCheckLayerAvailability", "ecr:InitiateLayerUpload", "ecr:UploadLayerPart",
               "ecr:CompleteLayerUpload", "ecr:PutImage", "ecr:BatchGetImage", "ecr:DescribeImages",
               "ecr:DescribeRepositories"], n["repository_arn"]),
    ]}


def deploy_policy(value):
    manifest(value)
    n = names(value["release"])
    kinds = value["task_definitions"]
    roles = [n["role_prefix"] + "app-exec"]
    if "broker" in kinds:
        roles += [n["role_prefix"] + "broker-exec", n["role_prefix"] + "broker-task"]
    cluster = {"ArnEquals": {"ecs:cluster": n["cluster"]}}
    return {"Version": "2012-10-17", "Statement": [
        allow(["ecs:RunTask"], [d["arn"] for d in kinds.values()],
              {**cluster, "Bool": {"ecs:enable-execute-command": "false"}}),
        allow(["iam:PassRole"], roles, {"StringEquals": {"iam:PassedToService": "ecs-tasks.amazonaws.com"}}),
        allow(["ecs:DescribeTasks", "ecs:StopTask"], n["task_prefix"] + "*", cluster),
        # These APIs have no usable task-definition ARN resource restriction.
        # The read-only wildcard is deliberate; the adapter still validates all returned identities.
        allow(["ecs:DescribeTaskDefinition"], "*"),
        allow(["ecr:DescribeImages"], n["repository_arn"]),
        allow(["ecs:ListTasks"], "*", cluster),
        allow(["logs:GetLogEvents"], n["log_prefix"] + "*"),
    ]}


def verify_definition(value, kind, definition):
    manifest(value)
    expected = value["task_definitions"][kind]
    n = names(value["release"])
    image = n["repository_url"] + "@" + value["release"]["digest"]
    require(definition.get("taskDefinitionArn") == expected["arn"]
            and sha256(definition) == expected["sha256"], "Task definition fingerprint mismatch.")
    require(definition.get("status") == "ACTIVE" and definition.get("networkMode") == "awsvpc"
            and definition.get("runtimePlatform") == {"cpuArchitecture": "ARM64", "operatingSystemFamily": "LINUX"}
            and "FARGATE" in definition.get("requiresCompatibilities", []), "Unexpected runtime platform.")
    expected_names = ({"broker-schema-gate", "relay", "consume"} if kind == "broker" else
                      {"schema-gate", "api", "smoke"} | ({"worker"} if value["release"]["mode"] == "postgres" else set()))
    containers = definition.get("containerDefinitions", [])
    require(len(containers) == len(expected_names) and {c.get("name") for c in containers} == expected_names
            and all(c.get("image") == image and c.get("readonlyRootFilesystem") is True
                    and c.get("user") == "10001:10001" and not c.get("portMappings")
                    for c in containers), "Unexpected container configuration.")
    require(definition.get("executionRoleArn") == n["role_prefix"] + kind + "-exec"
            and definition.get("taskRoleArn") == (n["role_prefix"] + "broker-task" if kind == "broker" else None),
            "Unexpected task roles.")
    return definition


def launch_request(value, kind, invocation):
    manifest(value)
    require(matches(r"[0-9]{1,16}-[0-9]{1,4}", invocation), "Invalid invocation identity.")
    n = names(value["release"])
    started = f"rel-{invocation}-{kind}"
    return {"cluster": n["cluster"], "taskDefinition": value["task_definitions"][kind]["arn"],
            "count": 1, "launchType": "FARGATE", "platformVersion": "1.4.0",
            "enableExecuteCommand": False, "networkConfiguration": {"awsvpcConfiguration": value["network"]},
            "startedBy": started, "clientToken": sha256([value, kind, invocation])}


def verify_task(value, kind, task, invocation):
    n = names(value["release"])
    require(matches(re.escape(n["task_prefix"]) + r"[0-9a-f]{32}", task.get("taskArn"))
            and task.get("clusterArn") == n["cluster"]
            and task.get("taskDefinitionArn") == value["task_definitions"][kind]["arn"]
            and task.get("startedBy") == launch_request(value, kind, invocation)["startedBy"],
            "Unowned or unexpected task.")
    return task["taskArn"]


def execute(value, expected_hash, invocation, driver, *, clock, sleep, record):
    """Driver is injected. It must authenticate/verify live preflight separately.
    record receives only sanitized identifiers. Ambiguous launch never retries.
    """
    approved_manifest(value, expected_hash)
    for kind in value["task_definitions"]:
        launch_request(value, kind, invocation)
    driver.preflight(value)
    launched = {}
    attempted = []
    deadline = clock() + 300

    def start(kind):
        require(clock() < deadline, "Launch deadline exceeded.")
        request = launch_request(value, kind, invocation)
        attempted.append(kind)
        record({"event": "launch_intent", "started_by": request["startedBy"], "kind": kind})
        task = driver.launch(request)
        arn = verify_task(value, kind, task, invocation)
        launched[kind] = arn
        record({"event": "task_recorded", "task_arn": arn, "kind": kind})

    def wait(kind, until, goal):
        while clock() < until:
            task = driver.observe(launched[kind])
            require(verify_task(value, kind, task, invocation) == launched[kind], "Unexpected observed task.")
            if driver.reached(value, kind, task, goal):
                return
            # Stopped app logs can arrive after the task state. The adapter rejects failed exits;
            # allow a bounded wait for the success log, but never accept a stopped broker as ready.
            require(kind == "app" or task.get("lastStatus") != "STOPPED", "Broker stopped before readiness.")
            sleep(2)
        raise ReleaseError("Task deadline exceeded.")

    failure = None
    cleanup = []
    try:
        if "broker" in value["task_definitions"]:
            start("broker")
            wait("broker", min(deadline, clock() + 90), "ready")
        start("app")
        wait("app", deadline, "smoke")
    except BaseException as exc:
        failure = exc
    finally:
        # Recover ambiguous launches via the exact run marker; do not rerun RunTask.
        for kind in reversed(attempted):
            try:
                if kind not in launched:
                    marker = launch_request(value, kind, invocation)["startedBy"]
                    found = driver.find(marker)
                    require(len(found) == 1, "Ambiguous launch requires operator reconciliation.")
                    launched[kind] = verify_task(value, kind, found[0], invocation)
                    record({"event": "task_recovered", "kind": kind, "task_arn": launched[kind]})
                arn = launched[kind]
                task = driver.observe(arn)
                require(verify_task(value, kind, task, invocation) == arn, "Unexpected observed task.")
                if task.get("lastStatus") != "STOPPED":
                    driver.stop(arn)
                    stop_deadline = clock() + 60
                    while clock() < stop_deadline:
                        task = driver.observe(arn)
                        require(verify_task(value, kind, task, invocation) == arn, "Unexpected observed task.")
                        if task.get("lastStatus") == "STOPPED":
                            break
                        sleep(2)
                require(task.get("lastStatus") == "STOPPED", "Task stop not verified.")
                record({"event": "task_stopped", "kind": kind, "task_arn": arn})
            except BaseException:
                cleanup.append(kind)
        if cleanup:
            record({"event": "operator_cleanup_required", "kinds": cleanup})
            raise ReleaseError("Task cleanup not verified; operator intervention required.") from None
    if failure is not None:
        raise ReleaseError("Deployment failed; recorded tasks reconciled.") from None
    return {"outcome": "success", "manifest_sha256": sha256(value)}
