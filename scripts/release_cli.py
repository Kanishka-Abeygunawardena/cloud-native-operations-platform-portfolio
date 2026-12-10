"""Release tooling. Cloud execution is intentionally disabled pending activation review."""
import argparse
import base64
import hashlib
import json
import os
import signal
import subprocess
import tempfile
from datetime import datetime
from pathlib import Path
from time import monotonic, sleep

from scripts import rds_ca
from scripts import release_aws as aws
from scripts import release_delivery as r


LIVE_ENABLED = False
BASE_IMAGE = "ops-release-base:reviewed"
IMAGE = "ops-release:reviewed"


def parse_json(raw):
    r.require(isinstance(raw, str) and len(raw) <= 50000, "Invalid JSON input.")

    def unique(items):
        result = dict(items)
        r.require(len(result) == len(items), "Duplicate JSON fields.")
        return result

    try:
        return json.loads(raw, object_pairs_hook=unique)
    except (ValueError, TypeError, RecursionError):
        raise r.ReleaseError("Invalid JSON input.") from None


def validate_publish(value, expected_hash, commit):
    r.fields(value, "account_id region run_id commit schema mode")
    release = r.identity(value | {"digest": "sha256:" + "0" * 64})
    r.require(r.sha256(value) == expected_hash and release["commit"] == commit, "Unreviewed publish request.")
    return release


def validate_deploy(value, expected_hash):
    r.require(type(value) is dict and r.sha256(value) == expected_hash, "Unreviewed deploy request.")
    if value.get("operation") == "deploy":
        r.fields(value, "operation target")
        return r.manifest(value["target"])
    r.fields(value, "operation target current previous_evidence")
    r.require(value["operation"] == "rollback", "Unknown release operation.")
    return r.rollback_target(value["current"], value["target"], value["previous_evidence"])


def context(purpose):
    r.require(LIVE_ENABLED, "Live release execution is disabled pending approval.")
    env = os.environ
    r.require(env.get("GITHUB_ACTIONS") == "true" and env.get("GITHUB_EVENT_NAME") == "workflow_dispatch"
              and env.get("GITHUB_REF") == "refs/heads/main"
              and env.get("GITHUB_REPOSITORY") == r.REPOSITORY
              and env.get("GITHUB_REPOSITORY_ID") == r.REPOSITORY_ID
              and env.get("GITHUB_REPOSITORY_OWNER_ID") == r.OWNER_ID
              and env.get("GITHUB_ACTOR_ID") == r.OWNER_ID
              and env.get("GITHUB_WORKFLOW") == r.WORKFLOWS[purpose]
              and r.matches(r"[0-9a-f]{40}", env.get("GITHUB_SHA")), "Unexpected workflow identity.")
    invocation = f"{env.get('GITHUB_RUN_ID')}-{env.get('GITHUB_RUN_ATTEMPT')}"
    r.require(r.matches(r"[0-9]{1,16}-[0-9]{1,4}", invocation), "Invalid workflow run.")
    actual = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    r.require(actual == env["GITHUB_SHA"], "Checkout does not match workflow revision.")
    return invocation


def command(args, *, env=None, data=None, timeout=180, capture=False):
    try:
        result = subprocess.run(args, env=env, input=data, capture_output=True,
                                timeout=timeout, check=False)
    except (OSError, subprocess.TimeoutExpired):
        raise r.ReleaseError("Release command failed or timed out.") from None
    r.require(result.returncode == 0, "Release command failed.")
    return result.stdout if capture else None


def inspect_image(release):
    info = json.loads(command(["docker", "image", "inspect", IMAGE], capture=True, timeout=10))
    r.require(len(info) == 1, "Unexpected built image.")
    image = info[0]
    labels = image.get("Config", {}).get("Labels") or {}
    r.require(image.get("Architecture") == "arm64" and image.get("Os") == "linux"
              and image.get("Config", {}).get("User") == "10001:10001"
              and labels.get("org.opencontainers.image.revision") == release["commit"]
              and labels.get("ops.schema") == release["schema"] and labels.get("ops.mode") == release["mode"]
              and r.matches(r"sha256:[0-9a-f]{64}", image.get("Id")), "Unexpected built image metadata.")
    return image["Id"]


def build(release):
    with tempfile.TemporaryDirectory(prefix="ops-release-overlay-") as directory:
        overlay = Path(directory) / "context"
        rds_ca.prepare_context(overlay)
        command(["docker", "build", "--platform", "linux/arm64", "--build-arg",
                 "OPERATIONS_SQS=" + ("1" if release["mode"] == "sqs-aws" else "0"), "-t", BASE_IMAGE, "."],
                timeout=420)
        command(["docker", "build", "--platform", "linux/arm64", "--build-arg", "APP_IMAGE=" + BASE_IMAGE,
                 "--label", "org.opencontainers.image.revision=" + release["commit"],
                 "--label", "ops.schema=" + release["schema"], "--label", "ops.mode=" + release["mode"],
                 "-t", IMAGE, str(overlay)])
    inspect_image(release)
    command(["docker", "run", "--rm", "--network", "none", "--entrypoint", "python", IMAGE, "-c",
             "import sys; from alembic.config import Config; from alembic.script import ScriptDirectory; "
             "assert ScriptDirectory.from_config(Config('alembic.ini')).get_heads() == [sys.argv[1]]",
             release["schema"]], timeout=20)


def publish(release, call, session):
    n = r.names(release)
    aws.verify_caller(call, release, "publish", session)
    image_id = inspect_image(release)
    repositories = call("ecr", "describe-repositories", {"repositoryNames": [n["name"]]}).get("repositories", [])
    r.require(len(repositories) == 1 and repositories[0].get("repositoryUri") == n["repository_url"]
              and repositories[0].get("imageTagMutability") == "IMMUTABLE", "ECR repository not verified.")
    try:
        call("ecr", "describe-images", {"repositoryName": n["name"],
                                       "imageIds": [{"imageTag": release["commit"]}]})
    except aws.AwsError as exc:
        if exc.code != "ImageNotFoundException":
            raise
    else:
        raise r.ReleaseError("Immutable release tag already exists; reconcile separately.")
    auth = call("ecr", "get-authorization-token", {}).get("authorizationData", [])
    registry = n["repository_url"].split("/", 1)[0]
    r.require(len(auth) == 1 and auth[0].get("proxyEndpoint") == "https://" + registry, "Unexpected registry.")
    try:
        user, password = base64.b64decode(auth[0]["authorizationToken"], validate=True).split(b":", 1)
    except (ValueError, KeyError, TypeError):
        raise r.ReleaseError("Invalid registry authorization.") from None
    r.require(user == b"AWS" and bool(password), "Invalid registry authorization.")
    tag = n["repository_url"] + ":" + release["commit"]
    with tempfile.TemporaryDirectory(prefix="ops-docker-auth-") as directory:
        env = {"PATH": os.environ["PATH"], "HOME": os.environ["HOME"], "DOCKER_CONFIG": directory}
        command(["docker", "login", "--username", "AWS", "--password-stdin", registry],
                data=password, env=env, timeout=20)
        command(["docker", "tag", IMAGE, tag], env=env, timeout=10)
        command(["docker", "push", tag], env=env, timeout=240)
    images = call("ecr", "batch-get-image", {"repositoryName": n["name"],
                  "imageIds": [{"imageTag": release["commit"]}],
                  "acceptedMediaTypes": ["application/vnd.docker.distribution.manifest.v2+json",
                                         "application/vnd.oci.image.manifest.v1+json"]})
    r.require(not images.get("failures") and len(images.get("images", [])) == 1, "Published image not verified.")
    image = images["images"][0]
    raw = image["imageManifest"]
    digest = "sha256:" + hashlib.sha256(raw.encode()).hexdigest()
    r.require(image["imageId"].get("imageDigest") == digest and image["imageId"].get("imageTag") == release["commit"]
              and parse_json(raw).get("config", {}).get("digest") == image_id, "Published manifest mismatch.")
    result = release | {"digest": digest}
    aws.verify_image(call, result)
    return result


def prepare(purpose):
    invocation = context(purpose)
    value = parse_json(os.environ.get("RELEASE_JSON"))
    expected = os.environ.get("REVIEWED_SHA256")
    if purpose == "publish":
        release = validate_publish(value, expected, os.environ["GITHUB_SHA"])
    else:
        value = validate_deploy(value, expected)
        release = value["release"]
    n = r.names(release)
    return value, release, invocation, {
        "account": release["account_id"], "region": release["region"],
        "role": n["role_prefix"] + purpose, "session": "rel-" + invocation}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=("validate-manifest", "fingerprint", "policy", "prepare-publish",
                                            "prepare-deploy", "build", "publish", "deploy"))
    parser.add_argument("--manifest", type=Path)
    parser.add_argument("--purpose", choices=("publish", "deploy"))
    parser.add_argument("--subject")
    parser.add_argument("--starts")
    parser.add_argument("--ends")
    args = parser.parse_args()
    try:
        if args.action in ("validate-manifest", "fingerprint", "policy"):
            r.require(args.manifest is not None, "JSON file required.")
            value = parse_json(args.manifest.read_text())
            if args.action == "validate-manifest":
                r.manifest(value)
                print(json.dumps({"manifest_sha256": r.sha256(value)}))
            elif args.action == "fingerprint":
                print(json.dumps({"request_sha256": r.sha256(value)}))
            else:
                r.require(all((args.purpose, args.subject, args.starts, args.ends)), "Policy review inputs required.")
                if args.purpose == "publish":
                    r.fields(value, "account_id region run_id commit schema mode")
                    release = r.identity(value | {"digest": "sha256:" + "0" * 64})
                    permissions = r.publish_policy(release)
                else:
                    release = r.manifest(value)["release"]
                    permissions = r.deploy_policy(value)
                trust = r.trust_policy(release, args.purpose, args.subject,
                                       datetime.fromisoformat(args.starts), datetime.fromisoformat(args.ends))
                print(json.dumps({"review_only": True, "trust": trust, "permissions": permissions}, indent=2))
            return 0
        purpose = "deploy" if args.action in ("prepare-deploy", "deploy") else "publish"
        value, release, invocation, outputs = prepare(purpose)
        if args.action.startswith("prepare-"):
            with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as stream:
                for key, item in outputs.items():
                    stream.write(f"{key}={item}\n")
        elif args.action == "build":
            build(release)
        elif args.action == "publish":
            print(json.dumps(publish(release, aws.AwsCli(release["region"]), outputs["session"])), flush=True)
        elif args.action == "deploy":
            def interrupt(_signum, _frame):
                raise r.ReleaseError("Release interrupted.")

            signal.signal(signal.SIGTERM, interrupt)
            signal.signal(signal.SIGINT, interrupt)
            driver = aws.Driver(value, aws.AwsCli(release["region"]), outputs["session"])
            result = r.execute(value, r.sha256(value), invocation, driver, clock=monotonic, sleep=sleep,
                               record=lambda item: print(json.dumps(item), flush=True))
            print(json.dumps(result), flush=True)
        return 0
    except (r.ReleaseError, OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        # Do not print arbitrary remote responses, credentials, input manifests or exception payloads.
        print(json.dumps({"event": "release_failed", "action": args.action}), flush=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
