"""Stubbed AWS responses and fail-closed workflow entry tests."""
import base64
import copy
import hashlib
import json
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from scripts import release_aws as a
from scripts import release_cli as cli
from scripts import release_delivery as r
from test_release_delivery import candidate


class DriverTests(unittest.TestCase):
    def setUp(self):
        self.value = candidate()
        self.n = r.names(self.value["release"])
        self.arn = self.n["task_prefix"] + "a" * 32
        self.call = Mock()
        self.driver = a.Driver(self.value, self.call, "rel-1234-1", pause=lambda _: None)

    def test_sydney_cli_passes_the_approved_region(self):
        env = {"PATH": "/usr/bin:/bin", "HOME": "/unused",
               "AWS_ACCESS_KEY_ID": "synthetic", "AWS_SECRET_ACCESS_KEY": "synthetic", "AWS_SESSION_TOKEN": "synthetic"}
        with patch.dict("os.environ", env, clear=True), patch.object(a.subprocess, "run") as run:
            run.return_value = Mock(returncode=0, stdout="{}")
            self.assertEqual(a.AwsCli("ap-southeast-2")("ecs", "describe-tasks", {}), {})
            self.assertIn("--region", run.call_args.args[0])
            index = run.call_args.args[0].index("--region")
            self.assertEqual(run.call_args.args[0][index + 1], "ap-southeast-2")

    def test_observe_exact_task(self):
        task = {"taskArn": self.arn, "clusterArn": self.n["cluster"]}
        self.call.return_value = {"tasks": [task]}
        self.assertEqual(self.driver.observe(self.arn), task)
        self.call.return_value = {"tasks": [task | {"taskArn": self.n["task_prefix"] + "b" * 32}]}
        with self.assertRaises(r.ReleaseError):
            self.driver.observe(self.arn)

    def test_observe_retries_missing_only(self):
        task = {"taskArn": self.arn, "clusterArn": self.n["cluster"]}
        self.call.side_effect = [{"tasks": [], "failures": [{"reason": "MISSING"}]}, {"tasks": [task]}]
        self.assertEqual(self.driver.observe(self.arn), task)
        self.assertEqual(self.call.call_count, 2)

    def test_foreign_task_cannot_be_stopped(self):
        with self.assertRaises(r.ReleaseError):
            self.driver.stop("arn:aws:ecs:us-east-1:000000000000:task/foreign/" + "a" * 32)
        self.call.assert_not_called()

    def test_inventory_must_be_complete(self):
        self.call.return_value = {"taskArns": [], "nextToken": "more"}
        with self.assertRaises(r.ReleaseError):
            self.driver.list_tasks(desiredStatus="RUNNING")

    def test_ambiguous_launch_never_retries(self):
        self.call.return_value = {"tasks": [], "failures": [{"reason": "unavailable"}]}
        with self.assertRaises(r.ReleaseError):
            self.driver.launch(r.launch_request(self.value, "app", "1234-1"))
        self.call.assert_called_once()

    def test_logs_only_exact_owned_stream(self):
        self.call.return_value = {"events": [{"message": '{"event":"managed_broker_ready","step":"relay"}'}]}
        self.assertTrue(self.driver.event(self.arn, "relay", {"event": "managed_broker_ready", "step": "relay"}))
        self.call.assert_called_once_with("logs", "get-log-events",
            {"logGroupName": self.n["log_group"], "logStreamName": "demo/relay/" + "a" * 32,
             "startFromHead": True, "limit": 100})

    def test_no_log_stream_is_not_ready(self):
        self.call.side_effect = a.AwsError("ResourceNotFoundException")
        self.assertFalse(self.driver.event(self.arn, "consume", {"event": "managed_broker_ready"}))

    def test_smoke_requires_gate_and_exit_and_digest(self):
        image = self.value["release"]["digest"]
        task = {"taskArn": self.arn, "lastStatus": "STOPPED", "containers": [
            {"name": name, "lastStatus": "STOPPED", "exitCode": 0, "imageDigest": image}
            for name in ("schema-gate", "api", "smoke")]}
        with patch.object(self.driver, "event", return_value=True):
            self.assertTrue(self.driver.reached(self.value, "app", task, "smoke"))
            for bad in ("exitCode", "imageDigest"):
                changed = copy.deepcopy(task)
                changed["containers"][0][bad] = 1 if bad == "exitCode" else "wrong"
                with self.assertRaises(r.ReleaseError):
                    self.driver.reached(self.value, "app", changed, "smoke")

    def test_caller_must_be_exact_role_and_session(self):
        release = self.value["release"]
        self.call.return_value = {"Account": release["account_id"],
                                  "Arn": "arn:aws:sts::000000000000:assumed-role/ops-demo-review-deploy/rel-1234-1"}
        a.verify_caller(self.call, release, "deploy", "rel-1234-1")
        with self.assertRaises(r.ReleaseError):
            a.verify_caller(self.call, release, "publish", "rel-1234-1")

    def test_image_must_have_reviewed_tag_and_digest(self):
        release = self.value["release"]
        self.call.return_value = {"imageDetails": [{"imageDigest": release["digest"], "imageTags": [release["commit"]]}]}
        a.verify_image(self.call, release)
        self.call.return_value["imageDetails"][0]["imageTags"] = ["latest"]
        with self.assertRaises(r.ReleaseError):
            a.verify_image(self.call, release)

    def test_preflight_requires_exact_migration_evidence(self):
        receipt = self.value["migration"]
        image = self.value["release"]["digest"]
        migration = {"taskArn": receipt["task_arn"], "clusterArn": self.n["cluster"],
                     "taskDefinitionArn": receipt["task_definition_arn"], "lastStatus": "STOPPED",
                     "containers": [{"name": "migrate", "lastStatus": "STOPPED",
                                     "exitCode": 0, "imageDigest": image}]}

        def call(service, operation, payload):
            if operation == "get-caller-identity":
                return {"Account": "000000000000",
                        "Arn": "arn:aws:sts::000000000000:assumed-role/ops-demo-review-deploy/rel-1234-1"}
            if operation == "describe-images":
                return {"imageDetails": [{"imageDigest": image, "imageTags": [self.value["release"]["commit"]]}]}
            if operation == "list-tasks":
                return {"taskArns": []}
            if operation == "describe-task-definition":
                return {"taskDefinition": {"taskDefinitionArn": payload["taskDefinition"]}}
            if operation == "describe-tasks":
                return {"tasks": [migration]}
            if operation == "get-log-events":
                return {"events": [{"message": json.dumps({"event": "demo_completed", "step": "migrate",
                                                            "schema_revision": receipt["schema_revision"]})}]}
            self.fail("Unexpected operation")

        self.call.side_effect = call
        with patch.object(r, "verify_definition") as verify:
            self.driver.preflight(self.value)
            self.assertEqual(verify.call_count, 2)
            migration["containers"][0]["exitCode"] = 1
            with self.assertRaisesRegex(r.ReleaseError, "Migration task not verified"):
                self.driver.preflight(self.value)
        self.assertFalse(any(c.args[1] == "run-task" for c in self.call.call_args_list))


class PublishTests(unittest.TestCase):
    def setUp(self):
        self.release = candidate()["release"]
        self.n = r.names(self.release)
        self.config_id = "sha256:" + "9" * 64
        self.raw = json.dumps({"config": {"digest": self.config_id}})
        self.digest = "sha256:" + hashlib.sha256(self.raw.encode()).hexdigest()
        self.calls = []

    def response(self, service, operation, payload):
        self.calls.append((service, operation, payload))
        if operation == "get-caller-identity":
            return {"Account": "000000000000",
                    "Arn": "arn:aws:sts::000000000000:assumed-role/ops-demo-review-publish/rel-1234-1"}
        if operation == "describe-repositories":
            return {"repositories": [{"repositoryUri": self.n["repository_url"], "imageTagMutability": "IMMUTABLE"}]}
        if operation == "describe-images":
            if "imageTag" in payload["imageIds"][0]:
                raise a.AwsError("ImageNotFoundException")
            return {"imageDetails": [{"imageDigest": self.digest, "imageTags": [self.release["commit"]]}]}
        if operation == "get-authorization-token":
            return {"authorizationData": [{"proxyEndpoint": "https://" + self.n["repository_url"].split("/")[0],
                                           "authorizationToken": base64.b64encode(b"AWS:synthetic").decode()}]}
        if operation == "batch-get-image":
            return {"images": [{"imageManifest": self.raw, "imageId": {"imageDigest": self.digest,
                                                                       "imageTag": self.release["commit"]}}]}
        self.fail("Unexpected operation")

    def test_publish_validates_remote_digest_and_uses_stdin(self):
        with patch.object(cli, "inspect_image", return_value=self.config_id), patch.object(cli, "command") as command:
            result = cli.publish(self.release, self.response, "rel-1234-1")
        self.assertEqual(result["digest"], self.digest)
        login = command.call_args_list[0]
        self.assertIn("--password-stdin", login.args[0])
        self.assertEqual(login.kwargs["data"], b"synthetic")
        self.assertNotIn("synthetic", login.args[0])
        self.assertEqual(len(command.call_args_list), 3)

    def test_existing_immutable_tag_is_not_retried(self):
        def existing(service, operation, payload):
            if operation == "describe-images":
                return {"imageDetails": [{"imageDigest": self.digest}]}
            return self.response(service, operation, payload)

        with patch.object(cli, "inspect_image", return_value=self.config_id), patch.object(cli, "command") as command:
            with self.assertRaisesRegex(r.ReleaseError, "already exists"):
                cli.publish(self.release, existing, "rel-1234-1")
            command.assert_not_called()

    def test_manifest_mismatch_is_not_success(self):
        with patch.object(cli, "inspect_image", return_value="sha256:" + "8" * 64), patch.object(cli, "command"):
            with self.assertRaisesRegex(r.ReleaseError, "manifest mismatch"):
                cli.publish(self.release, self.response, "rel-1234-1")


class WorkflowTests(unittest.TestCase):
    def test_workflows_remain_disabled_and_manual(self):
        root = Path(__file__).resolve().parents[1] / ".github/workflows"
        for name in ("publish-release.yml", "deploy-release.yml"):
            value = (root / name).read_text()
            self.assertIn("workflow_dispatch:", value)
            self.assertIn("if: " + "$" + "{{ false }}", value)
            self.assertIn("permissions: {}", value)
            self.assertIn("role-duration-seconds: 900", value)
            self.assertIn("cancel-in-progress: false", value)
            for forbidden in ("pull_request:", "workflow_run:", "  push:", "aws-access-key-id:", "aws-secret-access-key:"):
                self.assertNotIn(forbidden, value)


class CliTests(unittest.TestCase):
    def test_live_context_disabled_before_commands(self):
        with patch.object(cli.subprocess, "check_output") as command:
            for purpose in ("publish", "deploy"):
                with self.assertRaisesRegex(r.ReleaseError, "disabled"):
                    cli.context(purpose)
            command.assert_not_called()

    def test_publish_exact_commit_and_request_hash(self):
        value = candidate()["release"].copy()
        del value["digest"]
        self.assertEqual(cli.validate_publish(value, r.sha256(value), value["commit"])["commit"], value["commit"])
        with self.assertRaises(r.ReleaseError):
            cli.validate_publish(value, r.sha256(value), "f" * 40)
        with self.assertRaises(r.ReleaseError):
            cli.validate_publish(value, "f" * 64, value["commit"])

    def test_deploy_bundle_hash_and_rollback_approval(self):
        target = candidate()
        bundle = {"operation": "deploy", "target": target}
        self.assertEqual(cli.validate_deploy(bundle, r.sha256(bundle)), target)
        with self.assertRaises(r.ReleaseError):
            cli.validate_deploy(bundle, "f" * 64)
        bundle = {"operation": "rollback", "target": target, "current": target,
                  "previous_evidence": {"outcome": "success", "manifest_sha256": r.sha256(target)}}
        with self.assertRaises(r.ReleaseError):
            cli.validate_deploy(bundle, r.sha256(bundle))

    def test_duplicate_json_fields_rejected(self):
        with self.assertRaises(r.ReleaseError):
            cli.parse_json('{"x":1,"x":2}')


if __name__ == "__main__":
    unittest.main()
