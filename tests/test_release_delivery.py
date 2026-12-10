"""Network-free tests of the release contract and injected orchestration."""
import copy
import unittest
from datetime import UTC, datetime, timedelta

from scripts import release_delivery as r


def candidate(mode="sqs-aws", *, region="us-east-1"):
    release = {"account_id": "000000000000", "region": region, "run_id": "review",
               "commit": "a" * 40, "schema": "c9a70f16b842", "mode": mode, "digest": "sha256:" + "b" * 64}
    n = r.names(release)
    kinds = ["app", "broker"] if mode == "sqs-aws" else ["app"]
    return {"release": release, "task_definitions": {
        k: {"arn": n["definition_prefix"] + k + ":1", "sha256": "c" * 64} for k in kinds},
        "network": {"subnets": ["subnet-" + "1" * 17], "securityGroups": ["sg-" + "2" * 17],
                    "assignPublicIp": "ENABLED"},
        "migration": {"task_arn": n["task_prefix"] + "3" * 32,
                      "task_definition_arn": n["definition_prefix"] + "migrate:1",
                      "image_digest": release["digest"], "schema_revision": release["schema"], "exit_code": 0}}


class FakeDriver:
    def __init__(self, value, *, fail_launch=None, timeout=False, fail_stop=False, missing=False):
        self.value, self.fail_launch, self.timeout = value, fail_launch, timeout
        self.fail_stop, self.missing = fail_stop, missing
        self.tasks, self.requests, self.stops = {}, [], []
        self.now = 0

    def clock(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds

    def preflight(self, value):
        r.manifest(value)

    def launch(self, request):
        self.requests.append(request)
        kind = request["startedBy"].split("-")[-1]
        arn = r.names(self.value["release"])["task_prefix"] + ("%032x" % len(self.requests))
        task = {"taskArn": arn, "clusterArn": request["cluster"], "taskDefinitionArn": request["taskDefinition"],
                "startedBy": request["startedBy"], "lastStatus": "RUNNING"}
        self.tasks[arn] = task
        if kind == self.fail_launch:
            raise RuntimeError("ambiguous launch")
        return task.copy()

    def observe(self, arn):
        return self.tasks[arn].copy()

    def reached(self, value, kind, task, goal):
        if self.timeout:
            return False
        if goal == "smoke":
            self.tasks[task["taskArn"]]["lastStatus"] = "STOPPED"
        return True

    def find(self, marker):
        return [] if self.missing else [t.copy() for t in self.tasks.values() if t["startedBy"] == marker]

    def stop(self, arn):
        self.stops.append(arn)
        if not self.fail_stop:
            self.tasks[arn]["lastStatus"] = "STOPPED"


class ReleaseTests(unittest.TestCase):
    def test_valid_manifest_and_fingerprint(self):
        value = candidate()
        self.assertEqual(r.approved_manifest(value, r.sha256(value)), value)
        with self.assertRaises(r.ReleaseError):
            r.approved_manifest(value, "0" * 64)

    def test_sydney_manifest_uses_regional_ecs_and_ecr_identities(self):
        value = candidate(region="ap-southeast-2")
        names = r.names(value["release"])
        self.assertEqual(names["cluster"], "arn:aws:ecs:ap-southeast-2:000000000000:cluster/ops-demo-review")
        self.assertEqual(names["repository_url"], "000000000000.dkr.ecr.ap-southeast-2.amazonaws.com/ops-demo-review")
        self.assertEqual(r.approved_manifest(value, r.sha256(value)), value)
        value["task_definitions"]["app"]["arn"] = candidate()["task_definitions"]["app"]["arn"]
        with self.assertRaisesRegex(r.ReleaseError, "Unexpected task definition revision"):
            r.manifest(value)

    def test_reject_wrong_identity(self):
        for key, bad in [("account_id", "bad"), ("region", "us-west-2"), ("run_id", "../bad"),
                         ("commit", "main"), ("schema", "head"), ("mode", "local"), ("digest", "latest")]:
            with self.subTest(key=key):
                value = candidate()
                value["release"][key] = bad
                with self.assertRaises(r.ReleaseError):
                    r.manifest(value)

    def test_reject_unapproved_task_or_network(self):
        for path, bad in [("arn", "arn:aws:ecs:us-east-1:000000000000:task-definition/other:1"),
                          ("sha256", "*")]:
            with self.subTest(path=path):
                value = candidate()
                value["task_definitions"]["app"][path] = bad
                with self.assertRaises(r.ReleaseError):
                    r.manifest(value)
        value = candidate()
        value["network"]["subnets"].append("subnet-12345678")
        with self.assertRaises(r.ReleaseError):
            r.manifest(value)

    def test_reject_receipt_mismatch(self):
        for key, bad in [("exit_code", False), ("exit_code", 1), ("schema_revision", "a" * 12),
                         ("image_digest", "sha256:" + "f" * 64), ("task_arn", "other")]:
            with self.subTest(key=key):
                value = candidate()
                value["migration"][key] = bad
                with self.assertRaises(r.ReleaseError):
                    r.manifest(value)

    def test_trust_exact_claims_and_window(self):
        value = candidate()["release"]
        start = datetime(2026, 12, 1, tzinfo=UTC)
        sub = f"repo:{r.REPOSITORY}:ref:refs/heads/main"
        policy = r.trust_policy(value, "publish", sub, start, start + timedelta(minutes=15))
        c = policy["Statement"][0]["Condition"]
        self.assertEqual(c["StringEquals"][r.OIDC + ":repository_id"], r.REPOSITORY_ID)
        self.assertEqual(c["StringEquals"][r.OIDC + ":actor_id"], r.OWNER_ID)
        self.assertEqual(c["StringEquals"][r.OIDC + ":workflow"], r.WORKFLOWS["publish"])
        self.assertIn("DateLessThan", c)
        for subject, duration in [("*", 15), (sub, 31), (sub, 0), (sub.replace("main", "dev"), 15)]:
            with self.subTest(subject=subject, duration=duration):
                with self.assertRaises(r.ReleaseError):
                    r.trust_policy(value, "publish", subject, start, start + timedelta(minutes=duration))

    def test_role_permissions_are_separate(self):
        value = candidate()
        pub = r.publish_policy(value["release"])["Statement"]
        dep = r.deploy_policy(value)["Statement"]
        self.assertEqual(pub[0]["Action"], ["ecr:GetAuthorizationToken"])
        self.assertEqual(pub[1]["Resource"], r.names(value["release"])["repository_arn"])
        self.assertEqual(dep[0]["Resource"], [d["arn"] for d in value["task_definitions"].values()])
        self.assertFalse(any("migrate" in arn or "bootstrap" in arn for arn in dep[1]["Resource"]))
        actions = [a for s in dep for a in s["Action"]]
        for forbidden in ["*", "ecs:*", "ecs:RegisterTaskDefinition", "ecs:UpdateService",
                          "secretsmanager:GetSecretValue", "ecr:PutImage", "iam:CreateRole"]:
            self.assertNotIn(forbidden, actions)

    def test_rollback_requires_verified_compatible_previous_release(self):
        current, previous = candidate(), candidate()
        previous["release"]["commit"] = "e" * 40
        previous["release"]["digest"] = "sha256:" + "e" * 64
        previous["migration"]["image_digest"] = previous["release"]["digest"]
        evidence = {"outcome": "success", "manifest_sha256": r.sha256(previous)}
        self.assertEqual(r.rollback_target(current, previous, evidence), previous)
        with self.assertRaises(r.ReleaseError):
            r.rollback_target(current, previous, {"outcome": "failed", "manifest_sha256": r.sha256(previous)})
        previous["release"]["schema"] = "e" * 12
        previous["migration"]["schema_revision"] = "e" * 12
        with self.assertRaises(r.ReleaseError):
            r.rollback_target(current, previous, {"outcome": "success", "manifest_sha256": r.sha256(previous)})

    def test_launch_has_no_overrides_and_is_deterministic(self):
        value = candidate()
        a = r.launch_request(value, "app", "1234-1")
        self.assertEqual(a, r.launch_request(value, "app", "1234-1"))
        self.assertNotEqual(a["clientToken"], r.launch_request(value, "broker", "1234-1")["clientToken"])
        self.assertEqual(a["count"], 1)
        self.assertFalse(a["enableExecuteCommand"])
        self.assertNotIn("overrides", a)

    def run_fake(self, driver):
        events = []
        result = r.execute(driver.value, r.sha256(driver.value), "1234-1", driver,
                           clock=driver.clock, sleep=driver.sleep, record=events.append)
        return result, events

    def test_successful_managed_smoke_stops_broker(self):
        driver = FakeDriver(candidate())
        result, events = self.run_fake(driver)
        self.assertEqual(result["outcome"], "success")
        self.assertEqual(len(driver.requests), 2)
        self.assertTrue(driver.requests[0]["startedBy"].endswith("broker"))
        self.assertEqual(len(driver.stops), 1)
        self.assertTrue(all(t["lastStatus"] == "STOPPED" for t in driver.tasks.values()))
        self.assertEqual(sum(e["event"] == "task_stopped" for e in events), 2)

    def test_default_postgres_smoke_has_no_broker(self):
        driver = FakeDriver(candidate("postgres"))
        self.run_fake(driver)
        self.assertEqual(len(driver.requests), 1)
        self.assertEqual(driver.stops, [])

    def test_ambiguous_launch_is_reconciled_not_repeated(self):
        driver = FakeDriver(candidate(), fail_launch="app")
        with self.assertRaisesRegex(r.ReleaseError, "Deployment failed"):
            self.run_fake(driver)
        self.assertEqual(len(driver.requests), 2)
        self.assertEqual(len(driver.stops), 2)

    def test_unknown_launch_requires_operator(self):
        driver = FakeDriver(candidate(), fail_launch="broker", missing=True)
        with self.assertRaisesRegex(r.ReleaseError, "cleanup not verified"):
            self.run_fake(driver)
        self.assertEqual(len(driver.requests), 1)

    def test_timeout_never_launches_app_and_stops_broker(self):
        driver = FakeDriver(candidate(), timeout=True)
        with self.assertRaisesRegex(r.ReleaseError, "Deployment failed"):
            self.run_fake(driver)
        self.assertEqual(len(driver.requests), 1)
        self.assertEqual(len(driver.stops), 1)
        self.assertEqual(driver.now, 90)

    def test_cleanup_failure_is_not_success(self):
        driver = FakeDriver(candidate(), fail_stop=True)
        with self.assertRaisesRegex(r.ReleaseError, "cleanup not verified"):
            self.run_fake(driver)
        self.assertEqual(driver.now, 60)

    def test_unowned_task_is_never_stopped(self):
        driver = FakeDriver(candidate())
        real = driver.observe
        driver.observe = lambda arn: real(arn) | {"startedBy": "foreign"}
        with self.assertRaisesRegex(r.ReleaseError, "cleanup not verified"):
            self.run_fake(driver)
        self.assertEqual(driver.stops, [])

    def test_definition_checks_fingerprint_platform_and_roles(self):
        value = candidate("postgres")
        n = r.names(value["release"])
        definition = {"taskDefinitionArn": value["task_definitions"]["app"]["arn"], "status": "ACTIVE",
                      "networkMode": "awsvpc", "requiresCompatibilities": ["FARGATE"],
                      "runtimePlatform": {"cpuArchitecture": "ARM64", "operatingSystemFamily": "LINUX"},
                      "executionRoleArn": n["role_prefix"] + "app-exec",
                      "containerDefinitions": [{"name": name, "image": n["repository_url"] + "@" + value["release"]["digest"],
                                                "readonlyRootFilesystem": True, "user": "10001:10001"}
                                               for name in ("schema-gate", "api", "worker", "smoke")]}
        value["task_definitions"]["app"]["sha256"] = r.sha256(definition)
        r.verify_definition(value, "app", definition)
        for key, bad in [("taskRoleArn", n["role_prefix"] + "broker-task"), ("networkMode", "bridge")]:
            changed = copy.deepcopy(definition) | {key: bad}
            value["task_definitions"]["app"]["sha256"] = r.sha256(changed)
            with self.assertRaises(r.ReleaseError):
                r.verify_definition(value, "app", changed)


if __name__ == "__main__":
    unittest.main()
