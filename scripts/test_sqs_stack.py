"""Run the opt-in SQS tests using isolated, ownership-verified Docker resources."""

import argparse
import json
import signal

import pytest

from scripts.test_container_stack import (
    ROOT, ContainerStack, StackError, assert_loopback, built_image, local_builder, local_context,
)


BROKER_IMAGE = (
    "docker.io/softwaremill/elasticmq-native:1.7.1"
    "@sha256:e4580ab9ad1bd5cd37b4ba04911bc5ccc8cd2d9ab4de56ece65acee71c24e05c"
)


class SqsStack(ContainerStack):
    service_ports = {}
    replicated_services = ContainerStack.replicated_services | {"sqs-worker"}
    extra_files = ("compose.sqs-test.yaml",)
    extra_services = frozenset({"sqs", "sqs-init", "relay", "sqs-worker"})

    def __init__(self, *args, observability=False):
        super().__init__(*args, observability=observability)
        if observability:
            self.extra_files = (*self.extra_files, "compose.sqs-observability.yaml")

    def verify_replica(self, name, identifier, network_id, *, started):
        scope = self.docker("network", "inspect", "--format", "{{.Internal}}", network_id).stdout.strip()
        if scope != "true":
            raise StackError("The SQS stack requires an internal Docker network.")
        if name != "sqs":
            return super().verify_replica(name, identifier, network_id, started=started)
        item = self.owned("container", identifier)
        mounts = {(m["Type"], m["Source"], m["Destination"], m["RW"]) for m in item["mounts"]
                  if m["Type"] != "tmpfs"}
        expected = {
            ("bind", str(ROOT / "infra/sqs" / file), f"/opt/{file}", False)
            for file in ("elasticmq.conf", "logback.xml")
        }
        limits = json.loads(self.docker(
            "container", "inspect", "--format",
            '{"readonly":{{.HostConfig.ReadonlyRootfs}},"memory":{{.HostConfig.Memory}},'
            '"cpus":{{.HostConfig.NanoCpus}},"pids":{{.HostConfig.PidsLimit}},'
            '"caps":{{json .HostConfig.CapDrop}},"tmpfs":{{json .HostConfig.Tmpfs}}}',
            identifier,
        ).stdout)
        if (item["labels"].get("com.docker.compose.service") != name
                or item["network"] != f"{self.name}_default" or mounts != expected
                or item["image_name"] != BROKER_IMAGE or item["user"] != "10001:10001"
                or (limits["readonly"], limits["memory"], limits["cpus"], limits["pids"], limits["caps"])
                != (True, 256 * 1024**2, 500_000_000, 64, ["ALL"])
                or set(limits["tmpfs"] or {}) != {"/data", "/tmp"}):
            raise StackError("The broker image, mounts or resource controls do not match the test profile.")
        assert_loopback(item["bindings"], name, started=False)
        if started:
            network_name = f"{self.name}_default"
            attached = item["networks"] or {}
            if set(attached) != {network_name} or attached[network_name]["NetworkID"] != network_id:
                raise StackError("The broker is outside the verified internal network.")
            assert_loopback(item["ports"], name, started=True)
        return item

    def start_service(self, name):
        service = self.service(name)
        self.docker("container", "start", service["id"], timeout=30)
        return self.service(name, started=True)

    def stop_service(self, name):
        service = self.service(name, started=True)
        self.docker("container", "stop", service["id"], timeout=40)
        if name in {"relay", "sqs-worker"} and self.owned("container", service["id"])["state"]["ExitCode"] != 0:
            raise StackError(f"Disposable {name} did not shut down cleanly.")

    def run_once(self, name):
        service = self.start_service(name)
        status = self.docker("container", "wait", service["id"], timeout=40).stdout.strip()
        if status != "0":
            raise StackError(f"Disposable {name} did not complete successfully.")

    def start(self):
        self.prepare()
        self.run_once("migrate")
        self.start_runtime()

    def start_runtime(self):
        self.compose("create", "--no-recreate", *sorted(self.extra_services))
        self.start_service("sqs")
        self.run_once("sqs-init")
        self.start_service("api")
        if self.observability:
            self.start_monitoring()

    def inside(self, code, *, allow_failure=False, timeout=75):
        api = self.service("api", started=True)
        return self.docker(
            "exec", "-i", api["id"], "python", "-B", "-", input_text=code,
            timeout=timeout, allow_failure=allow_failure,
        )


class Fixtures:
    def __init__(self, context, image, image_id, platform):
        self.args = (context, image, image_id, platform)

    @pytest.fixture(scope="session")
    def sqs_stack(self):
        stack = SqsStack(*self.args)
        print(f"Disposable SQS project: {stack.name}", flush=True)
        try:
            stack.start()
            yield stack
        finally:
            stack.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--platform", required=True, choices=["linux/arm64", "linux/amd64"])
    args = parser.parse_args()
    try:
        context = local_context()
        builder = local_builder(context, args.platform)
        with built_image(context, builder, args.platform, sqs=True) as (image, image_id):
            return pytest.main(
                ["-p", "no:cacheprovider", "-q", "-W", "error", "--tb=short", "-rA",
                 "tests/test_sqs_stack.py"], plugins=[Fixtures(context, image, image_id, args.platform)],
            )
    except StackError as error:
        print(error)
        return 1


if __name__ == "__main__":
    def interrupt(_signal, _frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupt)
    raise SystemExit(main())
