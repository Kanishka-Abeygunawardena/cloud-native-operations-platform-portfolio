"""Verify release behavior and measure bounded, synthetic local workloads."""

import argparse
from contextlib import contextmanager
import json
import re
import signal
from threading import Event, Thread
from time import monotonic, sleep

import pytest

from scripts.test_container_stack import (
    ROOT, ContainerStack, StackError, built_image, local_builder, local_context,
)
from scripts.test_kind_stack import verify_disk
from scripts.test_sqs_stack import SqsStack


MIB = 1024**2
RUNTIME_LIMITS = {
    "db": (1.5, 1024, 128),
    "api": (0.5, 384, 64),
    "worker": (0.5, 256, 64),
    "sqs": (0.5, 256, 64),
    "relay": (0.5, 256, 64),
    "sqs-worker": (0.5, 256, 64),
    "queue-metrics": (0.25, 192, 64),
    "collector": (0.5, 512, 64),
}


def await_value(probe, seconds, diagnostic):
    deadline = monotonic() + seconds
    while monotonic() < deadline:
        value = probe()
        if value:
            return value
        sleep(0.25)
    raise StackError(diagnostic)


def validate_limits(stack, services):
    for name, replicas in services.items():
        cpu, memory, pids = RUNTIME_LIMITS[name]
        for item in replicas:
            values = stack.docker(
                "container", "inspect", "--format",
                "{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}} {{.HostConfig.MemorySwap}} {{.HostConfig.PidsLimit}} "
                "{{.Config.User}} {{.HostConfig.ReadonlyRootfs}} {{.HostConfig.Privileged}}",
                item["id"], timeout=6,
            ).stdout.split()
            expected = [str(int(cpu * 10**9)), str(memory * MIB), str(memory * MIB), str(pids)]
            if values[:4] != expected or values[-1] != "false":
                raise StackError(f"Disposable {name} lacks its configured resource limits.")
            if name != "db" and values[4:-1] not in (["10001:10001", "true"], ["65534:65534", "true"]):
                raise StackError(f"Disposable {name} lacks the expected runtime permissions.")
    cpu_total = sum(RUNTIME_LIMITS[name][0] * len(items) for name, items in services.items())
    memory_total = sum(RUNTIME_LIMITS[name][1] * len(items) for name, items in services.items())
    if cpu_total > 6 or memory_total > 4096:
        raise StackError("The release stack exceeds its aggregate CPU or memory cap.")


def ready(stack):
    api = stack.service("api", started=True)
    probe = "from urllib.request import urlopen; assert urlopen('http://127.0.0.1:8000/ready', timeout=2).status == 200"
    await_value(
        lambda: stack.docker("exec", api["id"], "python", "-B", "-c", probe,
                             allow_failure=True, timeout=5).returncode == 0,
        30, "The release API did not become ready.",
    )
    return api


def start_workers(stack, name, count):
    stack.compose("create", "--no-recreate", "--scale", f"{name}={count}", name)
    replicas = stack.replicas(name, count=count)
    validate_limits(stack, {name: replicas})
    stack.docker("container", "start", *(replica["id"] for replica in replicas), timeout=15)
    return stack.replicas(name, count=count, started=True)


@contextmanager
def local_stack(args, *, sqs=False, monitoring=False):
    stack = SqsStack(*args, observability=monitoring) if sqs else ContainerStack(*args)
    try:
        yield stack
    finally:
        stack.close()


def start_postgres(stack):
    stack.prepare()
    migrator = stack.service("migrate")
    stack.docker("container", "start", migrator["id"], timeout=15)
    if stack.docker("container", "wait", migrator["id"], timeout=40).stdout.strip() != "0":
        raise StackError("Disposable migration failed.")
    api = stack.service("api")
    stack.docker("container", "start", api["id"], timeout=15)


def memory_bytes(report):
    number, unit = re.fullmatch(r"(\d+(?:\.\d+)?)(B|KiB|MiB|GiB)", report.split(" / ")[0]).groups()
    return round(float(number) * {"B": 1, "KiB": 1024, "MiB": MIB, "GiB": 1024 * MIB}[unit])


@contextmanager
def measure_resources(stack, services):
    by_id = {item["id"]: f"{name}-{index}" for name, items in services.items() for index, item in enumerate(items, 1)}
    peaks = {label: {"cpu_percent": 0, "memory_bytes": 0, "samples": 0} for label in by_id.values()}
    queue = {"oldest_due_seconds": 0, "samples": 0}
    stop = Event()
    failed = Event()

    def sample():
        try:
            while not stop.is_set():
                report = stack.docker("stats", "--no-stream", "--no-trunc", "--format", "{{json .}}",
                                      *by_id, timeout=6)
                for line in report.stdout.splitlines():
                    row = json.loads(line)
                    value = peaks[by_id[row["ID"]]]
                    value["cpu_percent"] = max(value["cpu_percent"], float(row["CPUPerc"].rstrip("%")))
                    value["memory_bytes"] = max(value["memory_bytes"], memory_bytes(row["MemUsage"]))
                    value["samples"] += 1
                if stop.is_set():
                    break
                age = stack.postgres(
                    "BEGIN READ ONLY; SET LOCAL statement_timeout = '1s';"
                    "SELECT coalesce(max(extract(epoch FROM statement_timestamp() - run_after)), 0)"
                    " FROM public.jobs WHERE status='pending' AND run_after <= statement_timestamp(); COMMIT;",
                    timeout=4,
                )
                queue["oldest_due_seconds"] = max(queue["oldest_due_seconds"], round(float(age), 3))
                queue["samples"] += 1
                stop.wait(0.5)
        except (StackError, ValueError, KeyError, AttributeError):
            failed.set()

    thread = Thread(target=sample, daemon=True)
    thread.start()
    try:
        yield peaks, queue
    finally:
        stop.set()
        thread.join(timeout=8)
        if (thread.is_alive() or failed.is_set() or not queue["samples"]
                or not all(value["samples"] for value in peaks.values())):
            raise StackError("No bounded resource sample was collected for every service.")


def benchmark(args, *, sqs):
    workload = (ROOT / "scripts/release_workload.py").read_text()
    transport = "sqs" if sqs else "postgres"
    for workers in (1, 2):
        with local_stack(args, sqs=sqs) as stack:
            if sqs:
                stack.start()
                stack.start_service("relay")
            else:
                start_postgres(stack)
            api = ready(stack)
            worker_name = "sqs-worker" if sqs else "worker"
            services = {"db": [stack.service("db", started=True)], "api": [api],
                        worker_name: start_workers(stack, worker_name, workers)}
            if sqs:
                services.update({name: [stack.service(name, started=True)] for name in ("sqs", "relay")})
            validate_limits(stack, services)
            with measure_resources(stack, services) as (peaks, queue):
                for concurrency in (4, 16):
                    for repetition in (1, 2, 3):
                        sample = run_workload(stack, api, workload, concurrency, burst=False)
                        print(json.dumps({"transport": transport, "workers": workers, "concurrency": concurrency,
                                          "repetition": repetition, **sample}), flush=True)
                        if concurrency == 4 and (sample["completion_ms"]["p95"] > 5000
                                                 or sample["completion_ms"]["p99"] > 10000):
                            raise StackError("Low-load completion latency exceeded the local acceptance ceiling.")
                burst = run_workload(stack, api, workload, 16, burst=True)
                print(json.dumps({"transport": transport, "workers": workers, "burst": burst}), flush=True)
                if burst["drain_seconds"] > 120:
                    raise StackError("The synthetic burst did not drain within its acceptance window.")
            total = 2 * 3 * (50 + 300) + 120
            verified = stack.postgres(
                "SELECT count(*), count(*) FILTER (WHERE status = 'succeeded' AND attempt_count = 1 AND result IS NOT NULL),"
                " count(DISTINCT id) FROM public.jobs;"
            )
            if verified != f"{total}|{total}|{total}":
                raise StackError("The measured workload lost a committed outcome or retried unexpectedly.")
            stack.redacted_logs()
            print(json.dumps({"transport": transport, "workers": workers, "resources": peaks,
                              "queue": queue, "committed_jobs": total, "unexpected_http_errors": 0}), flush=True)


def run_workload(stack, api, workload, concurrency, *, burst):
    result = stack.docker("exec", "-i", api["id"], "python", "-B", "-", str(concurrency), str(int(burst)),
                          input_text=workload, timeout=135, allow_failure=True)
    if result.returncode:
        match = re.search(r"^Synthetic workload failed \(([A-Za-z]+)\)\.$", result.stderr, re.M)
        raise StackError(f"Benchmark guest failed ({match[1] if match else result.returncode}).")
    return json.loads(result.stdout)


class ReleaseFixtures:
    def __init__(self, args):
        self.args = args

    @pytest.fixture
    def release_args(self):
        return self.args


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--suite", choices=("benchmark", "recovery"), required=True)
    args = parser.parse_args()
    try:
        context, platform = local_context(), "linux/arm64"
        if context != "desktop-linux":
            raise StackError("The release runner requires the local Docker Desktop context.")
        verify_disk("operations-release-disk")
        builder = local_builder(context, platform)
        if args.suite == "benchmark":
            for sqs in (False, True):
                with built_image(context, builder, platform, sqs=sqs) as (image, identifier):
                    benchmark((context, image, identifier, platform), sqs=sqs)
            return 0
        with built_image(context, builder, platform, sqs=True) as (image, identifier):
            fixtures = ReleaseFixtures((context, image, identifier, platform))
            return pytest.main(["-p", "no:cacheprovider", "-q", "-W", "error", "--tb=short", "-rP",
                                "tests/test_release_local.py"], plugins=[fixtures])
    except StackError as error:
        print(error)
        return 1


if __name__ == "__main__":
    def interrupt(_signum, _frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupt)
    signal.signal(signal.SIGALRM, interrupt)
    signal.alarm(20 * 60)
    try:
        raise SystemExit(main())
    finally:
        signal.alarm(0)
