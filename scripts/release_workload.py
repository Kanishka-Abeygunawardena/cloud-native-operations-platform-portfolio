"""Run a bounded synthetic workload inside the verified release API container."""

from concurrent.futures import ThreadPoolExecutor
import json
from math import ceil
import sys
from time import monotonic, sleep
from urllib.request import ProxyHandler, Request, build_opener


PAYLOAD = json.dumps({"payload": {"synthetic": "release-benchmark", "values": list(range(64))}}).encode()


def call(path, data=None):
    request = Request("http://127.0.0.1:8000" + path, data=data,
                      headers={"Content-Type": "application/json"})
    with build_opener(ProxyHandler({})).open(request, timeout=3) as reply:
        return reply.status, json.load(reply)


def submit(_index):
    start = monotonic()
    status, reply = call("/jobs", PAYLOAD)
    accepted = monotonic()
    if status != 201 or reply["status"] != "pending":
        raise RuntimeError("Synthetic job was not accepted.")
    return reply["id"], start, accepted


def finish(job):
    job_id, start, accepted = job
    while monotonic() - accepted < 120:
        status, reply = call(f"/jobs/{job_id}")
        if status != 200 or reply["status"] == "failed":
            raise RuntimeError("Synthetic job failed.")
        if reply["status"] == "succeeded":
            done = monotonic()
            return job_id, accepted - start, done - start, accepted, done
        sleep(0.08)
    raise TimeoutError("Synthetic job did not reach completion.")


def summarize_times(values):
    ordered = sorted(values)
    return {f"p{p}": round(1000 * ordered[ceil(p / 100 * len(ordered)) - 1], 1) for p in (50, 95, 99)}


def execute(concurrency, burst):
    start = monotonic()
    with ThreadPoolExecutor(max_workers=concurrency) as workers:
        if burst:
            jobs = list(workers.map(submit, range(120)))
            results = list(workers.map(finish, jobs))
        else:
            list(workers.map(lambda index: finish(submit(index)), range(50)))
            start = monotonic()
            results = list(workers.map(lambda index: finish(submit(index)), range(300)))
    if len({result[0] for result in results}) != len(results):
        raise RuntimeError("A benchmark job identifier was repeated.")
    return {
        "jobs": len(results),
        "jobs_per_second": round(len(results) / (monotonic() - start), 2),
        "submit_ms": summarize_times([r[1] for r in results]),
        "completion_ms": summarize_times([r[2] for r in results]),
        "drain_seconds": round(max(r[4] for r in results) - max(r[3] for r in results), 3),
    }


if __name__ == "__main__":
    try:
        parallelism, burst_flag = map(int, sys.argv[1:])
        if parallelism not in {4, 16} or burst_flag not in {0, 1}:
            raise ValueError("Invalid benchmark limits.")
        print(json.dumps(execute(parallelism, bool(burst_flag))))
    except Exception as error:
        # Exception values can embed URLs or response contents. Only a class name is emitted.
        print(f"Synthetic workload failed ({type(error).__name__}).", file=sys.stderr)
        raise SystemExit(1)
