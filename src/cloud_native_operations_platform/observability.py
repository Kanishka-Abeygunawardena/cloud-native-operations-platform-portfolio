from __future__ import annotations

import json
import logging
import sys
from contextlib import contextmanager, suppress
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, HTTPServer
from socket import SHUT_RDWR
from threading import Event, Lock, Thread
from time import monotonic
from uuid import uuid4

from prometheus_client import (
    CONTENT_TYPE_LATEST, CollectorRegistry, Counter, Histogram, generate_latest,
)
from starlette.responses import PlainTextResponse

from cloud_native_operations_platform.tracing import current_ids, mark_http_status, span


logger = logging.getLogger("operations.events")
logger.setLevel(logging.INFO)
if not logger.handlers:
    logger.addHandler(logging.StreamHandler(sys.stdout))
logger.propagate = False

ROUTES = {
    "/health", "/ready", "/jobs", "/jobs/{job_id}", "/jobs/{job_id}/history", "/docs", "/docs/oauth2-redirect",
    "/redoc", "/openapi.json",
}
METHODS = {"GET", "POST", "HEAD", "OPTIONS"}
OUTCOMES = {"succeeded", "failed", "retried", "lease_lost", "unconfirmed"}
WORKER_JOB_FIELDS = ("worker_id", "job_id", "attempt")
METRICS_EVENTS = {
    "metrics_request_failed": (),
    "metrics_listener_failed": (),
    "metrics_listener_unavailable": (),
}
LOG_FIELDS = {
    "api": {
        **METRICS_EVENTS,
        "database_unavailable": ("request_id",),
        "job_accepted": ("request_id", "job_id"),
        "request_error": ("request_id", "error_code"),
        "request_finished": ("request_id", "route", "method", "status", "elapsed_ms"),
    },
    "worker": {
        **METRICS_EVENTS,
        "worker_started": ("worker_id",),
        "worker_stopped": ("worker_id",),
        "database_unavailable": ("worker_id",),
        "database_identity_rejected": ("worker_id",),
        "job_claimed": WORKER_JOB_FIELDS,
        "job_outcome_unavailable": WORKER_JOB_FIELDS,
        "job_outcome": (*WORKER_JOB_FIELDS, "elapsed_ms", "outcome", "error_code"),
        "lease_expired": (*WORKER_JOB_FIELDS, "outcome"),
        "worker_fatal_error": ("error_code",),
    },
    "queue": {
        **METRICS_EVENTS,
        "database_probe_changed": ("available",),
        "queue_probe_changed": ("available",),
        "queue_sampler_configuration_rejected": (),
        "queue_sampler_fatal_error": ("error_code",),
    },
    "sqs": {
        **METRICS_EVENTS,
        **{event: () for event in (
            "published", "publish_failed", "publish_parked", "duplicate", "deferred",
            "poison", "acknowledged", "broker_unavailable", "database_unavailable", "configuration_rejected",
        )},
    },
}
LOG_VALUES = {
    "route": ROUTES | {"unmatched"},
    "method": METHODS | {"OTHER"},
    "outcome": {"succeeded", "failed", "pending", "lease_lost"},
    "error_code": {"internal_error", "handler_error", "permanent_handler_error",
                   "payload_too_large", "unsupported_payload"},
}


def valid_log_value(field, value):
    if field in {"request_id", "worker_id"}:
        return type(value) is str and len(value) == 32 and all(char in "0123456789abcdef" for char in value)
    if field in {"job_id", "attempt"}:
        return type(value) is int and 0 < value < 2**63
    if field == "status":
        return type(value) is int and 100 <= value <= 599
    if field == "elapsed_ms":
        return type(value) in {int, float} and 0 <= value < float("inf")
    if field == "available":
        return type(value) is bool
    if field == "error_code" and value is None:
        return True
    return type(value) is str and value in LOG_VALUES[field]


def emit(component, event, **fields):
    with suppress(Exception):
        if type(component) is not str or type(event) is not str:
            return
        allowed = LOG_FIELDS.get(component, {}).get(event)
        if allowed is None:
            return
        safe = {field: fields[field] for field in allowed
                if field in fields and valid_log_value(field, fields[field])}
        logger.info("%s", json.dumps({
            "timestamp": datetime.now(UTC).isoformat(), "component": component,
            "event": event, **safe, **current_ids(),
        }))


class ApiMetrics:
    def __init__(self):
        self.registry = CollectorRegistry()
        self.requests = Counter(
            "operations_http_requests_total", "HTTP responses by route, method and status class.",
            ("route", "method", "status_class"), registry=self.registry,
        )
        self.duration = Histogram(
            "operations_http_duration_seconds", "Time to produce an HTTP response.",
            ("route", "method"), buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 3, 5),
            registry=self.registry,
        )

    def record(self, route, method, status, elapsed):
        with suppress(Exception):
            self.requests.labels(route, method, f"{status // 100}xx").inc()
            self.duration.labels(route, method).observe(elapsed)


class WorkerMetrics:
    def __init__(self):
        self.registry = CollectorRegistry()
        self.claims = Counter(
            "operations_worker_claims_total", "Committed job claims.", registry=self.registry,
        )
        self.outcomes = Counter(
            "operations_worker_outcomes_total", "Attempt outcomes, including unconfirmed writes.",
            ("outcome",), registry=self.registry,
        )
        self.expirations = Counter(
            "operations_worker_expired_leases_total", "Committed recovery of expired leases.",
            ("outcome",), registry=self.registry,
        )
        self.database_errors = Counter(
            "operations_worker_database_errors_total", "Queue database or identity failures.",
            registry=self.registry,
        )
        for outcome in sorted(OUTCOMES):
            self.outcomes.labels(outcome)
        for outcome in ("retried", "failed"):
            self.expirations.labels(outcome)


api_metrics = ApiMetrics()
worker_metrics = WorkerMetrics()
sqs_events = Counter(
    "operations_sqs_events_total", "Local SQS transport operation outcomes.",
    ("event",), registry=worker_metrics.registry,
)


def sqs_event(event):
    with suppress(Exception):
        if event in LOG_FIELDS["sqs"] and event not in METRICS_EVENTS:
            sqs_events.labels(event).inc()
    emit("sqs", event)


def worker_event(event, worker_id, **fields):
    with suppress(Exception):
        if event == "job_claimed":
            worker_metrics.claims.inc()
        elif event == "job_outcome":
            outcome = "retried" if fields["outcome"] == "pending" else fields["outcome"]
            if outcome in OUTCOMES:
                worker_metrics.outcomes.labels(outcome).inc()
        elif event == "job_outcome_unavailable":
            worker_metrics.outcomes.labels("unconfirmed").inc()
        elif event == "lease_expired":
            outcome = "retried" if fields["outcome"] == "pending" else "failed"
            worker_metrics.expirations.labels(outcome).inc()
            worker_metrics.outcomes.labels(outcome).inc()
        elif event in {"database_unavailable", "database_identity_rejected"}:
            worker_metrics.database_errors.inc()
    emit("worker", event, worker_id=worker_id, **fields)


class ObserveRequests:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        if scope.get("method") == "POST" and scope.get("path") == "/jobs":
            with span("api.accept", root=True, kind="server"):
                await self.observe_http(scope, receive, send)
        else:
            await self.observe_http(scope, receive, send)

    async def observe_http(self, scope, receive, send):
        request_id = uuid4().hex
        scope.setdefault("state", {})["request_id"] = request_id
        started = monotonic()
        status = 500
        response_started = False

        async def observe_send(message):
            nonlocal status, response_started
            if message["type"] == "http.response.start":
                status = message["status"]
                response_started = True
                message = {**message, "headers": [
                    *message.get("headers", ()), (b"x-request-id", request_id.encode("ascii")),
                ]}
            await send(message)

        try:
            await self.app(scope, receive, observe_send)
        except Exception:
            emit("api", "request_error", request_id=request_id, error_code="internal_error")
            if response_started:
                # Let the server abort a partial response using a fixed, safe diagnostic.
                raise RuntimeError("Response interrupted.") from None
            response = PlainTextResponse("Internal Server Error", status_code=500)
            await response(scope, receive, observe_send)
        finally:
            route = getattr(scope.get("route"), "path", None)
            route = route if route in ROUTES else "unmatched"
            method = scope["method"]
            method = method if method in METHODS else "OTHER"
            elapsed = monotonic() - started
            api_metrics.record(route, method, status, elapsed)
            mark_http_status(status)
            emit("api", "request_finished", request_id=request_id, route=route,
                 method=method, status=status, elapsed_ms=round(elapsed * 1000, 2))


@contextmanager
def metrics_listener(registry, port, *, host="127.0.0.1", component):
    if port is None:
        yield None
        return

    class MetricsHandler(BaseHTTPRequestHandler):
        def setup(self):
            self.request.settimeout(1)
            super().setup()

        def log_message(self, *_args):
            pass

        def do_GET(self):
            if self.path != "/metrics":
                self.send_error(404, "Not found")
                return
            body = generate_latest(registry)
            self.send_response(200)
            self.send_header("Content-Type", CONTENT_TYPE_LATEST)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    class MetricsServer(HTTPServer):
        request_queue_size = 8
        active_request = None

        def process_request(self, request, client_address):
            with active_lock:
                if stop.is_set():
                    self.close_request(request)
                    return
                self.active_request = request
            try:
                super().process_request(request, client_address)
            finally:
                with active_lock:
                    self.active_request = None

        def interrupt_active_request(self):
            with active_lock:
                if self.active_request is not None:
                    with suppress(OSError):
                        self.active_request.shutdown(SHUT_RDWR)

        def handle_error(self, _request, _address):
            emit(component, "metrics_request_failed")

    stop = Event()
    active_lock = Lock()
    server = None
    thread = None

    def serve():
        with server:
            while not stop.is_set():
                try:
                    server.handle_request()
                except Exception:
                    emit(component, "metrics_listener_failed")
                    return

    try:
        if host not in {"127.0.0.1", "0.0.0.0"}:
            raise ValueError("Unknown metrics bind address.")
        port = int(port)
        if port != 0 and not 1024 <= port <= 65535:
            raise ValueError("Invalid metrics port.")
        server = MetricsServer((host, port), MetricsHandler)
        server.timeout = 0.2
        thread = Thread(target=serve, name="private-metrics", daemon=True)
        thread.start()
    except Exception:
        if server is not None:
            with suppress(Exception):
                server.server_close()
        emit(component, "metrics_listener_unavailable")
        server = None
    try:
        yield server.server_port if server is not None else None
    finally:
        stop.set()
        if server is not None and thread is not None:
            server.interrupt_active_request()
            with suppress(Exception):
                thread.join(timeout=2)
