from __future__ import annotations

import argparse
import hashlib
import json
import signal
from collections.abc import Callable, Sequence
from contextlib import contextmanager
from random import uniform
from time import monotonic, sleep
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session, sessionmaker

from cloud_native_operations_platform.observability import emit, metrics_listener, worker_event, worker_metrics
from cloud_native_operations_platform.tracing import mark_outcome, span, trace_runtime

if TYPE_CHECKING:
    from cloud_native_operations_platform.job_queue import Claim, JobQueue


CONNECT_TIMEOUT_SECONDS = 3


class PermanentJobError(Exception):
    pass


def summarize_payload(payload: dict[str, Any] | None) -> dict[str, Any]:
    if payload is None:
        raise PermanentJobError("payload_too_large")
    if not isinstance(payload, dict):
        raise PermanentJobError("unsupported_payload")
    try:
        canonical = json.dumps(
            payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
        ).encode("utf-8")
    except (RecursionError, ValueError) as error:
        raise PermanentJobError("unsupported_payload") from error
    return {"key_count": len(payload), "sha256": hashlib.sha256(canonical).hexdigest()}


def log_event(event: str, worker_id: str, **fields: Any) -> None:
    worker_event(event, worker_id, **fields)


def process_claim(
    queue: JobQueue, claim: Claim, worker_id: str,
    handler: Callable[[dict[str, Any] | None], dict[str, Any]],
) -> str | None:
    with span("job.process", parent=getattr(claim, "traceparent", None), root=True, kind="consumer"):
        outcome = _process_claim(queue, claim, worker_id, handler)
        mark_outcome(outcome or "lease_lost")
        return outcome


def _process_claim(queue, claim, worker_id, handler):
    from cloud_native_operations_platform.database import DatabaseIdentityError

    job_fields = {"job_id": claim.job_id, "attempt": claim.attempt_count}
    started = monotonic()
    log_event("job_claimed", worker_id, **job_fields)
    error_code = None
    try:
        try:
            result = handler(claim.payload)
        except PermanentJobError as error:
            code = error.args[0] if error.args else None
            error_code = (
                code if type(code) is str and code in {"payload_too_large", "unsupported_payload"}
                else "permanent_handler_error"
            )
            outcome = queue.fail(claim, error_code, retryable=False)
        except Exception:
            error_code = "handler_error"
            outcome = queue.fail(claim, error_code, retryable=True)
        else:
            outcome = "succeeded" if queue.succeed(claim, result) else None
    except (SQLAlchemyError, DatabaseIdentityError):
        log_event("job_outcome_unavailable", worker_id, **job_fields)
        raise
    log_event(
        "job_outcome", worker_id, **job_fields, elapsed_ms=round((monotonic() - started) * 1000),
        outcome=outcome or "lease_lost", error_code=error_code,
    )
    return outcome


def run_worker(
    queue: JobQueue, should_stop: Callable[[], bool], *,
    once: bool = False,
    handler: Callable[[dict[str, Any] | None], dict[str, Any]] = summarize_payload,
) -> int:
    from cloud_native_operations_platform.database import DatabaseIdentityError

    worker_id = uuid4().hex
    log_event("worker_started", worker_id)
    try:
        while not should_stop():
            try:
                for recovered in queue.recover_expired():
                    log_event(
                        "lease_expired", worker_id, job_id=recovered.job_id,
                        attempt=recovered.attempt_count, outcome=recovered.status,
                    )
                if should_stop():
                    break
                claim = queue.claim()
                if claim is not None:
                    process_claim(queue, claim, worker_id, handler)
            except DatabaseIdentityError:
                log_event("database_identity_rejected", worker_id)
                return 1
            except SQLAlchemyError:
                log_event("database_unavailable", worker_id)
                if once:
                    return 1
                if not should_stop():
                    sleep(2)
                continue
            if once:
                break
            if claim is None and not should_stop():
                sleep(uniform(0.8, 1.2))
    finally:
        log_event("worker_stopped", worker_id)
    return 0


@contextmanager
def stop_on_signals():
    stop_requested = False

    def request_stop(_signum, _frame):
        nonlocal stop_requested
        stop_requested = True

    signals = (signal.SIGINT, signal.SIGTERM)
    previous = {name: signal.signal(name, request_stop) for name in signals}
    try:
        yield lambda: stop_requested
    finally:
        for name, handler in previous.items():
            signal.signal(name, handler)


def main(
    argv: Sequence[str] | None = None, *, session_factory: Callable[[], Session] | None = None,
) -> int:
    parser = argparse.ArgumentParser(description="Process queued PostgreSQL jobs.")
    parser.add_argument("--once", action="store_true", help="Recover expired leases and process at most one job.")
    args = parser.parse_args(argv)

    from cloud_native_operations_platform.config import settings
    from cloud_native_operations_platform.job_queue import (
        IDLE_TRANSACTION_TIMEOUT_MS,
        LOCK_TIMEOUT_MS,
        STATEMENT_TIMEOUT_MS,
        JobQueue,
    )

    engine = None
    if session_factory is None:
        from cloud_native_operations_platform.database import create_database_engine

        # Apply limits at connection startup as well as inside each queue transaction.
        engine = create_database_engine(
            pool_size=1, max_overflow=0,
            pool_timeout=CONNECT_TIMEOUT_SECONDS, pool_pre_ping=True,
            connect_args={
                "connect_timeout": CONNECT_TIMEOUT_SECONDS,
                "options": (
                    f"-c lock_timeout={LOCK_TIMEOUT_MS}ms "
                    f"-c statement_timeout={STATEMENT_TIMEOUT_MS}ms "
                    f"-c idle_in_transaction_session_timeout={IDLE_TRANSACTION_TIMEOUT_MS}ms"
                ),
            },
        )
        session_factory = sessionmaker(bind=engine)
    try:
        with trace_runtime(settings.trace_local, "worker"), stop_on_signals() as should_stop, metrics_listener(
            worker_metrics.registry, settings.metrics_port, host=settings.metrics_host, component="worker",
        ):
            return run_worker(JobQueue(session_factory), should_stop, once=args.once)
    finally:
        if engine is not None:
            engine.dispose()


if __name__ == "__main__":
    try:
        exit_code = main()
    except Exception:
        emit("worker", "worker_fatal_error", error_code="internal_error")
        exit_code = 1
    raise SystemExit(exit_code)
