"""Sample one shared queue and serve the latest snapshot without database access on scrape."""

from dataclasses import dataclass
from time import monotonic, sleep, time

from prometheus_client import CollectorRegistry
from prometheus_client.core import GaugeMetricFamily
from sqlalchemy import text
from sqlalchemy.pool import NullPool

from cloud_native_operations_platform.observability import emit, metrics_listener


SAMPLE_INTERVAL = 15
MAX_SAMPLE_AGE = 45
STATES = ("runnable", "delayed", "active", "expired")
QUEUE_COUNTS = text("""
    WITH pending AS (
        SELECT count(*) FILTER (WHERE run_after <= statement_timestamp()) AS runnable,
               count(*) FILTER (WHERE run_after > statement_timestamp()) AS delayed,
               min(run_after) FILTER (WHERE run_after <= statement_timestamp()) AS oldest
        FROM public.jobs WHERE status = 'pending' AND attempt_count < max_attempts
    ), running AS (
        SELECT count(*) FILTER (WHERE lease_expires_at > statement_timestamp()) AS active,
               count(*) FILTER (WHERE lease_expires_at <= statement_timestamp()) AS expired
        FROM public.jobs WHERE status = 'running'
    )
    SELECT runnable, delayed, active, expired,
           coalesce(extract(epoch FROM statement_timestamp() - oldest), 0)
    FROM pending CROSS JOIN running
""")
OUTBOX_COUNTS = text("""
    SELECT count(*) FILTER (WHERE pending AND state IN ('ready', 'sending') AND next_attempt_at <= now()),
           count(*) FILTER (WHERE state = 'parked'),
           coalesce(extract(epoch FROM now() -
               min(next_attempt_at) FILTER (
                   WHERE pending AND state IN ('ready', 'sending') AND next_attempt_at <= now())), 0)
    FROM (
        SELECT j.run_after <= now() AS pending, e.state, e.next_attempt_at
        FROM public.job_outbox e JOIN public.jobs j ON j.id = e.job_id
            AND j.dispatch_generation = e.generation
        WHERE j.queue_transport = 'sqs' AND j.status = 'pending'
    ) current_events
""")


@dataclass(frozen=True)
class Snapshot:
    observed_at: float = 0
    database_available: bool = False
    counts: tuple[int, ...] | None = None
    oldest: float = 0
    last_success: float = 0
    outbox: tuple[int, int, float] | None = None
    broker: tuple[int, int, int] | None = None


class QueueCollector:
    def __init__(self, broker=None):
        self.broker = broker
        self.snapshot = Snapshot()

    def sample(self, engine, expected_heads):
        observed_at = monotonic()
        database_available = False
        counts = None
        oldest = 0
        outbox = broker_depths = None
        last_success = self.snapshot.last_success
        try:
            with engine.connect() as connection:
                connection.execute(text("SELECT 1"))
                database_available = True
                revisions = frozenset(connection.scalars(text("SELECT version_num FROM public.alembic_version")))
                if expected_heads and revisions == expected_heads:
                    *result, age = connection.execute(QUEUE_COUNTS).one()
                    counts, oldest = tuple(result), float(age)
                    if self.broker is not None:
                        due, parked, outbox_age = connection.execute(OUTBOX_COUNTS).one()
                        outbox = due, parked, float(outbox_age)
            if counts is not None:
                last_success = time()
        except Exception:
            counts = None
        if self.broker is not None:
            try:
                broker_depths = self.broker.depths()
            except Exception:
                pass
        previous = self.snapshot
        self.snapshot = Snapshot(observed_at, database_available, counts, oldest, last_success, outbox, broker_depths)
        if database_available != previous.database_available:
            emit("queue", "database_probe_changed", available=database_available)
        if (counts is None) != (previous.counts is None):
            emit("queue", "queue_probe_changed", available=counts is not None)

    def collect(self):
        snapshot = self.snapshot
        fresh = snapshot.observed_at > 0 and monotonic() - snapshot.observed_at < MAX_SAMPLE_AGE
        available = fresh and snapshot.counts is not None
        if fresh:
            yield GaugeMetricFamily(
                "operations_database_available", "Verified database reachable on the latest fresh probe.",
                value=int(snapshot.database_available),
            )
        yield GaugeMetricFamily(
            "operations_queue_sample_available", "Queue values available from the latest fresh probe.",
            value=int(available),
        )
        yield GaugeMetricFamily(
            "operations_queue_last_success_timestamp_seconds", "Unix time of the last good queue sample.",
            value=snapshot.last_success,
        )
        if available:
            counts = GaugeMetricFamily("operations_queue_jobs", "Jobs by queue state.", labels=["state"])
            for state, count in zip(STATES, snapshot.counts, strict=True):
                counts.add_metric([state], count)
            yield counts
            yield GaugeMetricFamily(
                "operations_queue_oldest_runnable_seconds", "Time the oldest runnable job has been eligible.",
                value=snapshot.oldest,
            )
        if self.broker is not None:
            health = GaugeMetricFamily("operations_sqs_sample_available", "Fresh SQS sample available.",
                                       labels=["source"])
            health.add_metric(["outbox"], int(fresh and snapshot.outbox is not None))
            health.add_metric(["broker"], int(fresh and snapshot.broker is not None))
            yield health
            if fresh and snapshot.outbox is not None:
                due, parked, age = snapshot.outbox
                events = GaugeMetricFamily("operations_sqs_outbox_events", "Current outbox event count.",
                                           labels=["state"])
                events.add_metric(["due"], due)
                events.add_metric(["parked"], parked)
                yield events
                yield GaugeMetricFamily("operations_sqs_outbox_oldest_due_seconds", "Age of oldest due event.",
                                        value=age)
            if fresh and snapshot.broker is not None:
                depth = GaugeMetricFamily("operations_sqs_messages", "Approximate broker message count.",
                                          labels=["queue", "state"])
                for (queue, state), value in zip(
                    (("source", "visible"), ("source", "in_flight"), ("dead_letter", "visible")),
                    snapshot.broker, strict=True,
                ):
                    depth.add_metric([queue, state], value)
                yield depth


def main():
    from cloud_native_operations_platform.config import settings
    from cloud_native_operations_platform.database import create_database_engine, migration_heads
    from cloud_native_operations_platform.worker import stop_on_signals

    if not settings.require_disposable_db or settings.metrics_port is None:
        emit("queue", "queue_sampler_configuration_rejected")
        return 1
    engine = create_database_engine(
        poolclass=NullPool,
        connect_args={
            "connect_timeout": 2, "tcp_user_timeout": 2000,
            "options": "-c default_transaction_read_only=on -c statement_timeout=1000ms -c lock_timeout=250ms",
        },
    )
    broker = None
    if settings.job_queue_transport == "sqs-local":
        from cloud_native_operations_platform.sqs_transport import Broker

        broker = Broker(settings.sqs_run_id, action_timeout=2)
    collector = QueueCollector(broker)
    registry = CollectorRegistry()
    registry.register(collector)
    try:
        with stop_on_signals() as should_stop, metrics_listener(
            registry, settings.metrics_port, host=settings.metrics_host, component="queue",
        ) as port:
            if port is None:
                return 1
            heads = migration_heads()
            while not should_stop():
                collector.sample(engine, heads)
                deadline = monotonic() + SAMPLE_INTERVAL
                while not should_stop() and (remaining := deadline - monotonic()) > 0:
                    sleep(min(0.25, remaining))
    finally:
        if broker is not None:
            broker.close()
        engine.dispose()
    return 0


if __name__ == "__main__":
    try:
        exit_code = main()
    except Exception:
        emit("queue", "queue_sampler_fatal_error", error_code="internal_error")
        exit_code = 1
    raise SystemExit(exit_code)
