"""Explicit local-only OpenTelemetry. No remote exporter or automatic instrumentation."""
from contextlib import contextmanager, suppress
import json
import logging
import re

_PATTERN = re.compile(r"00-([0-9a-f]{32})-([0-9a-f]{16})-(0[01])")
_NAMES = {"api.accept", "db.commit", "sqs.publish", "job.process"}
_OUTCOMES = {"succeeded", "failed", "pending", "lease_lost", "parked", "publish_failed",
             "published", "unconfirmed"}
_COMPONENTS = {"api", "worker", "relay", "consume"}
_logger = logging.getLogger("operations.events")
_tracer = None


def canonical_traceparent(value):
    if type(value) is not str or len(value) != 55:
        return None
    match = _PATTERN.fullmatch(value)
    if not match or int(match[1], 16) == 0 or int(match[2], 16) == 0:
        return None
    return value


def current_traceparent():
    if _tracer is None:
        return None
    try:
        from opentelemetry.trace import get_current_span
        ctx = get_current_span().get_span_context()
        if ctx.is_valid:
            return canonical_traceparent(f"00-{ctx.trace_id:032x}-{ctx.span_id:016x}-{int(ctx.trace_flags) & 1:02x}")
    except Exception:
        pass
    return None


def current_ids():
    value = current_traceparent()
    return {"trace_id": value[3:35], "span_id": value[36:52]} if value else {}


def mark_outcome(outcome):
    if _tracer is not None and type(outcome) is str and outcome in _OUTCOMES:
        with suppress(Exception):
            from opentelemetry.trace import get_current_span, Status, StatusCode
            active = get_current_span()
            active.set_attribute("operations.outcome", outcome)
            if outcome in {"failed", "pending", "lease_lost", "parked", "publish_failed", "unconfirmed"}:
                active.set_status(Status(StatusCode.ERROR))


def mark_http_status(status):
    if _tracer is not None and type(status) is int and 100 <= status <= 599:
        with suppress(Exception):
            from opentelemetry.trace import get_current_span, Status, StatusCode
            active = get_current_span()
            active.set_attribute("http.response.status_code", status)
            if status >= 500:
                active.set_status(Status(StatusCode.ERROR))


@contextmanager
def span(name, *, parent=None, root=False, kind="internal"):
    """Telemetry failures never change business control flow. Ignore external trace headers."""
    active = token = None
    if _tracer is not None and name in _NAMES:
        try:
            from opentelemetry import context, trace
            from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
            ctx = context.Context() if root else context.get_current()
            value = canonical_traceparent(parent)
            if root and value:
                ctx = TraceContextTextMapPropagator().extract({"traceparent": value}, context=ctx)
            kinds = {"internal": trace.SpanKind.INTERNAL, "server": trace.SpanKind.SERVER,
                     "producer": trace.SpanKind.PRODUCER, "consumer": trace.SpanKind.CONSUMER}
            active = _tracer.start_span(name, context=ctx, kind=kinds[kind])
            token = context.attach(trace.set_span_in_context(active, ctx))
        except Exception:
            if active is not None:
                with suppress(Exception):
                    active.end()
            active = None
    try:
        yield
    except BaseException:
        if active is not None:
            with suppress(Exception):
                active.set_status(trace.Status(trace.StatusCode.ERROR))
        raise
    finally:
        if token is not None:
            with suppress(Exception):
                context.detach(token)
        if active is not None:
            with suppress(Exception):
                active.end()


def _safe_exporter(component):
    from opentelemetry.sdk.trace.export import SpanExporter, SpanExportResult

    class LocalExporter(SpanExporter):
        def export(self, spans):
            try:
                for item in spans:
                    if item.name not in _NAMES:
                        continue
                    ctx = item.context
                    attrs = item.attributes or {}
                    outcome = attrs.get("operations.outcome")
                    status = attrs.get("http.response.status_code")
                    data = {"event": "trace_span", "component": component, "operation": item.name,
                            "trace_id": f"{ctx.trace_id:032x}", "span_id": f"{ctx.span_id:016x}",
                            "parent_span_id": f"{item.parent.span_id:016x}" if item.parent else None,
                            "start_ns": item.start_time, "end_ns": item.end_time,
                            "status": item.status.status_code.name}
                    if type(outcome) is str and outcome in _OUTCOMES:
                        data["outcome"] = outcome
                    if type(status) is int and 100 <= status <= 599:
                        data["http_status"] = status
                    _logger.info("%s", json.dumps(data, separators=(",", ":")))
                return SpanExportResult.SUCCESS
            except Exception:
                return SpanExportResult.FAILURE

        def shutdown(self):
            pass

        def force_flush(self, timeout_millis=500):
            return True

    return LocalExporter()


@contextmanager
def trace_runtime(enabled, component, *, exporter=None, ratio=0.1):
    """Private provider, only called in guarded local process lifecycles."""
    global _tracer
    if not enabled or component not in _COMPONENTS or _tracer is not None:
        yield
        return
    provider = None
    try:
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.sdk.trace import SpanLimits, TracerProvider
        from opentelemetry.sdk.trace.export import BatchSpanProcessor
        from opentelemetry.sdk.trace.sampling import ParentBased, TraceIdRatioBased
        provider = TracerProvider(resource=Resource({"service.name": f"operations-{component}"}),
                                  sampler=ParentBased(TraceIdRatioBased(ratio)), shutdown_on_exit=False,
                                  span_limits=SpanLimits(max_attributes=4, max_events=0, max_links=0))
        provider.add_span_processor(BatchSpanProcessor(
            exporter if exporter is not None else _safe_exporter(component), max_queue_size=256,
            max_export_batch_size=32, schedule_delay_millis=100, export_timeout_millis=500))
        _tracer = provider.get_tracer("operations.manual")
    except Exception:
        _tracer = None
        with suppress(Exception):
            _logger.warning('{"event":"trace_unavailable"}')
    try:
        yield
    finally:
        _tracer = None
        if provider is not None:
            with suppress(Exception):
                provider.force_flush(timeout_millis=500)
            with suppress(Exception):
                provider.shutdown()
