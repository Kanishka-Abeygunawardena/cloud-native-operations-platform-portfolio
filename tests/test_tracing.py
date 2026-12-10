"""No database or network required. SDK uses a private in-memory exporter."""
import json
import pytest
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from cloud_native_operations_platform import tracing

GOOD = "00-" + "a" * 32 + "-" + "b" * 16 + "-01"


@pytest.mark.parametrize("bad", [None, 1, "", GOOD.upper(), GOOD + "\n",
                                  GOOD.replace("a" * 32, "0" * 32),
                                  GOOD.replace("b" * 16, "0" * 16),
                                  GOOD[:-2] + "ff"])
def test_reject_invalid_traceparent(bad):
    assert tracing.canonical_traceparent(bad) is None


def test_disabled_runtime_is_noop():
    assert tracing.canonical_traceparent(GOOD) == GOOD
    with tracing.trace_runtime(False, "api"), tracing.span("api.accept", root=True):
        assert tracing.current_traceparent() is None
        assert tracing.current_ids() == {}


def test_trace_survives_independent_provider_lifecycles():
    api, worker = InMemorySpanExporter(), InMemorySpanExporter()
    with tracing.trace_runtime(True, "api", exporter=api, ratio=1):
        with tracing.span("api.accept", root=True):
            parent = tracing.current_traceparent()
            assert tracing.canonical_traceparent(parent) == parent
            with tracing.span("db.commit"):
                assert tracing.current_traceparent() != parent
        assert tracing.current_ids() == {}
    with tracing.trace_runtime(True, "worker", exporter=worker, ratio=1):
        with tracing.span("job.process", parent=parent, root=True, kind="consumer"):
            tracing.mark_outcome("succeeded")
    first = {s.name: s for s in api.get_finished_spans()}
    result = worker.get_finished_spans()[0]
    assert first["db.commit"].parent.span_id == first["api.accept"].context.span_id
    assert result.parent.span_id == first["api.accept"].context.span_id
    assert result.context.trace_id == first["api.accept"].context.trace_id
    assert result.attributes["operations.outcome"] == "succeeded"


def test_failure_does_not_export_exception_text_or_change_business_exception():
    store = InMemorySpanExporter()
    with tracing.trace_runtime(True, "worker", exporter=store, ratio=1):
        with pytest.raises(ValueError, match="synthetic-secret"):
            with tracing.span("job.process", root=True):
                raise ValueError("synthetic-secret")
    item = store.get_finished_spans()[0]
    assert item.status.status_code.name == "ERROR"
    assert not item.events
    assert item.status.description is None
    assert "synthetic-secret" not in repr(item.attributes)


def test_safe_exporter_discards_unapproved_attributes(caplog, monkeypatch):
    from opentelemetry.trace import get_current_span
    monkeypatch.setattr(tracing._logger, "handlers", [caplog.handler])
    with caplog.at_level("INFO", logger="operations.events"):
        with tracing.trace_runtime(True, "relay", ratio=1):
            with tracing.span("sqs.publish", root=True, kind="producer"):
                get_current_span().set_attribute("payload", "synthetic-secret")
                tracing.mark_outcome("published")
    records = [json.loads(r.getMessage()) for r in caplog.records if r.name == "operations.events"]
    assert len(records) == 1 and records[0]["outcome"] == "published"
    assert records[0]["event"] == "trace_span"
    assert "synthetic-secret" not in caplog.text


def test_export_failure_does_not_change_job_outcome(monkeypatch):
    def reject(*args, **kwargs):
        raise RuntimeError("synthetic-export-error")
    monkeypatch.setattr(tracing._logger, "info", reject)
    with tracing.trace_runtime(True, "worker", ratio=1):
        with tracing.span("job.process", root=True):
            result = 42
            tracing.mark_outcome("succeeded")
    assert result == 42
    assert tracing.current_ids() == {}
