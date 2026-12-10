# Local distributed tracing

Set `TRACE_LOCAL=true` to export OpenTelemetry spans as structured logs from a verified disposable local stack. Tracing defaults to off. No OTLP endpoint, cloud trace exporter, global SDK provider, auto-instrumentation, external header propagation, baggage, raw SQL, payloads, credentials, receipt handles or exception text are collected. The API generates its own context. The accepted job stores a nullable canonical W3C traceparent in the same transaction as the job, request key, history and outbox entry. Replays do not overwrite it. Relay and worker use the authoritative database context across process restarts and retries; the strict version-1 SQS envelope remains unchanged. Producer and consumer spans share the accepted API span as parent rather than claiming a direct broker causal parent. The committed result remains authoritative; a trace is not an audit record or authorization credential.

The SDK samples 10% of new roots, honors the internal sampled bit, and uses a bounded 256-span batch queue. Span records carry IDs, times, safe operation and outcome/status only. Existing structured job logs include trace/span IDs when active. Missing/dropped telemetry must not cause a retry or change committed business behavior. Shutdown attempts a 500 ms flush; process shutdown can still be delayed by a blocked stdout/logging sink. The exporter supports local stacks, and the managed AWS profile rejects it.

The additive schema revision `c9a70f16b842` preserves existing rows as null. Apply changes to persistent databases through the normal migration procedure. Do not downgrade a database with persisted trace contexts. Previous release manifests are only rollback candidates if exact schema compatibility checks pass; never downgrade schema to force rollback. Rebuild images with the locked dependency set and revalidate migration receipts and least-privilege relay SELECT grants.

## Verified local evidence — 2 December 2026

The pinned lock and reviewed application tree passed the tracing unit and durable lifecycle regressions in hosted CI. Separate-process disposable Compose probes submitted 64 jobs per transport and verified one correlated sampled API root with database commit and worker spans, plus the relay publish span in local SQS mode. The larger focused benchmark verified a further 2,100 jobs. See the [current evidence report](local-release.md#current-application-evidence--2-december-2026) for observed throughput/latency changes and caveats. Kubernetes functional tests passed; the Docker inventory guard limitation is documented separately.

### Trace correlation diagram (logical, not measured timing)

```mermaid
flowchart TD
    A["api.accept: API root"] --> B["db.commit: child"]
    A --> C["job.process: child"]
    A --> D["sqs.publish: child, optional relay"]
    A -. "canonical traceparent committed with job" .-> DB["PostgreSQL"]
    DB -. "authoritative parent context" .-> C
    DB -. "authoritative parent context" .-> D
```

For a local trace demonstration, enable `TRACE_LOCAL=true` only on the owned disposable stack's API, worker and (for local SQS) relay and SQS worker. Submit synthetic jobs, select a sampled stored traceparent, and group emitted `trace_span` JSON records by `trace_id`. Compare each span's `parent_span_id` with the API root `span_id`. The log view represents correlated spans, not a complete distributed tracing backend or a broker causal chain. Do not expose the private logs or use real customer data.
