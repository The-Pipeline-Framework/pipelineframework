# Using New Relic OTel

If `NEW_RELIC_LICENSE_KEY` is present, TPF's config source supplies Quarkus OpenTelemetry/OTLP
routing defaults for New Relic and disables LGTM.

This is exporter configuration, not telemetry capability or TPF instrumentation policy. The
deployable must already contain the required Quarkus telemetry extensions and must be augmented with
the required signals enabled. For a packaged application, setting the license key at runtime cannot
retrofit a capability that was absent or disabled at build time. The application must also enable
the relevant `pipeline.telemetry.*` policy.

Enabled settings (defaults):
- `quarkus.otel.enabled=true`
- `quarkus.otel.traces.enabled=true`
- `quarkus.otel.metrics.enabled=true`
- `quarkus.otel.metric.export.interval=15s` (override with `NEW_RELIC_METRIC_EXPORT_INTERVAL` or `QUARKUS_OTEL_METRIC_EXPORT_INTERVAL`)
- `quarkus.otel.exporter.otlp.endpoint=${NEW_RELIC_OTLP_ENDPOINT:https://otlp.eu01.nr-data.net:443}`
- `quarkus.otel.exporter.otlp.protocol=http/protobuf`
- `quarkus.otel.exporter.otlp.compression=gzip`
- `quarkus.otel.exporter.otlp.metrics.temporality.preference=delta`
- `quarkus.otel.exporter.otlp.headers=api-key=${NEW_RELIC_LICENSE_KEY}`
- `quarkus.observability.lgtm.enabled=false`

Trace sampling inherits Quarkus 4's default (`quarkus.otel.traces.sampler=parentbased_traceidratio` with `quarkus.otel.traces.sampler.arg=0.1`, i.e. 10%); override `quarkus.otel.traces.sampler.arg` (or `QUARKUS_OTEL_TRACES_SAMPLER_ARG`) at runtime to adjust volume.

Usage:

```bash
export NEW_RELIC_LICENSE_KEY=...
export NEW_RELIC_OTLP_ENDPOINT=https://otlp.nr-data.net:443
./mvnw quarkus:dev
```

For framework metrics and traces, also configure the TPF intent:

```properties
pipeline.telemetry.enabled=true
pipeline.telemetry.metrics.enabled=true
pipeline.telemetry.tracing.enabled=true
```

An enabled signal without a working New Relic endpoint remains an exporter/platform failure. TPF
does not probe New Relic health, own exporter retries, or disable instrumentation when the backend
is unavailable.

## Forcing gRPC Client Spans (Dependencies)

Some pipelines need dependency edges even with low sampling. You can force sampling
of gRPC client spans for selected services:

```properties
pipeline.telemetry.tracing.client-spans.force=true
pipeline.telemetry.tracing.client-spans.allowlist=ProcessCsvPaymentsInputService
```

When enabled, the orchestrator will always emit client spans for the allowlisted
services (using a sampled parent context) even if the global sampler is low.

**Important runtime behavior:**
- When `pipeline.telemetry.tracing.client-spans.force=true` is set with an empty `allowlist`, forcing applies to ALL services (not none), which can greatly increase span volume.
- Entries in `pipeline.telemetry.tracing.client-spans.allowlist` are matched by exact service-name equality (no wildcards or prefix matching supported).
- **Recommendation:** Always populate the allowlist with exact service names to limit the impact and avoid excessive span volume.

## Optional: OTel Java Agent for JVM Runtime UI

New Relic’s JVM Runtime UI expects OpenTelemetry Java agent runtime metrics
(for example `process.runtime.jvm.*`). The Micrometer JVM binder exports `jvm.*`
metrics, which show up in Metrics Explorer but do not fully populate the JVM UI.

If you want the full JVM Runtime page in dev, you can opt in to the OTel Java agent:

```bash
curl -L -o otel-javaagent.jar https://github.com/open-telemetry/opentelemetry-java-instrumentation/releases/latest/download/opentelemetry-javaagent.jar
```

```bash
export JAVA_TOOL_OPTIONS="-javaagent:$(pwd)/otel-javaagent.jar"
export OTEL_SERVICE_NAME=orchestrator-svc
export OTEL_EXPORTER_OTLP_ENDPOINT=${NEW_RELIC_OTLP_ENDPOINT:-https://otlp.eu01.nr-data.net:443}
export OTEL_EXPORTER_OTLP_HEADERS=api-key=${NEW_RELIC_LICENSE_KEY}
```

Unset `JAVA_TOOL_OPTIONS` to disable the agent.
