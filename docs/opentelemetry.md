# OpenTelemetry

LagZero supports a tight OpenTelemetry-compatible export layer in `core` mode.

The important design rule is:

- LagZero keeps its own Kafka lag detection, anomaly, health, and correlation semantics
- OpenTelemetry is an export layer, not the internal source of truth

This lets teams route LagZero into existing observability pipelines without turning LagZero into a generic collector or forcing a new dashboard stack.

## What gets exported

LagZero exports two signal types today:

- metrics
- structured anomaly/correlation events

Spans are intentionally not part of the first implementation.

## Metrics

LagZero currently exports these metrics:

- `lagzero.kafka.offset_lag`
- `lagzero.kafka.time_lag_seconds`
- `lagzero.kafka.processing_rate`
- `lagzero.kafka.producer_rate`
- `lagzero.kafka.backlog_growth_rate`
- `lagzero.kafka.consumer_efficiency`
- `lagzero.kafka.partition_skew`
- `lagzero.kafka.lag_divergence_seconds`

Typical attributes include:

- `service.name`
- `consumer_group`
- `scope`
- `topic`
- `partition`
- `time_lag_source`

## Structured events

LagZero currently exports these structured events/logs:

- `lagzero.anomaly.detected`
- `lagzero.correlation.matched`

These events preserve LagZero semantics such as:

- anomaly
- service health
- scope
- topic / partition
- consumer group
- correlation type
- correlation role

## Configuration

Enable OpenTelemetry export with:

```bash
export LAGZERO_MODE=core
export LAGZERO_OTEL_ENABLED=true
```

Optional naming controls:

```bash
export LAGZERO_OTEL_SERVICE_NAME=lagzero
export LAGZERO_OTEL_METER_NAME=lagzero
export LAGZERO_OTEL_EVENT_LOGGER_NAME=lagzero
```

## Install requirements

Install the OpenTelemetry API dependency:

```bash
./.venv/bin/pip install -e ".[dev,kafka,otel]"
```

To actually export beyond the default in-process API/logging layer, install an SDK/exporter stack that matches your environment. A common OTLP path looks like:

```bash
./.venv/bin/pip install opentelemetry-sdk opentelemetry-exporter-otlp
```

## Recommended first use

The simplest proof command is:

```bash
export LAGZERO_MODE=core
export LAGZERO_BOOTSTRAP_SERVERS=localhost:9092
export LAGZERO_CONSUMER_GROUP=my-consumer-group
export LAGZERO_TOPICS=orders
export LAGZERO_OTEL_ENABLED=true
./.venv/bin/python -m lagzero.main --once
```

This proves:

- core mode runs as the standalone OSS signal engine
- LagZero still computes lag/rates/correlation
- OTel export attaches to the OSS signal path

## Generic OTLP collector path

LagZero emits through the OpenTelemetry API. In practice, most teams pair it with an SDK/exporter configuration or an existing collector deployment.

Typical flow:

1. LagZero emits metrics and structured events via the OTel API.
2. Your Python runtime is configured with an SDK and OTLP exporter.
3. A local or remote OpenTelemetry Collector forwards to your existing backend.

This is the recommended adoption path because it keeps LagZero focused on Kafka-specific intelligence rather than transport ownership.

## Datadog bridge

The simplest Datadog path is usually:

1. LagZero emits OTel signals.
2. An OTLP exporter sends them to an OpenTelemetry Collector or Datadog-compatible ingest path.
3. Datadog handles dashboards, monitors, and retention.

LagZero’s role is to produce Kafka-specific lag and correlation semantics, not replace Datadog.

## Grafana-compatible bridge

A typical Grafana-friendly path is:

1. LagZero emits OTel metrics and structured events.
2. An OpenTelemetry Collector receives OTLP from the LagZero runtime.
3. The collector exports to the Grafana-compatible metric/log pipeline already used in your environment.

Again, LagZero contributes the Kafka-specific diagnosis layer while Grafana remains the visualization surface.

## Current boundary

OpenTelemetry export belongs to the OSS/core layer and covers signal/anomaly/correlation output only. Durable incident-operations data is part of the separate commercial extension.
