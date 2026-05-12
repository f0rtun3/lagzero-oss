# LagZero

LagZero Core is Kafka consumer lag root-cause intelligence.

It helps teams answer:

> Why is lag growing, and is it normal, pressure, a stall, partition skew, rebalance noise, or operator action?

LagZero Core continuously monitors Kafka consumer lag, classifies anomalies, correlates nearby deploy/error/rebalance/infra events, and emits machine-readable signals through stdout, JSONL, simple webhooks, and OpenTelemetry.

Kafka is the launch wedge. Support for Amazon SQS, Google Pub/Sub, and RabbitMQ is planned next, but Kafka is the current focus.

## Why Use It

LagZero Core is useful when you want:

- Kafka lag root-cause intelligence without building custom heuristics first
- timestamp-aware lag correction, not just raw offset counts
- group-level and partition-level classification
- deterministic correlation with nearby operational events
- OpenTelemetry-compatible export into the observability stack you already use
- machine-readable signals without adopting a brand-new dashboard or alerting system

## Example Diagnosis

LagZero Core can turn this:

> `payments-consumer has 18k lag`

into this:

> `payments-consumer is degraded because producer throughput is exceeding consumer throughput. A deploy landed just before the spike, and one partition is carrying most of the backlog.`

## Existing Stack Friendly

LagZero does not ask teams to replace Datadog, Grafana, Honeycomb, or an existing OpenTelemetry pipeline.

Instead, it adds Kafka-specific incident intelligence to the stack you already use:

- detect whether lag is normal, pressure, stall, skew, rebalance noise, or operator-caused
- correlate nearby deploy/error/infra signals
- export the result as OpenTelemetry metrics/events or simple webhook payloads

## Core vs Commercial Extension

LagZero Core focuses on Kafka lag diagnosis, anomaly events, basic correlation, and OpenTelemetry export.

A separate commercial extension adds durable incident lifecycle, timelines, history, delivery management, and enterprise workflow.

| Capability | Core | Commercial extension |
|---|---:|---:|
| Kafka lag diagnosis | ✅ | ✅ |
| Timestamp-based lag correction | ✅ | ✅ |
| Basic correlation | ✅ | ✅ |
| OpenTelemetry export | ✅ | ✅ |
| Simple webhook events | ✅ | ✅ |
| Durable incident lifecycle | ❌ | ✅ |
| Persistent history | ❌ | ✅ |
| Delivery retries and redelivery | ❌ | ✅ |
| Operator history APIs | ❌ | ✅ |
| AI-assisted explanations | ❌ | ✅ |

The commercial extension is also the path toward the capabilities that larger teams would most likely require:

- multi-cluster visibility and policy management
- team and workspace controls
- RBAC and SSO
- audit logs
- retention and governance policies
- incident routing and alert delivery policies
- enterprise sink and integration management
- hosted deployment option
- SLO and SLA impact reporting

Boundary details: [docs/open-core.md](docs/open-core.md)

## Quick Start

### 1. Install

```bash
python3 -m venv .venv
./.venv/bin/pip install -e ".[dev,kafka]"
```

### 2. Configure

```bash
export LAGZERO_BOOTSTRAP_SERVERS=localhost:9092
export LAGZERO_CONSUMER_GROUP=payments-consumer
export LAGZERO_TOPICS=orders
export LAGZERO_MODE=core
```

You can start from [.env.example](.env.example).

For secured production-style clusters, see [docs/secured-kafka.md](docs/secured-kafka.md).

### 3. Run the monitor

```bash
./.venv/bin/python -m lagzero.main --once
```

### 4. Ingest a deploy or error event

Start the monitor with ingest enabled:

```bash
export LAGZERO_INGEST_ENABLED=true
./.venv/bin/python -m lagzero.main
```

Then send an event from another terminal:

```bash
./.venv/bin/python -m lagzero.main ingest \
  --url http://127.0.0.1:8787/events \
  deploy \
  --service orders-service \
  --consumer-group payments-consumer \
  --topic orders \
  --metadata version=v1.2.3
```

## CLI Surface

LagZero Core intentionally exposes a small public CLI:

- monitor: `./.venv/bin/python -m lagzero.main`
- ingest: `./.venv/bin/python -m lagzero.main ingest ...`
- local core lab: `./.venv/bin/python -m lagzero.lab.cli ...`

Core does **not** include operator history, delivery inspection, redelivery, or timeline commands.

## Webhooks

Core webhook output emits simple signal events only:

- `lagzero.anomaly.detected`
- `lagzero.signal.emitted`

That webhook surface is intentionally distinct from the commercial extension’s durable incident lifecycle delivery.

Webhook details: [docs/webhooks-core.md](docs/webhooks-core.md)

## OpenTelemetry

LagZero Core exports:

- metrics such as offset lag, time lag, producer rate, processing rate, backlog growth, efficiency, partition skew, and lag divergence
- structured events for anomaly detection and correlation matches

OpenTelemetry details: [docs/opentelemetry.md](docs/opentelemetry.md)

## Secured Kafka

LagZero Core supports secured Kafka connectivity for real clusters:

- TLS
- SASL/PLAIN
- SASL/SCRAM

Recommended production default:

- `LAGZERO_KAFKA_SECURITY_PROTOCOL=SASL_SSL`

Secured-cluster examples:

- generic TLS / SASL setup
- Confluent Cloud
- Amazon MSK TLS and SASL/SCRAM

Secured Kafka details: [docs/secured-kafka.md](docs/secured-kafka.md)

## Local Chaos Lab

LagZero Core ships with a lightweight Kafka chaos subset for validating the public signal engine:

- `baseline_healthy_lag`
- `burst_spike`
- `sustained_pressure`
- `rebalance_noise`
- `partition_skew`
- `deploy_correlation`
- `error_correlation`

Run it locally:

```bash
docker compose up -d kafka consumer-runner
./.venv/bin/python -m lagzero.lab.cli smoke
./.venv/bin/python -m lagzero.lab.cli scorecard
```

## Docs

- [docs/getting-started.md](docs/getting-started.md)
- [docs/open-core.md](docs/open-core.md)
- [docs/opentelemetry.md](docs/opentelemetry.md)
- [docs/secured-kafka.md](docs/secured-kafka.md)
- [docs/webhooks-core.md](docs/webhooks-core.md)

## License

[Apache 2.0](LICENSE.md)
