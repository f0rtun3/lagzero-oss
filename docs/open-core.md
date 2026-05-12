# Open Core

LagZero Core is the public Kafka signal engine.

It is intentionally useful on its own:

- Kafka lag monitoring
- secured Kafka connectivity with TLS and SASL/PLAIN or SCRAM
- timestamp-aware lag correction
- anomaly classification
- partition and group synthesis
- basic deploy/error/rebalance/infra correlation
- CLI monitor and local ingest
- stdout, JSONL, simple webhook, and OpenTelemetry export
- lightweight local chaos validation

A separate commercial extension adds durable incident lifecycle, history, delivery management, and enterprise integrations.

## What Core Includes

- Kafka polling and lag math
- shared Kafka client auth config for consumer, admin, and timestamp-sampling paths
- lag, rate, time-lag, efficiency, and divergence calculation
- deterministic anomaly classification
- basic in-memory correlation
- ingest-only HTTP endpoint for external events
- simple webhook signal events
- OpenTelemetry metrics and structured events
- core chaos subset

## What Core Does Not Include

- persistent incident lifecycle
- history APIs
- delivery retries or redelivery
- AI-assisted operator workflows
- enterprise connectors

## Proof Commands

These are the public-core proof commands:

```bash
export LAGZERO_MODE=core
./.venv/bin/python -m lagzero.main --once
./.venv/bin/python -m lagzero.main ingest --help
./.venv/bin/python -m lagzero.lab.cli smoke
```

When Core is working correctly:

- no SQLite setup occurs
- no private lifecycle machinery starts
- no AI client initializes
- no operator-history APIs are exposed

## HTTP Boundary

Core exposes only local external-event ingest:

- `POST /events`
- `GET /health`

It does not expose history, delivery inspection, or redelivery endpoints.

## Webhook Boundary

Core emits signal events only:

- `lagzero.anomaly.detected`
- `lagzero.signal.emitted`

These are intentionally different from the commercial extension’s durable incident-lifecycle events.

## OpenTelemetry Boundary

OpenTelemetry belongs to Core.

See [opentelemetry.md](opentelemetry.md) for the exported metric and event names.

## Package Split Direction

The package boundary is being enforced in stages:

1. keep the OSS package clean and standalone
2. keep boundary tests green
3. validate clean-checkout docs and commands
4. only then finalize the public/private distribution split
