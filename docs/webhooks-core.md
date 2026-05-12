# Core Webhooks

LagZero Core supports a simple webhook exporter for signal delivery.

It is intentionally lightweight:

- simple POST JSON
- optional HMAC signing
- no persistence
- no retry bookkeeping
- no delivery history
- no redelivery workflow

## Event types

Core emits only:

- `lagzero.anomaly.detected`
- `lagzero.signal.emitted`

Use these as signal events, not durable lifecycle events.

## Enable the webhook exporter

```bash
export LAGZERO_MODE=core
export LAGZERO_EMITTER=webhook
export LAGZERO_WEBHOOK_URL=https://example.test/hooks/lagzero
export LAGZERO_WEBHOOK_SECRET=shared-secret
```

Then run the monitor:

```bash
./.venv/bin/python -m lagzero.main --once
```

## Payload shape

Core webhook payloads follow this shape:

```json
{
  "event_id": "evt-123",
  "event_type": "lagzero.anomaly.detected",
  "event_version": "core.v1",
  "timestamp": 1710000000.0,
  "source": "lagzero",
  "signal": {
    "consumer_group": "payments-consumer",
    "scope": "consumer_group",
    "anomaly": "system_under_pressure",
    "service_health": "degraded",
    "offset_lag": 18250
  }
}
```

## Headers

Core sends:

- `Content-Type: application/json`
- `X-LagZero-Event`
- `X-LagZero-Event-Id`
- `X-LagZero-Timestamp`

If `LAGZERO_WEBHOOK_SECRET` is set, it also sends:

- `X-LagZero-Signature`

The signature is HMAC-SHA256 over:

`<timestamp>.<raw_body>`

## Best practice

- Deduplicate on `event_id`
- Route primarily on `event_type`, `signal.anomaly`, and `signal.service_health`
- Treat Core webhook events as near-real-time signal output, not as a durable lifecycle contract
