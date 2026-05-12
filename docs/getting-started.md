# Getting Started

## Install

```bash
python3 -m venv .venv
./.venv/bin/pip install -e ".[dev,kafka]"
```

For OpenTelemetry export as well:

```bash
./.venv/bin/pip install -e ".[dev,kafka,otel]"
```

## Minimal configuration

```bash
export LAGZERO_MODE=core
export LAGZERO_BOOTSTRAP_SERVERS=localhost:9092
export LAGZERO_CONSUMER_GROUP=payments-consumer
export LAGZERO_TOPICS=orders
```

For secured Kafka clusters, keep the same monitor flow and add the auth settings described in [secured-kafka.md](secured-kafka.md).

## Run the monitor

```bash
./.venv/bin/python -m lagzero.main --once
```

## Enable local ingest

```bash
export LAGZERO_INGEST_ENABLED=true
./.venv/bin/python -m lagzero.main
```

Then send an event:

```bash
./.venv/bin/python -m lagzero.main ingest \
  --url http://127.0.0.1:8787/events \
  deploy \
  --service orders-service \
  --consumer-group payments-consumer \
  --topic orders \
  --metadata version=v1.2.3
```

## Run the core chaos subset

```bash
docker compose up -d kafka consumer-runner
./.venv/bin/python -m lagzero.lab.cli smoke
./.venv/bin/python -m lagzero.lab.cli scorecard
```

## Secured local validation

LagZero ships with a local SASL/PLAIN validation path for non-production verification:

```bash
docker compose -f docker-compose.yml -f docker-compose.sasl-plain.yml up -d kafka
export LAGZERO_MODE=core
export LAGZERO_BOOTSTRAP_SERVERS=localhost:9092
export LAGZERO_CONSUMER_GROUP=payments-consumer
export LAGZERO_TOPICS=orders
export LAGZERO_KAFKA_SECURITY_PROTOCOL=SASL_PLAINTEXT
export LAGZERO_KAFKA_SASL_MECHANISM=PLAIN
export LAGZERO_KAFKA_SASL_USERNAME=lagzero
export LAGZERO_KAFKA_SASL_PASSWORD=lagzero-secret
./.venv/bin/python -m lagzero.main --once
```
