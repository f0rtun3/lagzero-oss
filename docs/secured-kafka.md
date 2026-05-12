# Secured Kafka

LagZero Core supports secured Kafka connectivity in `core` mode without requiring the commercial extension.

Launch support includes:

- TLS
- SASL/PLAIN
- SASL/SCRAM

Not part of first launch:

- SASL/OAUTHBEARER
- Amazon MSK IAM auth

Recommended production default:

- `LAGZERO_KAFKA_SECURITY_PROTOCOL=SASL_SSL`

## Common configuration surface

These settings apply to every Kafka client path in LagZero Core, including:

- metadata and partition discovery
- admin offset lookup
- consumer offset reads
- timestamp sampling for time-based lag correction

```bash
export LAGZERO_MODE=core
export LAGZERO_BOOTSTRAP_SERVERS=broker-1:9092,broker-2:9092
export LAGZERO_CONSUMER_GROUP=payments-consumer
export LAGZERO_TOPICS=orders
export LAGZERO_KAFKA_SECURITY_PROTOCOL=SASL_SSL
export LAGZERO_KAFKA_SSL_CA_LOCATION=/etc/certs/ca.pem
export LAGZERO_KAFKA_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM=https
export LAGZERO_KAFKA_SASL_MECHANISM=SCRAM-SHA-512
export LAGZERO_KAFKA_SASL_USERNAME=payments-monitor
export LAGZERO_KAFKA_SASL_PASSWORD=super-secret
```

Optional TLS client-auth settings:

```bash
export LAGZERO_KAFKA_SSL_CERTIFICATE_LOCATION=/etc/certs/client.pem
export LAGZERO_KAFKA_SSL_KEY_LOCATION=/etc/certs/client.key
export LAGZERO_KAFKA_SSL_KEY_PASSWORD=change-me
```

## Confluent Cloud

Confluent Cloud typically uses:

- `SASL_SSL`
- `PLAIN`
- username = API key
- password = API secret

```bash
export LAGZERO_MODE=core
export LAGZERO_BOOTSTRAP_SERVERS=pkc-xxxxx.us-central1.gcp.confluent.cloud:9092
export LAGZERO_CONSUMER_GROUP=payments-consumer
export LAGZERO_TOPICS=orders
export LAGZERO_KAFKA_SECURITY_PROTOCOL=SASL_SSL
export LAGZERO_KAFKA_SASL_MECHANISM=PLAIN
export LAGZERO_KAFKA_SASL_USERNAME="$CONFLUENT_API_KEY"
export LAGZERO_KAFKA_SASL_PASSWORD="$CONFLUENT_API_SECRET"
./.venv/bin/python -m lagzero.main --once
```

## Amazon MSK

### TLS-only

```bash
export LAGZERO_MODE=core
export LAGZERO_BOOTSTRAP_SERVERS=b-1.msk-cluster.example.amazonaws.com:9094,b-2.msk-cluster.example.amazonaws.com:9094
export LAGZERO_CONSUMER_GROUP=payments-consumer
export LAGZERO_TOPICS=orders
export LAGZERO_KAFKA_SECURITY_PROTOCOL=SSL
export LAGZERO_KAFKA_SSL_CA_LOCATION=/etc/certs/aws-msk-ca.pem
./.venv/bin/python -m lagzero.main --once
```

### SASL/SCRAM

```bash
export LAGZERO_MODE=core
export LAGZERO_BOOTSTRAP_SERVERS=b-1.msk-cluster.example.amazonaws.com:9096,b-2.msk-cluster.example.amazonaws.com:9096
export LAGZERO_CONSUMER_GROUP=payments-consumer
export LAGZERO_TOPICS=orders
export LAGZERO_KAFKA_SECURITY_PROTOCOL=SASL_SSL
export LAGZERO_KAFKA_SSL_CA_LOCATION=/etc/certs/aws-msk-ca.pem
export LAGZERO_KAFKA_SASL_MECHANISM=SCRAM-SHA-512
export LAGZERO_KAFKA_SASL_USERNAME="$MSK_SCRAM_USERNAME"
export LAGZERO_KAFKA_SASL_PASSWORD="$MSK_SCRAM_PASSWORD"
./.venv/bin/python -m lagzero.main --once
```

MSK IAM auth is not part of the first LagZero Core launch scope.

## Generic secured Kafka

### TLS-only

```bash
export LAGZERO_KAFKA_SECURITY_PROTOCOL=SSL
export LAGZERO_KAFKA_SSL_CA_LOCATION=/etc/certs/ca.pem
```

### SASL/PLAIN

```bash
export LAGZERO_KAFKA_SECURITY_PROTOCOL=SASL_SSL
export LAGZERO_KAFKA_SASL_MECHANISM=PLAIN
export LAGZERO_KAFKA_SASL_USERNAME=payments-monitor
export LAGZERO_KAFKA_SASL_PASSWORD=super-secret
```

### SASL/SCRAM

```bash
export LAGZERO_KAFKA_SECURITY_PROTOCOL=SASL_SSL
export LAGZERO_KAFKA_SASL_MECHANISM=SCRAM-SHA-256
export LAGZERO_KAFKA_SASL_USERNAME=payments-monitor
export LAGZERO_KAFKA_SASL_PASSWORD=super-secret
```

## Local SASL/PLAIN validation

LagZero includes a local SASL/PLAIN Docker override for non-production validation:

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

`SASL_PLAINTEXT` is for internal/dev validation only because it does not provide TLS encryption.

## Secret-handling guidance

- Do not commit `.env` files with real Kafka credentials.
- Prefer environment injection, mounted secrets, Kubernetes secrets, or CI secret stores.
- Avoid logging raw Kafka config with secrets.
- Use `SASL_SSL` in production whenever SASL is involved.

## Troubleshooting

| Symptom | Likely cause | What to check |
|---|---|---|
| `NoBrokersAvailable` | Wrong bootstrap host/port or listener | Verify broker address and security protocol |
| SSL handshake failure | Wrong CA or hostname verification mismatch | Check `LAGZERO_KAFKA_SSL_CA_LOCATION` and `LAGZERO_KAFKA_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM` |
| Authentication failed | Bad SASL username/password or mechanism | Check `LAGZERO_KAFKA_SASL_*` values and broker mechanism support |
| Works locally but not in cluster | Insecure local listener vs production TLS listener mismatch | Make sure production uses `SSL` or `SASL_SSL` rather than `PLAINTEXT` |
