from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any

VALID_SECURITY_PROTOCOLS = {"PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"}
VALID_SASL_MECHANISMS = {"PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"}
VALID_SSL_ENDPOINT_IDENTIFICATION_ALGORITHMS = {"https", "none"}
ALLOWED_EXTRA_CLIENT_CONFIG_KEYS = {
    "api_version",
    "api_version_auto_timeout_ms",
    "client_id",
    "connections_max_idle_ms",
    "metadata_max_age_ms",
    "request_timeout_ms",
}
REDACTED_VALUE = "***"


@dataclass(frozen=True, slots=True)
class KafkaClientConfig:
    bootstrap_servers: str
    security_protocol: str = "PLAINTEXT"
    ssl_ca_location: str | None = None
    ssl_certificate_location: str | None = None
    ssl_key_location: str | None = None
    ssl_key_password: str | None = None
    ssl_endpoint_identification_algorithm: str = "https"
    sasl_mechanism: str | None = None
    sasl_username: str | None = None
    sasl_password: str | None = None
    extra_client_config: dict[str, Any] = field(default_factory=dict)

    def to_kafka_python_kwargs(self) -> dict[str, Any]:
        kwargs: dict[str, Any] = {
            "bootstrap_servers": self.bootstrap_servers,
            "security_protocol": self.security_protocol,
            **self.extra_client_config,
        }
        if self.ssl_ca_location:
            kwargs["ssl_cafile"] = self.ssl_ca_location
        if self.ssl_certificate_location:
            kwargs["ssl_certfile"] = self.ssl_certificate_location
        if self.ssl_key_location:
            kwargs["ssl_keyfile"] = self.ssl_key_location
        if self.ssl_key_password:
            kwargs["ssl_password"] = self.ssl_key_password
        kwargs["ssl_check_hostname"] = self.ssl_endpoint_identification_algorithm != "none"

        if self.sasl_mechanism:
            kwargs["sasl_mechanism"] = self.sasl_mechanism
        if self.sasl_username:
            kwargs["sasl_plain_username"] = self.sasl_username
        if self.sasl_password:
            kwargs["sasl_plain_password"] = self.sasl_password

        return kwargs

    def redacted_dict(self) -> dict[str, Any]:
        payload = {
            "bootstrap_servers": self.bootstrap_servers,
            "security_protocol": self.security_protocol,
            "ssl_ca_location": self.ssl_ca_location,
            "ssl_certificate_location": self.ssl_certificate_location,
            "ssl_key_location": self.ssl_key_location,
            "ssl_key_password": REDACTED_VALUE if self.ssl_key_password else None,
            "ssl_endpoint_identification_algorithm": self.ssl_endpoint_identification_algorithm,
            "sasl_mechanism": self.sasl_mechanism,
            "sasl_username": self.sasl_username,
            "sasl_password": REDACTED_VALUE if self.sasl_password else None,
            "extra_client_config": dict(self.extra_client_config),
        }
        return payload

    @classmethod
    def validate_extra_client_config(cls, raw_value: str | None) -> dict[str, Any]:
        if raw_value is None or not raw_value.strip():
            return {}
        try:
            parsed = json.loads(raw_value)
        except json.JSONDecodeError as exc:
            raise ValueError("LAGZERO_KAFKA_EXTRA_CLIENT_CONFIG_JSON must be valid JSON.") from exc
        if not isinstance(parsed, dict):
            raise ValueError("LAGZERO_KAFKA_EXTRA_CLIENT_CONFIG_JSON must decode to a JSON object.")
        unsupported = sorted(key for key in parsed if key not in ALLOWED_EXTRA_CLIENT_CONFIG_KEYS)
        if unsupported:
            joined = ", ".join(unsupported)
            raise ValueError(
                "LAGZERO_KAFKA_EXTRA_CLIENT_CONFIG_JSON contains unsupported keys: "
                f"{joined}. Use explicit Kafka auth env vars for security settings."
            )
        return dict(parsed)

    @classmethod
    def validate_security_protocol(cls, value: str) -> str:
        normalized = value.strip().upper() or "PLAINTEXT"
        if normalized not in VALID_SECURITY_PROTOCOLS:
            allowed = ", ".join(sorted(VALID_SECURITY_PROTOCOLS))
            raise ValueError(f"LAGZERO_KAFKA_SECURITY_PROTOCOL must be one of: {allowed}.")
        return normalized

    @classmethod
    def validate_sasl_mechanism(cls, value: str | None) -> str | None:
        if value is None or not value.strip():
            return None
        normalized = value.strip().upper()
        if normalized not in VALID_SASL_MECHANISMS:
            allowed = ", ".join(sorted(VALID_SASL_MECHANISMS))
            raise ValueError(f"LAGZERO_KAFKA_SASL_MECHANISM must be one of: {allowed}.")
        return normalized

    @classmethod
    def validate_ssl_endpoint_identification_algorithm(cls, value: str | None) -> str:
        if value is None or not value.strip():
            return "https"
        normalized = value.strip().lower()
        if normalized not in VALID_SSL_ENDPOINT_IDENTIFICATION_ALGORITHMS:
            allowed = ", ".join(sorted(VALID_SSL_ENDPOINT_IDENTIFICATION_ALGORITHMS))
            raise ValueError(
                "LAGZERO_KAFKA_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM must be one of: "
                f"{allowed}."
            )
        return normalized

    def validate(self) -> "KafkaClientConfig":
        if self.security_protocol in {"SASL_PLAINTEXT", "SASL_SSL"}:
            if not self.sasl_mechanism:
                raise ValueError("LAGZERO_KAFKA_SASL_MECHANISM is required for SASL security protocols.")
            if not self.sasl_username:
                raise ValueError("LAGZERO_KAFKA_SASL_USERNAME is required for SASL security protocols.")
            if not self.sasl_password:
                raise ValueError("LAGZERO_KAFKA_SASL_PASSWORD is required for SASL security protocols.")
        return self
