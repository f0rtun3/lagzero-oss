import pytest

from lagzero.config.settings import Settings
from lagzero.kafka.config import KafkaClientConfig
from lagzero.kafka.offsets import KafkaOffsetFetcher


def _base_env(monkeypatch) -> None:
    monkeypatch.setenv("LAGZERO_MODE", "core")
    monkeypatch.setenv("LAGZERO_BOOTSTRAP_SERVERS", "kafka.example:9092")
    monkeypatch.setenv("LAGZERO_CONSUMER_GROUP", "payments")
    monkeypatch.setenv("LAGZERO_TOPICS", "orders")


def test_settings_build_kafka_client_config_from_env(monkeypatch) -> None:
    _base_env(monkeypatch)
    monkeypatch.setenv("LAGZERO_KAFKA_SECURITY_PROTOCOL", "SASL_SSL")
    monkeypatch.setenv("LAGZERO_KAFKA_SSL_CA_LOCATION", "/etc/certs/ca.pem")
    monkeypatch.setenv("LAGZERO_KAFKA_SSL_CERTIFICATE_LOCATION", "/etc/certs/client.pem")
    monkeypatch.setenv("LAGZERO_KAFKA_SSL_KEY_LOCATION", "/etc/certs/client.key")
    monkeypatch.setenv("LAGZERO_KAFKA_SSL_KEY_PASSWORD", "key-secret")
    monkeypatch.setenv("LAGZERO_KAFKA_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM", "https")
    monkeypatch.setenv("LAGZERO_KAFKA_SASL_MECHANISM", "SCRAM-SHA-512")
    monkeypatch.setenv("LAGZERO_KAFKA_SASL_USERNAME", "client-user")
    monkeypatch.setenv("LAGZERO_KAFKA_SASL_PASSWORD", "client-pass")
    monkeypatch.setenv(
        "LAGZERO_KAFKA_EXTRA_CLIENT_CONFIG_JSON",
        '{"client_id":"lagzero-core","request_timeout_ms":15000}',
    )

    settings = Settings.from_env()
    config = settings.kafka_client_config

    assert config.bootstrap_servers == "kafka.example:9092"
    assert config.security_protocol == "SASL_SSL"
    assert config.ssl_ca_location == "/etc/certs/ca.pem"
    assert config.ssl_certificate_location == "/etc/certs/client.pem"
    assert config.ssl_key_location == "/etc/certs/client.key"
    assert config.ssl_key_password == "key-secret"
    assert config.ssl_endpoint_identification_algorithm == "https"
    assert config.sasl_mechanism == "SCRAM-SHA-512"
    assert config.sasl_username == "client-user"
    assert config.sasl_password == "client-pass"
    assert config.extra_client_config == {"client_id": "lagzero-core", "request_timeout_ms": 15000}


def test_settings_reject_unsupported_extra_kafka_config_keys(monkeypatch) -> None:
    _base_env(monkeypatch)
    monkeypatch.setenv("LAGZERO_KAFKA_EXTRA_CLIENT_CONFIG_JSON", '{"ssl_context":"forbidden"}')

    with pytest.raises(ValueError, match="unsupported keys"):
        Settings.from_env()


def test_settings_reject_incomplete_sasl_configuration(monkeypatch) -> None:
    _base_env(monkeypatch)
    monkeypatch.setenv("LAGZERO_KAFKA_SECURITY_PROTOCOL", "SASL_SSL")
    monkeypatch.setenv("LAGZERO_KAFKA_SASL_MECHANISM", "PLAIN")
    monkeypatch.setenv("LAGZERO_KAFKA_SASL_USERNAME", "client-user")

    settings = Settings.from_env()
    with pytest.raises(ValueError, match="LAGZERO_KAFKA_SASL_PASSWORD"):
        _ = settings.kafka_client_config


def test_kafka_client_config_maps_to_kafka_python_kwargs_and_redacts_secrets() -> None:
    config = KafkaClientConfig(
        bootstrap_servers="kafka.example:9092",
        security_protocol="SASL_SSL",
        ssl_ca_location="/etc/certs/ca.pem",
        ssl_certificate_location="/etc/certs/client.pem",
        ssl_key_location="/etc/certs/client.key",
        ssl_key_password="key-secret",
        ssl_endpoint_identification_algorithm="none",
        sasl_mechanism="PLAIN",
        sasl_username="api-key",
        sasl_password="api-secret",
        extra_client_config={"client_id": "lagzero-core"},
    )

    kwargs = config.to_kafka_python_kwargs()
    assert kwargs["bootstrap_servers"] == "kafka.example:9092"
    assert kwargs["security_protocol"] == "SASL_SSL"
    assert kwargs["ssl_cafile"] == "/etc/certs/ca.pem"
    assert kwargs["ssl_certfile"] == "/etc/certs/client.pem"
    assert kwargs["ssl_keyfile"] == "/etc/certs/client.key"
    assert kwargs["ssl_password"] == "key-secret"
    assert kwargs["ssl_check_hostname"] is False
    assert kwargs["sasl_mechanism"] == "PLAIN"
    assert kwargs["sasl_plain_username"] == "api-key"
    assert kwargs["sasl_plain_password"] == "api-secret"
    assert kwargs["client_id"] == "lagzero-core"

    redacted = config.redacted_dict()
    assert redacted["sasl_password"] == "***"
    assert redacted["ssl_key_password"] == "***"
    assert "api-secret" not in repr(redacted)
    assert "key-secret" not in repr(redacted)


def test_offset_fetcher_uses_shared_kafka_client_config_for_consumer_and_admin(monkeypatch) -> None:
    captured: dict[str, object] = {}

    class FakeConsumer:
        def close(self) -> None:
            return None

    class FakeAdmin:
        def close(self) -> None:
            return None

    def fake_build_consumer(config, consumer_group):
        captured["consumer_config"] = config
        captured["consumer_group"] = consumer_group
        return FakeConsumer()

    def fake_build_admin_client(config, *, client_id):
        captured["admin_config"] = config
        captured["client_id"] = client_id
        return FakeAdmin()

    monkeypatch.setattr("lagzero.kafka.offsets.build_consumer", fake_build_consumer)
    monkeypatch.setattr("lagzero.kafka.offsets.build_admin_client", fake_build_admin_client)

    kafka_config = KafkaClientConfig(
        bootstrap_servers="kafka.example:9092",
        security_protocol="SASL_SSL",
        sasl_mechanism="SCRAM-SHA-256",
        sasl_username="client-user",
        sasl_password="client-pass",
    )

    fetcher = KafkaOffsetFetcher(kafka_config=kafka_config, consumer_group="payments")
    fetcher.close()

    assert captured["consumer_config"] is kafka_config
    assert captured["admin_config"] is kafka_config
    assert captured["consumer_group"] is None
    assert captured["client_id"] == "lagzero-admin"
