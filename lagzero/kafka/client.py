from __future__ import annotations

from typing import Any

from lagzero.kafka.config import KafkaClientConfig


def build_consumer(config: KafkaClientConfig, consumer_group: str | None) -> Any:
    from kafka import KafkaConsumer

    return KafkaConsumer(
        group_id=consumer_group,
        enable_auto_commit=False,
        consumer_timeout_ms=1_000,
        **config.to_kafka_python_kwargs(),
    )


def build_admin_client(config: KafkaClientConfig, *, client_id: str = "lagzero-admin") -> Any:
    from kafka import KafkaAdminClient

    return KafkaAdminClient(
        client_id=client_id,
        **config.to_kafka_python_kwargs(),
    )


def build_producer(config: KafkaClientConfig, *, client_id: str = "lagzero-producer") -> Any:
    from kafka import KafkaProducer

    return KafkaProducer(
        client_id=client_id,
        **config.to_kafka_python_kwargs(),
    )
