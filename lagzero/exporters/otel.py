from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any

from lagzero.events.schema import IncidentEvent
from lagzero.runtime.interfaces import SignalExporter

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class MetricSample:
    name: str
    value: float
    attributes: dict[str, Any]


@dataclass(frozen=True, slots=True)
class EventRecord:
    name: str
    body: str
    attributes: dict[str, Any]


class OpenTelemetrySignalExporter(SignalExporter):
    def __init__(
        self,
        *,
        service_name: str = "lagzero",
        meter_name: str = "lagzero",
        event_logger_name: str = "lagzero",
    ) -> None:
        self._service_name = service_name
        self._meter_name = meter_name
        self._event_logger_name = event_logger_name
        self._metric_store: dict[str, list[MetricSample]] = {}
        self._meter = None
        self._observation_cls = None
        self._otel_logs = None
        self._initialized = False

    def export(self, event: IncidentEvent) -> None:
        self._ensure_otel()
        for sample in self.metric_samples_for_event(event):
            self._metric_store[sample.name] = [sample]
        for record in self.event_records_for_event(event):
            self._emit_event_record(record)

    def metric_samples_for_event(self, event: IncidentEvent) -> list[MetricSample]:
        attrs = self._common_attributes(event)
        samples: list[MetricSample] = [
            MetricSample("lagzero.kafka.offset_lag", float(event.offset_lag), attrs),
            MetricSample(
                "lagzero.kafka.partition_skew",
                1.0 if (event.anomaly or "normal") == "partition_skew" else 0.0,
                attrs,
            ),
        ]
        if event.time_lag_sec is not None:
            samples.append(MetricSample("lagzero.kafka.time_lag_seconds", event.time_lag_sec, attrs))
        if event.processing_rate is not None:
            samples.append(MetricSample("lagzero.kafka.processing_rate", event.processing_rate, attrs))
        if event.producer_rate is not None:
            samples.append(MetricSample("lagzero.kafka.producer_rate", event.producer_rate, attrs))
        if event.backlog_growth_rate is not None:
            samples.append(
                MetricSample("lagzero.kafka.backlog_growth_rate", event.backlog_growth_rate, attrs)
            )
        if event.consumer_efficiency is not None:
            samples.append(
                MetricSample("lagzero.kafka.consumer_efficiency", event.consumer_efficiency, attrs)
            )
        if event.lag_divergence_sec is not None:
            samples.append(
                MetricSample(
                    "lagzero.kafka.lag_divergence_seconds",
                    event.lag_divergence_sec,
                    attrs,
                )
            )
        return samples

    def event_records_for_event(self, event: IncidentEvent) -> list[EventRecord]:
        attrs = self._common_attributes(event)
        records = [
            EventRecord(
                "lagzero.anomaly.detected",
                f"Detected anomaly `{event.anomaly or 'normal'}` for {event.consumer_group}",
                {
                    **attrs,
                    "anomaly": event.anomaly or "normal",
                    "service_health": event.service_health or "unknown",
                    "severity": event.severity,
                },
            )
        ]
        for match in event.correlations:
            records.append(
                EventRecord(
                    "lagzero.correlation.matched",
                    f"Matched correlation `{match.get('correlation_type')}`",
                    {
                        **attrs,
                        "correlation_type": match.get("correlation_type"),
                        "event_type": match.get("event_type"),
                        "role": match.get("role"),
                        "correlation_confidence": match.get("confidence"),
                    },
                )
            )
        return records

    def _common_attributes(self, event: IncidentEvent) -> dict[str, Any]:
        return {
            "service.name": self._service_name,
            "consumer_group": event.consumer_group,
            "scope": event.scope,
            "topic": event.topic,
            "partition": event.partition,
            "time_lag_source": event.time_lag_source,
        }

    def _ensure_otel(self) -> None:
        if self._initialized:
            return
        try:
            from opentelemetry import metrics
            from opentelemetry.metrics import Observation
        except ImportError as exc:  # pragma: no cover - exercised in tests via monkeypatch/failure
            raise RuntimeError(
                "OpenTelemetry support requires the `opentelemetry-api` package. "
                "Install it before enabling LAGZERO_OTEL_ENABLED=true."
            ) from exc
        self._meter = metrics.get_meter(self._meter_name)
        self._observation_cls = Observation
        for metric_name in (
            "lagzero.kafka.offset_lag",
            "lagzero.kafka.time_lag_seconds",
            "lagzero.kafka.processing_rate",
            "lagzero.kafka.producer_rate",
            "lagzero.kafka.backlog_growth_rate",
            "lagzero.kafka.consumer_efficiency",
            "lagzero.kafka.partition_skew",
            "lagzero.kafka.lag_divergence_seconds",
        ):
            self._meter.create_observable_gauge(
                metric_name,
                callbacks=[self._build_callback(metric_name)],
            )
        try:
            from opentelemetry import _logs as otel_logs
        except ImportError:
            otel_logs = None
        self._otel_logs = otel_logs
        self._initialized = True

    def _build_callback(self, metric_name: str):
        def callback(options):  # pragma: no cover - callback body validated by unit tests directly
            del options
            observation_cls = self._observation_cls
            return [
                observation_cls(sample.value, attributes=sample.attributes)
                for sample in self._metric_store.get(metric_name, [])
            ]

        return callback

    def _emit_event_record(self, record: EventRecord) -> None:
        if self._otel_logs is not None:
            try:
                logger_provider = self._otel_logs.get_logger_provider()
                otel_logger = logger_provider.get_logger(self._event_logger_name)
                otel_logger.emit(body=record.body, attributes={"event.name": record.name, **record.attributes})
                return
            except Exception:
                logger.debug("Falling back to standard logging for OTel event `%s`.", record.name)
        logger.info("otel_event=%s %s", record.name, record.attributes)
