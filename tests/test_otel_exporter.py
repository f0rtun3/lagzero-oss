from types import ModuleType
import sys

from lagzero.events.schema import IncidentEvent
from lagzero.exporters.otel import OpenTelemetrySignalExporter


def _event() -> IncidentEvent:
    return IncidentEvent(
        timestamp=1.0,
        consumer_group="payments",
        scope="consumer_group",
        topic="orders",
        partition=None,
        offset_lag=120,
        processing_rate=5.0,
        producer_rate=7.0,
        consumer_efficiency=0.71,
        backlog_growth_rate=2.0,
        time_lag_sec=45.0,
        time_lag_source="timestamp",
        timestamp_type="create_time",
        backlog_head_timestamp=1.0,
        latest_message_timestamp=40.0,
        lag_divergence_sec=12.0,
        lag_velocity=1.2,
        anomaly="partition_skew",
        severity="warning",
        service_health="degraded",
        confidence=0.8,
        correlations=[
            {
                "correlation_type": "deploy_within_window",
                "event_type": "deploy",
                "role": "primary",
                "confidence": 0.9,
            }
        ],
    )


def test_otel_exporter_emits_expected_metrics_and_events(monkeypatch) -> None:
    created_gauges: list[tuple[str, list[object]]] = []
    emitted_logs: list[dict[str, object]] = []

    class FakeObservation:
        def __init__(self, value, attributes=None):
            self.value = value
            self.attributes = attributes or {}

    class FakeMeter:
        def create_observable_gauge(self, name, callbacks):
            created_gauges.append((name, callbacks))

    class FakeLogger:
        def emit(self, *, body, attributes):
            emitted_logs.append({"body": body, "attributes": attributes})

    class FakeLoggerProvider:
        def get_logger(self, name):
            assert name == "lagzero-events"
            return FakeLogger()

    fake_meter = FakeMeter()
    otel_pkg = ModuleType("opentelemetry")
    metrics_mod = ModuleType("opentelemetry.metrics")
    logs_mod = ModuleType("opentelemetry._logs")
    metrics_mod.get_meter = lambda name: fake_meter
    metrics_mod.Observation = FakeObservation
    logs_mod.get_logger_provider = lambda: FakeLoggerProvider()
    otel_pkg.metrics = metrics_mod
    otel_pkg._logs = logs_mod

    monkeypatch.setitem(sys.modules, "opentelemetry", otel_pkg)
    monkeypatch.setitem(sys.modules, "opentelemetry.metrics", metrics_mod)

    exporter = OpenTelemetrySignalExporter(
        service_name="lagzero-core",
        meter_name="lagzero-meter",
        event_logger_name="lagzero-events",
    )
    exporter.export(_event())

    metric_names = {name for name, _callbacks in created_gauges}
    assert metric_names == {
        "lagzero.kafka.offset_lag",
        "lagzero.kafka.time_lag_seconds",
        "lagzero.kafka.processing_rate",
        "lagzero.kafka.producer_rate",
        "lagzero.kafka.backlog_growth_rate",
        "lagzero.kafka.consumer_efficiency",
        "lagzero.kafka.partition_skew",
        "lagzero.kafka.lag_divergence_seconds",
    }

    lag_divergence_callback = next(
        callbacks[0]
        for name, callbacks in created_gauges
        if name == "lagzero.kafka.lag_divergence_seconds"
    )
    observations = lag_divergence_callback(None)
    assert observations[0].value == 12.0
    assert observations[0].attributes["consumer_group"] == "payments"

    event_names = [record["attributes"]["event.name"] for record in emitted_logs]
    assert "lagzero.anomaly.detected" in event_names
    assert "lagzero.correlation.matched" in event_names
