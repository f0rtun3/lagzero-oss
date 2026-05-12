import json

from lagzero.events.emitter import StdoutEventEmitter
from lagzero.events.schema import IncidentEvent
from lagzero.exporters.webhook import SimpleWebhookSignalEmitter


def _event(**overrides) -> IncidentEvent:
    payload = {
        "timestamp": 1.0,
        "consumer_group": "payments",
        "scope": "consumer_group",
        "topic": None,
        "partition": None,
        "offset_lag": 10,
        "processing_rate": 2.0,
        "producer_rate": 3.0,
        "consumer_efficiency": 0.67,
        "backlog_growth_rate": 1.0,
        "time_lag_sec": 5.0,
        "time_lag_source": "estimated",
        "timestamp_type": None,
        "backlog_head_timestamp": None,
        "latest_message_timestamp": None,
        "lag_divergence_sec": None,
        "lag_velocity": 1.0,
        "anomaly": "system_under_pressure",
        "severity": "warning",
        "service_health": "degraded",
        "confidence": 0.6,
    }
    payload.update(overrides)
    return IncidentEvent(
        **payload,
    )


def test_stdout_event_emitter_captures_jsonl(tmp_path, capsys) -> None:
    capture_path = tmp_path / "incidents.jsonl"
    emitter = StdoutEventEmitter(capture_path=str(capture_path))
    event = _event()

    emitter.emit(event)

    printed = capsys.readouterr().out.strip()
    assert json.loads(printed)["anomaly"] == "system_under_pressure"
    assert json.loads(capture_path.read_text(encoding="utf-8").strip())["consumer_group"] == "payments"


def test_simple_webhook_emitter_uses_oss_anomaly_event_name_and_signs_payload(monkeypatch) -> None:
    captured: dict[str, object] = {}

    class FakeResponse:
        status = 202

        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb) -> None:
            return None

    def fake_urlopen(request, timeout):
        captured["url"] = request.full_url
        captured["timeout"] = timeout
        captured["body"] = request.data.decode("utf-8")
        captured["headers"] = dict(request.header_items())
        return FakeResponse()

    monkeypatch.setattr("urllib.request.urlopen", fake_urlopen)

    emitter = SimpleWebhookSignalEmitter("https://example.test/hook", secret="secret", timeout_sec=3.0)
    emitter.emit(_event())

    payload = json.loads(captured["body"])
    assert payload["event_type"] == "lagzero.anomaly.detected"
    assert payload["event_version"] == "core.v1"
    assert payload["signal"]["consumer_group"] == "payments"
    headers = captured["headers"]
    assert headers["Content-type"] == "application/json"
    assert headers["X-lagzero-event"] == "lagzero.anomaly.detected"
    assert "X-lagzero-signature" in headers
    assert "X-lagzero-event-id" in headers
    assert "X-lagzero-timestamp" in headers


def test_simple_webhook_emitter_uses_signal_event_name_for_healthy_payload(monkeypatch) -> None:
    captured: dict[str, object] = {}

    class FakeResponse:
        status = 200

        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb) -> None:
            return None

    def fake_urlopen(request, timeout):
        del timeout
        captured["body"] = request.data.decode("utf-8")
        return FakeResponse()

    monkeypatch.setattr("urllib.request.urlopen", fake_urlopen)

    emitter = SimpleWebhookSignalEmitter("https://example.test/hook")
    emitter.emit(_event(anomaly="normal", service_health="healthy"))

    payload = json.loads(captured["body"])
    assert payload["event_type"] == "lagzero.signal.emitted"
