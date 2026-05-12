import json

from lagzero.ingest.http import IngestHTTPServer, parse_external_event_payload


def test_parse_external_event_payload_reads_fields() -> None:
    event = parse_external_event_payload(
        {
            "event_id": "evt-1",
            "timestamp": 1.0,
            "event_type": "deploy",
            "source": "cli",
            "service": "orders-service",
            "consumer_group": "payments",
            "topic": "orders",
            "partition": 0,
            "severity": "warning",
            "metadata": {"version": "v1.2.3"},
        }
    )

    assert event.event_id == "evt-1"
    assert event.event_type == "deploy"
    assert event.service == "orders-service"
    assert event.metadata == {"version": "v1.2.3"}


def test_ingest_http_server_starts_and_stops_with_fake_server(monkeypatch) -> None:
    captured: dict[str, object] = {}

    class FakeServer:
        def __init__(self, address, handler):
            captured["address"] = address
            captured["handler"] = handler
            self.server_address = ("127.0.0.1", 8787)
            self.served = False
            self.closed = False
            self.stopped = False

        def serve_forever(self) -> None:
            self.served = True

        def shutdown(self) -> None:
            self.stopped = True

        def server_close(self) -> None:
            self.closed = True

    monkeypatch.setattr("lagzero.ingest.http.ThreadingHTTPServer", FakeServer)
    server = IngestHTTPServer(
        host="127.0.0.1",
        port=8787,
        path="events",
        on_event=lambda event: None,
    )

    server.start()
    server.stop()

    assert captured["address"] == ("127.0.0.1", 8787)
    assert server.server_address == ("127.0.0.1", 8787)


def test_ingest_http_server_exposes_health_and_event_post(monkeypatch) -> None:
    captured: dict[str, object] = {}
    seen_events: list[object] = []

    class FakeServer:
        def __init__(self, address, handler):
            captured["handler"] = handler
            self.server_address = address

        def serve_forever(self) -> None:
            return

        def shutdown(self) -> None:
            return

        def server_close(self) -> None:
            return

    monkeypatch.setattr("lagzero.ingest.http.ThreadingHTTPServer", FakeServer)
    server = IngestHTTPServer(
        host="127.0.0.1",
        port=8788,
        path="/events",
        on_event=seen_events.append,
    )
    handler_cls = captured["handler"]

    def run_handler(path: str, method: str = "GET", body: dict[str, object] | None = None) -> tuple[int, dict[str, object]]:
        handler = handler_cls.__new__(handler_cls)
        handler.path = path
        raw_body = json.dumps(body or {}).encode("utf-8")
        handler.headers = {"Content-Length": str(len(raw_body))}
        handler.rfile = type("R", (), {"read": lambda self, size: raw_body})()
        payload: dict[str, object] = {}
        status_holder = {"status": None}
        handler.send_response = lambda status: status_holder.__setitem__("status", status)
        handler.send_header = lambda *args, **kwargs: None
        handler.end_headers = lambda: None
        handler.wfile = type("W", (), {"write": lambda self, body: payload.__setitem__("body", json.loads(body.decode("utf-8")))})()
        getattr(handler, f"do_{method}")()
        return status_holder["status"], payload["body"]

    status, body = run_handler("/health")
    assert status == 200
    assert body["status"] == "ok"

    status, body = run_handler(
        "/events",
        method="POST",
        body={
            "event_id": "evt-1",
            "timestamp": 1.0,
            "event_type": "deploy",
            "source": "cli",
            "service": "orders-service",
            "consumer_group": "payments",
        },
    )
    assert status == 202
    assert body["status"] == "accepted"
    assert seen_events[0].event_id == "evt-1"
