from __future__ import annotations

import json
from datetime import UTC, datetime
import urllib.request
import uuid

from lagzero.events.schema import IncidentEvent
from lagzero.exporters.signing import build_signature


class SimpleWebhookSignalEmitter:
    def __init__(self, webhook_url: str, *, secret: str | None = None, timeout_sec: float = 5.0) -> None:
        self._webhook_url = webhook_url
        self._secret = secret
        self._timeout_sec = timeout_sec

    def emit(self, event: IncidentEvent) -> None:
        event_type = (
            "lagzero.anomaly.detected"
            if (event.anomaly or "normal") not in {"normal", "bounded_lag"}
            else "lagzero.signal.emitted"
        )
        timestamp = datetime.fromtimestamp(event.timestamp, tz=UTC).isoformat().replace("+00:00", "Z")
        payload = {
            "event_id": str(uuid.uuid4()),
            "event_type": event_type,
            "event_version": "core.v1",
            "timestamp": timestamp,
            "source": "lagzero",
            "signal": event.to_dict(),
        }
        raw_body = json.dumps(payload, sort_keys=True)
        headers = {
            "Content-Type": "application/json",
            "X-LagZero-Event": event_type,
        }
        if self._secret:
            headers.update(
                {
                    "X-LagZero-Event-Id": payload["event_id"],
                    "X-LagZero-Timestamp": timestamp,
                    "X-LagZero-Signature": build_signature(self._secret, timestamp=timestamp, raw_body=raw_body),
                }
            )
        request = urllib.request.Request(
            self._webhook_url,
            data=raw_body.encode("utf-8"),
            headers=headers,
            method="POST",
        )
        with urllib.request.urlopen(request, timeout=self._timeout_sec):
            return
