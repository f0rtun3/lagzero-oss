from __future__ import annotations

import json
import logging
from pathlib import Path
import urllib.request

from lagzero.events.schema import IncidentEvent
from lagzero.runtime.interfaces import IncidentEmitter, SignalExporter

logger = logging.getLogger(__name__)


class CompositeIncidentEmitter:
    def __init__(self, emitters: list[IncidentEmitter]) -> None:
        self._emitters = emitters

    def emit(self, event: IncidentEvent) -> None:
        for emitter in self._emitters:
            emitter.emit(event)


class ExporterBackedEmitter:
    def __init__(self, exporter: SignalExporter) -> None:
        self._exporter = exporter

    def emit(self, event: IncidentEvent) -> None:
        self._exporter.export(event)


class StdoutEventEmitter:
    def __init__(self, capture_path: str | None = None) -> None:
        self._capture_path = Path(capture_path) if capture_path else None
        if self._capture_path is not None:
            self._capture_path.parent.mkdir(parents=True, exist_ok=True)

    def emit(self, event: IncidentEvent) -> None:
        payload = json.dumps(event.to_dict(), sort_keys=True)
        print(payload)
        if self._capture_path is not None:
            with self._capture_path.open("a", encoding="utf-8") as handle:
                handle.write(payload)
                handle.write("\n")


class SlackEventEmitter:
    def __init__(self, webhook_url: str) -> None:
        self._webhook_url = webhook_url

    def emit(self, event: IncidentEvent) -> None:
        if event.scope == "consumer_group":
            location = f"group `{event.consumer_group}`"
        else:
            location = f"`{event.topic}[{event.partition}]` for group `{event.consumer_group}`"

        payload = {
            "text": (
                f"LagZero Core detected `{event.anomaly or 'normal'}` on {location} "
                f"(lag={event.offset_lag}, rate={event.processing_rate}, time_lag_sec={event.time_lag_sec}, source={event.time_lag_source})"
            ),
        }
        body = json.dumps(payload).encode("utf-8")
        request = urllib.request.Request(
            self._webhook_url,
            data=body,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(request, timeout=10) as response:
            logger.debug("Slack emitter response status=%s", response.status)
