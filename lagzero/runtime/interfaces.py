from __future__ import annotations

from typing import Protocol, runtime_checkable

from lagzero.events.schema import IncidentEvent


@runtime_checkable
class IncidentEmitter(Protocol):
    def emit(self, event: IncidentEvent) -> None:
        """Emit one stable LagZero signal event."""


@runtime_checkable
class SignalExporter(Protocol):
    def export(self, event: IncidentEvent) -> None:
        """Export one stable LagZero signal to an external observability surface."""
