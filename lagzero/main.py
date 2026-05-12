from __future__ import annotations

import argparse
import logging
import sys

from lagzero.config.logging import configure_logging
from lagzero.config.settings import Settings
from lagzero.engine.monitor import MonitorEngine
from lagzero.events.emitter import CompositeIncidentEmitter, ExporterBackedEmitter, SlackEventEmitter, StdoutEventEmitter
from lagzero.exporters.webhook import SimpleWebhookSignalEmitter
from lagzero.ingest.cli import build_event_from_args, build_ingest_parser, send_external_event
from lagzero.ingest.http import IngestHTTPServer
from lagzero.runtime.interfaces import IncidentEmitter

logger = logging.getLogger(__name__)


def build_event_emitter(settings: Settings) -> IncidentEmitter:
    emitters: list[IncidentEmitter] = []

    if settings.emitter == "stdout":
        emitters.append(StdoutEventEmitter(capture_path=settings.event_log_path))
    elif settings.emitter == "slack":
        if not settings.slack_webhook_url:
            raise ValueError("LAGZERO_SLACK_WEBHOOK_URL is required when LAGZERO_EMITTER=slack.")
        emitters.append(SlackEventEmitter(settings.slack_webhook_url))
    elif settings.emitter == "webhook":
        if not settings.webhook_url:
            raise ValueError("LAGZERO_WEBHOOK_URL is required when LAGZERO_EMITTER=webhook.")
        emitters.append(
            SimpleWebhookSignalEmitter(
                settings.webhook_url,
                secret=settings.webhook_secret,
                timeout_sec=settings.webhook_timeout_sec,
            )
        )
    else:
        raise ValueError(f"Unsupported emitter '{settings.emitter}'. Use 'stdout', 'slack', or 'webhook'.")

    if settings.otel_enabled:
        from lagzero.exporters.otel import OpenTelemetrySignalExporter

        emitters.append(
            ExporterBackedEmitter(
                OpenTelemetrySignalExporter(
                    service_name=settings.otel_service_name,
                    meter_name=settings.otel_meter_name,
                    event_logger_name=settings.otel_event_logger_name,
                )
            )
        )

    return emitters[0] if len(emitters) == 1 else CompositeIncidentEmitter(emitters)


def build_monitor_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="LagZero Core Kafka lag monitor")
    parser.add_argument("--once", action="store_true", help="Run one monitoring cycle and exit.")
    return parser


def run_monitor(argv: list[str]) -> int:
    args = build_monitor_parser().parse_args(argv)
    try:
        settings = Settings.from_env(require_monitoring=True)
        configure_logging(settings.log_level)
        emitter = build_event_emitter(settings)
        from lagzero.kafka.offsets import KafkaOffsetFetcher

        kafka_client_config = settings.kafka_client_config
        logger.debug("Kafka client config: %s", kafka_client_config.redacted_dict())
        fetcher = KafkaOffsetFetcher(
            kafka_config=kafka_client_config,
            consumer_group=settings.consumer_group,
            timestamp_sample_interval_sec=settings.timestamp_sample_interval_sec,
        )
    except Exception as exc:
        print(f"Failed to initialize LagZero Core: {exc}", file=sys.stderr)
        return 1

    servers: list[IngestHTTPServer] = []
    try:
        engine = MonitorEngine(settings=settings, offset_fetcher=fetcher, event_emitter=emitter)
        if settings.ingest_enabled:
            servers.append(
                IngestHTTPServer(
                    host=settings.ingest_host,
                    port=settings.ingest_port,
                    path=settings.ingest_path,
                    on_event=lambda event: engine.add_external_event(
                        event_type=event.event_type,
                        timestamp=event.timestamp,
                        attributes=event.metadata,
                        source=event.source,
                        service=event.service,
                        consumer_group=event.consumer_group,
                        topic=event.topic,
                        partition=event.partition,
                        severity=event.severity,
                    ),
                    health_payload={"status": "ok", "ingest_enabled": True},
                )
            )
        for server in servers:
            server.start()

        if args.once:
            engine.run_once()
        else:
            engine.run_forever()
    except KeyboardInterrupt:
        logger.info("LagZero Core interrupted, shutting down.")
    except Exception as exc:
        print(f"Failed to run LagZero Core: {exc}", file=sys.stderr)
        return 1
    finally:
        for server in servers:
            server.stop()
        fetcher.close()
    return 0


def run_ingest(argv: list[str]) -> int:
    parser = build_ingest_parser()
    try:
        args = parser.parse_args(argv)
        event = build_event_from_args(args)
        response = send_external_event(event, url=args.url, timeout_sec=args.timeout_sec)
    except Exception as exc:
        print(f"Failed to ingest event: {exc}", file=sys.stderr)
        return 1

    print(f"Accepted {event.event_type} event {event.event_id} via {args.url}: {response.get('status', 'unknown')}")
    return 0


def main() -> int:
    argv = sys.argv[1:]
    if argv and argv[0] == "ingest":
        return run_ingest(argv[1:])
    return run_monitor(argv)


if __name__ == "__main__":
    raise SystemExit(main())
