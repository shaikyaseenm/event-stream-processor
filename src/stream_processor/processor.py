"""Stream consumer engine: schema validation, dedup, windowing, retry, and DLQ routing."""

from __future__ import annotations

import json
import logging
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict

import jsonschema

from stream_processor.broker import LocalPartitionBroker
from stream_processor.checkpoint import StreamStateStore
from stream_processor.dlq import DeadLetterQueue
from stream_processor.windowing import compute_tumbling_window, is_late_beyond_watermark

logger = logging.getLogger(__name__)


@dataclass
class ConsumeStats:
    """Processing statistics for one consume cycle."""

    messages_read: int = 0
    events_processed: int = 0
    duplicates_skipped: int = 0
    late_events_dlq: int = 0
    invalid_events_dlq: int = 0
    retries_executed: int = 0


def _default_schema_path() -> Path:
    return Path(__file__).resolve().parents[2] / "config" / "event_schema.json"


class StreamProcessor:
    """Consumes partitioned messages with exactly-once-effect window aggregation."""

    def __init__(
        self,
        broker: LocalPartitionBroker,
        store: StreamStateStore,
        dlq: DeadLetterQueue,
        consumer_group: str = "telemetry-window-aggregator-v1",
        schema_path: Path | None = None,
        window_minutes: int = 5,
        allowed_lateness_seconds: int = 300,
        max_retries: int = 3,
        retry_backoff_seconds: float = 0.05,
        sink_hook: Callable[[Dict[str, Any]], None] | None = None,
    ) -> None:
        self.broker = broker
        self.store = store
        self.dlq = dlq
        self.consumer_group = consumer_group
        s_path = schema_path or _default_schema_path()
        self.schema = json.loads(s_path.read_text(encoding="utf-8"))
        self.window_minutes = window_minutes
        self.allowed_lateness_seconds = allowed_lateness_seconds
        self.max_retries = max_retries
        self.retry_backoff_seconds = retry_backoff_seconds
        self.sink_hook = sink_hook

    def _upsert_with_retry(
        self,
        event: Dict[str, Any],
        w_start: str,
        w_end: str,
        stats: ConsumeStats,
    ) -> None:
        attempt = 0
        while True:
            try:
                if self.sink_hook is not None:
                    self.sink_hook(event)
                self.store.upsert_window_observation(
                    window_start=w_start,
                    window_end=w_end,
                    building_id=str(event["building_id"]),
                    sensor_type=str(event["sensor_type"]),
                    event_id=str(event["event_id"]),
                    reading_value=float(event["reading_value"]),
                )
                return
            except Exception:
                attempt += 1
                if attempt >= self.max_retries:
                    raise
                stats.retries_executed += 1
                time.sleep(self.retry_backoff_seconds * attempt)

    def consume_all_partitions(self) -> ConsumeStats:
        """Read uncheckpointed offsets across all partitions and commit checkpoints."""
        stats = ConsumeStats()

        for partition in range(self.broker.num_partitions):
            start_offset = self.store.get_offset(self.consumer_group, partition)
            messages = self.broker.read_from_offset(partition, start_offset)
            for msg in messages:
                stats.messages_read += 1
                try:
                    event = json.loads(msg.raw_payload)
                    jsonschema.validate(instance=event, schema=self.schema)
                except (json.JSONDecodeError, jsonschema.ValidationError) as exc:
                    reason = (
                        exc.message
                        if isinstance(exc, jsonschema.ValidationError)
                        else str(exc)
                    )
                    self.dlq.send(
                        category="SCHEMA_OR_JSON_ERROR",
                        partition=msg.partition,
                        offset=msg.offset,
                        reason=reason,
                        raw_payload=msg.raw_payload,
                    )
                    stats.invalid_events_dlq += 1
                    self.store.commit_offset(self.consumer_group, partition, msg.offset + 1)
                    continue

                event_id = str(event["event_id"])
                event_ts = str(event["event_ts"])

                if self.store.is_duplicate_event(event_id):
                    stats.duplicates_skipped += 1
                    self.store.commit_offset(self.consumer_group, partition, msg.offset + 1)
                    continue

                watermark = self.store.get_watermark(self.consumer_group)
                if is_late_beyond_watermark(event_ts, watermark, self.allowed_lateness_seconds):
                    self.dlq.send(
                        category="LATE_EVENT",
                        partition=msg.partition,
                        offset=msg.offset,
                        reason=f"Event timestamp {event_ts} fell behind watermark {watermark}",
                        raw_payload=msg.raw_payload,
                    )
                    self.store.mark_processed(event_id, msg.partition, msg.offset, event_ts)
                    stats.late_events_dlq += 1
                    self.store.commit_offset(self.consumer_group, partition, msg.offset + 1)
                    continue

                w_start, w_end = compute_tumbling_window(event_ts, self.window_minutes)
                try:
                    self._upsert_with_retry(event, w_start, w_end, stats)
                except Exception as exc:
                    self.dlq.send(
                        category="SINK_FAILURE",
                        partition=msg.partition,
                        offset=msg.offset,
                        reason=str(exc),
                        raw_payload=msg.raw_payload,
                    )
                    stats.invalid_events_dlq += 1
                    self.store.commit_offset(self.consumer_group, partition, msg.offset + 1)
                    continue

                self.store.mark_processed(event_id, msg.partition, msg.offset, event_ts)
                self.store.update_watermark(self.consumer_group, event_ts)
                self.store.commit_offset(self.consumer_group, partition, msg.offset + 1)
                stats.events_processed += 1

        logger.info("Consume summary: %s", stats)
        return stats
