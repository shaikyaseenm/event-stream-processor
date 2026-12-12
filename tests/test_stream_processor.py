"""Tests for partitioned offsets, deduplication, tumbling windows, watermarks, retries, and DLQ."""

from __future__ import annotations

from pathlib import Path

from stream_processor.broker import LocalPartitionBroker
from stream_processor.checkpoint import StreamStateStore
from stream_processor.cli import main
from stream_processor.dlq import DeadLetterQueue
from stream_processor.processor import StreamProcessor
from stream_processor.producer import generate_synthetic_events


def test_seed_stream_dedup_window_metrics_and_dlq(tmp_path: Path) -> None:
    repo_root = Path(__file__).resolve().parents[1]
    state_dir = tmp_path / "stream"
    broker = LocalPartitionBroker(state_dir / "broker", num_partitions=3)
    store = StreamStateStore(state_dir / "stream_state.db")
    dlq = DeadLetterQueue(state_dir / "dlq_events.jsonl")

    published = broker.publish_seed_file(repo_root / "data" / "sample" / "events_seed.jsonl")
    assert published == 14

    proc = StreamProcessor(broker=broker, store=store, dlq=dlq)
    stats = proc.consume_all_partitions()
    assert stats.messages_read == 14
    assert stats.events_processed == 10
    assert stats.duplicates_skipped == 1
    assert stats.invalid_events_dlq == 2  # 1 bad schema (-15.0) + 1 malformed JSON

    # Re-running consume with zero new events reads 0 messages due to committed offsets
    second = proc.consume_all_partitions()
    assert second.messages_read == 0

    metrics = store.fetch_metrics()
    assert len(metrics) == 5
    hvac_w1 = [
        m
        for m in metrics
        if m["window_start"] == "2026-02-10T10:00:00Z"
        and m["building_id"] == "BLDG-101"
        and m["sensor_type"] == "hvac_kw"
    ][0]
    # EVT-001 (142.5), EVT-002 (150.0, deduped), EVT-003 (165.5) -> avg = 152.667
    assert hvac_w1["event_count"] == 3
    assert hvac_w1["min_value"] == 142.5
    assert hvac_w1["max_value"] == 165.5
    assert hvac_w1["avg_value"] == 152.667


def test_late_event_watermark_and_transient_retry(tmp_path: Path) -> None:
    state_dir = tmp_path / "stream_retry"
    broker = LocalPartitionBroker(state_dir / "broker", num_partitions=1)
    store = StreamStateStore(state_dir / "stream_state.db")
    dlq = DeadLetterQueue(state_dir / "dlq_events.jsonl")

    broker.publish_raw(
        '{"event_id":"E1","building_id":"B1","sensor_type":"hvac_kw",'
        '"event_ts":"2026-02-10T12:15:00Z","reading_value":100.0,"unit":"kW"}'
    )
    broker.publish_raw(
        '{"event_id":"E2-LATE","building_id":"B1","sensor_type":"hvac_kw",'
        '"event_ts":"2026-02-10T11:50:00Z","reading_value":80.0,"unit":"kW"}'
    )

    attempts = {"count": 0}

    def flaky_sink(_event: dict) -> None:
        attempts["count"] += 1
        if attempts["count"] == 1:
            raise RuntimeError("Transient sink timeout")

    proc = StreamProcessor(
        broker=broker,
        store=store,
        dlq=dlq,
        allowed_lateness_seconds=300,
        max_retries=3,
        retry_backoff_seconds=0.001,
        sink_hook=flaky_sink,
    )
    stats = proc.consume_all_partitions()
    assert stats.events_processed == 1
    assert stats.late_events_dlq == 1
    assert stats.retries_executed == 1

    dlq_entries = dlq.read_all()
    assert len(dlq_entries) == 1
    assert dlq_entries[0]["category"] == "LATE_EVENT"


def test_cli_produce_consume_metrics_dlq(tmp_path: Path) -> None:
    state_dir = tmp_path / "cli_stream"
    broker = LocalPartitionBroker(state_dir / "broker", num_partitions=3)
    res = generate_synthetic_events(broker, count=6)
    assert res["published"] == 8  # 6 + 1 dup + 1 poison

    assert main(["produce", "--state-dir", str(state_dir), "--count", "3"]) == 0
    assert main(["consume", "--state-dir", str(state_dir)]) == 0
    assert main(["metrics", "--state-dir", str(state_dir)]) == 0
    assert main(["inspect-dlq", "--state-dir", str(state_dir)]) == 0
