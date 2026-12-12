"""CLI entrypoint for the Event Stream Processor."""

from __future__ import annotations

import argparse
import logging
from pathlib import Path

from tabulate import tabulate

from stream_processor.broker import LocalPartitionBroker
from stream_processor.checkpoint import StreamStateStore
from stream_processor.dlq import DeadLetterQueue
from stream_processor.processor import StreamProcessor
from stream_processor.producer import generate_synthetic_events


def build_parser() -> argparse.ArgumentParser:
    """Build CLI argument parser."""
    parser = argparse.ArgumentParser(description="Event Stream Processor CLI")
    sub = parser.add_subparsers(dest="command", required=True)

    p_prod = sub.add_parser("produce")
    p_prod.add_argument("--state-dir", default="runtime/stream")
    p_prod.add_argument("--count", type=int, default=12)

    p_cons = sub.add_parser("consume")
    p_cons.add_argument("--state-dir", default="runtime/stream")
    p_cons.add_argument("--seed", default=None, help="Optional JSONL seed file to publish first.")

    p_met = sub.add_parser("metrics")
    p_met.add_argument("--state-dir", default="runtime/stream")

    p_dlq = sub.add_parser("inspect-dlq")
    p_dlq.add_argument("--state-dir", default="runtime/stream")
    return parser


def main(argv: list[str] | None = None) -> int:
    """CLI main function."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    args = build_parser().parse_args(argv)
    state_dir = Path(args.state_dir)
    broker = LocalPartitionBroker(state_dir / "broker", num_partitions=3)
    store = StreamStateStore(state_dir / "stream_state.db")
    dlq = DeadLetterQueue(state_dir / "dlq_events.jsonl")

    if args.command == "produce":
        res = generate_synthetic_events(broker, count=args.count)
        print(f"Published telemetry batch: {res}")
        return 0

    if args.command == "consume":
        if args.seed:
            seed_count = broker.publish_seed_file(Path(args.seed))
            print(f"Published {seed_count} seed messages to partitioned broker.")
        proc = StreamProcessor(broker=broker, store=store, dlq=dlq)
        stats = proc.consume_all_partitions()
        print(
            f"Stream consume complete: read={stats.messages_read}, "
            f"processed={stats.events_processed}, duplicates_skipped={stats.duplicates_skipped}, "
            f"late_dlq={stats.late_events_dlq}, invalid_dlq={stats.invalid_events_dlq}"
        )
        return 0

    if args.command == "metrics":
        rows = store.fetch_metrics()
        offsets = store.fetch_offsets("telemetry-window-aggregator-v1")
        print("=== Tumbling Window Metrics ===")
        print(tabulate(rows, headers="keys", tablefmt="github") if rows else "No metrics yet.")
        print("\n=== Partition Offsets ===")
        print(tabulate(offsets, headers="keys", tablefmt="github") if offsets else "No offsets.")
        return 0

    if args.command == "inspect-dlq":
        entries = dlq.read_all()
        print(f"=== Dead-Letter Queue ({len(entries)} entries) ===")
        print(tabulate(entries, headers="keys", tablefmt="github") if entries else "DLQ empty.")
        return 0

    return 1
