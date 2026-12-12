"""Local partitioned JSONL event log broker mirroring Kafka partition semantics."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import List


@dataclass(frozen=True)
class BrokerMessage:
    """Raw message stored at a specific partition and monotonic offset."""

    partition: int
    offset: int
    raw_payload: str


class LocalPartitionBroker:
    """Appends and reads raw payloads across N partitioned append-only log files."""

    def __init__(self, broker_dir: Path, num_partitions: int = 3) -> None:
        self.broker_dir = broker_dir
        self.num_partitions = num_partitions
        self.broker_dir.mkdir(parents=True, exist_ok=True)
        for p in range(num_partitions):
            p_file = self._partition_path(p)
            if not p_file.exists():
                p_file.touch()

    def _partition_path(self, partition: int) -> Path:
        return self.broker_dir / f"partition_{partition}.jsonl"

    def route_partition(self, partition_key: str) -> int:
        """Consistent hash routing to partition 0..num_partitions-1."""
        digest = hashlib.md5(partition_key.encode("utf-8")).hexdigest()
        return int(digest, 16) % self.num_partitions

    def publish_raw(self, raw_payload: str, partition_key: str | None = None) -> int:
        """Append raw JSON/text line to target partition and return partition index."""
        key = partition_key
        if key is None:
            try:
                parsed = json.loads(raw_payload)
                key = str(parsed.get("building_id") or parsed.get("event_id") or "default")
            except json.JSONDecodeError:
                key = raw_payload[:16]
        partition = self.route_partition(key)
        with self._partition_path(partition).open("a", encoding="utf-8") as fh:
            fh.write(raw_payload.rstrip("\n") + "\n")
        return partition

    def publish_seed_file(self, seed_path: Path) -> int:
        """Load lines from a seed JSONL file into partitioned logs."""
        count = 0
        with seed_path.open("r", encoding="utf-8") as fh:
            for line in fh:
                stripped = line.strip()
                if stripped:
                    self.publish_raw(stripped)
                    count += 1
        return count

    def read_from_offset(self, partition: int, start_offset: int) -> List[BrokerMessage]:
        """Read all messages in `partition` starting at `start_offset` (inclusive)."""
        p_file = self._partition_path(partition)
        if not p_file.exists():
            return []
        messages: List[BrokerMessage] = []
        with p_file.open("r", encoding="utf-8") as fh:
            for offset, line in enumerate(fh):
                if offset < start_offset:
                    continue
                payload = line.rstrip("\n")
                if payload:
                    messages.append(
                        BrokerMessage(partition=partition, offset=offset, raw_payload=payload)
                    )
        return messages
