"""Dead-Letter Queue (DLQ) JSONL sink and inspection utilities."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List


class DeadLetterQueue:
    """Appends rejected poison pills and late events to a structured DLQ log."""

    def __init__(self, dlq_path: Path) -> None:
        self.dlq_path = dlq_path
        self.dlq_path.parent.mkdir(parents=True, exist_ok=True)

    def send(
        self,
        category: str,
        partition: int,
        offset: int,
        reason: str,
        raw_payload: str,
    ) -> None:
        """Append a failed or rejected event record to the DLQ."""
        record = {
            "logged_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "category": category,
            "partition": partition,
            "offset": offset,
            "reason": reason,
            "raw_payload": raw_payload,
        }
        with self.dlq_path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(record, ensure_ascii=False) + "\n")

    def read_all(self) -> List[Dict[str, Any]]:
        """Read all DLQ entries."""
        if not self.dlq_path.exists():
            return []
        entries: List[Dict[str, Any]] = []
        with self.dlq_path.open("r", encoding="utf-8") as fh:
            for line in fh:
                if line.strip():
                    entries.append(json.loads(line))
        return entries
