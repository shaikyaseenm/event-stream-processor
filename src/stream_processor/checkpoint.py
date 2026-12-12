"""SQLite offset checkpoint store, deduplication registry, and idempotent metric sink."""

from __future__ import annotations

import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS consumer_offsets (
    consumer_group TEXT NOT NULL,
    partition_id INTEGER NOT NULL,
    next_offset INTEGER NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (consumer_group, partition_id)
);

CREATE TABLE IF NOT EXISTS processed_events (
    event_id TEXT PRIMARY KEY,
    partition_id INTEGER NOT NULL,
    offset_id INTEGER NOT NULL,
    event_ts TEXT NOT NULL,
    processed_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS stream_watermarks (
    consumer_group TEXT PRIMARY KEY,
    max_event_ts TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS window_metrics (
    window_start TEXT NOT NULL,
    window_end TEXT NOT NULL,
    building_id TEXT NOT NULL,
    sensor_type TEXT NOT NULL,
    event_count INTEGER NOT NULL,
    min_value REAL NOT NULL,
    max_value REAL NOT NULL,
    avg_value REAL NOT NULL,
    p95_value REAL NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (window_start, building_id, sensor_type)
);

CREATE TABLE IF NOT EXISTS window_raw_values (
    window_start TEXT NOT NULL,
    building_id TEXT NOT NULL,
    sensor_type TEXT NOT NULL,
    event_id TEXT NOT NULL,
    reading_value REAL NOT NULL,
    PRIMARY KEY (window_start, building_id, sensor_type, event_id)
);
"""


def _utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class StreamStateStore:
    """Manages consumer offsets, deduplication IDs, watermarks, and aggregated window sinks."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as conn:
            conn.executescript(SCHEMA_SQL)

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def get_offset(self, consumer_group: str, partition_id: int) -> int:
        """Return next unread offset for partition."""
        with self._connect() as conn:
            row = conn.execute(
                """
                SELECT next_offset FROM consumer_offsets
                WHERE consumer_group = ? AND partition_id = ?
                """,
                (consumer_group, partition_id),
            ).fetchone()
            return int(row["next_offset"]) if row else 0

    def commit_offset(self, consumer_group: str, partition_id: int, next_offset: int) -> None:
        """Persist consumer offset checkpoint."""
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO consumer_offsets (consumer_group, partition_id, next_offset, updated_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(consumer_group, partition_id) DO UPDATE SET
                    next_offset = excluded.next_offset,
                    updated_at = excluded.updated_at
                """,
                (consumer_group, partition_id, next_offset, _utc_now()),
            )

    def is_duplicate_event(self, event_id: str) -> bool:
        """Return True if event_id has already been processed."""
        with self._connect() as conn:
            row = conn.execute(
                "SELECT 1 FROM processed_events WHERE event_id = ?", (event_id,)
            ).fetchone()
            return row is not None

    def mark_processed(
        self, event_id: str, partition_id: int, offset_id: int, event_ts: str
    ) -> None:
        """Record processed event ID in dedup registry."""
        with self._connect() as conn:
            conn.execute(
                """
                INSERT OR IGNORE INTO processed_events
                (event_id, partition_id, offset_id, event_ts, processed_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (event_id, partition_id, offset_id, event_ts, _utc_now()),
            )

    def get_watermark(self, consumer_group: str) -> str | None:
        """Get highest observed event_ts watermark."""
        with self._connect() as conn:
            row = conn.execute(
                "SELECT max_event_ts FROM stream_watermarks WHERE consumer_group = ?",
                (consumer_group,),
            ).fetchone()
            return str(row["max_event_ts"]) if row else None

    def update_watermark(self, consumer_group: str, event_ts: str) -> str:
        """Advance stored event-time watermark monotonically."""
        current = self.get_watermark(consumer_group)
        new_wm = max(current, event_ts) if current else event_ts
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO stream_watermarks (consumer_group, max_event_ts, updated_at)
                VALUES (?, ?, ?)
                ON CONFLICT(consumer_group) DO UPDATE SET
                    max_event_ts = excluded.max_event_ts,
                    updated_at = excluded.updated_at
                """,
                (consumer_group, new_wm, _utc_now()),
            )
        return new_wm

    def upsert_window_observation(
        self,
        window_start: str,
        window_end: str,
        building_id: str,
        sensor_type: str,
        event_id: str,
        reading_value: float,
    ) -> None:
        """Idempotently store raw window observation and recompute window summary metrics."""
        with self._connect() as conn:
            conn.execute(
                """
                INSERT OR IGNORE INTO window_raw_values
                (window_start, building_id, sensor_type, event_id, reading_value)
                VALUES (?, ?, ?, ?, ?)
                """,
                (window_start, building_id, sensor_type, event_id, reading_value),
            )
            vals = [
                float(r["reading_value"])
                for r in conn.execute(
                    """
                    SELECT reading_value FROM window_raw_values
                    WHERE window_start = ? AND building_id = ? AND sensor_type = ?
                    ORDER BY reading_value
                    """,
                    (window_start, building_id, sensor_type),
                ).fetchall()
            ]
            cnt = len(vals)
            min_v = round(min(vals), 3)
            max_v = round(max(vals), 3)
            avg_v = round(sum(vals) / cnt, 3)
            p95_idx = min(cnt - 1, max(0, int(round(0.95 * (cnt - 1)))))
            p95_v = round(vals[p95_idx], 3)

            conn.execute(
                """
                INSERT INTO window_metrics (
                    window_start, window_end, building_id, sensor_type,
                    event_count, min_value, max_value, avg_value, p95_value, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(window_start, building_id, sensor_type) DO UPDATE SET
                    event_count = excluded.event_count,
                    min_value = excluded.min_value,
                    max_value = excluded.max_value,
                    avg_value = excluded.avg_value,
                    p95_value = excluded.p95_value,
                    updated_at = excluded.updated_at
                """,
                (
                    window_start,
                    window_end,
                    building_id,
                    sensor_type,
                    cnt,
                    min_v,
                    max_v,
                    avg_v,
                    p95_v,
                    _utc_now(),
                ),
            )

    def fetch_metrics(self) -> List[Dict[str, Any]]:
        """Return aggregated tumbling window metrics."""
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT window_start, window_end, building_id, sensor_type,
                       event_count, min_value, max_value, avg_value, p95_value
                FROM window_metrics
                ORDER BY window_start, building_id, sensor_type
                """
            ).fetchall()
            return [dict(r) for r in rows]

    def fetch_offsets(self, consumer_group: str) -> List[Dict[str, Any]]:
        """Return committed offsets per partition."""
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT partition_id, next_offset, updated_at
                FROM consumer_offsets
                WHERE consumer_group = ?
                ORDER BY partition_id
                """,
                (consumer_group,),
            ).fetchall()
            return [dict(r) for r in rows]
