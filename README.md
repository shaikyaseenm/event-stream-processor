# Event Stream Processor

![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)
![JSON Schema](https://img.shields.io/badge/Schema-JSON%20Schema-16A34A)
![SQLite](https://img.shields.io/badge/State-SQLite%203.45-003B57?logo=sqlite&logoColor=white)
![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)

## 1. Overview

`event-stream-processor` is a local event-driven telemetry streaming pipeline written in Python. Mirroring Apache Kafka and Azure Event Hubs consumer semantics without external cluster dependencies, it provides partitioned append-only logs, SQLite offset checkpointing, event-ID deduplication, 5-minute tumbling time-window aggregations (`min`, `max`, `avg`, `p95`), watermark-based late-event rejection, transient retry with backoff, Dead-Letter Queue (DLQ) capture, and idempotent state upserts.

## 2. Objectives

- Demonstrate reliable streaming semantics—at-least-once consumption paired with idempotent sink upserts and offset checkpointing.
- Handle real-world stream anomalies deterministically: duplicate event delivery, schema violations, poison-pill JSON payloads, and out-of-order late events.
- Provide clean abstraction seams (`config/kafka_adapter.example.yaml`) illustrating direct migration to Kafka or Azure Event Hubs.

## 3. Key Features

- **Partitioned Log Broker (`broker.py`):** Hash-routes telemetry events by `building_id` into `partition_0.jsonl`..`partition_N.jsonl` with monotonic integer offsets.
- **Offset Checkpointing & Deduplication (`checkpoint.py`):** Tracks per-partition `next_offset` per consumer group and maintains a `processed_events` registry so replays or consumer restarts never double-count metrics.
- **5-Minute Tumbling Windows (`windowing.py`):** Aligns events by UTC `event_ts` into 5-minute windows per `(building_id, sensor_type)` and calculates `event_count`, `min`, `max`, `avg`, and `p95`.
- **Watermark Lateness Policy:** Advances a monotonic event-time watermark; events arriving older than `watermark - allowed_lateness_seconds` (`300s`) are tagged `LATE_EVENT` and isolated in the DLQ.
- **Retries & Dead-Letter Queue (`dlq.py`, `processor.py`):** Applies JSON Schema draft-2020-12 validation (`config/event_schema.json`), retries transient sink failures with backoff, and writes invalid/late records to `dlq_events.jsonl`.

## 4. Technologies and Tools Used

| Component | Technology | Role |
| --------- | ---------- | ---- |
| Stream Engine & Broker | Python 3.11+ | Partitioned log broker, window engine, retry handler, CLI |
| Payload Validation | `jsonschema` | Event contract enforcement prior to aggregation |
| State & Metrics Sink | SQLite 3 (`sqlite3`) | Offset checkpoints, dedup store, watermarks, window metrics |
| Broker Config Reference | PyYAML | Reference Kafka / Azure Event Hubs mapping template |
| Quality & CI | `pytest`, `flake8`, GitHub Actions | Automated testing and PEP 8 checks |

## 5. System Architecture & Data Flow

1. **Ingestion (`LocalPartitionBroker`):** Seed JSONL files or synthetic producer batches publish events into consistent-hashed partition logs.
2. **Consumption & Validation:** Consumer reads from stored `next_offset`, parses JSON, and validates against `config/event_schema.json`. Poison pills go directly to `dlq_events.jsonl`.
3. **Deduplication & Watermark Gate:** Duplicate `event_id`s are skipped; late events beyond `allowed_lateness_seconds` route to DLQ as `LATE_EVENT`.
4. **Window Aggregation & Checkpoint:** Valid events update `window_metrics` idempotently (with retry on transient errors), advance watermark, and commit `next_offset`.

## 6. Project Architecture Diagram

```mermaid
flowchart LR
    P["Producer / Seed JSONL"] --> BR["Partitioned Broker<br/>(partition_0..N.jsonl)"]
    BR --> VAL["JSON Schema Validator"]
    VAL -->|Malformed / Invalid| DLQ["Dead-Letter Queue<br/>(dlq_events.jsonl)"]
    VAL -->|Valid| DEDUP["Dedup & Watermark Gate<br/>(SQLite processed_events)"]
    DEDUP -->|Duplicate| SKIP["Skip & Commit Offset"]
    DEDUP -->|Past Watermark| DLQ
    DEDUP -->|On-Time| WIN["5-Min Tumbling Window Sink<br/>(min, max, avg, p95 + Retry)"]
    WIN --> CP["Commit Partition Offset<br/>(SQLite consumer_offsets)"]
```

## 7. Repository Structure

```text
event-stream-processor/
├── .github/workflows/ci.yml
├── config/
│   ├── event_schema.json
│   └── kafka_adapter.example.yaml
├── data/sample/
│   └── events_seed.jsonl
├── src/stream_processor/
│   ├── __init__.py
│   ├── __main__.py
│   ├── broker.py
│   ├── checkpoint.py
│   ├── cli.py
│   ├── dlq.py
│   ├── processor.py
│   ├── producer.py
│   └── windowing.py
├── tests/
│   └── test_stream_processor.py
├── .gitignore
├── LICENSE
├── pyproject.toml
├── README.md
└── requirements.txt
```

## 8. Dataset Information and Source

`data/sample/events_seed.jsonl` is a **synthetic building telemetry stream** containing 14 records across HVAC power (`hvac_kw`), temperature (`temp_c`), and occupancy (`occupancy_count`):
- 10 valid on-time events across two 5-minute windows (`10:00–10:05Z`, `10:05–10:10Z`)
- 1 duplicate event (`EVT-002`)
- 1 out-of-order late event (`EVT-LATE` at `09:40:00Z`)
- 1 schema violation (`reading_value: -15.0`) and 1 malformed JSON line

## 9. Prerequisites

- Python `3.11+` (verified locally on Python `3.13.0` and SQLite `3.45.3`)
- `pip` and `git`

## 10. Installation and Setup

```bash
git clone https://github.com/shaikyaseenm/event-stream-processor.git
cd event-stream-processor
python -m venv .venv
python -m pip install -r requirements.txt pytest flake8
```

## 11. Configuration

- Event payload schema: [config/event_schema.json](config/event_schema.json)
- Kafka / Azure Event Hubs reference mapping: [config/kafka_adapter.example.yaml](config/kafka_adapter.example.yaml)

## 12. Database Setup

No manual database setup is required. `StreamStateStore` initializes `consumer_offsets`, `processed_events`, `stream_watermarks`, `window_raw_values`, and `window_metrics` in `runtime/stream/stream_state.db`.

## 13. Step-by-Step Execution Instructions

```bash
# 1. Publish seed stream and consume all uncheckpointed offsets
PYTHONPATH=src python -m stream_processor consume --seed data/sample/events_seed.jsonl --state-dir runtime/stream

# 2. View aggregated 5-minute tumbling window metrics & partition offsets
PYTHONPATH=src python -m stream_processor metrics --state-dir runtime/stream

# 3. Inspect Dead-Letter Queue records
PYTHONPATH=src python -m stream_processor inspect-dlq --state-dir runtime/stream
```

## 14. Usage Examples

Produce additional synthetic events and process them incrementally from the latest committed offsets:

```bash
PYTHONPATH=src python -m stream_processor produce --state-dir runtime/stream --count 12
PYTHONPATH=src python -m stream_processor consume --state-dir runtime/stream
PYTHONPATH=src python -m stream_processor metrics --state-dir runtime/stream
```

## 15. Data Processing and Transformation Logic

- **Idempotent Window Upsert:** Raw unique `(window_start, building_id, sensor_type, event_id)` observations are stored with `INSERT OR IGNORE`, and window summaries (`min`, `max`, `avg`, `p95`) are recalculated cleanly via `ON CONFLICT DO UPDATE`.
- **Retry Backoff:** Transient sink failures retry up to `max_retries` (`3`) with linear backoff before escalating to `SINK_FAILURE` in the DLQ.

## 16. Testing and Validation

```bash
python -m flake8 src tests --max-line-length=100
PYTHONPATH=src python -m pytest -v
```

Verified local test results:
- `flake8`: exited `0` (0 warnings/errors)
- `pytest`: `3 passed` (`test_seed_stream_dedup_window_metrics_and_dlq`, `test_late_event_watermark_and_transient_retry`, `test_cli_produce_consume_metrics_dlq`)

## 17. Expected Results

Verified CLI summary from processing `data/sample/events_seed.jsonl`:

```text
Published 14 seed messages to partitioned broker.
Stream consume complete: read=14, processed=10, duplicates_skipped=1, late_dlq=1, invalid_dlq=2
```

## 18. Workflow & Output Examples

Actual verified tumbling window output (`metrics`) and DLQ entries (`inspect-dlq`):

### Tumbling Window Metrics
| window_start | window_end | building_id | sensor_type | event_count | min_value | max_value | avg_value | p95_value |
| --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: |
| 2026-02-10T10:00:00Z | 2026-02-10T10:05:00Z | BLDG-101 | hvac_kw | 3 | 142.5 | 165.5 | 152.667 | 165.5 |
| 2026-02-10T10:00:00Z | 2026-02-10T10:05:00Z | BLDG-102 | temp_c | 2 | 21.8 | 22.4 | 22.1 | 22.4 |
| 2026-02-10T10:05:00Z | 2026-02-10T10:10:00Z | BLDG-101 | hvac_kw | 2 | 168.0 | 171.0 | 169.5 | 171.0 |
| 2026-02-10T10:05:00Z | 2026-02-10T10:10:00Z | BLDG-101 | occupancy_count | 2 | 84.0 | 92.0 | 88.0 | 92.0 |
| 2026-02-10T10:05:00Z | 2026-02-10T10:10:00Z | BLDG-102 | temp_c | 1 | 23.1 | 23.1 | 23.1 | 23.1 |

### Dead-Letter Queue (`3` entries)
- `LATE_EVENT`: `EVT-LATE` (`2026-02-10T09:40:00Z` behind watermark `2026-02-10T10:09:20Z`)
- `SCHEMA_OR_JSON_ERROR`: `EVT-BAD-SCHEMA` (`-15.0 is less than the minimum of 0`)
- `SCHEMA_OR_JSON_ERROR`: `{invalid-json-payload-missing-quotes` (malformed JSON syntax)

## 19. Troubleshooting

- **External Kafka / Azure Event Hubs:** `config/kafka_adapter.example.yaml` is provided as a configuration mapping reference only; local execution uses `LocalPartitionBroker` without requiring an external Kafka cluster.
- **Re-reading seed data from offset 0:** Remove `runtime/stream/` before re-running `consume --seed`.

## 20. Future Improvements

- Add pluggable `confluent-kafka` / `azure-eventhub` transport adapter sharing the `StreamProcessor` core interface.
- Add sliding-window anomaly alerts when building HVAC kW spikes >25% over rolling baseline.

## 21. License

This project is licensed under the MIT License — see [LICENSE](LICENSE) for details.
