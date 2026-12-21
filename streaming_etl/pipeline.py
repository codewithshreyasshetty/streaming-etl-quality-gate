"""Streaming ETL pipeline: quality gate -> idempotent sink / DLQ.

Exactly-once semantics, demonstrated rather than asserted:

* The sink is keyed by ``event_id`` with a payload fingerprint. Redelivery
  of the same event is dropped as a duplicate; the same id with a
  *different* payload is a ``duplicate_conflict`` and goes to the DLQ.
* DLQ entries are keyed by ``(offset, event_id)`` so replaying a bad event
  does not duplicate its DLQ entry.
* A checkpoint snapshots sink + DLQ + windows + watermark + metrics +
  offset as one unit (written atomically via tmp-file + ``os.replace``).
  Crash recovery = restore the last checkpoint and replay from its offset;
  anything processed after the checkpoint is rolled back and reprocessed,
  anything at/before it is deduped. Either way the sink, windows and
  revenue end up identical to an uninterrupted run.
"""
from __future__ import annotations

import hashlib
import json
import os
from collections import Counter
from dataclasses import dataclass
from pathlib import Path

from .quality import QualityConfig, primary_reason, validate_quality, validate_schema

SNAPSHOT_VERSION = 1


@dataclass(frozen=True)
class PipelineConfig:
    window_seconds: int = 60  # tumbling event-time windows
    quality: QualityConfig = QualityConfig()

    def __post_init__(self) -> None:
        if not isinstance(self.window_seconds, int) or self.window_seconds <= 0:
            raise ValueError("window_seconds must be a positive int")


def _fingerprint(event: dict) -> str:
    payload = {k: v for k, v in event.items() if k != "offset"}
    canonical = json.dumps(payload, sort_keys=True, default=str)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _sanitize(event: object) -> object:
    """Bounded, JSON-safe copy for DLQ storage (never store unbounded input)."""
    if not isinstance(event, dict):
        return {"_raw_type": type(event).__name__}
    clean = {}
    for key, value in list(event.items())[:32]:
        if isinstance(value, str):
            clean[str(key)[:64]] = value[:256]
        elif isinstance(value, (int, float, bool)) or value is None:
            clean[str(key)[:64]] = value
        else:
            clean[str(key)[:64]] = f"<{type(value).__name__}>"
    return clean


class StreamingPipeline:
    def __init__(self, config: PipelineConfig | None = None) -> None:
        self.config = config or PipelineConfig()
        self.sink: dict[str, dict] = {}          # event_id -> record
        self.dlq: list[dict] = []                # dead-letter entries
        self._dlq_keys: set[str] = set()         # "offset:event_id"
        self.windows: dict[int, dict] = {}       # window_start -> aggregate
        self.max_event_time_seen: int | None = None
        self.next_offset: int = 0
        self.committed_offset: int = -1
        self.metrics: Counter = Counter()

    # -- core -------------------------------------------------------------

    def process(self, event: object, offset: int | None = None) -> dict:
        """Process one event. Never raises on bad input; returns an outcome."""
        if offset is None:
            if isinstance(event, dict) and isinstance(event.get("offset"), int) \
                    and not isinstance(event.get("offset"), bool):
                offset = event["offset"]
            else:
                offset = self.next_offset
        if not isinstance(offset, int) or isinstance(offset, bool) or offset < 0:
            raise ValueError("offset must be a non-negative int")
        self.next_offset = max(self.next_offset, offset + 1)
        self.committed_offset = max(self.committed_offset, offset)
        self.metrics["total_seen"] += 1

        event_id = event.get("event_id") if isinstance(event, dict) else None
        if not (isinstance(event_id, str) and event_id.strip()):
            event_id = None

        # 1) Idempotent sink: exact redelivery dropped, conflicting reuse DLQ'd.
        if event_id is not None and event_id in self.sink:
            if _fingerprint(event) == self.sink[event_id]["fingerprint"]:
                self.metrics["duplicates_dropped"] += 1
                return {"status": "duplicate", "offset": offset,
                        "event_id": event_id, "reasons": []}
            return self._to_dlq(event, offset, event_id,
                                ["duplicate_conflict"], stage="sink")

        # 2) DLQ replay suppression: same offset+id already dead-lettered.
        dlq_key = f"{offset}:{event_id}"
        if dlq_key in self._dlq_keys:
            self.metrics["dlq_replay_suppressed"] += 1
            return {"status": "dlq_replay_suppressed", "offset": offset,
                    "event_id": event_id, "reasons": []}

        # 3) Schema gate, then 4) data-quality gate.
        schema_reasons = validate_schema(event, self.config.quality)
        if schema_reasons:
            return self._to_dlq(event, offset, event_id, schema_reasons, stage="schema")
        quality_reasons, flags = validate_quality(
            event, self.config.quality, self.max_event_time_seen)
        if quality_reasons:
            if "late_event" in quality_reasons:
                self.metrics["late_events"] += 1
            return self._to_dlq(event, offset, event_id, quality_reasons, stage="quality")

        # 5) Accept: sink write + window aggregate + watermark, together.
        if "out_of_order" in flags:
            self.metrics["out_of_order_accepted"] += 1
        window_start = (event["event_time"] // self.config.window_seconds) \
            * self.config.window_seconds
        record = {
            "event_id": event_id,
            "customer_id": event["customer_id"],
            "product_id": event["product_id"],
            "quantity": event["quantity"],
            "amount_cents": event["amount_cents"],
            "currency": event["currency"],
            "event_time": event["event_time"],
            "window_start": window_start,
            "offset": offset,
            "fingerprint": _fingerprint(event),
        }
        self.sink[event_id] = record
        window = self.windows.setdefault(window_start, {
            "window_start": window_start, "event_count": 0,
            "revenue_cents": 0, "quantity": 0, "customers": set(),
        })
        window["event_count"] += 1
        window["revenue_cents"] += event["amount_cents"]
        window["quantity"] += event["quantity"]
        window["customers"].add(event["customer_id"])
        if self.max_event_time_seen is None \
                or event["event_time"] > self.max_event_time_seen:
            self.max_event_time_seen = event["event_time"]
        self.metrics["accepted"] += 1
        return {"status": "accepted", "offset": offset,
                "event_id": event_id, "reasons": [], "flags": flags}

    def _to_dlq(self, event, offset, event_id, reasons, stage) -> dict:
        key = f"{offset}:{event_id}"
        if key in self._dlq_keys:  # e.g. conflicting duplicate replayed
            self.metrics["dlq_replay_suppressed"] += 1
            return {"status": "dlq_replay_suppressed", "offset": offset,
                    "event_id": event_id, "reasons": reasons}
        self._dlq_keys.add(key)
        self.dlq.append({
            "offset": offset,
            "event_id": event_id,
            "stage": stage,
            "reasons": list(reasons),
            "primary_reason": primary_reason(reasons[0]),
            "event": _sanitize(event),
        })
        self.metrics["dlq_total"] += 1
        return {"status": "dlq", "offset": offset,
                "event_id": event_id, "reasons": list(reasons)}

    def process_batch(self, events) -> dict:
        for event in events:
            self.process(event)
        return self.report()

    # -- checkpointing ------------------------------------------------------

    def snapshot(self) -> dict:
        """Full serialisable state: the unit of atomic checkpoint/rollback."""
        return {
            "version": SNAPSHOT_VERSION,
            "committed_offset": self.committed_offset,
            "next_offset": self.next_offset,
            "max_event_time_seen": self.max_event_time_seen,
            "sink": [self.sink[k] for k in sorted(self.sink)],
            "dlq": list(self.dlq),
            "dlq_keys": sorted(self._dlq_keys),
            "windows": [
                {**w, "customers": sorted(w["customers"])}
                for _, w in sorted(self.windows.items())
            ],
            "metrics": dict(self.metrics),
        }

    def restore(self, snapshot: dict) -> None:
        if not isinstance(snapshot, dict) or snapshot.get("version") != SNAPSHOT_VERSION:
            raise ValueError("unsupported or corrupt checkpoint snapshot")
        try:
            self.sink = {r["event_id"]: dict(r) for r in snapshot["sink"]}
            self.dlq = [dict(e) for e in snapshot["dlq"]]
            self._dlq_keys = set(snapshot["dlq_keys"])
            self.windows = {
                w["window_start"]: {**w, "customers": set(w["customers"])}
                for w in snapshot["windows"]
            }
            self.max_event_time_seen = snapshot["max_event_time_seen"]
            self.next_offset = int(snapshot["next_offset"])
            self.committed_offset = int(snapshot["committed_offset"])
            self.metrics = Counter(snapshot["metrics"])
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError("corrupt checkpoint snapshot") from exc

    def save_checkpoint(self, path: str | Path) -> Path:
        """Atomically write the checkpoint (tmp file + os.replace)."""
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(path.suffix + ".tmp")
        tmp.write_text(json.dumps(self.snapshot(), sort_keys=True), encoding="utf-8")
        os.replace(tmp, path)
        return path

    @classmethod
    def from_checkpoint(cls, path: str | Path,
                        config: PipelineConfig | None = None) -> "StreamingPipeline":
        try:
            snapshot = json.loads(Path(path).read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise ValueError(f"cannot read checkpoint: {exc.__class__.__name__}") from exc
        pipeline = cls(config)
        pipeline.restore(snapshot)
        return pipeline

    # -- reporting ----------------------------------------------------------

    def report(self) -> dict:
        total = self.metrics["total_seen"]
        dlq_by_reason = Counter(e["primary_reason"] for e in self.dlq)
        revenue_by_product: Counter = Counter()
        for record in self.sink.values():
            revenue_by_product[record["product_id"]] += record["amount_cents"]
        return {
            "total_seen": total,
            "accepted": self.metrics["accepted"],
            "duplicates_dropped": self.metrics["duplicates_dropped"],
            "dlq_total": self.metrics["dlq_total"],
            "dlq_replay_suppressed": self.metrics["dlq_replay_suppressed"],
            "late_events": self.metrics["late_events"],
            "out_of_order_accepted": self.metrics["out_of_order_accepted"],
            # Share of seen events that passed the quality gate (accepted +
            # exact duplicates of already-accepted events).
            "quality_pass_rate_pct": round(
                100.0 * (total - self.metrics["dlq_total"]
                         - self.metrics["dlq_replay_suppressed"]) / total, 2
            ) if total else 100.0,
            "dlq_by_reason": dict(sorted(dlq_by_reason.items())),
            "sink_records": len(self.sink),
            "total_revenue_cents": sum(r["amount_cents"] for r in self.sink.values()),
            "total_quantity": sum(r["quantity"] for r in self.sink.values()),
            "distinct_customers": len({r["customer_id"] for r in self.sink.values()}),
            "committed_offset": self.committed_offset,
            "watermark_event_time": self.max_event_time_seen,
            "windows": [
                {
                    "window_start": w["window_start"],
                    "event_count": w["event_count"],
                    "revenue_cents": w["revenue_cents"],
                    "quantity": w["quantity"],
                    "distinct_customers": len(w["customers"]),
                }
                for _, w in sorted(self.windows.items())
            ],
            "revenue_by_product_cents": dict(sorted(revenue_by_product.items())),
        }

    def check_invariants(self) -> list[str]:
        """Cross-check sink vs windows vs DLQ; empty list means consistent."""
        problems = []
        window_revenue = sum(w["revenue_cents"] for w in self.windows.values())
        sink_revenue = sum(r["amount_cents"] for r in self.sink.values())
        if window_revenue != sink_revenue:
            problems.append(f"window revenue {window_revenue} != sink revenue {sink_revenue}")
        window_count = sum(w["event_count"] for w in self.windows.values())
        if window_count != len(self.sink):
            problems.append(f"window count {window_count} != sink records {len(self.sink)}")
        if len(self._dlq_keys) != len(self.dlq):
            problems.append("duplicate DLQ entries present")
        if self.metrics["accepted"] != len(self.sink):
            problems.append("accepted metric != sink records")
        return problems
