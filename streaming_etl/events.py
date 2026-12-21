"""Deterministic event-stream simulator.

Synthetic order events only: no network, no secrets, no real customer data.
The same seed always produces byte-identical events, which is what makes
replay / crash-recovery behaviour testable.
"""
from __future__ import annotations

import random
from dataclasses import dataclass

# Reference (dimension) data the quality gate checks foreign keys against.
KNOWN_CUSTOMERS = frozenset(f"cust-{i:03d}" for i in range(1, 51))
KNOWN_PRODUCTS = frozenset(f"prod-{i:03d}" for i in range(1, 21))
SUPPORTED_CURRENCIES = frozenset({"INR", "USD", "EUR"})
SUPPORTED_EVENT_TYPES = frozenset({"order_placed"})

BASE_EVENT_TIME = 1_767_225_600  # 2026-01-01T00:00:00Z, synthetic stream clock


@dataclass(frozen=True)
class SimulatorConfig:
    """Fault-injection rates, each a probability in [0, 1]."""

    duplicate_rate: float = 0.04
    null_rate: float = 0.02
    range_rate: float = 0.02
    unknown_ref_rate: float = 0.02
    late_rate: float = 0.02
    out_of_order_rate: float = 0.03
    schema_rate: float = 0.01
    future_rate: float = 0.005
    clean_prefix: int = 20  # first N events are always clean

    def __post_init__(self) -> None:
        for name in (
            "duplicate_rate", "null_rate", "range_rate", "unknown_ref_rate",
            "late_rate", "out_of_order_rate", "schema_rate", "future_rate",
        ):
            value = getattr(self, name)
            if not isinstance(value, (int, float)) or isinstance(value, bool):
                raise ValueError(f"{name} must be a number")
            if not 0.0 <= float(value) <= 1.0:
                raise ValueError(f"{name} must be between 0 and 1")
        total = sum(
            getattr(self, n) for n in (
                "duplicate_rate", "null_rate", "range_rate", "unknown_ref_rate",
                "late_rate", "out_of_order_rate", "schema_rate", "future_rate",
            )
        )
        if total > 1.0:
            raise ValueError("fault rates must sum to at most 1")
        if not isinstance(self.clean_prefix, int) or self.clean_prefix < 0:
            raise ValueError("clean_prefix must be a non-negative int")


def _clean_event(rng: random.Random, index: int, clock: int) -> dict:
    quantity = rng.randint(1, 5)
    unit_price_cents = rng.randint(199, 49_999)
    return {
        "event_id": f"evt-{index:06d}",
        "event_type": "order_placed",
        "customer_id": f"cust-{rng.randint(1, 50):03d}",
        "product_id": f"prod-{rng.randint(1, 20):03d}",
        "quantity": quantity,
        "amount_cents": quantity * unit_price_cents,
        "currency": rng.choice(sorted(SUPPORTED_CURRENCIES)),
        "event_time": clock,
        "ingest_time": clock + rng.randint(0, 3),
        "offset": index,
    }


def generate_events(
    count: int,
    seed: int = 42,
    config: SimulatorConfig | None = None,
) -> list[dict]:
    """Generate ``count`` events deterministically from ``seed``.

    Faults injected (one per faulty event): exact duplicates of a recent
    clean event (new offset, same event_id), null fields, out-of-range
    values, unknown customer/product references, late events (1h behind
    the stream clock), out-of-order events (45s behind, inside the default
    allowed lateness), schema violations, and future-dated events.
    """
    if not isinstance(count, int) or isinstance(count, bool) or count < 0:
        raise ValueError("count must be a non-negative int")
    if not isinstance(seed, int) or isinstance(seed, bool):
        raise ValueError("seed must be an int")
    cfg = config or SimulatorConfig()
    rng = random.Random(seed)
    events: list[dict] = []
    clean_history: list[dict] = []
    clock = BASE_EVENT_TIME

    # Cumulative fault thresholds, in a fixed order for determinism.
    faults = [
        ("duplicate", cfg.duplicate_rate),
        ("null", cfg.null_rate),
        ("range", cfg.range_rate),
        ("unknown_ref", cfg.unknown_ref_rate),
        ("late", cfg.late_rate),
        ("out_of_order", cfg.out_of_order_rate),
        ("schema", cfg.schema_rate),
        ("future", cfg.future_rate),
    ]

    for index in range(count):
        clock += rng.randint(1, 5)
        event = _clean_event(rng, index, clock)
        fault = None
        if index >= cfg.clean_prefix and clean_history:
            roll = rng.random()
            cumulative = 0.0
            for name, rate in faults:
                cumulative += rate
                if roll < cumulative:
                    fault = name
                    break

        if fault == "duplicate":
            original = dict(rng.choice(clean_history[-50:]))
            original["offset"] = index  # redelivery: new offset, same event_id
            event = original
        elif fault == "null":
            event[rng.choice(["customer_id", "product_id", "amount_cents"])] = None
        elif fault == "range":
            if rng.random() < 0.5:
                event["quantity"] = rng.choice([0, -1, 100_000])
            else:
                event["amount_cents"] = rng.choice([0, -500, 999_999_999])
        elif fault == "unknown_ref":
            if rng.random() < 0.5:
                event["customer_id"] = "cust-999"
            else:
                event["product_id"] = "prod-999"
        elif fault == "late":
            event["event_time"] = clock - 3600
            event["ingest_time"] = clock
        elif fault == "out_of_order":
            event["event_time"] = clock - 45
            event["ingest_time"] = clock
        elif fault == "schema":
            if rng.random() < 0.5:
                event["currency"] = "XXX"
            else:
                event["amount_cents"] = str(event["amount_cents"])  # wrong type
        elif fault == "future":
            event["event_time"] = clock + 86_400
            event["ingest_time"] = clock
        else:
            clean_history.append(dict(event))

        events.append(event)
    return events
