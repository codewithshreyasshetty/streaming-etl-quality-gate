"""Schema validation + data-quality rules (the quality gate).

Every check returns stable machine-readable reason codes instead of raising,
so a poison event can never crash the stream: it goes to the dead-letter
queue with its reasons attached. Reason codes may carry a ``:field`` suffix;
the part before the colon is the grouping key for metrics.
"""
from __future__ import annotations

from dataclasses import dataclass, field

from .events import KNOWN_CUSTOMERS, KNOWN_PRODUCTS, SUPPORTED_CURRENCIES, SUPPORTED_EVENT_TYPES

REQUIRED_FIELDS = (
    "event_id", "event_type", "customer_id", "product_id",
    "quantity", "amount_cents", "currency", "event_time", "ingest_time",
)
STRING_FIELDS = ("event_id", "event_type", "customer_id", "product_id", "currency")
INT_FIELDS = ("quantity", "amount_cents", "event_time", "ingest_time")
MAX_STRING_LEN = 128


@dataclass(frozen=True)
class QualityConfig:
    known_customers: frozenset = field(default_factory=lambda: KNOWN_CUSTOMERS)
    known_products: frozenset = field(default_factory=lambda: KNOWN_PRODUCTS)
    supported_currencies: frozenset = field(default_factory=lambda: SUPPORTED_CURRENCIES)
    supported_event_types: frozenset = field(default_factory=lambda: SUPPORTED_EVENT_TYPES)
    min_quantity: int = 1
    max_quantity: int = 1_000
    min_amount_cents: int = 1
    max_amount_cents: int = 10_000_000  # 100,000.00 in major units
    allowed_lateness_seconds: int = 120
    max_future_skew_seconds: int = 300

    def __post_init__(self) -> None:
        if self.min_quantity > self.max_quantity:
            raise ValueError("min_quantity must be <= max_quantity")
        if self.min_amount_cents > self.max_amount_cents:
            raise ValueError("min_amount_cents must be <= max_amount_cents")
        if self.allowed_lateness_seconds < 0:
            raise ValueError("allowed_lateness_seconds must be >= 0")
        if self.max_future_skew_seconds < 0:
            raise ValueError("max_future_skew_seconds must be >= 0")
        if not self.known_customers or not self.known_products:
            raise ValueError("reference data must not be empty")


def _is_int(value: object) -> bool:
    # bool is a subclass of int; True is not a valid quantity.
    return isinstance(value, int) and not isinstance(value, bool)


def validate_schema(event: object, config: QualityConfig) -> list[str]:
    """Structural checks: shape, presence, nulls, types, allowlists."""
    if not isinstance(event, dict):
        return ["not_an_object"]
    reasons: list[str] = []
    for name in REQUIRED_FIELDS:
        if name not in event:
            reasons.append(f"missing_field:{name}")
        elif event[name] is None:
            reasons.append(f"null_field:{name}")
    for name in STRING_FIELDS:
        value = event.get(name)
        if value is None:
            continue
        if not isinstance(value, str):
            reasons.append(f"invalid_type:{name}")
        elif not value.strip():
            reasons.append(f"empty_string:{name}")
        elif len(value) > MAX_STRING_LEN:
            reasons.append(f"string_too_long:{name}")
    for name in INT_FIELDS:
        value = event.get(name)
        if value is None:
            continue
        if not _is_int(value):
            reasons.append(f"invalid_type:{name}")
    currency = event.get("currency")
    if isinstance(currency, str) and currency not in config.supported_currencies:
        reasons.append("invalid_currency")
    event_type = event.get("event_type")
    if isinstance(event_type, str) and event_type not in config.supported_event_types:
        reasons.append("unsupported_event_type")
    for name in ("event_time", "ingest_time"):
        value = event.get(name)
        if _is_int(value) and value <= 0:
            reasons.append(f"invalid_timestamp:{name}")
    return reasons


def validate_quality(
    event: dict,
    config: QualityConfig,
    max_event_time_seen: int | None,
) -> tuple[list[str], list[str]]:
    """Semantic data-quality rules. Assumes schema validation passed.

    Returns ``(reasons, flags)``. Reasons send the event to the DLQ; flags
    (e.g. ``out_of_order``) are accepted-but-noteworthy observations.
    ``max_event_time_seen`` is the watermark source: the largest event_time
    accepted so far. Events older than watermark - allowed lateness are
    late; events merely behind the watermark are out-of-order but accepted.
    """
    reasons: list[str] = []
    flags: list[str] = []

    if not config.min_quantity <= event["quantity"] <= config.max_quantity:
        reasons.append("quantity_out_of_range")
    if not config.min_amount_cents <= event["amount_cents"] <= config.max_amount_cents:
        reasons.append("amount_out_of_range")
    # Referential integrity against dimension/reference data.
    if event["customer_id"] not in config.known_customers:
        reasons.append("unknown_customer")
    if event["product_id"] not in config.known_products:
        reasons.append("unknown_product")
    # Clock sanity: event cannot be from far in the future.
    if event["event_time"] > event["ingest_time"] + config.max_future_skew_seconds:
        reasons.append("future_event")
    # Event-time / watermark rules.
    if max_event_time_seen is not None:
        if event["event_time"] < max_event_time_seen - config.allowed_lateness_seconds:
            reasons.append("late_event")
        elif event["event_time"] < max_event_time_seen:
            flags.append("out_of_order")
    return reasons, flags


def primary_reason(reason: str) -> str:
    """Grouping key for a reason code (strip the ``:field`` suffix)."""
    return reason.split(":", 1)[0]
