# Streaming ETL Quality Gate — exactly-once, with a dead-letter queue

Daily project · 2026-12-21 · Data Engineering domain

A real-time streaming ETL pipeline in **pure Python stdlib** (zero
dependencies, no network, no secrets): a seeded event-stream simulator feeds
order events through a **schema + data-quality gate**; good events land in an
**idempotent sink** with **tumbling event-time window aggregations**, bad
events go to a **dead-letter queue (DLQ)** with machine-readable reasons, and
**checkpointing + replay** gives exactly-once semantics that are *proven* by
tests and a CLI proof, not just claimed.

**Live demo:** open `index.html` (standalone, no build step) — animated
stream → quality gate → sink/DLQ, DLQ panel, window chart, and a
**Replay stream** button that redelivers every event and shows sink records
and revenue not moving.

## Measured results (real runs, 2026-12-21, seed 42)

```
$ python -m unittest discover -s tests
Ran 48 tests in 0.263s — OK

$ python -m streaming_etl demo --events 5000 --seed 42
total_seen: 5000            accepted: 4322        duplicates_dropped: 186
dlq_total: 492              late_events: 112      out_of_order_accepted: 160
quality_pass_rate_pct: 90.16
sink_records: 4322          distinct_customers: 50   windows: 253
dlq_by_reason: {"amount_out_of_range": 54, "future_event": 19,
  "invalid_currency": 23, "invalid_type": 24, "late_event": 112,
  "null_field": 108, "quantity_out_of_range": 43,
  "unknown_customer": 54, "unknown_product": 55}
invariants: OK

$ python -m streaming_etl benchmark --events 100000 --seed 42
total_seen: 100000          accepted: 86410       duplicates_dropped: 4057
dlq_total: 9533             late_events: 2068     out_of_order_accepted: 3071
quality_pass_rate_pct: 90.47
processing_seconds: 1.0129  throughput_events_per_sec: 98,727   (machine-dependent)

$ python -m streaming_etl replay --events 5000 --seed 42
sink_records before/after replay: 4322 / 4322
revenue_cents before/after replay: 328005906 / 328005906
duplicates_dropped after replay: 4694    dlq_replay_suppressed: 492
REPLAY IDEMPOTENT: YES
checkpoint_offset: 1999  crash_after_events: 3000
sink_records baseline/recovered: 4322 / 4322
CRASH RECOVERY EXACTLY-ONCE: YES
```

The simulator injects ~10% faulty events on purpose (duplicates, nulls,
out-of-range values, unknown references, late/out-of-order, schema
violations, future-dated), so a ~90% quality pass rate is the *expected*
outcome, not a failure.

## Architecture

```
simulator (seeded, deterministic)          streaming_etl/events.py
   │  order events + offsets, ~10% faulty
   ▼
idempotency check ── event_id already in sink?
   │                    ├─ same payload fingerprint → duplicate, dropped
   │                    └─ different payload → DLQ: duplicate_conflict
   ▼
schema gate ──────── shape, missing/null fields, types (bool ≠ int),
   │                 empty/oversized strings, currency & type allowlists,
   │                 timestamp sanity            streaming_etl/quality.py
   ▼
data-quality gate ── quantity/amount ranges, referential checks
   │                 (customer/product must exist), future-event skew,
   │                 watermark lateness: late → DLQ, out-of-order → accepted+flagged
   ├──────────────► DLQ: offset, event_id, stage, reasons, bounded payload copy
   ▼
idempotent sink ──── keyed by event_id + SHA-256 payload fingerprint
window aggregator ── 60s tumbling event-time windows: count, revenue,
                     quantity, distinct customers
checkpoint ───────── sink + DLQ + windows + watermark + metrics + offset,
                     one atomic snapshot (tmp file + os.replace)
```

### Exactly-once, precisely

Delivery is at-least-once (events can be redelivered); the *effect* is
exactly-once because every sink/DLQ write is idempotent:

1. **Sink dedupe** — keyed by `event_id`. Exact redelivery is dropped and
   counted (`duplicates_dropped`); the same id with a different payload is
   not silently overwritten, it is dead-lettered as `duplicate_conflict`.
2. **DLQ dedupe** — entries keyed by `(offset, event_id)`, so replaying a
   bad event does not duplicate its DLQ entry (`dlq_replay_suppressed`).
3. **Atomic checkpoint** — sink, DLQ, windows, watermark, metrics and the
   committed offset snapshot/restore as one unit. Crash recovery restores
   the last checkpoint and replays from its offset: work after the
   checkpoint is rolled back and reprocessed, work at/before it is deduped.
   Either path converges to the uninterrupted run's state (tested).
4. **Poison events cannot crash or corrupt the stream** — validation never
   raises on bad input, DLQ payloads are bounded/sanitised, and a
   future-dated event cannot poison the watermark (watermark only advances
   on accepted events), so one bad clock doesn't make everything "late".

### Data-quality rules

| Stage | Rules | Example reason codes |
|---|---|---|
| Schema | required fields, nulls, types, string bounds, allowlists, timestamps | `missing_field:customer_id`, `null_field:amount_cents`, `invalid_type:quantity`, `invalid_currency` |
| Quality | ranges, referential integrity, future skew, watermark lateness | `quantity_out_of_range`, `unknown_customer`, `future_event`, `late_event` |
| Sink | id reuse with different payload | `duplicate_conflict` |

Watermark = max accepted `event_time`. An event older than
`watermark − 120s` (allowed lateness) is `late_event` → DLQ; an event behind
the watermark but inside the allowance is accepted into its correct
event-time window and counted as out-of-order.

### Quality metrics report

`report()` returns: total seen, accepted, duplicates dropped, DLQ total and
breakdown by primary reason, late events, out-of-order accepted, quality
pass rate (share of seen events passing the gate, exact duplicates of
accepted events included), sink records, total revenue/quantity, distinct
customers, committed offset, watermark, per-window aggregates, and revenue
by product. `check_invariants()` cross-verifies sink vs windows vs DLQ.

## How to run

```bash
python -m streaming_etl demo        # 5,000 seeded events + quality report
python -m streaming_etl benchmark --events 100000 --seed 42
python -m streaming_etl replay      # idempotency + crash-recovery proof
python -m unittest discover -s tests
# demo UI: open index.html in a browser (no server needed)
```

Python 3.10+. No dependencies, no `.env` needed (`.env.example` documents
placeholders for a hypothetical future broker wiring; nothing is read).

## Project layout

```
streaming_etl/
  events.py    seeded simulator + reference (dimension) data + fault injection
  quality.py   schema validation + data-quality rules, stable reason codes
  pipeline.py  idempotent sink, DLQ, windows, checkpoint/restore, report
  cli.py       demo / benchmark / replay-proof commands
tests/         48 unittest tests (quality rules, idempotency, crash recovery,
               checkpoint files, windows, simulator determinism)
index.html     standalone animated demo mirroring the Python logic in JS
```

## Limitations (honest scope)

- **Single-process, in-memory.** The sink/DLQ/windows live in dicts; the
  checkpoint is a JSON snapshot. A production version would use Kafka +
  Flink/Spark Structured Streaming (or Kafka Streams exactly-once
  transactions) with a transactional/idempotent sink (e.g. upsert by
  `event_id` in Postgres/Delta/Iceberg) — the semantics modelled here map
  1:1, the scale-out machinery does not exist here.
- **Dedupe state grows forever** (every `event_id` retained). Real systems
  bound it with retention windows / TTL aligned to max redelivery delay.
- **Reference data is static** (50 customers, 20 products in code); real
  referential checks join against a dimension store / stream-table join.
- **One event type, fixed schema.** No schema registry / evolution
  (Avro/Protobuf + compatibility checks would be the next step).
- Throughput (~99k events/s measured) is single-threaded CPython on this
  machine; treat it as a sanity number, not a benchmark claim.

## Interview talking points

- **At-least-once delivery + idempotent sink = exactly-once effect.** The
  dedupe key (`event_id`) and payload fingerprint separate "same event
  redelivered" from "id reused with different data" — the second is a data
  bug and belongs in the DLQ, not silently dropped or overwritten.
- **Offsets and state must commit atomically.** Checkpointing sink + DLQ +
  windows + watermark + offset as one snapshot is the same idea as Kafka
  consumer offset commits tied to transactional writes; committing offset
  before state loses data, after state without dedupe double-counts.
- **Watermarks trade completeness vs latency.** Allowed lateness (120s here)
  decides how long to wait for stragglers before calling an event late;
  late data needs a policy (DLQ here; side-output / retraction in Flink).
- **DLQ with reason codes, not just "bad events".** Grouping by primary
  reason turns the DLQ into a data-quality dashboard: a spike in
  `unknown_customer` means the dimension feed broke, `null_field` means an
  upstream producer changed shape.
- **Poison-pill defences:** validation that never raises, bounded DLQ
  payloads, watermark only advancing on accepted events.
- **Deterministic simulation** (seeded faults) makes replay/crash behaviour
  reproducible in tests — the same seed must produce identical state after
  recovery, which is exactly what the tests assert.

## License

MIT — see `LICENSE`.
