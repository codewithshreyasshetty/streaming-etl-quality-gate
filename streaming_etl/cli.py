"""CLI: demo / benchmark / replay-proof. Stdlib only, no network."""
from __future__ import annotations

import argparse
import json
import sys
import time

from .events import generate_events
from .pipeline import StreamingPipeline


def _print_report(title: str, report: dict) -> None:
    print(f"== {title} ==")
    for key in (
        "total_seen", "accepted", "duplicates_dropped", "dlq_total",
        "dlq_replay_suppressed", "late_events", "out_of_order_accepted",
        "quality_pass_rate_pct", "sink_records", "total_revenue_cents",
        "distinct_customers", "committed_offset",
    ):
        print(f"{key}: {report[key]}")
    print(f"dlq_by_reason: {json.dumps(report['dlq_by_reason'], sort_keys=True)}")
    print(f"windows: {len(report['windows'])} tumbling windows")


def run_demo(events_count: int, seed: int) -> dict:
    events = generate_events(events_count, seed=seed)
    pipeline = StreamingPipeline()
    start = time.perf_counter()
    report = pipeline.process_batch(events)
    elapsed = time.perf_counter() - start
    _print_report(f"demo seed={seed} events={events_count}", report)
    print(f"elapsed_seconds: {elapsed:.4f}")
    print(f"throughput_events_per_sec: {events_count / elapsed:,.0f}" if elapsed else "n/a")
    problems = pipeline.check_invariants()
    print(f"invariants: {'OK' if not problems else problems}")
    return report


def run_benchmark(events_count: int, seed: int) -> dict:
    gen_start = time.perf_counter()
    events = generate_events(events_count, seed=seed)
    gen_elapsed = time.perf_counter() - gen_start
    pipeline = StreamingPipeline()
    start = time.perf_counter()
    report = pipeline.process_batch(events)
    elapsed = time.perf_counter() - start
    _print_report(f"benchmark seed={seed} events={events_count}", report)
    print(f"generation_seconds: {gen_elapsed:.4f} (excluded from throughput)")
    print(f"processing_seconds: {elapsed:.4f}")
    print(f"throughput_events_per_sec: {events_count / elapsed:,.0f}" if elapsed else "n/a")
    return report


def run_replay_proof(events_count: int, seed: int) -> bool:
    """Prove exactly-once under (a) full replay and (b) crash + restore."""
    events = generate_events(events_count, seed=seed)

    baseline = StreamingPipeline()
    baseline_report = baseline.process_batch(events)

    # (a) Full replay of the whole stream into the same pipeline.
    replayed = StreamingPipeline()
    replayed.process_batch(events)
    before = replayed.report()
    replayed.process_batch(events)  # redeliver everything
    after = replayed.report()
    replay_ok = (
        before["sink_records"] == after["sink_records"]
        and before["total_revenue_cents"] == after["total_revenue_cents"]
        and before["windows"] == after["windows"]
        and before["dlq_total"] == after["dlq_total"]
    )
    print("== replay proof: full-stream redelivery ==")
    print(f"sink_records before/after replay: {before['sink_records']} / {after['sink_records']}")
    print(f"revenue_cents before/after replay: "
          f"{before['total_revenue_cents']} / {after['total_revenue_cents']}")
    print(f"duplicates_dropped after replay: {after['duplicates_dropped']}")
    print(f"dlq_replay_suppressed: {after['dlq_replay_suppressed']}")
    print(f"REPLAY IDEMPOTENT: {'YES' if replay_ok else 'NO'}")

    # (b) Crash after 60%, restore checkpoint taken at 40%, replay the rest.
    checkpoint_at = int(events_count * 0.4)
    crash_at = int(events_count * 0.6)
    crashed = StreamingPipeline()
    crashed.process_batch(events[:checkpoint_at])
    checkpoint = crashed.snapshot()
    crashed.process_batch(events[checkpoint_at:crash_at])  # then "crash"
    recovered = StreamingPipeline()
    recovered.restore(checkpoint)
    recovered.process_batch(events[checkpoint_at:])
    recovered_report = recovered.report()
    crash_ok = (
        recovered_report["sink_records"] == baseline_report["sink_records"]
        and recovered_report["total_revenue_cents"] == baseline_report["total_revenue_cents"]
        and recovered_report["windows"] == baseline_report["windows"]
        and recovered_report["dlq_by_reason"] == baseline_report["dlq_by_reason"]
        and not recovered.check_invariants()
    )
    print("== crash-recovery proof ==")
    print(f"checkpoint_offset: {checkpoint['committed_offset']}  crash_after_events: {crash_at}")
    print(f"sink_records baseline/recovered: "
          f"{baseline_report['sink_records']} / {recovered_report['sink_records']}")
    print(f"revenue_cents baseline/recovered: "
          f"{baseline_report['total_revenue_cents']} / {recovered_report['total_revenue_cents']}")
    print(f"CRASH RECOVERY EXACTLY-ONCE: {'YES' if crash_ok else 'NO'}")
    return replay_ok and crash_ok


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="streaming_etl",
        description="Real-time streaming ETL with data-quality gate and "
                    "exactly-once idempotent sink (stdlib only).")
    parser.add_argument("command", choices=["demo", "benchmark", "replay"],
                        nargs="?", default="demo")
    parser.add_argument("--events", type=int, default=5_000)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args(argv)
    if args.events < 0 or args.events > 5_000_000:
        parser.error("--events must be between 0 and 5000000")
    try:
        if args.command == "demo":
            run_demo(args.events, args.seed)
        elif args.command == "benchmark":
            run_benchmark(args.events, args.seed)
        else:
            return 0 if run_replay_proof(args.events, args.seed) else 1
    except ValueError as exc:  # safe error, no traceback for bad input
        print(f"error: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
