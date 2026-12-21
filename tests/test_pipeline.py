import copy
import json
import tempfile
import unittest
from pathlib import Path

from streaming_etl.events import SimulatorConfig, generate_events
from streaming_etl.pipeline import PipelineConfig, StreamingPipeline
from tests.test_quality import good_event


class SimulatorTests(unittest.TestCase):
    def test_deterministic_same_seed(self):
        self.assertEqual(generate_events(200, seed=7), generate_events(200, seed=7))

    def test_different_seed_differs(self):
        self.assertNotEqual(generate_events(200, seed=7), generate_events(200, seed=8))

    def test_offsets_are_sequential(self):
        events = generate_events(100, seed=1)
        self.assertEqual([e["offset"] for e in events], list(range(100)))

    def test_zero_events(self):
        self.assertEqual(generate_events(0), [])

    def test_invalid_arguments(self):
        with self.assertRaises(ValueError):
            generate_events(-1)
        with self.assertRaises(ValueError):
            generate_events(10, seed="42")
        with self.assertRaises(ValueError):
            SimulatorConfig(duplicate_rate=1.5)
        with self.assertRaises(ValueError):
            SimulatorConfig(duplicate_rate=0.6, null_rate=0.6)

    def test_clean_stream_all_accepted(self):
        cfg = SimulatorConfig(duplicate_rate=0, null_rate=0, range_rate=0,
                              unknown_ref_rate=0, late_rate=0,
                              out_of_order_rate=0, schema_rate=0, future_rate=0)
        report = StreamingPipeline().process_batch(generate_events(300, 3, cfg))
        self.assertEqual(report["accepted"], 300)
        self.assertEqual(report["dlq_total"], 0)
        self.assertEqual(report["quality_pass_rate_pct"], 100.0)

    def test_faulty_stream_exercises_every_path(self):
        report = StreamingPipeline().process_batch(generate_events(5000, seed=42))
        self.assertGreater(report["duplicates_dropped"], 0)
        self.assertGreater(report["late_events"], 0)
        self.assertGreater(report["out_of_order_accepted"], 0)
        self.assertGreater(report["dlq_total"], 0)
        for reason in ("null_field", "unknown_customer", "late_event"):
            self.assertIn(reason, report["dlq_by_reason"])
        # Every seen event is accounted for exactly once.
        self.assertEqual(
            report["accepted"] + report["duplicates_dropped"] + report["dlq_total"],
            report["total_seen"],
        )


class IdempotencyTests(unittest.TestCase):
    def test_exact_duplicate_dropped(self):
        pipeline = StreamingPipeline()
        self.assertEqual(pipeline.process(good_event())["status"], "accepted")
        dup = good_event(offset=99)  # redelivery, new offset
        self.assertEqual(pipeline.process(dup)["status"], "duplicate")
        report = pipeline.report()
        self.assertEqual(report["sink_records"], 1)
        self.assertEqual(report["duplicates_dropped"], 1)
        self.assertEqual(report["total_revenue_cents"], 10_000)

    def test_conflicting_duplicate_goes_to_dlq(self):
        pipeline = StreamingPipeline()
        pipeline.process(good_event())
        conflict = good_event(offset=5, amount_cents=999_999)
        outcome = pipeline.process(conflict)
        self.assertEqual(outcome["status"], "dlq")
        self.assertEqual(outcome["reasons"], ["duplicate_conflict"])
        # Original record untouched.
        self.assertEqual(pipeline.report()["total_revenue_cents"], 10_000)

    def test_full_replay_is_idempotent(self):
        events = generate_events(2000, seed=42)
        pipeline = StreamingPipeline()
        before = pipeline.process_batch(events)
        after = pipeline.process_batch(copy.deepcopy(events))
        self.assertEqual(before["sink_records"], after["sink_records"])
        self.assertEqual(before["total_revenue_cents"], after["total_revenue_cents"])
        self.assertEqual(before["windows"], after["windows"])
        self.assertEqual(before["dlq_total"], after["dlq_total"])
        self.assertGreater(after["duplicates_dropped"], before["duplicates_dropped"])
        self.assertEqual(after["dlq_replay_suppressed"], before["dlq_total"])
        self.assertEqual(pipeline.check_invariants(), [])

    def test_dlq_replay_does_not_duplicate_entries(self):
        pipeline = StreamingPipeline()
        bad = good_event(customer_id="cust-999")
        pipeline.process(bad)
        outcome = pipeline.process(copy.deepcopy(bad))
        self.assertEqual(outcome["status"], "dlq_replay_suppressed")
        self.assertEqual(len(pipeline.dlq), 1)


class CheckpointRecoveryTests(unittest.TestCase):
    def test_crash_recovery_matches_uninterrupted_run(self):
        events = generate_events(3000, seed=42)
        baseline = StreamingPipeline().process_batch(events)

        crashed = StreamingPipeline()
        crashed.process_batch(events[:1200])
        checkpoint = crashed.snapshot()
        crashed.process_batch(events[1200:1800])  # work lost in the "crash"

        recovered = StreamingPipeline()
        recovered.restore(checkpoint)
        recovered.process_batch(events[1200:])
        report = recovered.report()
        self.assertEqual(report["sink_records"], baseline["sink_records"])
        self.assertEqual(report["total_revenue_cents"], baseline["total_revenue_cents"])
        self.assertEqual(report["windows"], baseline["windows"])
        self.assertEqual(report["dlq_by_reason"], baseline["dlq_by_reason"])
        self.assertEqual(report["accepted"], baseline["accepted"])
        self.assertEqual(recovered.check_invariants(), [])

    def test_replay_from_before_checkpoint_is_deduped(self):
        events = generate_events(1000, seed=5)
        pipeline = StreamingPipeline()
        pipeline.process_batch(events[:500])
        checkpoint = pipeline.snapshot()
        pipeline.process_batch(events[500:])
        expected = pipeline.report()

        recovered = StreamingPipeline()
        recovered.restore(checkpoint)
        recovered.process_batch(events)  # replay from offset 0, not checkpoint
        report = recovered.report()
        self.assertEqual(report["sink_records"], expected["sink_records"])
        self.assertEqual(report["total_revenue_cents"], expected["total_revenue_cents"])
        self.assertEqual(report["windows"], expected["windows"])
        self.assertEqual(report["dlq_total"], expected["dlq_total"])

    def test_checkpoint_file_round_trip(self):
        events = generate_events(500, seed=9)
        pipeline = StreamingPipeline()
        pipeline.process_batch(events[:250])
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "checkpoint.json"
            pipeline.save_checkpoint(path)
            self.assertTrue(path.exists())
            self.assertFalse(path.with_suffix(".json.tmp").exists())
            restored = StreamingPipeline.from_checkpoint(path)
        restored.process_batch(events[250:])
        expected = StreamingPipeline().process_batch(events)
        self.assertEqual(restored.report()["total_revenue_cents"],
                         expected["total_revenue_cents"])

    def test_corrupt_checkpoint_rejected_safely(self):
        pipeline = StreamingPipeline()
        with self.assertRaises(ValueError):
            pipeline.restore({"version": 999})
        with self.assertRaises(ValueError):
            pipeline.restore({"version": 1})  # missing keys
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "bad.json"
            path.write_text("{not json", encoding="utf-8")
            with self.assertRaises(ValueError):
                StreamingPipeline.from_checkpoint(path)
            with self.assertRaises(ValueError):
                StreamingPipeline.from_checkpoint(Path(tmp) / "missing.json")

    def test_snapshot_is_json_serialisable(self):
        pipeline = StreamingPipeline()
        pipeline.process_batch(generate_events(200, seed=2))
        json.dumps(pipeline.snapshot())  # must not raise


class WindowAndReportTests(unittest.TestCase):
    def test_tumbling_windows_aggregate(self):
        pipeline = StreamingPipeline(PipelineConfig(window_seconds=60))
        base = good_event()["event_time"] // 60 * 60
        pipeline.process(good_event(event_id="a", event_time=base + 5,
                                    ingest_time=base + 6, offset=0))
        pipeline.process(good_event(event_id="b", event_time=base + 50,
                                    ingest_time=base + 51, offset=1,
                                    customer_id="cust-002"))
        pipeline.process(good_event(event_id="c", event_time=base + 65,
                                    ingest_time=base + 66, offset=2))
        windows = pipeline.report()["windows"]
        self.assertEqual(len(windows), 2)
        self.assertEqual(windows[0]["event_count"], 2)
        self.assertEqual(windows[0]["revenue_cents"], 20_000)
        self.assertEqual(windows[0]["distinct_customers"], 2)
        self.assertEqual(windows[1]["event_count"], 1)
        self.assertEqual(pipeline.check_invariants(), [])

    def test_out_of_order_event_lands_in_its_event_time_window(self):
        pipeline = StreamingPipeline()
        pipeline.process_batch(generate_events(500, seed=42))
        self.assertGreater(pipeline.report()["out_of_order_accepted"], 0)
        self.assertEqual(pipeline.check_invariants(), [])

    def test_late_event_does_not_move_watermark_or_revenue(self):
        pipeline = StreamingPipeline()
        pipeline.process(good_event())
        watermark = pipeline.max_event_time_seen
        late = good_event(event_id="late-1", offset=1,
                          event_time=watermark - 3600,
                          ingest_time=watermark + 10)
        self.assertEqual(pipeline.process(late)["status"], "dlq")
        self.assertEqual(pipeline.max_event_time_seen, watermark)
        self.assertEqual(pipeline.report()["late_events"], 1)
        self.assertEqual(pipeline.report()["total_revenue_cents"], 10_000)

    def test_future_event_does_not_poison_watermark(self):
        pipeline = StreamingPipeline()
        pipeline.process(good_event())
        watermark = pipeline.max_event_time_seen
        future = good_event(event_id="future-1", offset=1,
                            event_time=watermark + 86_400,
                            ingest_time=watermark + 1)
        self.assertEqual(pipeline.process(future)["status"], "dlq")
        self.assertEqual(pipeline.max_event_time_seen, watermark)
        # A normal next event is still accepted (not suddenly "late").
        nxt = good_event(event_id="next-1", offset=2,
                         event_time=watermark + 5, ingest_time=watermark + 6)
        self.assertEqual(pipeline.process(nxt)["status"], "accepted")

    def test_report_shape_and_pass_rate(self):
        pipeline = StreamingPipeline()
        pipeline.process(good_event())
        pipeline.process(good_event(event_id="bad", offset=1, quantity=0))
        report = pipeline.report()
        self.assertEqual(report["total_seen"], 2)
        self.assertEqual(report["quality_pass_rate_pct"], 50.0)
        self.assertEqual(report["dlq_by_reason"], {"quantity_out_of_range": 1})
        self.assertEqual(report["committed_offset"], 1)

    def test_empty_pipeline_report(self):
        report = StreamingPipeline().report()
        self.assertEqual(report["total_seen"], 0)
        self.assertEqual(report["quality_pass_rate_pct"], 100.0)
        self.assertEqual(report["windows"], [])

    def test_auto_offset_assignment(self):
        pipeline = StreamingPipeline()
        event = good_event()
        del event["offset"]
        self.assertEqual(pipeline.process(event)["offset"], 0)
        event2 = good_event(event_id="evt-2")
        del event2["offset"]
        self.assertEqual(pipeline.process(event2)["offset"], 1)

    def test_invalid_offset_rejected(self):
        pipeline = StreamingPipeline()
        with self.assertRaises(ValueError):
            pipeline.process(good_event(), offset=-1)
        with self.assertRaises(ValueError):
            pipeline.process(good_event(), offset=True)

    def test_invalid_pipeline_config(self):
        with self.assertRaises(ValueError):
            PipelineConfig(window_seconds=0)


if __name__ == "__main__":
    unittest.main()
