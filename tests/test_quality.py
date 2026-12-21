import copy
import unittest

from streaming_etl.events import BASE_EVENT_TIME
from streaming_etl.pipeline import StreamingPipeline
from streaming_etl.quality import QualityConfig, validate_quality, validate_schema

CFG = QualityConfig()


def good_event(**overrides):
    event = {
        "event_id": "evt-test-1",
        "event_type": "order_placed",
        "customer_id": "cust-001",
        "product_id": "prod-001",
        "quantity": 2,
        "amount_cents": 10_000,
        "currency": "INR",
        "event_time": BASE_EVENT_TIME + 1000,
        "ingest_time": BASE_EVENT_TIME + 1001,
        "offset": 0,
    }
    event.update(overrides)
    return event


class SchemaTests(unittest.TestCase):
    def test_good_event_passes_schema_and_quality(self):
        self.assertEqual(validate_schema(good_event(), CFG), [])
        reasons, flags = validate_quality(good_event(), CFG, None)
        self.assertEqual((reasons, flags), ([], []))

    def test_non_dict_event(self):
        self.assertEqual(validate_schema("nope", CFG), ["not_an_object"])
        self.assertEqual(validate_schema(None, CFG), ["not_an_object"])
        self.assertEqual(validate_schema([1, 2], CFG), ["not_an_object"])

    def test_missing_field(self):
        event = good_event()
        del event["customer_id"]
        self.assertIn("missing_field:customer_id", validate_schema(event, CFG))

    def test_null_field(self):
        self.assertIn("null_field:amount_cents",
                      validate_schema(good_event(amount_cents=None), CFG))

    def test_wrong_types_including_bool(self):
        self.assertIn("invalid_type:quantity",
                      validate_schema(good_event(quantity="2"), CFG))
        # bool is an int subclass but must not count as a quantity
        self.assertIn("invalid_type:quantity",
                      validate_schema(good_event(quantity=True), CFG))
        self.assertIn("invalid_type:customer_id",
                      validate_schema(good_event(customer_id=7), CFG))

    def test_empty_and_oversized_strings(self):
        self.assertIn("empty_string:event_id",
                      validate_schema(good_event(event_id="  "), CFG))
        self.assertIn("string_too_long:event_id",
                      validate_schema(good_event(event_id="x" * 500), CFG))

    def test_invalid_currency_and_event_type(self):
        self.assertIn("invalid_currency",
                      validate_schema(good_event(currency="XXX"), CFG))
        self.assertIn("unsupported_event_type",
                      validate_schema(good_event(event_type="refund"), CFG))

    def test_invalid_timestamp(self):
        self.assertIn("invalid_timestamp:event_time",
                      validate_schema(good_event(event_time=0), CFG))
        self.assertIn("invalid_timestamp:ingest_time",
                      validate_schema(good_event(ingest_time=-5), CFG))

    def test_multiple_schema_reasons_collected(self):
        reasons = validate_schema(good_event(currency="XXX", quantity="x"), CFG)
        self.assertGreaterEqual(len(reasons), 2)


class QualityRuleTests(unittest.TestCase):
    def reasons(self, event, watermark=None):
        return validate_quality(event, CFG, watermark)[0]

    def test_quantity_range_boundaries(self):
        self.assertEqual(self.reasons(good_event(quantity=1)), [])
        self.assertEqual(self.reasons(good_event(quantity=1000)), [])
        self.assertIn("quantity_out_of_range", self.reasons(good_event(quantity=0)))
        self.assertIn("quantity_out_of_range", self.reasons(good_event(quantity=1001)))
        self.assertIn("quantity_out_of_range", self.reasons(good_event(quantity=-3)))

    def test_amount_range_boundaries(self):
        self.assertEqual(self.reasons(good_event(amount_cents=1)), [])
        self.assertEqual(self.reasons(good_event(amount_cents=10_000_000)), [])
        self.assertIn("amount_out_of_range", self.reasons(good_event(amount_cents=0)))
        self.assertIn("amount_out_of_range",
                      self.reasons(good_event(amount_cents=10_000_001)))

    def test_referential_checks(self):
        self.assertIn("unknown_customer",
                      self.reasons(good_event(customer_id="cust-999")))
        self.assertIn("unknown_product",
                      self.reasons(good_event(product_id="prod-999")))

    def test_future_event_beyond_skew(self):
        event = good_event(event_time=BASE_EVENT_TIME + 100_000)
        self.assertIn("future_event", self.reasons(event))

    def test_future_within_skew_allowed(self):
        event = good_event(event_time=BASE_EVENT_TIME + 1200,
                           ingest_time=BASE_EVENT_TIME + 1000)
        self.assertNotIn("future_event", self.reasons(event))

    def test_late_event_beyond_allowed_lateness(self):
        watermark = BASE_EVENT_TIME + 10_000
        event = good_event(event_time=watermark - 121,
                           ingest_time=watermark)
        self.assertIn("late_event", self.reasons(event, watermark))

    def test_out_of_order_within_lateness_flagged_not_rejected(self):
        watermark = BASE_EVENT_TIME + 10_000
        event = good_event(event_time=watermark - 120,  # exactly at boundary
                           ingest_time=watermark)
        reasons, flags = validate_quality(event, CFG, watermark)
        self.assertEqual(reasons, [])
        self.assertEqual(flags, ["out_of_order"])

    def test_on_time_event_has_no_flag(self):
        watermark = BASE_EVENT_TIME + 10_000
        event = good_event(event_time=watermark, ingest_time=watermark)
        self.assertEqual(validate_quality(event, CFG, watermark), ([], []))

    def test_no_watermark_yet_means_nothing_is_late(self):
        event = good_event(event_time=BASE_EVENT_TIME + 1,
                           ingest_time=BASE_EVENT_TIME + 2)
        self.assertNotIn("late_event", self.reasons(event, None))

    def test_config_validation(self):
        with self.assertRaises(ValueError):
            QualityConfig(min_quantity=5, max_quantity=1)
        with self.assertRaises(ValueError):
            QualityConfig(allowed_lateness_seconds=-1)
        with self.assertRaises(ValueError):
            QualityConfig(known_customers=frozenset())


class DlqBehaviourTests(unittest.TestCase):
    def test_bad_event_goes_to_dlq_with_reasons_and_stage(self):
        pipeline = StreamingPipeline()
        outcome = pipeline.process(good_event(customer_id=None))
        self.assertEqual(outcome["status"], "dlq")
        self.assertEqual(len(pipeline.dlq), 1)
        entry = pipeline.dlq[0]
        self.assertEqual(entry["stage"], "schema")
        self.assertEqual(entry["primary_reason"], "null_field")
        self.assertIn("null_field:customer_id", entry["reasons"])

    def test_quality_failure_stage_and_reason(self):
        pipeline = StreamingPipeline()
        pipeline.process(good_event(customer_id="cust-999"))
        self.assertEqual(pipeline.dlq[0]["stage"], "quality")
        self.assertEqual(pipeline.dlq[0]["primary_reason"], "unknown_customer")

    def test_poison_events_never_crash_pipeline(self):
        pipeline = StreamingPipeline()
        for i, poison in enumerate([None, "x", 42, [], {"event_id": 1},
                                    good_event(quantity={"nested": True})]):
            outcome = pipeline.process(copy.deepcopy(poison), offset=100 + i)
            self.assertEqual(outcome["status"], "dlq")
        self.assertEqual(pipeline.report()["dlq_total"], 6)
        self.assertEqual(pipeline.check_invariants(), [])

    def test_dlq_event_payload_is_bounded(self):
        pipeline = StreamingPipeline()
        pipeline.process(good_event(customer_id="y" * 5000, extra=list(range(100))))
        stored = pipeline.dlq[0]["event"]
        self.assertLessEqual(len(stored["customer_id"]), 256)
        self.assertEqual(stored["extra"], "<list>")


if __name__ == "__main__":
    unittest.main()
