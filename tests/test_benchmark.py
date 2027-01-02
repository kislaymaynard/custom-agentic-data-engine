import unittest
from pathlib import Path
import tempfile

from experiments.benchmark import generate, paired_interval, percentile, verify_table


class BenchmarkTests(unittest.TestCase):
    def specification(self, workload):
        return {"seed": 101, "records": 256, "duration_s": 1.0, "workload": workload}

    def test_seed_preserves_logical_work_across_different_wall_origins(self):
        first, first_offsets = generate(self.specification("bursty"), 1_000_000_000)
        second, second_offsets = generate(self.specification("bursty"), 9_000_000_000)
        self.assertEqual(first_offsets, second_offsets)
        self.assertEqual([(event.seq, event.key, event.value, event.payload) for event in first], [(event.seq, event.key, event.value, event.payload) for event in second])
        self.assertTrue(all(second_event.scheduled_ns - first_event.scheduled_ns == 8_000_000_000 for first_event, second_event in zip(first, second)))

    def test_bursts_keep_arrival_order_and_do_not_rewrite_sequences(self):
        events, offsets = generate(self.specification("bursty"), 0)
        self.assertEqual(offsets, sorted(offsets))
        self.assertEqual([event.seq for event in events], list(range(256)))
        self.assertTrue(any(right - left > 10_000_000 for left, right in zip(offsets, offsets[1:])))

    def test_tail_latency_uses_nearest_rank(self):
        self.assertEqual(percentile(list(range(1, 101)), 0.99), 99)
        with self.assertRaises(ValueError):
            percentile([], 0.99)

    def test_paired_interval_uses_trial_pairs_not_records(self):
        result = paired_interval([-5.0, -4.0, -3.0, -2.0, -1.0])
        self.assertEqual(result["paired_trials"], 5)
        self.assertEqual(result["mean_difference"], -3.0)
        self.assertLess(result["ci95_low"], -3.0)
        self.assertGreater(result["ci95_high"], -3.0)

    def test_independent_oracle_checks_scheduled_time_too(self):
        from custom_engine.engine import DurableEngine, Event

        with tempfile.TemporaryDirectory() as temporary:
            engine = DurableEngine(Path(temporary))
            event = Event(0, 3, -2, 100, "payload")
            engine.append([event])
            engine.process(1)
            engine.publish()
            self.assertEqual(verify_table(engine.table_path, [event])["rows"], 1)
            with self.assertRaises(AssertionError):
                verify_table(engine.table_path, [Event(0, 3, -2, 101, "payload")])
            engine.close()


if __name__ == "__main__":
    unittest.main()
