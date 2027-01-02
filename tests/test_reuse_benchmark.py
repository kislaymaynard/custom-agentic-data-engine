import unittest

from experiments.reuse_benchmark import STRATEGIES, direct_reference, fixtures, interval, run_trial
from experiments.reuse_safety import negative_controls, randomized_trace


class ReuseBenchmarkTests(unittest.TestCase):
    def test_fixtures_are_deterministic_and_cover_changes(self):
        first = fixtures(101, "append-correct", 14, 8)
        self.assertEqual(first, fixtures(101, "append-correct", 14, 8))
        self.assertEqual(len(first[0].rows), 8)
        self.assertEqual(len(first[8].rows), 16)
        self.assertNotEqual(first[8].rows[0], first[9].rows[0])
        self.assertEqual(first[8].rows[1], first[9].rows[1])

    def test_full_reference_uses_raw_changes(self):
        cuts = fixtures(303, "local-skill", 3, 8)
        self.assertEqual(cuts[0].multipliers[0], 1)
        self.assertEqual(cuts[1].multipliers[0], 2)
        self.assertNotEqual(direct_reference(cuts[0]), direct_reference(cuts[1]))

    def test_all_strategies_finish_equal_work(self):
        results = [run_trial(101, "retained-roots", strategy, cuts=4, segment_rows=8)[0] for strategy in STRATEGIES]
        self.assertEqual(len({result["output_sequence_digest"] for result in results}), 1)
        self.assertEqual(len({result["source_sequence_digest"] for result in results}), 1)
        self.assertEqual(len({result["reader_checks"] for result in results}), 1)
        for result in results:
            self.assertEqual(result["cuts_completed"], 4)
            self.assertTrue(result["verified"])
            self.assertLessEqual(result["stats"]["peak_live_artifacts"], 512)

    def test_student_interval_and_nonstandard_sample_count(self):
        self.assertEqual(interval([1, 1, 1, 1, 1]), {"n": 5, "mean": 1, "low": 1, "high": 1})
        self.assertEqual(interval([2])["low"], None)

    def test_bounded_randomized_retention_audit(self):
        self.assertTrue(randomized_trace(101, 50)["passed"])

    def test_deliberately_broken_controls_are_detected(self):
        controls = negative_controls()
        self.assertTrue(controls["stale_root_value_differs_from_required_result"])
        self.assertTrue(controls["deliberate_pinned_artifact_deletion_detected"])


if __name__ == "__main__":
    unittest.main()
