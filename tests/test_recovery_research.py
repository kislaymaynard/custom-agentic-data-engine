import unittest

from experiments import handoff_study as handoff
from experiments import recovery_retention as retention


class RecoveryResearchTests(unittest.TestCase):
    def test_copy_threshold_and_tie_break(self):
        self.assertEqual(retention.optimize((), 800, 2), ())
        self.assertEqual(retention.optimize((0, 2), 1600, 10), ((0, 1), (2, 3)))
        self.assertEqual(retention.optimize((0, 2), 1600, 11), ((0, 3),))
        self.assertEqual(retention.score(((0, 25),), 1600, 2), (252 * 1600, 400, 1))

    def test_retired_plan_and_append_boundary(self):
        ms = retention.NS
        group = [dict(scheduled_ns=i * 25 * ms, append_ns=1400 * ms, published_ns=1600 * ms)
                 for i in range(25)]
        outcome = retention.evaluate(group, 1000, "mixed", 1600, 2)
        self.assertEqual(outcome["pending"], 1)
        self.assertEqual(outcome["unpublished_at_expiry"], 0)
        self.assertEqual(outcome["rules"]["planner"]["requested_mb"], 80)
        self.assertEqual(outcome["rules"]["active_only"]["gaps"], 5)
        self.assertEqual(retention.evaluate(group, 1000, "all", 1600, 2)["rules"]["gap"]["requested_mb"], 0)
        self.assertEqual(retention.evaluate(group, 1000, "none", 1600, 2)["rules"]["gap"]["requested_mb"], 400)

    def test_decision_time_controls_feasibility(self):
        a, b = 0b011, 0b101
        self.assertEqual(handoff.minimum_before(a, b, 1), 1)
        self.assertEqual(handoff.witness(3, (a, b), 1, 1), 0b001)
        self.assertIsNone(handoff.witness(3, (a, b), 2, 0))
        self.assertIsNone(handoff.witness(3, (a, b, a | b), 1, 1))

    def test_nonmonotone_set_overlap(self):
        self.assertEqual(handoff.minimum_before(0b0011, 0b1100, 1), 2)
        self.assertEqual(handoff.minimum_before(0b0011, 0b0111, 1), 2)
        self.assertEqual(handoff.minimum_before(0, 0, 0), 0)
        self.assertEqual(handoff.bounded(3)["cases"], 1024)
