"""Integrity controls for Sprint 3, including offline replay of each measured allocation."""

import io
import unittest
from copy import deepcopy
from pathlib import Path

from agentic_engine.placement import BUDGET_NS, MIB, PLANS, admit, schedule, select
from agentic_engine.placement_feedback import assign, residual
from agentic_engine.placement_worker import scan
from experiments import placement_audit, queue_audit, reversal_audit
from experiments.placement_advisor import MODEL, parse
from experiments.placement_audit import read, validate_worker
from experiments.placement_study import check, publish


FIRST = Path("artifacts/empirical/sprint-3-guests-01")
SECOND = Path("artifacts/empirical/sprint-3-reversal-01")
THIRD = Path("artifacts/empirical/sprint-3-queue-01")


class PlacementTests(unittest.TestCase):
    def setUp(self):
        data = read(FIRST / "cases/slow-b/calibration.json")
        self.probes, self.frozen = data["probes"], data["frozen"]

    def test_worker_enforces_cap_and_truncation(self):
        for bad in (0, 256, MIB * 2):
            with self.assertRaisesRegex(ValueError, "budget"):
                scan(io.BytesIO(), io.BytesIO(), bad, [(0, 1)])
        with self.assertRaisesRegex(ValueError, "short"):
            scan(io.BytesIO(b"x" * (MIB - 1)), io.BytesIO(), 65536, [(0, 1)])
        out = io.BytesIO()
        self.assertEqual(scan(io.BytesIO(bytes(MIB)), out, 65536, [(0, 48)]), 65536)
        self.assertTrue(out.getvalue().startswith(b"+" * 16))

    def test_plan_substitution_and_changed_observation(self):
        for plan in PLANS:
            tasks = [admit("slow-b", self.probes, self.frozen, plan, i) for i in range(2)]
            self.assertEqual(sorted(k for queue in tasks for k, _ in queue), list(range(32)))
        changed = deepcopy(self.frozen)
        changed["plans"]["stripe"][1] = 0
        with self.assertRaisesRegex(ValueError, "changed"):
            admit("slow-b", self.probes, changed, "stripe", 0)
        self.probes[0]["boot"] = "replacement"
        with self.assertRaisesRegex(ValueError, "changed"):
            admit("slow-b", self.probes, self.frozen, "joint", 1)
        with self.assertRaisesRegex(ValueError, "wrong calibration"):
            schedule("tight-a", self.probes)

    def test_fail_closed_on_errors_and_timeout(self):
        for bad in (None, "cpu", {}, {"plan": "write"}, {"plan": "cpu", "limit": 1 << 30}):
            self.assertEqual(select(bad, 1, "joint"), ("joint", "invalid"))
        self.assertEqual(select({"plan": "stripe"}, BUDGET_NS, "joint"), ("joint", "timeout"))
        self.assertEqual(select({"plan": "cpu"}, BUDGET_NS - 1, "joint"), ("cpu", "accepted"))
        for reply in ({"response": "{}"}, {"model": MODEL, "done": True, "response": "invalid"}):
            self.assertIsNone(parse(reply))

    def test_false_totals_and_false_transport(self):
        sample = self.probes[0]
        tasks = [(i, 1 if i % 2 == 0 else 48) for i in range(6)]
        for field, bad in [("result", -1), ("digest", "0" * 64), ("bytes", MIB - 1),
                           ("key", 7), ("compute_ns", 0)]:
            worker = deepcopy(sample)
            worker["rows"][0][field] = bad
            with self.assertRaises(ValueError):
                check(worker, tasks, MIB, sample["boot"])
            with self.assertRaises(ValueError):
                validate_worker(worker, sample["boot"], tasks, MIB)
        sample["peak"] += 1
        with self.assertRaises(ValueError):
            check(sample, tasks, MIB, sample["boot"])

    def test_feedback_excludes_prefix_and_rejects_false_signals(self):
        costs = residual(self.probes)
        tasks = assign("prefix", self.frozen, costs)
        self.assertEqual(sorted(k for queue in tasks for k, _ in queue), [0] + list(range(3, 32)))
        self.assertEqual(tasks, reversal_audit.expected("prefix", self.frozen["rates_ns"], costs))
        for invalid in (None, [-1, 2], [2], [True, 2]):
            with self.assertRaises(ValueError):
                assign("prefix", self.frozen, invalid)
        self.probes[1]["rows"][0]["elapsed_ns"] = 0
        with self.assertRaises(ValueError):
            residual(self.probes)

    def test_reusing_prefix_refused_before_sink(self):
        run = read(SECOND / "reversal/0-0-prefix/timing.json")
        prefix = run["prefix"]
        with self.assertRaisesRegex(ValueError, "coverage"):
            publish(None, run["job"], prefix + run["tail"] + prefix)

    def test_queue_rejects_overlap_and_duplicate_keys(self):
        before = read(THIRD / "queue/before.json")
        run = read(THIRD / "queue/switch-0-2-queue/timing.json")
        overlapping = deepcopy(run)
        first = overlapping["events"][0]
        first["finish"] = run["start"] + run["scan_ns"]
        with self.assertRaisesRegex(ValueError, "overlapping"):
            queue_audit.verify_stream(overlapping, "queue", "switch", self.frozen["rates_ns"], before)
        run["events"][2]["key"] = 1
        with self.assertRaisesRegex(ValueError, "coverage"):
            queue_audit.verify_stream(run, "queue", "switch", self.frozen["rates_ns"], before)

    def test_invalid_prefix_cost_is_rejected(self):
        before = read(THIRD / "queue/before.json")
        run = read(THIRD / "queue/plain-0-1-prefix/timing.json")
        run["costs"][1] += 1
        with self.assertRaisesRegex(ValueError, "feedback"):
            queue_audit.verify_stream(run, "prefix", "plain", self.frozen["rates_ns"], before)

    def test_full_offline_replay(self):
        first = placement_audit.audit(FIRST)
        second = reversal_audit.audit(SECOND, FIRST)
        third = queue_audit.audit(THIRD, FIRST)
        self.assertEqual(first, read(FIRST / "audit.json"))
        self.assertEqual(second, read(SECOND / "audit.json"))
        self.assertEqual(third, read(THIRD / "audit.json"))
        self.assertEqual((first["jobs"], second["jobs"], third["jobs"]), (72, 96, 54))
