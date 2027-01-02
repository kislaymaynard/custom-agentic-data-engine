import copy
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from agentic_engine.pilot import run, write_record
from agentic_engine.pilot_journal import Fenced, Journal
from agentic_engine.pilot_verify import check_directory, host_gate, verify


class PilotTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()

    def test_exchange_and_negative_controls(self):
        root = self.root / "two"
        report = run(root, size=8192)
        self.assertEqual(check_directory(root)["verified_rows"], 512)
        self.assertEqual(len({r["pid"] for r in report["registrations"]}), 2)
        self.assertEqual(len({r["boot"] for r in report["registrations"]}), 1)
        with self.assertRaisesRegex(ValueError, "two SSH workers"):
            host_gate(report, {})
        plan = json.loads((root / "plan.json").read_text())
        for change in ("missing", "duplicate", "epoch", "input", "row", "hash", "bytes", "endpoint"):
            with self.subTest(change=change):
                results = copy.deepcopy(report["results"])
                if change == "missing":
                    results.pop()
                elif change == "duplicate":
                    results[1] = results[0]
                elif change == "epoch":
                    results[1]["epoch"] += 1
                elif change == "input":
                    results[0]["input_sha256"] = "wrong"
                elif change == "row":
                    results[0]["groups"][1][-1] += 1
                elif change == "hash":
                    results[0]["exchange"]["sent"]["sha256"] = "wrong"
                    results[1]["exchange"]["received"]["sha256"] = "wrong"
                elif change == "bytes":
                    results[1]["exchange"]["received"]["bytes"] -= 1
                else:
                    results[0]["exchange"]["local_ip"] = "10.0.0.1"
                with self.assertRaises(ValueError):
                    verify(plan, 1, report["registrations"], results)
        report["history"][0]["closed_ns"] = report["history"][0]["deadline_ns"]
        write_record(root / "report.json", report)
        with self.assertRaisesRegex(ValueError, "unfenced"):
            check_directory(root)

    def test_failure_and_delayed_response(self):
        one = run(self.root / "one", workers=1, size=8192)
        for fault in ("worker-exit", "delayed-result"):
            with self.subTest(fault=fault):
                root = self.root / fault
                result = run(root, size=8192, fault=fault)
                self.assertEqual(result["groups"], one["groups"])
                self.assertEqual(check_directory(root)["epoch"], 2)
                trace = [json.loads(line) for line in (root / "trace.jsonl").read_text().splitlines()]
                if fault == "worker-exit":
                    self.assertEqual(trace[1]["statuses"][1], 73)
                else:
                    self.assertEqual(trace[-2]["event"], "delayed_rejected")
                self.assertEqual(run(root, resume=True), result)

    def test_expiration_during_verification_and_supersession(self):
        root = self.root / "one"
        original = run(root, size=4096, workers=1)
        plan = json.loads((root / "plan.json").read_text())
        now = [100]
        with Journal(self.root, plan, lambda: now[0]) as j:
            first, deadline = j.issue(original["registrations"], 1)

            def slow_verification(*args):
                result = verify(*args)
                now[0] = deadline
                return result

            with patch("agentic_engine.pilot_journal.verify", side_effect=slow_verification):
                with self.assertRaisesRegex(Fenced, "expired at commit"):
                    j.commit(first, original["results"])
            with self.assertRaises(Fenced):
                j.commit(first, original["results"])
            second, _ = j.issue(original["registrations"], 1, "timeout")
            self.assertIsNone(j.decision())
            with self.assertRaises(BlockingIOError):
                Journal(self.root, plan)
        with Journal(self.root, plan, lambda: now[0]) as j:
            self.assertEqual(j.history()[-1]["state"], "coordinator_reopened")
            with self.assertRaises(Fenced):
                j.commit(second, original["results"])
            third, _ = j.issue(original["registrations"], 1)
            result = original["results"]
            result[0]["epoch"] = third
            accepted = j.commit(third, result)
            self.assertEqual(j.commit(third, result), accepted)
            result[0]["groups"][0][2] += 1
            with self.assertRaises(Fenced):
                j.commit(third, result)
            with self.assertRaises(Fenced):
                j.issue(original["registrations"], 1)
            with self.assertRaises(Fenced):
                j.commit(first, original["results"])

    def test_crash_reopens_single_durable_decision_and_delta_commit(self):
        for phase in ("decision_durable", "after_wal_sync", "after_delta_commit"):
            with self.subTest(phase=phase):
                root = self.root / phase
                program = """
import os, sys
from agentic_engine.pilot import run
def hook(phase):
    if phase == sys.argv[2]:
        os._exit(77)
run(sys.argv[1], workers=1, size=4096, hook=hook)
"""
                outcome = subprocess.run([sys.executable, "-c", program, str(root), phase], timeout=30)
                self.assertEqual(outcome.returncode, 77)
                self.assertFalse((root / "report.json").exists())
                with patch("agentic_engine.pilot.attempt", side_effect=AssertionError("unexpected retry")):
                    run(root, resume=True)
                    run(root, resume=True)
                self.assertEqual(check_directory(root)["epoch"], 1)
                db = sqlite3.connect(root / "authority.sqlite")
                try:
                    self.assertEqual(db.execute("SELECT count(*) FROM leases").fetchone(), (1,))
                finally:
                    db.close()

    def test_fail_closed_on_changed_plan_and_invalid_transport(self):
        for params in (dict(size=63), dict(hosts=["a", "a"]), dict(address="0.0.0.0"),
                       dict(hosts=["-proxy", "w2"], address="10.1.1.1", port=8443),
                       dict(hosts=["w1", "w2"], address="0.0.0.0", port=8443)):
            with self.assertRaises(ValueError):
                run(self.root / "unused", **params)
        root = self.root / "one"
        run(root, size=4096, workers=1)
        plan = json.loads((root / "plan.json").read_text())
        plan["seed"] += 1
        write_record(root / "plan.json", plan)
        with self.assertRaisesRegex(ValueError, "wrong journal"):
            run(root, resume=True)
        with self.assertRaisesRegex(ValueError, "input contract"):
            check_directory(root)

    def test_verifier_as_separate_process(self):
        root = self.root / "two"
        run(root, size=4096)
        out = subprocess.check_output([sys.executable, "-m", "agentic_engine.pilot_verify", root], timeout=15)
        self.assertEqual(json.loads(out)["groups"], 64)

    def test_missing_or_contradictory_authority(self):
        root = self.root / "one"
        report = run(root, size=4096, workers=1)
        report["history"][0]["registrations"][0]["pid"] += 1
        report["registrations"] = report["history"][0]["registrations"]
        write_record(root / "report.json", report)
        with self.assertRaisesRegex(ValueError, "committed decision"):
            check_directory(root)
        (root / "authority.sqlite").unlink()
        with self.assertRaisesRegex(ValueError, "missing coordinator"):
            run(root, resume=True)
