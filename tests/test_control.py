import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from agentic_engine.control import ControlPlane, fixture
from agentic_engine.coordination import Rejected


class ControlTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.skill = self.root / "SKILL.md"
        self.skill.write_text("Fixed approved integer-sum workflow\n")
        self.control = ControlPlane(self.root / "state", {"test": fixture(rows=2048)}, self.skill)

    def tearDown(self):
        self.control.close()
        self.temporary.cleanup()

    def plan(self, workers=1):
        return self.control.propose("test", workers, 256, self.control.skill()["digest"])["plan_id"]

    def test_catalog_exposes_references_not_raw_rows(self):
        catalog = self.control.catalog()
        self.assertEqual(catalog["datasets"][0]["rows"], 2048)
        self.assertNotIn("values", json.dumps(catalog))

    def test_policy_rejects_bool_float_overbudget_and_unknown_data(self):
        for workers in (True, 1.0, 3, 8):
            with self.subTest(workers=workers), self.assertRaises(Rejected):
                self.plan(workers)
        with self.assertRaises(Rejected):
            self.control.propose("unknown", 1, 256, self.control.skill()["digest"])
        with self.assertRaises(Rejected):
            self.control.propose("test", 1, True, self.control.skill()["digest"])

    def test_skill_change_invalidates_existing_proposal(self):
        plan_id = self.plan()
        self.skill.write_text("Changed workflow\n")
        with self.assertRaises(Rejected):
            self.control.execute(plan_id, "stale")
        self.assertEqual(self.control._database.execute("SELECT count(*) FROM jobs").fetchone()[0], 0)

    def test_completed_retry_and_restart_preserve_receipt_memory(self):
        plan_id = self.plan()
        first = self.control.execute(plan_id, "job-one")
        self.assertEqual(self.control.execute(plan_id, "job-one"), first)
        self.assertEqual(len(first["started_worker_pids"]), 1)
        self.control.close()
        self.control = ControlPlane(self.root / "state", {"test": fixture(rows=2048)}, self.skill)
        with patch.object(self.control, "_run", side_effect=AssertionError("must not re-execute")):
            self.assertEqual(self.control.execute(plan_id, "job-one"), first)
        self.assertEqual(self.control.memory(plan_id)["observations"][0]["request_id"], "job-one")
        with self.assertRaises(Rejected):
            self.control.execute(self.plan(2), "job-one")

    def test_changed_source_has_isolated_memory(self):
        old = self.plan()
        self.control.execute(old, "original")
        self.control.close()
        self.control = ControlPlane(self.root / "state", {"test": fixture(seed=202, rows=2048)}, self.skill)
        new = self.plan()
        self.assertNotEqual(old, new)
        self.assertEqual(self.control.memory(new)["observations"], [])
        with self.assertRaises(Rejected):
            self.control.execute(old, "stale-source")

    def test_second_owner_is_rejected(self):
        with self.assertRaises(Rejected):
            ControlPlane(self.root / "state", {"test": fixture(rows=2048)}, self.skill)

    def test_interrupted_job_is_not_blindly_retried(self):
        plan_id = self.plan()
        with self.control._database:
            self.control._database.execute("INSERT INTO jobs VALUES (?,?,?,NULL)", ("unfinished", plan_id, "running"))
        self.control.close()
        self.control = ControlPlane(self.root / "state", {"test": fixture(rows=2048)}, self.skill)
        self.assertEqual(self.control.receipt("unfinished")["status"], "interrupted")
        with self.assertRaises(Rejected):
            self.control.execute(plan_id, "unfinished")

    def test_failed_job_does_not_create_verified_memory_or_retry(self):
        plan_id = self.plan()
        with patch.object(self.control, "_run", side_effect=Rejected("worker failed")):
            with self.assertRaises(Rejected):
                self.control.execute(plan_id, "failed")
        self.assertEqual(self.control.receipt("failed")["status"], "failed")
        self.assertEqual(self.control.memory(plan_id)["observations"], [])
        with self.assertRaises(Rejected):
            self.control.execute(plan_id, "failed")

    def test_plan_and_job_retention_caps_are_enforced(self):
        skill = self.control.skill()["digest"]
        for chunk_size in range(256, 320):
            self.control.propose("test", 1, chunk_size, skill)
        with self.assertRaises(Rejected):
            self.control.propose("test", 1, 320, skill)
        plan_id = self.plan()
        with self.control._database:
            self.control._database.executemany("INSERT INTO jobs VALUES (?,?,?,NULL)", [(f"full-{index}", plan_id, "failed") for index in range(32)])
        with self.assertRaises(Rejected):
            self.control.execute(plan_id, "over-cap")

    def test_altered_completed_artifact_is_not_silently_recomputed(self):
        plan_id = self.plan()
        receipt = self.control.execute(plan_id, "artifact")
        (self.control.workspace / receipt["artifact_name"]).write_text("changed")
        with patch.object(self.control, "_run", side_effect=AssertionError("must not rerun")):
            with self.assertRaises(Rejected):
                self.control.execute(plan_id, "artifact")


if __name__ == "__main__":
    unittest.main()
