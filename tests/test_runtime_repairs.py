from dataclasses import asdict
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from agentic_engine.control import ControlPlane
from agentic_engine.coordination import Rejected, digest
from custom_engine import DurableEngine, Event
from custom_engine.delta_source import DeltaSource


class RuntimeRepairs(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()

    def ambiguous_append(self, partial):
        before, next_row = Event(0, 1, 40, 0), Event(1, 1, 2, 0)
        with DurableEngine(self.root) as engine:
            engine.append([before])

            def inject(fd, *args):
                if partial:
                    os.write(fd, args[0][:17])
                raise OSError("injected")

            with patch.object(engine, "_write_all" if partial else "_sync", side_effect=inject):
                with self.assertRaises(OSError) as raised:
                    engine.append([next_row])
            for operation in (lambda: engine.append([next_row]), lambda: engine.process(1),
                              engine.checkpoint, engine.publish):
                with self.assertRaisesRegex(RuntimeError, "reopen"):
                    operation()
            self.assertIn("outcome unknown", str(raised.exception))
        with DurableEngine(self.root) as engine:
            self.assertEqual(engine.durable_count, 1 if partial else 2)
            if partial:
                engine.append([next_row])
                engine.process(1)
            self.assertEqual(engine.state, {1: 42})
            engine.publish()
        self.assertEqual(DeltaSource(self.root / "delta").snapshot(1).events, (before, next_row))

    def test_partial_write(self):
        self.ambiguous_append(True)

    def test_sync_failure(self):
        self.ambiguous_append(False)

    def test_preflight_failure_is_recoverable(self):
        with DurableEngine(self.root) as engine:
            with self.assertRaises(ValueError):
                engine.append([Event(2, 1, 1, 0)])
            engine.append([Event(0, 1, 1, 0)])
            self.assertEqual(engine.durable_count, 1)

    def pinned(self):
        with DurableEngine(self.root / "data") as engine:
            engine.append([Event(i, i % 2, i, 0) for i in range(256)])
            engine.process(256)
            engine.publish()
        return DeltaSource(self.root / "data/delta").snapshot(1)

    def test_catalog_is_detached_and_completed_retry_survives_change(self):
        source = self.pinned()
        control = ControlPlane(self.root / "control", {"test": source})
        try:
            control.catalog()["datasets"][0]["source_cut"].update(table_id="other", version=101, cut_digest="bad")
            plan = control.propose("test", 1, 256, control.skill()["digest"])["plan_id"]
            receipt = control.execute(plan, "trial")
            self.assertEqual(receipt["source_cut"], asdict(source.cursor))
            self.assertEqual(control.catalog()["datasets"][0]["source_cut"], asdict(source.cursor))
        finally:
            control.close()
        again = ControlPlane(self.root / "control", {})
        self.addCleanup(again.close)
        self.assertEqual(again.execute(plan, "trial"), receipt)
        with self.assertRaises(Rejected):
            again.execute(plan, "different")

    def test_fresh_execution_rejects_old_contradictory_plan(self):
        control = ControlPlane(self.root / "control", {"test": self.pinned()})
        self.addCleanup(control.close)
        plan = control.propose("test", 1, 256, control.skill()["digest"])["plan_id"]
        changed = control._plan(plan)
        changed["scope"]["source_cut"]["version"] = 101
        # Even an internally consistent plan ID from the older implementation is unsafe.
        with control._database:
            control._database.execute("INSERT INTO plans VALUES (?, ?)", (digest(changed), json.dumps(changed)))
        with self.assertRaises(Rejected):
            control.execute(digest(changed), "fresh")
        self.assertEqual(control._database.execute("SELECT count(*) FROM jobs").fetchone()[0], 0)
