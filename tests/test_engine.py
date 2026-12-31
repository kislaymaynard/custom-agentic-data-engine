import json
import subprocess
import sys
import tempfile
import unittest
from dataclasses import asdict
from pathlib import Path

import pyarrow.parquet as pq

from custom_engine import DurableEngine, Event


class EngineTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name) / "engine"

    def tearDown(self):
        self.temporary.cleanup()

    @staticmethod
    def events(start=0, count=6):
        return [Event(sequence, sequence % 3, sequence - 3, sequence + 100, "data-" + str(sequence)) for sequence in range(start, start + count)]

    def committed_rows(self):
        rows = []
        for version in sorted((self.root / "delta" / "_delta_log").glob("*.json")):
            for line in version.read_text().splitlines():
                action = json.loads(line)
                if "add" in action:
                    rows.extend(pq.ParquetFile(self.root / "delta" / action["add"]["path"]).read().to_pylist())
        return rows

    def crash(self, point, action):
        program = "\n".join(
            [
                "import os, sys",
                "from pathlib import Path",
                "from custom_engine import DurableEngine, Event",
                "point = sys.argv[2]",
                "def fault(name):",
                "    if name == point:",
                "        os._exit(73)",
                "engine = DurableEngine(Path(sys.argv[1]), fault_hook=fault)",
                action,
                "raise RuntimeError('fault hook was not reached')",
            ]
        )
        result = subprocess.run([sys.executable, "-c", program, str(self.root), point], capture_output=True, text=True)
        self.assertEqual(result.returncode, 73, result.stderr)

    def test_contiguous_input_negative_updates_and_metrics(self):
        events = self.events()
        with DurableEngine(self.root) as engine:
            baseline = engine.counters
            metrics = engine.append(events)
            self.assertGreater(metrics["bytes_written"], 0)
            self.assertEqual(metrics["fsync_count"], 1)
            self.assertEqual(engine.durable_count, 6)
            self.assertEqual(engine.processed_count, 0)
            self.assertEqual(engine.oldest_pending_ns, 100)
            with self.assertRaises(ValueError):
                engine.append([events[0]])
            with self.assertRaises(ValueError):
                engine.append([Event(7, 0, 1, 1)])
            engine.process(2)
            self.assertEqual(engine.state, {0: -3, 1: -2})
            first = engine.publish()
            self.assertEqual(first["published_events"], events[:2])
            engine.process(10)
            self.assertEqual(engine.state, {0: -3, 1: -1, 2: 1})
            engine.checkpoint()
            self.assertEqual(engine.checkpointed_count, 6)
            engine.publish()
            self.assertEqual(engine.pending_count, 0)
            self.assertIsNone(engine.oldest_pending_ns)
            self.assertGreater(engine.counters["bytes_written"], baseline["bytes_written"])
        self.assertEqual(self.committed_rows(), [asdict(event) for event in events])

    def test_interrupted_initialization_resumes_before_and_after_delta_creation(self):
        for point in ("before_wal_creation", "before_delta_zero_commit", "after_delta_zero_commit"):
            with self.subTest(point=point):
                self.root = Path(self.temporary.name) / point
                self.crash(point, "raise RuntimeError('initialization unexpectedly completed')")
                metadata_path = self.root / "engine.json"
                metadata = json.loads(metadata_path.read_bytes())
                self.assertFalse(metadata["initialized"])
                with DurableEngine(self.root) as recovered:
                    self.assertEqual(recovered.app_id, metadata["app_id"])
                    self.assertEqual(recovered.durable_count, 0)
                    recovered.append(self.events())
                    recovered.process(6)
                    recovered.publish()
                self.assertTrue(json.loads(metadata_path.read_bytes())["initialized"])
                self.assertEqual(self.committed_rows(), [asdict(event) for event in self.events()])

    def test_initialized_engine_does_not_recreate_deleted_delta_history(self):
        with DurableEngine(self.root):
            pass
        initial_path = self.root / "delta" / "_delta_log" / "00000000000000000000.json"
        initial_path.unlink()
        with self.assertRaisesRegex(ValueError, "Delta log history"):
            DurableEngine(self.root)
        self.assertFalse(initial_path.exists())

    def test_publication_ahead_of_checkpoint_replays_without_duplicates(self):
        events = self.events()
        with DurableEngine(self.root) as engine:
            engine.append(events)
            engine.process(2)
            engine.checkpoint()
            engine.process(4)
            engine.publish()
            app_id = engine.app_id
        with DurableEngine(self.root) as recovered:
            self.assertEqual(recovered.app_id, app_id)
            self.assertEqual(recovered.checkpointed_count, 2)
            self.assertEqual(recovered.processed_count, 6)
            self.assertEqual(recovered.published_count, 6)
            self.assertEqual(recovered.state, {0: -3, 1: -1, 2: 1})
            self.assertEqual(recovered.publish()["published_events"], [])
        self.assertEqual(self.committed_rows(), [asdict(event) for event in events])

    def test_crash_after_delta_commit_reconciles_lost_acknowledgement(self):
        events = self.events()
        with DurableEngine(self.root) as engine:
            engine.append(events)
            engine.process(1)
            engine.checkpoint()
        self.crash("after_delta_commit", "engine.publish()")
        with DurableEngine(self.root) as recovered:
            self.assertEqual(recovered.published_count, 6)
            self.assertEqual(recovered.checkpointed_count, 1)
            self.assertEqual(recovered.publish()["published_events"], [])
            recovered.append(self.events(6, 2))
            recovered.process(2)
            recovered.publish()
        self.assertEqual(self.committed_rows(), [asdict(event) for event in events + self.events(6, 2)])

    def test_retry_after_commit_exception_and_checkpoint_ahead_of_output(self):
        events = self.events()
        fault_count = 0

        def fault(point):
            nonlocal fault_count
            if point == "after_delta_commit" and fault_count == 0:
                fault_count += 1
                raise RuntimeError("lost commit acknowledgement")

        with DurableEngine(self.root, fault_hook=fault) as engine:
            engine.append(events)
            engine.process(2)
            with self.assertRaisesRegex(RuntimeError, "lost commit acknowledgement"):
                engine.publish()
            self.assertEqual(engine.publish()["published_events"], [])
            engine.process(4)
            engine.checkpoint()
        with DurableEngine(self.root) as recovered:
            self.assertEqual(recovered.checkpointed_count, 6)
            self.assertEqual(recovered.published_count, 2)
            self.assertEqual(recovered.pending_count, 4)
            self.assertEqual(recovered.publish()["published_events"], events[2:])
        self.assertEqual(self.committed_rows(), [asdict(event) for event in events])

    def test_crash_after_parquet_leaves_ignored_orphan(self):
        events = self.events()
        with DurableEngine(self.root) as engine:
            engine.append(events)
        self.crash("after_parquet", "engine.publish()")
        self.assertEqual(len(list((self.root / "delta").glob("*.parquet"))), 1)
        with DurableEngine(self.root) as recovered:
            self.assertEqual(recovered.published_count, 0)
            recovered.publish()
        self.assertEqual(len(list((self.root / "delta").glob("*.parquet"))), 2)
        self.assertEqual(self.committed_rows(), [asdict(event) for event in events])

    def test_crash_after_wal_sync_retains_input(self):
        with DurableEngine(self.root):
            pass
        self.crash("after_wal_sync", "engine.append([Event(0, 5, -9, 100), Event(1, 5, 12, 101)])")
        with DurableEngine(self.root) as recovered:
            self.assertEqual(recovered.durable_count, 2)
            self.assertEqual(recovered.state, {5: 3})
            recovered.publish()
        self.assertEqual([row["value"] for row in self.committed_rows()], [-9, 12])

    def test_crash_before_checkpoint_replace_replays_older_snapshot(self):
        with DurableEngine(self.root) as engine:
            engine.append(self.events())
            engine.process(2)
            engine.checkpoint()
        self.crash("after_checkpoint_file", "engine.checkpoint()")
        with DurableEngine(self.root) as recovered:
            self.assertEqual(recovered.checkpointed_count, 2)
            self.assertEqual(recovered.processed_count, 6)
            self.assertEqual(recovered.state, {0: -3, 1: -1, 2: 1})

    def test_torn_uncommitted_tail_is_discarded_but_corruption_fails(self):
        with DurableEngine(self.root) as engine:
            engine.append(self.events())
        wal_path = self.root / "wal.jsonl"
        valid_size = wal_path.stat().st_size
        with wal_path.open("ab") as wal:
            wal.write(b'{"events":[')
        with DurableEngine(self.root) as recovered:
            self.assertEqual(recovered.durable_count, 6)
        self.assertEqual(wal_path.stat().st_size, valid_size)
        with wal_path.open("ab") as wal:
            wal.write(b'{"events":[]}\n')
        with self.assertRaises(ValueError):
            DurableEngine(self.root)

    def test_missing_wal_committed_data_and_unsupported_features_fail(self):
        with DurableEngine(self.root) as engine:
            engine.append(self.events())
            engine.process(6)
            engine.publish()
        data_path = next((self.root / "delta").glob("*.parquet"))
        data = data_path.read_bytes()
        data_path.unlink()
        with self.assertRaisesRegex(ValueError, "missing or truncated"):
            DurableEngine(self.root)
        data_path.write_bytes(data)
        initial_path = self.root / "delta" / "_delta_log" / "00000000000000000000.json"
        initial = initial_path.read_bytes()
        initial_path.write_bytes(initial.replace(b'"minWriterVersion":2', b'"minWriterVersion":7'))
        with self.assertRaisesRegex(ValueError, "unsupported Delta protocol"):
            DurableEngine(self.root)
        initial_path.write_bytes(initial)
        (self.root / "wal.jsonl").unlink()
        with self.assertRaisesRegex(ValueError, "WAL history is missing"):
            DurableEngine(self.root)

    def test_exclusive_writer_and_checkpoint_corruption(self):
        with DurableEngine(self.root) as engine:
            with self.assertRaisesRegex(RuntimeError, "already has a writer"):
                DurableEngine(self.root)
            engine.append(self.events())
            engine.process(6)
            engine.checkpoint()
        snapshot_path = self.root / "checkpoint.json"
        snapshot = json.loads(snapshot_path.read_bytes())
        snapshot["body"]["state"]["0"] = 999
        snapshot_path.write_text(json.dumps(snapshot))
        with self.assertRaisesRegex(ValueError, "checksum mismatch"):
            DurableEngine(self.root)


if __name__ == "__main__":
    unittest.main()
