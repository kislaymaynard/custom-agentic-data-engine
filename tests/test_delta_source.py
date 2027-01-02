from dataclasses import asdict, replace
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq

from agentic_engine.control import ControlPlane
from agentic_engine.coordination import Rejected
from custom_engine import DurableEngine, Event
from custom_engine.delta_source import DeltaCursor, DeltaSource, UnsupportedSource
from custom_engine.engine import _ARROW_SCHEMA


class DeltaSourceTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name).resolve()
        self.events = [Event(index, index % 7, index - 300, index, f"row-{index}") for index in range(768)]
        with DurableEngine(self.root / "engine") as engine:
            for start in range(0, 768, 256):
                engine.append(self.events[start:start + 256])
                engine.process(256)
                engine.publish()
        self.table = self.root / "engine/delta"
        self.source = DeltaSource(self.table)

    def tearDown(self):
        self.temporary.cleanup()

    def log(self, version):
        return self.table / "_delta_log" / f"{version:020d}.json"

    def actions(self, version):
        return [json.loads(line) for line in self.log(version).read_text().splitlines()]

    def write(self, version, actions):
        self.log(version).write_text("".join(json.dumps(action) + "\n" for action in actions))

    def addition(self, version=1):
        return next(action["add"] for action in self.actions(version) if "add" in action)

    def test_all_snapshots_and_append_ranges_cover_raw_events(self):
        previous = self.source.snapshot(0)
        self.assertEqual(previous.events, ())
        accumulated = []
        for version in range(1, 4):
            snapshot = self.source.snapshot(version)
            self.assertEqual(snapshot.events, tuple(self.events[:version * 256]))
            changes = self.source.changes(previous.cursor, version)
            accumulated.extend(changes.events)
            self.assertEqual(accumulated, self.events[:version * 256])
            self.assertEqual(changes.snapshot.cursor, snapshot.cursor)
            self.assertEqual(self.source.changes(snapshot.cursor, version).events, ())
            self.assertEqual(self.source.changes(previous.cursor, version), changes)
            previous = snapshot

    def test_pinned_historical_cut_ignores_future_unsupported_version(self):
        old = self.source.snapshot(1)
        self.write(4, [{"remove": {"path": "old.parquet"}}])
        self.assertEqual(old, self.source.snapshot(1))
        with self.assertRaises(UnsupportedSource):
            self.source.snapshot(4)

    def test_noop_commit_changes_cut_not_rows(self):
        before = self.source.snapshot(3)
        self.write(4, [{"commitInfo": {"operation": "no data change"}}])
        changes = self.source.changes(before.cursor, 4)
        self.assertEqual(changes.events, ())
        self.assertEqual(changes.snapshot.events, before.events)
        self.assertNotEqual(changes.snapshot.cursor, before.cursor)

    def test_multiple_adds_one_commit_and_unreferenced_file_ignored(self):
        self.write(1, self.actions(1) + [action for action in self.actions(2) if "add" in action])
        pq.write_table(pa.Table.from_pylist([asdict(self.events[0])], schema=_ARROW_SCHEMA), self.table / "uncommitted.parquet")
        self.assertEqual(sorted(self.source.snapshot(1).events, key=lambda event: event.seq), self.events[:512])

    def test_missing_log_or_data_fails_closed(self):
        raw = self.log(2).read_bytes()
        self.log(2).unlink()
        with self.assertRaises(UnsupportedSource):
            self.source.snapshot(3)
        self.log(2).write_bytes(raw)
        (self.table / self.addition()["path"]).unlink()
        with self.assertRaises(UnsupportedSource):
            self.source.snapshot(1)

    def test_unsupported_actions_reject(self):
        for name in ("remove", "cdc", "domainMetadata", "sidecar", "unknown"):
            with self.subTest(name=name):
                self.write(4, [{name: {}}])
                with self.assertRaises(UnsupportedSource):
                    self.source.snapshot(4)

    def test_protocol_features_types_and_evolution_reject(self):
        original = self.actions(0)
        for protocol in ({"minReaderVersion": True, "minWriterVersion": 2}, {"minReaderVersion": 2, "minWriterVersion": 5}, {"minReaderVersion": 1, "minWriterVersion": 2, "readerFeatures": []}):
            with self.subTest(protocol=protocol):
                self.write(0, [{"protocol": protocol} if "protocol" in action else action for action in original])
                with self.assertRaises(UnsupportedSource):
                    self.source.snapshot(0)
        self.write(0, original)
        self.write(4, [{"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}])
        with self.assertRaises(UnsupportedSource):
            self.source.snapshot(4)

    def test_metadata_changes_schema_partition_and_configuration_reject(self):
        original = self.actions(0)
        metadata = next(action["metaData"] for action in original if "metaData" in action)
        schema = json.loads(metadata["schemaString"])
        schema["fields"][0]["nullable"] = 0
        for change in ({"partitionColumns": ["key"]}, {"configuration": {"delta.enableChangeDataFeed": "true"}}, {"schemaString": json.dumps(schema)}, {"format": {"provider": "csv", "options": {}}}):
            with self.subTest(change=change):
                self.write(0, [{"metaData": metadata | change} if "metaData" in action else action for action in original])
                with self.assertRaises(UnsupportedSource):
                    self.source.snapshot(0)
        self.write(0, original)
        self.write(4, [{"metaData": metadata}])
        with self.assertRaises(UnsupportedSource):
            self.source.snapshot(4)

    def test_duplicate_paths_unsupported_adds_and_strict_sizes_reject(self):
        original = self.actions(1)
        addition = self.addition()
        for change in ({"deletionVector": {}}, {"dataChange": False}, {"dataChange": 1}, {"size": True}, {"partitionValues": {"key": "1"}}, {"size": addition["size"] + 1}):
            with self.subTest(change=change):
                self.write(1, [{"add": addition | change} if "add" in action else action for action in original])
                with self.assertRaises(UnsupportedSource):
                    self.source.snapshot(1)
        self.write(1, original + [{"add": addition}])
        with self.assertRaises(UnsupportedSource):
            self.source.snapshot(1)

    def test_unsafe_paths_and_symlink_reject(self):
        original = self.actions(1)
        addition = self.addition()
        for path in ("../outside.parquet", "/tmp/outside.parquet", "file:///tmp/data.parquet", "%2e%2e/data.parquet", "folder\\data.parquet", "folder//data.parquet"):
            with self.subTest(path=path):
                self.write(1, [{"add": addition | {"path": path}} if "add" in action else action for action in original])
                with self.assertRaises(UnsupportedSource):
                    self.source.snapshot(1)
        self.write(1, original)
        path = self.table / addition["path"]
        outside = self.root / "outside.parquet"
        path.rename(outside)
        path.symlink_to(outside)
        with self.assertRaises(UnsupportedSource):
            self.source.snapshot(1)

    def test_missing_initial_metadata_duplicate_json_and_nonfinite_reject(self):
        original = self.log(0).read_bytes()
        for raw in (b'\n', b'{"commitInfo":{}}\n', b'{"protocol":{},"protocol":{}}\n', b'{"commitInfo":{"value":NaN}}\n'):
            with self.subTest(raw=raw):
                self.log(0).write_bytes(raw)
                with self.assertRaises(UnsupportedSource):
                    self.source.snapshot(0)
        self.log(0).write_bytes(original)

    def test_corrupt_parquet_and_physical_schema_reject(self):
        original = self.actions(1)
        addition = self.addition()
        for rows in ([{"key": 1}], [{**asdict(self.events[0]), "value": None}]):
            with self.subTest(rows=rows):
                path = self.table / addition["path"]
                pq.write_table(pa.Table.from_pylist(rows), path)
                self.write(1, [{"add": addition | {"size": path.stat().st_size, "tags": {}}} if "add" in action else action for action in original])
                with self.assertRaises(UnsupportedSource):
                    self.source.snapshot(1)

    def test_cursor_rejects_wrong_table_digest_backward_and_bool(self):
        cursor = self.source.snapshot(1).cursor
        for candidate in (replace(cursor, table_id="other"), replace(cursor, cut_digest="0" * 64), replace(cursor, version=True)):
            with self.subTest(candidate=candidate), self.assertRaises(UnsupportedSource):
                self.source.changes(candidate, 3)
        with self.assertRaises(UnsupportedSource):
            self.source.changes(cursor, 0)

    def test_changed_historical_log_invalidates_cursor(self):
        cursor = self.source.snapshot(1).cursor
        self.write(1, self.actions(1) + [{"commitInfo": {"note": "rewritten"}}])
        with self.assertRaises(UnsupportedSource):
            self.source.changes(cursor, 3)

    def test_changed_data_without_optional_hash_invalidates_cursor(self):
        original = self.actions(1)
        addition = self.addition()
        self.write(1, [{"add": addition | {"tags": {}}} if "add" in action else action for action in original])
        cursor = self.source.snapshot(1).cursor
        path = self.table / addition["path"]
        raw = path.read_bytes()
        marker = raw.find(b"row-0")
        self.assertGreaterEqual(marker, 0)
        path.write_bytes(raw[:marker] + b"ROW-0" + raw[marker + 5:])
        with self.assertRaises(UnsupportedSource):
            self.source.changes(cursor, 3)

    def test_declared_hash_and_capture_time_log_change_reject(self):
        path = self.table / self.addition()["path"]
        original = path.read_bytes()
        path.write_bytes(original[:-1] + b"X")
        with self.assertRaises(UnsupportedSource):
            self.source.snapshot(1)
        path.write_bytes(original)
        read = self.source._read
        calls = {}

        def changed(relative, limit):
            calls[relative] = calls.get(relative, 0) + 1
            raw = read(relative, limit)
            return raw + b"\n" if relative.endswith("00000000000000000001.json") and calls[relative] == 2 else raw

        with patch.object(self.source, "_read", side_effect=changed), self.assertRaises(UnsupportedSource):
            self.source.snapshot(1)

    def test_caps_and_strict_version_types(self):
        for limits in ({"max_rows": 1}, {"max_files": 1}, {"max_versions": 2}, {"max_bytes": 10}, {"max_log_bytes": 10}):
            with self.subTest(limits=limits), self.assertRaises(UnsupportedSource):
                DeltaSource(self.table, **limits).snapshot(3)
        for version in (True, 1.0, -1, 128):
            with self.subTest(version=version), self.assertRaises(UnsupportedSource):
                self.source.snapshot(version)
        with self.assertRaises(UnsupportedSource):
            DeltaSource(self.table, max_rows=True)

    def test_independent_delta_reader_matches_all_columns_at_every_cut(self):
        try:
            from deltalake import DeltaTable
        except ImportError:
            self.skipTest("optional independent validation reader is not installed")
        for version in range(4):
            with self.subTest(version=version):
                expected = [asdict(event) for event in self.source.snapshot(version).events]
                actual = DeltaTable(str(self.table), version=version).to_pyarrow_table().to_pylist()
                self.assertEqual(sorted(actual, key=lambda row: row["seq"]), expected)

    def test_control_binds_cut_and_isolates_same_rows_at_new_version(self):
        cut = self.source.snapshot(3)
        self.write(4, [{"commitInfo": {"operation": "no data change"}}])
        updated = self.source.snapshot(4)
        control = ControlPlane(self.root / "control", {"source": cut})
        try:
            plan = control.propose("source", 1, 256, control.skill()["digest"])["plan_id"]
            receipt = control.execute(plan, "cut-three")
            self.assertEqual(receipt["source_cut"], asdict(cut.cursor))
        finally:
            control.close()
        control = ControlPlane(self.root / "control", {"source": updated})
        try:
            new = control.propose("source", 1, 256, control.skill()["digest"])["plan_id"]
            self.assertNotEqual(plan, new)
            self.assertEqual(control.memory(new)["observations"], [])
            with self.assertRaises(Rejected):
                control.execute(plan, "old-plan-new-source")
        finally:
            control.close()

    def test_independently_written_table_uses_the_same_narrow_reader(self):
        try:
            from deltalake import DeltaTable, write_deltalake
        except ImportError:
            self.skipTest("optional independent validation writer/reader is not installed")
        table_path = self.root / "independent"
        for start in (0, 256):
            table = pa.Table.from_pylist([asdict(event) for event in self.events[start:start + 256]], schema=_ARROW_SCHEMA)
            write_deltalake(str(table_path), table, mode="append")
        snapshot = DeltaSource(table_path).snapshot(1)
        self.assertEqual(snapshot.events, tuple(self.events[:512]))
        self.assertEqual(sorted(DeltaTable(str(table_path), version=1).to_pyarrow_table().to_pylist(), key=lambda row: row["seq"]), [asdict(event) for event in snapshot.events])


if __name__ == "__main__":
    unittest.main()
