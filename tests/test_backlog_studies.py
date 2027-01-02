from pathlib import Path
import tempfile
import unittest

from custom_engine import DurableEngine, Event
from custom_engine.delta_source import DeltaSource, UnsupportedSource
from experiments import backlog_study as study
from experiments.progressive_study import Progressive
from experiments.recheck_study import Rechecked


class BacklogStudies(unittest.TestCase):
    def test_cost_optimality_against_all_small_partitions(self):
        self.assertEqual(study.exhaustive_check(), 1286)
        sizes = list(range(1, 33))
        self.assertIsNone(study.partition_cost(sizes, [32]))
        self.assertIsNone(study.partition_cost(sizes, sizes))
        self.assertEqual(study.schedule(sizes, "constrained"), [2, 10, 32])
        self.assertEqual(study.partition_cost(sizes, [2, 10, 32]), 44)

    def test_invalid_cost_sequences(self):
        for sizes in ([], [True], [0], [1, 2.0], [5, 4]):
            with self.subTest(sizes=sizes), self.assertRaises(ValueError):
                study.schedule(sizes, "constrained")

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name).resolve()
        self.table = self.root / "delta"
        with DurableEngine(self.root) as engine:
            for index in range(6):
                engine.append([Event(index, index % 2, 4 - index, index, "x" * (index + 1))])
                engine.process(1)
                engine.publish()
        self.reader = DeltaSource(self.table)
        self.zero = self.reader.snapshot(0).cursor

    def test_gapped_requests_include_all_intervening_rows(self):
        for policy in study.POLICIES:
            measured = study.MeteredReader(self.table, policy == "cached")
            versions = [1, 3, 6]
            output = list(study.serve(measured, self.zero, versions, measured.plan(versions, policy)))
            previous = self.zero
            for version, (change, cursor, added) in zip(versions, output, strict=True):
                expected = self.reader.changes(previous, version)
                self.assertEqual((change, cursor, added), (expected, expected.snapshot.cursor, expected.events))
                previous = cursor

    def test_progressive_and_rechecked_match_every_file_and_cursor(self):
        baseline = study.MeteredReader(self.table, False)
        incremental = Progressive(self.table)
        rechecked = Rechecked(self.table)
        previous = self.zero
        for version in range(1, 7):
            expected = baseline.changes(previous, version)
            for reader in (incremental, rechecked):
                self.assertEqual(reader.changes(previous, version), expected)
            previous = expected.snapshot.cursor
            self.assertEqual((rechecked.log_bytes, rechecked.data_bytes), (baseline.log_bytes, baseline.data_bytes))
        self.assertEqual((baseline.decoded_rows, incremental.decoded_rows, rechecked.decoded_rows), (21, 6, 6))
        self.assertEqual((baseline.data_reads, incremental.data_reads, rechecked.data_reads), (21, 6, 21))

    def test_combined_caps_across_appends(self):
        size_one = sum(file.size for file in self.reader.snapshot(1).files)
        size_one += sum((self.table / "_delta_log" / f"{version:020d}.json").stat().st_size for version in (0, 1))
        for reader_type in (DeltaSource, Progressive, Rechecked):
            for name, cap in (("max_files", 1), ("max_rows", 1), ("max_bytes", size_one), ("max_versions", 2)):
                with self.subTest(reader=reader_type, limit=name):
                    reader = reader_type(self.table)
                    setattr(reader, name, cap)
                    first = reader.changes(self.zero, 1)
                    with self.assertRaises(UnsupportedSource):
                        reader.changes(first.snapshot.cursor, 2)

    def test_old_file_replacement_distinguishes_contracts(self):
        readers = [DeltaSource(self.table), Progressive(self.table), Rechecked(self.table)]
        held = [reader.changes(self.zero, 1).snapshot for reader in readers]
        path = self.table / held[0].files[0].path
        raw = path.read_bytes()
        path.write_bytes(raw[:-1] + bytes([raw[-1] ^ 1]))
        for reader in (readers[0], readers[2]):
            with self.assertRaises(UnsupportedSource):
                reader.changes(held[0].cursor, 2)
        cached = readers[1].changes(held[0].cursor, 2).snapshot
        self.assertEqual(cached.prefix(1), held[0])


if __name__ == "__main__":
    unittest.main()
