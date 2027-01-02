"""Fast reconciliation of the two recorded builds. Full byte checks use shuffle_audit."""

import hashlib
from pathlib import Path
import tarfile
import unittest

from experiments.shuffle_study import measure, read, schedule


class ShuffleEvidenceTests(unittest.TestCase):
    def test_sources_and_observations(self):
        prior = {}
        for revision in (1, 2):
            root = Path(f"artifacts/empirical/sprint-2-guests-{revision:02}")
            path = root / ("cases-repeat" if revision == 2 else "cases")
            build = {}
            with tarfile.open(root / "guest-source.tgz") as files:
                for line in (root / "build.sha256").read_text().splitlines():
                    digest, name = line.split("  ", 1)
                    self.assertEqual(hashlib.sha256(files.extractfile(name).read()).hexdigest(), digest)
                    build[name] = digest
            audit = read(root / "audit.json")
            previous = 0
            for args in schedule(reverse=revision == 2):
                name = args[0]
                directory = path / name
                row = measure(directory, *args)
                self.assertEqual(row, audit["rows"][name])
                self.assertEqual(row, read(directory / "metrics.json"))
                self.assertEqual(read(directory / "job/plan.json")["worker_sha256"],
                                 build["agentic_engine/pilot_worker.py"])
                history = read(directory / "job/report.json")["history"]
                self.assertEqual(len(history), 1)
                self.assertGreater(history[0]["issued_ns"], previous)
                previous = history[0]["closed_ns"]
                stable = {k: v for k, v in row.items() if k not in ("seconds", "io_wait_seconds")}
                self.assertEqual(prior.setdefault(name, stable), stable)
            self.assertEqual(audit["measured_payload_bytes"], 4224 * 2**20)
            self.assertTrue(all(v["balance_pass"] and v["merge_pass"] for v in audit["checks"].values()))
            self.assertEqual(len(audit["rows"]), 13)
            for line in (root / "export.sha256").read_text().splitlines():
                digest, name = line.split("  ", 1)
                self.assertEqual(hashlib.sha256((root / name).read_bytes()).hexdigest(), digest)
