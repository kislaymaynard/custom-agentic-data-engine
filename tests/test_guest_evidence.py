import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from experiments.guest_audit import check_stop, lines, read
from agentic_engine.pilot_verify import identity


ROOT = Path("artifacts/empirical/sprint-1-guests-03")


class GuestEvidenceTests(unittest.TestCase):
    def test_export_and_timing(self):
        inventory = read(ROOT / "inventory.json")
        for field in ("instance", "boot", "ip", "mac"):
            self.assertEqual(len({item[field] for item in inventory.values()}), 3)
        for line in (ROOT / "export.sha256").read_text().splitlines():
            digest, relative = line.split("  ", 1)
            self.assertEqual(hashlib.sha256((ROOT / relative).read_bytes()).hexdigest(), digest)
        audited = read(ROOT / "audit.json")["cases"]
        hashes = set()
        for case in ("one", "paired", "loss"):
            folder = ROOT / "followup" / case
            report = read(folder / "job/report.json")
            hashes.add(identity(report["groups"]))
            self.assertEqual(sum(row[1] for row in report["groups"]), 62_500_000)
            self.assertEqual(audited[case]["groups_sha256"], identity(report["groups"]))
            timing = read(folder / "timing.json")
            self.assertEqual(audited[case]["pilot_seconds"], (timing["finish_ns"] - timing["start_ns"]) / 1e9)
        self.assertEqual(len(hashes), 1)

    def test_unconfirmed_vm_loss_is_rejected(self):
        job = ROOT / "followup/loss/job"
        report = read(job / "report.json")
        inventory = read(ROOT / "inventory.json")
        result = check_stop(ROOT, job, report, inventory)
        self.assertGreater(result["issued_to_disconnect_s"], 0)
        for fault in ("wrong_vm", "still_running", "wrong_session"):
            events = lines(ROOT / "hypervisor.jsonl")
            if fault == "wrong_vm":
                events[2]["instance"] = inventory["pilot-a"]["instance"]
            elif fault == "still_running":
                events[3]["states"]["pilot-b"] = "Running"
            else:
                events[1]["sessions"]["pilot-b"]["session"] = "different"
            with tempfile.TemporaryDirectory() as directory:
                path = Path(directory)
                (path / "hypervisor.jsonl").write_text("".join(json.dumps(e) + "\n" for e in events))
                with self.assertRaises(ValueError):
                    check_stop(path, job, report, inventory)
