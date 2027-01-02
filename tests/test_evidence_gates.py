import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from experiments import copy_evidence as copies, evidence_audit as audit


class EvidenceTests(unittest.TestCase):
    def test_copy_slice_reject_short_input_and_overwrite(self):
        with tempfile.TemporaryDirectory() as temp:
            src, dst = Path(temp) / "input", Path(temp) / "trial"
            src.write_bytes(b"ABCD0123456789")
            row = copies.transfer(src, dst, 4, 10, bytearray(3))
            self.assertEqual(row["sha256"], hashlib.sha256(b"0123456789").hexdigest())
            self.assertLessEqual(row["synced_ns"], row["verified_ns"])
            with self.assertRaises(FileExistsError):
                copies.transfer(src, dst, 4, 10, bytearray(3))
            with self.assertRaisesRegex(ValueError, "early EOF"):
                copies.transfer(src, Path(temp) / "short", 4, 11, bytearray(3))

    def test_one_miss_and_missing_trial(self):
        rows = [{"pass": p, "format": f, "index": i, "bytes": copies.SIZE, "matched": True,
                 "write_ns": 100_000_000, "synced_ns": 200_000_000, "verified_ns": 252_000_000}
                for p, f, i in copies.schedule()]
        self.assertEqual(copies.stats(rows)["verdict_252ms"], "no_miss_observed")
        rows[0]["verified_ns"] += 1
        self.assertEqual(copies.stats(rows)["verdict_252ms"], "observed_miss")
        with self.assertRaisesRegex(ValueError, "incomplete"):
            copies.stats(rows[1:])
        rows[0]["matched"] = False
        with self.assertRaisesRegex(ValueError, "invalid measurement"):
            copies.stats(rows)

    def test_disjoint_partial_overlapping_nested_and_simultaneous(self):
        self.assertEqual(audit.crossing([1, 3], [3, 1]), (2, 1, {"time_ns": 1, "left_only": [1], "right_only": [0]}))
        self.assertEqual(audit.crossing([1, 3, 4], [3, 1, 4])[1], 1)
        self.assertEqual(audit.crossing([1, 2, 4], [2, 3, 5])[1], 0)
        self.assertEqual(audit.crossing([3, 3], [3, 3]), (1, 0, None))

    def test_modified_frame_rejected_even_after_rehash(self):
        events = [{"seq": 0, "scheduled_ns": 0, "key": int.from_bytes(b"SNOW","big"),
                   "value": 7, "payload": '[0,"SNOW",1,30,0,1,"src"]'}]
        reference = {"SNOW": [1, 30, 0, 1, 7]}

        def frame():
            digest = hashlib.sha256(json.dumps(events, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
            return {"format_version": 1, "sha256": digest, "events": events}

        good = frame()
        self.assertEqual(audit.check_frame(good, 0, reference, "src", 0), 1)
        events[0]["value"] = 8
        with self.assertRaisesRegex(ValueError, "integrity"):
            audit.check_frame(good, 0, reference, "src", 0)
        with self.assertRaisesRegex(ValueError, "identity or sum"):
            audit.check_frame(frame(), 0, reference, "src", 0)

    def test_archived_copy_evidence(self):
        root = audit.BASE / "copy-check-01"
        meta, summary = (audit.read(root / name) for name in ("manifest.json", "summary.json"))
        path = root / "trials.jsonl"
        self.assertEqual(summary["trace_sha256"], audit.sha(path))
        rows = [json.loads(line) for line in path.read_text().splitlines()]
        self.assertEqual(len(rows), 100)
        for i, r in enumerate(rows, 1):
            self.assertEqual(i, r["trial"])
            self.assertEqual(r["sha256"], meta["segment_sha256"][r["format"]][r["index"]])
        self.assertEqual(copies.stats(rows), {k: v for k, v in summary.items() if k != "trace_sha256"})
        for key, hits in [("synced_ns", 37), ("verified_ns", 1)]:
            elapsed = sorted(r[key] for r in rows)
            self.assertEqual(sum(t <= 252_000_000 for t in elapsed), hits)
            self.assertEqual(elapsed[49] / 1e6, summary["overall"][key]["p50_ms"])
            self.assertEqual(elapsed[94] / 1e6, summary["overall"][key]["p95_ms"])

    def test_recorded_scenarios_against_second_calculation(self):
        import gzip
        traces = {}
        for k in ("json", "txt"):
            with gzip.open(audit.WEATHER / k / "timings.json.gz", "rt") as f:
                traces[k] = json.load(f)["blocks"]
        study, handoff = map(audit.read, audit.MODELS)
        audit.verify_cells(traces, study, handoff)
        for n in range(1, 6):
            self.assertEqual(audit.independently_count(n), handoff["cases_by_width"][str(n)])
        self.assertEqual(audit.histories(traces, "append_ns")["groups_crossing"], 0)
        study["cells"][0]["rules"]["whole"]["denied"] += 1
        with self.assertRaisesRegex(ValueError, "scenario mismatch"):
            audit.verify_cells(traces, study, handoff)
