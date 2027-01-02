from copy import deepcopy
from io import BytesIO
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from agentic_engine.pilot import run
from agentic_engine.pilot_verify import check_directory, verify
from agentic_engine.pilot_worker import BLOCK, FRAME, ROW, take_frame


class ShuffleTests(unittest.TestCase):
    def test_reject_wrong_session_sequence_alignment_and_truncation(self):
        tag = b"a" * 32
        row = bytes(range(256))
        header = FRAME.pack(tag, 3, len(row))
        self.assertEqual(take_frame(BytesIO(header + row), tag, 3), row)
        self.assertEqual(take_frame(BytesIO(FRAME.pack(tag, 3, 0)), tag, 3), b"")
        for malformed in (FRAME.pack(b"b" * 32, 3, len(row)), FRAME.pack(tag, 4, len(row)),
                          FRAME.pack(tag, 3, 255), FRAME.pack(tag, 3, (BLOCK + 1) * ROW.size)):
            with self.assertRaises(ValueError):
                take_frame(BytesIO(malformed + row), tag, 3)
        for short in (header[:-1], header + row[:-1]):
            with self.assertRaises(EOFError):
                take_frame(BytesIO(short), tag, 3)

    def test_stable_and_adaptive_exchange(self):
        with tempfile.TemporaryDirectory() as tmp:
            records = {}
            for policy in ("key", "stripe", "adaptive"):
                location = Path(tmp) / policy
                report = run(location, size=4 * 2**20, policy=policy, profile="hot")
                self.assertEqual(check_directory(location)["verified_rows"], 16384)
                records[policy] = report
                a, b = report["results"]
                self.assertEqual(a["exchange"]["sent"], b["exchange"]["received"])
                self.assertEqual(sum(item["exchange"]["sent"]["bytes"] for item in (a,b)), 2**21)
            self.assertEqual(records["stripe"]["groups"], records["key"]["groups"])
            self.assertEqual(records["adaptive"]["groups"], records["key"]["groups"])
            self.assertEqual(records["stripe"]["results"][0]["loads"], [4096, 4096])
            self.assertEqual(records["key"]["results"][0]["loads"], [7168, 7168])
            adaptive = records["adaptive"]["results"][0]
            self.assertEqual(adaptive["loads"], [7168, 4080])
            self.assertEqual(adaptive["selected_keys"], 1)

    def test_contradictory_receipts_and_stale_results(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "paired"
            report = run(root, size=2**21, policy="key", profile="uniform")
            plan = json.loads((root / "plan.json").read_text())
            with patch("agentic_engine.shuffle_verify.merge_partials", return_value=[]):
                with self.assertRaisesRegex(ValueError, "incorrect partial merge"):
                    verify(plan, 1, report["registrations"], report["results"])
            for field in ("source", "retained", "wire", "memory", "aggregate", "load", "epoch"):
                with self.subTest(field=field):
                    a, b = deepcopy(report["results"])
                    if field == "source":
                        a["input_sha256"] = "bad"
                    elif field == "retained":
                        a["retained_sha256"] = "bad"
                    elif field == "wire":
                        a["exchange"]["sent"]["sha256"] = b["exchange"]["received"]["sha256"] = "bad"
                    elif field == "memory":
                        a["choices_sha256"] = "bad"
                    elif field == "aggregate":
                        b["groups"][0][2] += 1
                    elif field == "load":
                        b["loads"][0] += 1
                    else:
                        a["epoch"] += 1
                    with self.assertRaises(ValueError):
                        verify(plan, 1, report["registrations"], [a, b])

    def test_incomplete_or_unsafe_contract(self):
        with tempfile.TemporaryDirectory() as tmp:
            for invalid in (dict(policy="key"), dict(profile="hot"),
                            dict(profile="hot", policy="key", size=2**21 + 1),
                            dict(profile="hot", policy="stripe", workers=1),
                            dict(profile="hot", policy="stripe", fault="worker-exit")):
                with self.assertRaises(ValueError):
                    run(Path(tmp) / "unused", **invalid)
