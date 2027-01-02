"""Failure controls for the one-coordinator lease and the recorded process experiments."""

import hashlib
import json
from pathlib import Path
import shutil
import sqlite3
from tempfile import TemporaryDirectory
import unittest

from agentic_engine.placement import MIB
from agentic_engine.shard_ledger import ObsoleteAttempt, ShardLedger
from experiments.shard_audit import audit, check_observation

ROOT = Path("artifacts/empirical")
FIRST = ROOT / "sprint-4-guests-01"
SECOND = ROOT / "sprint-4-guests-02"


def sample(ticket):
    key = ticket["key"]
    return dict(ticket=ticket, key=key, bins=1 if key % 4 else 48, result=key + 9,
                compute_ns=100, digest=str(key))


class LedgerTests(unittest.TestCase):
    def setUp(self):
        scratch = TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.path = Path(scratch.name)
        self.contract = dict(workers=["vm-a", "vm-b"], credit=2 * MIB,
                             reference=[[str(i), i + 9] for i in range(32)])

    def test_single_writer_and_changed_job(self):
        with ShardLedger(self.path, self.contract):
            with self.assertRaises(BlockingIOError):
                ShardLedger(self.path, self.contract)
        with self.assertRaisesRegex(ValueError, "contract changed"):
            ShardLedger(self.path, dict(self.contract, credit=MIB))

    def test_credit_and_identity_exclusion(self):
        with ShardLedger(self.path, dict(self.contract, credit=MIB)) as book:
            ticket = book.issue(1, 0)
            with self.assertRaisesRegex(ValueError, "budget"):
                book.issue(2, 1)
            for bad in (dict(ticket, job="foreign"), dict(ticket, worker=1), dict(ticket, boot="vm-b"),
                        dict(ticket, attempt=True), dict(ticket, epoch=3)):
                with self.assertRaises(ObsoleteAttempt):
                    book.finish(bad, sample(bad))
            book.finish(ticket, sample(ticket))
            book.issue(2, 1)
            with self.assertRaisesRegex(ValueError, "coverage"):
                book.groups()

    def test_no_overlapping_shard_or_worker(self):
        with ShardLedger(self.path, self.contract) as book:
            ticket = book.issue(0, 0)
            for key, worker in [(0, 1), (2, 0)]:
                with self.assertRaises(sqlite3.IntegrityError):
                    book.issue(key, worker)
            book.finish(ticket, sample(ticket))
            with self.assertRaises(sqlite3.IntegrityError):
                book.issue(0, 1)
            with self.assertRaises(ObsoleteAttempt):
                book.finish(ticket, sample(ticket))

    def test_invalid_result_does_not_consume_lease(self):
        with ShardLedger(self.path, self.contract) as book:
            t = book.issue(0, 0)
            for field, bad in [("key", 5), ("result", 11), ("digest", "00"), ("bins", 1),
                               ("compute_ns", -1), ("ticket", dict(t, job="unknown"))]:
                with self.assertRaises(ValueError):
                    book.finish(t, {**sample(t), field: bad})
            with self.assertRaises(ValueError):
                book.finish(t, sample(t), "disconnected")
            with self.assertRaises(ValueError):
                book.finish(t, sample(t), "lost")
            self.assertFalse(book.accepted())
            book.finish(t, sample(t))

    def test_restart_preserves_accepted_keys_and_fences_prior_ticket(self):
        with ShardLedger(self.path, self.contract) as book:
            done, old = book.issue(0, 0), book.issue(1, 1)
            book.finish(done, sample(done))
        with ShardLedger(self.path, self.contract) as book:
            self.assertEqual(list(book.accepted()), [0])
            retry = book.issue(1, 0)
            self.assertGreater(retry["epoch"], old["epoch"])
            with self.assertRaises(ObsoleteAttempt):
                book.finish(old, sample(old))
            book.finish(retry, sample(retry))
            for key in range(2, 32):
                t = book.issue(key, 1)
                book.finish(t, sample(t))
            self.assertEqual(book.groups(), [[k, MIB, k + 9] for k in range(32)])

    def test_revoked_result_cannot_replace_final_owner(self):
        with ShardLedger(self.path, self.contract) as book:
            old = book.issue(5, 1)
            with self.assertRaisesRegex(ValueError, "revoked"):
                book.record_rejection(old, sample(old))
            book.finish(old, sample(old), "revoked")
            retry = book.issue(5, 0)
            book.finish(retry, sample(retry))
            book.record_rejection(old, sample(old))
            self.assertEqual(book.accepted()[5]["ticket"], retry)
            with self.assertRaisesRegex(ValueError, "late response"):
                book.record_rejection(old, sample(old))

    def test_boundary_audit_rejects_rewritten_commit_and_lease(self):
        for fault in ("restart", "commit"):
            trial = self.path / fault
            shutil.copytree(SECOND / "recovery" / f"0-queue-{fault}", trial)
            check_observation(trial, fault)
            snapshot = trial / "boundary.json"
            data = json.loads(snapshot.read_text())
            if fault == "restart":
                data["rows"][0]["worker"] = 7
            else:
                data["delta"][next(iter(data["delta"]))] = hashlib.sha256(b"changed").hexdigest()
            snapshot.write_text(json.dumps(data))
            with self.assertRaisesRegex(ValueError, "changed"):
                check_observation(trial, fault)

    def test_offline_audits_and_observed_crash_logs(self):
        for root in (FIRST, SECOND):
            result = audit(root, observed=root == SECOND)
            self.assertEqual(result, json.loads((root / "audit.json").read_text()))
            self.assertEqual(result["jobs"], 56)
        self.assertEqual(result["boundary_snapshots"], 16)
        self.assertEqual(len(result["nonempty_stderr"]), 3)
        for name, last in result["nonempty_stderr"].items():
            self.assertTrue(name.endswith("-restart/epoch-1.stderr"))
            self.assertEqual(last, "ValueError: short frame")
