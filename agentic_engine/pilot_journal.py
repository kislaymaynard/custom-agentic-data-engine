"""One locked coordinator with a durable, job-level ownership epoch and decision."""

import fcntl
import json
from pathlib import Path
import sqlite3
import time

from agentic_engine.pilot_verify import encode, identity, require, verify


class Fenced(RuntimeError):
    """This epoch no longer authorizes a result."""


class Journal:
    def __init__(self, root: Path, plan, clock=time.monotonic_ns):
        self.root = root
        self.clock = clock
        self.plan = json.loads(encode(plan))
        self.job = identity(self.plan)
        self.lock = (root / "owner.lock").open("a+")
        self.db = None
        try:
            fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.db = sqlite3.connect(root / "authority.sqlite")
            self.db.row_factory = sqlite3.Row
            self.db.execute("PRAGMA synchronous=FULL")
            self.db.executescript("""
                CREATE TABLE IF NOT EXISTS job (id INTEGER PRIMARY KEY CHECK(id=1), binding TEXT, decision BLOB);
                CREATE TABLE IF NOT EXISTS leases (
                    epoch INTEGER PRIMARY KEY, registrations BLOB, issued_ns INTEGER,
                    deadline_ns INTEGER, state TEXT, closed_ns INTEGER
                );
            """)
            with self.db:
                self.db.execute("INSERT OR IGNORE INTO job VALUES(1,?,NULL)", (self.job,))
                require(self.db.execute("SELECT binding FROM job").fetchone()[0] == self.job, "wrong journal")
                # Monotonic timestamps need not survive a reboot. Never resurrect an active lease.
                self._retire("coordinator_reopened")
        except BaseException:
            self.close()
            raise

    def close(self):
        if self.db:
            self.db.close()
        self.lock.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def _retire(self, reason):
        self.db.execute("UPDATE leases SET state=?,closed_ns=? WHERE state='active'", (reason, self.clock()))

    def decision(self):
        raw = self.db.execute("SELECT decision FROM job").fetchone()[0]
        return json.loads(raw) if raw is not None else None

    def history(self):
        return [{**dict(row), "registrations": json.loads(row["registrations"])}
                for row in self.db.execute("SELECT * FROM leases ORDER BY epoch")]

    def issue(self, registrations, seconds, reason="reassigned"):
        require(type(seconds) is int and 1 <= seconds <= 900, "invalid lease duration")
        require(reason in ("reassigned", "worker_lost", "timeout"), "bad reassignment reason")
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            if self.decision() is not None:
                raise Fenced("already committed")
            self._retire(reason)
            start = self.clock()
            until = start + seconds * 1_000_000_000
            cursor = self.db.execute("INSERT INTO leases VALUES(NULL,?,?,?,'active',NULL)",
                                     (encode(registrations), start, until))
            return cursor.lastrowid, until

    def commit(self, epoch, results):
        raw = encode(results)
        row = self.db.execute("SELECT * FROM leases WHERE epoch=?", (epoch,)).fetchone()
        if row is None or type(epoch) is not int:
            raise Fenced("unknown epoch")
        if row["state"] == "committed":
            previous = self.decision()
            if previous["epoch"] == epoch and encode(previous["results"]) == raw:
                return previous
            raise Fenced("conflicting retry")
        if row["state"] != "active" or self.clock() >= row["deadline_ns"]:
            raise Fenced("stale or expired assignment")
        registrations, results = json.loads(row["registrations"]), json.loads(raw)
        groups = verify(self.plan, epoch, registrations, results)
        report = dict(job=self.job, epoch=epoch, registrations=registrations, results=results, groups=groups)
        encoded = encode(report)
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            # Validate again under the write lock. Verification itself can outlive the lease.
            now = self.clock()
            changed = self.db.execute("""UPDATE leases SET state='committed',closed_ns=?
                WHERE epoch=? AND state='active' AND deadline_ns>?""", (now, epoch, now))
            if changed.rowcount != 1:
                raise Fenced("stale or expired at commit")
            changed = self.db.execute("UPDATE job SET decision=? WHERE decision IS NULL", (encoded,))
            if changed.rowcount != 1:
                raise Fenced("already committed")
        return report
