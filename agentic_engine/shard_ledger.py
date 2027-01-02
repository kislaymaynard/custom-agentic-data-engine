"""Single-coordinator ledger for the bounded shard-retry experiment."""

from contextlib import contextmanager
import fcntl
import json
import sqlite3
import time

from agentic_engine.pilot_verify import encode, identity, require
from agentic_engine.placement import MIB


class ObsoleteAttempt(RuntimeError):
    """The job, worker or generation no longer owns the assignment."""


class ShardLedger:
    def __init__(self, root, contract):
        self.job = identity(contract)
        self.boots = tuple(contract["workers"])
        self.cap = contract["credit"]
        self.expected = tuple(tuple(r) for r in contract["reference"])
        self.service_ns = 0
        require(self.cap in (MIB, 2 * MIB) and len(self.expected) == 32, "invalid work budget")
        self.lock = (root / "ledger.lock").open("a+")
        self.db = None
        try:
            fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.db = sqlite3.connect(root / "shards.sqlite")
            self.db.row_factory = sqlite3.Row
            self.db.execute("PRAGMA synchronous=FULL")
            self.db.executescript("""
                CREATE TABLE IF NOT EXISTS job (
                    id INTEGER PRIMARY KEY CHECK(id=1), binding TEXT NOT NULL, epoch INTEGER NOT NULL);
                CREATE TABLE IF NOT EXISTS attempt (
                    id INTEGER PRIMARY KEY, shard INTEGER NOT NULL, worker INTEGER NOT NULL,
                    epoch INTEGER NOT NULL, issued INTEGER NOT NULL, closed INTEGER,
                    state TEXT NOT NULL, response BLOB, rejected INTEGER);
                CREATE UNIQUE INDEX IF NOT EXISTS single_owner ON attempt(shard)
                    WHERE state IN ('active','accepted');
                CREATE UNIQUE INDEX IF NOT EXISTS single_frame ON attempt(worker) WHERE state='active';
            """)
            with self.change():
                self.db.execute("INSERT OR IGNORE INTO job VALUES(1,?,0)", (self.job,))
                binding, epoch = self.db.execute("SELECT binding,epoch FROM job").fetchone()
                require(binding == self.job, "contract changed")
                self.epoch = epoch + 1
                self.db.execute("UPDATE job SET epoch=?", (self.epoch,))
                self.db.execute("UPDATE attempt SET state='restart',closed=? WHERE state='active'",
                                (time.monotonic_ns(),))
        except BaseException:
            self.close()
            raise

    @contextmanager
    def change(self):
        start = time.monotonic_ns()
        try:
            with self.db:
                self.db.execute("BEGIN IMMEDIATE")
                yield
        finally:
            self.service_ns += time.monotonic_ns() - start

    def close(self):
        if self.db is not None:
            self.db.close()
        self.lock.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def accepted(self):
        rows = self.db.execute("SELECT shard,response FROM attempt WHERE state='accepted' ORDER BY shard")
        return {k: json.loads(payload) for k, payload in rows}

    def issue(self, key, worker):
        require(type(key) is int and 0 <= key < 32 and type(worker) is int and worker in (0, 1)
                and worker < len(self.boots), "invalid dispatch")
        with self.change():
            count = self.db.execute("SELECT count(*) FROM attempt WHERE state='active'").fetchone()[0]
            require((count + 1) * MIB <= self.cap, "byte budget exceeded")
            row = self.db.execute("INSERT INTO attempt(shard,worker,epoch,issued,state) VALUES(?,?,?,?,'active')",
                                  (key, worker, self.epoch, time.monotonic_ns()))
            return dict(job=self.job, epoch=self.epoch, attempt=row.lastrowid,
                        key=key, worker=worker, boot=self.boots[worker])

    def check(self, ticket, response, receipt=False):
        key = ticket["key"]
        sha, value = self.expected[key]
        require(encode(response["ticket"]) == encode(ticket) and type(response["key"]) is int
                and response["key"] == key and response["digest"] == sha
                and response["bins"] == (48 if key % 4 == 0 else 1)
                and type(response["compute_ns"]) is int and response["compute_ns"] > 0,
                "invalid receipt")
        if receipt:
            require("result" not in response, "unexpected result in loss receipt")
        else:
            require(type(response["result"]) is int and response["result"] == value, "wrong result")

    def finish(self, ticket, response, state="accepted"):
        require(state in ("accepted", "lost", "revoked", "disconnected"), "invalid outcome")
        with self.change():
            row = self.db.execute("SELECT * FROM attempt WHERE id=?", (ticket["attempt"],)).fetchone()
            if row is None or row["state"] != "active" or row["epoch"] != self.epoch or encode(ticket) != encode(dict(
                    job=self.job, epoch=self.epoch, attempt=row["id"], key=row["shard"],
                    worker=row["worker"], boot=self.boots[row["worker"]])):
                raise ObsoleteAttempt("retired or foreign assignment")
            if state == "disconnected":
                require(response is None, "disconnect with a result")
            else:
                self.check(ticket, response, receipt=state == "lost")
            self.db.execute("UPDATE attempt SET state=?,closed=?,response=? WHERE id=?",
                            (state, time.monotonic_ns(), encode(response), row["id"]))

    def record_rejection(self, ticket, response):
        """Record a verified late response only after finish has refused to accept it."""
        row = self.db.execute("SELECT state FROM attempt WHERE id=?", (ticket["attempt"],)).fetchone()
        require(row is not None and row[0] == "revoked", "expected a revoked ticket")
        try:
            self.finish(ticket, response)
        except ObsoleteAttempt:
            with self.change():
                cursor = self.db.execute("""UPDATE attempt SET rejected=? WHERE id=? AND state='revoked'
                                         AND response=? AND rejected IS NULL""",
                                         (time.monotonic_ns(), ticket["attempt"], encode(response)))
                require(cursor.rowcount == 1 and response["ticket"] == ticket, "wrong late response")
            return
        raise RuntimeError("stale result accepted")

    def groups(self):
        results = self.accepted()
        require(list(results) == list(range(32)), "incomplete coverage")
        for key, response in results.items():
            require(response["ticket"]["key"] == key, "changed key")
            self.check(response["ticket"], response)
        return [[key, MIB, response["result"]] for key, response in results.items()]
