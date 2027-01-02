"""Slot B disconnects while A is still waiting in accept(). No SSH server is needed."""

import json
import os
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from agentic_engine.pilot import Worker, attempt
from agentic_engine.pilot_journal import Journal


class DisconnectTests(unittest.TestCase):
    def test_second_worker_eof_is_seen_before_first_workers_deadline(self):
        class PipeWorker(Worker):
            def __init__(self, stack, host, path, source):
                self.host = host
                self.cert = "unused"
                fd, out = os.pipe()
                stream = stack.enter_context(os.fdopen(fd, "rb", buffering=0))
                self.process = SimpleNamespace(stdout=stream, wait=lambda timeout: 255 if host == "b" else None)
                if host == "a":
                    os.write(out, b'{"port":9443,"type":"ready"}\n')
                    stack.callback(os.close, out)  # retain a silent, open channel
                else:
                    os.close(out)

            def send(self, task):
                pass

            def register(self, deadline):
                return {"session": self.host * 32, "host": self.host, "pid": 100, "boot": self.host}

        plan = dict(bytes=4096, seed=101, transport="ssh", coordinator_boot="c", lease_seconds=1,
                    address="10.0.0.1", port=9443)
        with tempfile.TemporaryDirectory() as tmp, Journal(Path(tmp), plan) as journal:
            with patch("agentic_engine.pilot.Worker", PipeWorker):
                epoch, results, survivor = attempt(journal, ["a", "b"], "", "reassigned", "none")
            self.assertEqual((epoch, results, survivor), (1, None, 0))
            trace = [json.loads(line) for line in (Path(tmp) / "trace.jsonl").read_text().splitlines()]
            self.assertEqual(trace[-1]["error"], "EOFError")
            self.assertLess(trace[-1]["ns"], trace[0]["deadline_ns"])
            self.assertIsNone(journal.decision())
