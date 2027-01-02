from dataclasses import asdict
import hashlib
import importlib.util
import json
from pathlib import Path
import shutil
import tempfile
import unittest

from experiments.prepare_replay import replay_file
from experiments import audit_replay
from experiments import weather_stream as stream


class WeatherStreamTests(unittest.TestCase):
    def test_json_seams_preserve_one_array_and_size(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "in.json"
            source.write_bytes(b'[{"x":1},\n {"x":2}]\n')
            target = source.with_name("out.json")
            size = source.stat().st_size
            info = replay_file(source, target, size, stream.fingerprint(source), 3)
            self.assertEqual(json.loads(target.read_bytes()), [{"x": 1}, {"x": 2}] * 3)
            self.assertEqual(info, {"bytes": size * 3, "sha256": stream.fingerprint(target)})
            with self.assertRaises(FileExistsError):
                replay_file(source, target, size, stream.fingerprint(source), 1)
            with self.assertRaisesRegex(ValueError, "digest mismatch"):
                replay_file(source, target.with_name("bad.json"), size, "invalid", 2)

    def test_lag_requires_consecutive_on_time_blocks(self):
        rows = [{"index": i, "scheduled_ns": 10*i, "dispatch_ns": 10*i + lag}
                for i, lag in enumerate([0, 0, 90, 5, 11, 10, 0, 9])]
        self.assertEqual(stream.recovery(rows, 1, 10, 3), 5)
        self.assertIsNone(stream.recovery(rows, 0, 10, 4))

    def test_invalid_plan(self):
        with self.assertRaisesRegex(ValueError, "order"):
            stream.Plan().validate(4500)
        with self.assertRaisesRegex(ValueError, "commit"):
            stream.Plan(pressure_end=1576).validate(6250)

    @unittest.skipUnless(shutil.which("clang++"), "requires clang++")
    def test_exit_replays_one_block_and_commits_each_position_once(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            kernel = stream.bench.compile_kernel(root)
            day = b"   -2  X" + b"-9999   " * 30
            raw = b"ACW00011604202402TMIN" + day + b"\n"
            line = b"station=ACW00011604  year=2024  month=02  element=TMIN  observations=|" + day + b"|\n"
            n = stream.BLOCK_ROWS
            path = root / "weather.txt"
            with path.open("xb") as data:
                for _ in range(5):
                    data.write(line * n)
            hashes = [hashlib.sha256(raw * n).hexdigest()]
            expected = {0: {"TMIN": [n, 30*n, 0, n, -2*n]}}
            plan = stream.Plan(1_000_000, 2, 1, 2, 3, 1)
            job = stream.Replay(plan, path, 5*n, hashes, expected, kernel, root)
            state, stats = job.run(root / "engine")
            self.assertEqual([row["index"] for row in job.blocks], list(range(5)))
            self.assertEqual([row["readers"] for row in job.blocks], [2, 1, 2, 2, 2])
            self.assertEqual(job.failure["exit_code"], stream.EXIT)
            self.assertEqual(job.failure["index"], 3)
            metrics = stream.metrics(job.blocks, job.commits, job.failure, plan, stats["elapsed_ns"])
            self.assertEqual(metrics["bytes_with_retry"], 6 * stream.BLOCK_BYTES)
            self.assertGreater(metrics["worker_loss_ms"]["append"], 0)
            detail = {"blocks": job.blocks, "failure": job.failure, "commits": job.commits}
            run = {"plan": asdict(plan), "reader_credit_bytes": stream.CREDIT, "block_bytes": stream.BLOCK_BYTES}
            report = audit_replay.timeline(detail, run, {**metrics, **stats}, 5)
            self.assertEqual(report["verified_blocks"], 5)
            with self.assertRaisesRegex(ValueError, "retry process"):
                altered = {**job.failure, "replacement_pid": job.failure["pid"]}
                audit_replay.timeline({**detail, "failure": altered}, run, {**metrics, **stats}, 5)
            with self.assertRaisesRegex(ValueError, "order"):
                altered = [job.blocks[0], *job.blocks[:1], *job.blocks[2:]]
                audit_replay.timeline({**detail, "blocks": altered}, run, {**metrics, **stats}, 5)
            if importlib.util.find_spec("deltalake"):
                checks = stream.check(root / "engine", state, expected, hashes, 5, 5)
                self.assertEqual(checks["summaries"], 5)
                self.assertEqual(checks["counts"]["accepted"], 5*n)
