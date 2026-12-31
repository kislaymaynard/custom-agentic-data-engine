import argparse
import hashlib
import importlib.metadata
import json
from pathlib import Path
import platform
import random
import statistics
import tempfile
import time

from custom_engine.engine import DurableEngine, Event
from experiments.benchmark import normalized_state, verify_table, write_json


def measure(records: int, seed: int, replay_records: int) -> dict:
    generator = random.Random(seed)
    events = [Event(sequence, sequence % 257, generator.randint(-10, 10), sequence, "r" * 128) for sequence in range(records)]
    expected = {}
    for event in events:
        expected[event.key] = expected.get(event.key, 0) + event.value
    with tempfile.TemporaryDirectory(prefix="custom-engine-recovery-") as temporary:
        root = Path(temporary)
        engine = DurableEngine(root)
        cut = records - replay_records
        for start in range(0, cut, 1024):
            engine.append(events[start:min(start + 1024, cut)])
        engine.process(cut)
        engine.checkpoint()
        engine.append(events[cut:])
        engine.process(replay_records)
        engine.publish()
        engine.close()
        wal_bytes = (root / "wal.jsonl").stat().st_size
        started = time.perf_counter_ns()
        recovered = DurableEngine(root)
        elapsed_ns = time.perf_counter_ns() - started
        if normalized_state(recovered.state) != normalized_state(expected):
            raise AssertionError("Recovery scaling probe failed aggregate equality")
        if recovered.checkpointed_count != cut or recovered.processed_count != records:
            raise AssertionError("Recovery scaling probe did not preserve the intended checkpoint/replay gap")
        oracle = verify_table(recovered.table_path, events)
        recovered.close()
    return {"records": records, "seed": seed, "replay_records": replay_records, "state_keys": 257, "wal_bytes": wal_bytes, "reopen_replay_ms": elapsed_ns / 1e6, "oracle": oracle}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--sizes", default="1024,8192,32768")
    parser.add_argument("--seeds", default="101,202,303")
    parser.add_argument("--replay-records", type=int, default=128)
    arguments = parser.parse_args()
    sizes = [int(value) for value in arguments.sizes.split(",")]
    seeds = [int(value) for value in arguments.seeds.split(",")]
    if arguments.output.exists():
        parser.error("Choose a new output path to preserve earlier evidence")
    if not sizes or not seeds or arguments.replay_records <= 0 or min(sizes) <= arguments.replay_records:
        parser.error("Each size must exceed a positive replay-record count")
    cases = [(records, seed) for seed in seeds for records in random.Random(seed).sample(sizes, len(sizes))]
    evidence = {"scope": "same-process warm-cache engine reopen; constant 128-row replay by default; no failure detection or cold/object-store startup", "python": platform.python_version(), "platform": platform.platform(), "packages": {name: importlib.metadata.version(name) for name in ("pyarrow", "deltalake")}, "cases": [], "source_sha256": {str(path): hashlib.sha256(path.read_bytes()).hexdigest() for path in (Path(__file__), Path("custom_engine/engine.py"), Path("experiments/benchmark.py"))}}
    for records, seed in cases:
        result = measure(records, seed, arguments.replay_records)
        evidence["cases"].append(result)
        write_json(arguments.output, evidence)
        print(f'{records} retained / {arguments.replay_records} replay / seed {seed}: {result["reopen_replay_ms"]:.2f}ms', flush=True)
    evidence["summary"] = [{"records": records, "mean_reopen_replay_ms": statistics.mean(result["reopen_replay_ms"] for result in evidence["cases"] if result["records"] == records), "trials": sum(result["records"] == records for result in evidence["cases"])} for records in sizes]
    write_json(arguments.output, evidence)


if __name__ == "__main__":
    main()
