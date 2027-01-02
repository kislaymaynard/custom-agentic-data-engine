"""Measure actual file copy, synchronization and byte verification on the local fixture."""

import argparse
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import random
import shutil
import sys
import tempfile
from time import perf_counter_ns

SIZE = 400_000_000
CHUNK = 4_000_000
SEED = 20270101
LIMITS = (200, 252, 300, 500)
META = Path("artifacts/empirical/weather-100gb-01/inputs.json")
PLAN = Path("docs/evidence-audit-plan.md")


def fingerprint(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def save(path, value):
    with path.open("x") as f:
        json.dump(value, f, indent=2, sort_keys=True)
        f.write("\n")


def index_input(path, meta):
    if meta["bytes"] != 25 * SIZE or path.stat().st_size != meta["bytes"]:
        raise ValueError("wrong file size")
    whole = hashlib.sha256()
    segments = []
    with path.open("rb") as source:
        for _ in range(25):
            segment = hashlib.sha256()
            for _ in range(SIZE // CHUNK):
                block = source.read(CHUNK)
                if len(block) != CHUNK:
                    raise ValueError("incomplete source")
                whole.update(block)
                segment.update(block)
            segments.append(segment.hexdigest())
    if whole.hexdigest() != meta["sha256"]:
        raise ValueError("unverified source")
    return segments


def transfer(source, destination, offset, replica_bytes, buffer):
    view = memoryview(buffer)
    start = perf_counter_ns()
    with source.open("rb", buffering=0) as reader, destination.open("xb", buffering=0) as writer:
        reader.seek(offset)
        remaining = replica_bytes
        while remaining:
            n = reader.readinto(view[:min(len(view), remaining)])
            if not n:
                raise ValueError("early EOF")
            if writer.write(view[:n]) != n:
                raise OSError("partial write")
            remaining -= n
        copied = perf_counter_ns()
        os.fsync(writer.fileno())
    directory = os.open(destination.parent, os.O_RDONLY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)
    synced = perf_counter_ns()
    got = fingerprint(destination)
    finished = perf_counter_ns()
    return {"write_ns": copied - start, "synced_ns": synced - start, "verified_ns": finished - start,
            "bytes": destination.stat().st_size, "sha256": got}


def schedule():
    order = [(k, i) for k in ("json", "txt") for i in range(25)]
    random.Random(SEED).shuffle(order)
    return [(r, k, i) for r, seq in enumerate((order, reversed(order)), 1) for k, i in seq]


def stats(rows):
    if [(r["pass"], r["format"], r["index"]) for r in rows] != schedule():
        raise ValueError("incomplete or reordered trials")
    if any(not r["matched"] or r["bytes"] != SIZE or not
           0 < r["write_ns"] <= r["synced_ns"] <= r["verified_ns"] for r in rows):
        raise ValueError("invalid measurement")

    def describe(observations):
        result = {"n": len(observations)}
        for key in ("write_ns", "synced_ns", "verified_ns"):
            values = sorted(r[key] for r in observations)
            result[key] = {"within_ms": {str(ms): sum(v <= ms * 1_000_000 for v in values) for ms in LIMITS},
                           "p50_ms": values[math.ceil(len(values) * 0.5) - 1] / 1e6,
                           "p95_ms": values[math.ceil(len(values) * 0.95) - 1] / 1e6,
                           "min_ms": values[0] / 1e6, "max_ms": values[-1] / 1e6}
        return result

    pairs = zip(rows[:50], reversed(rows[50:]), strict=True)
    changes = [abs(a["verified_ns"] - b["verified_ns"]) for a, b in pairs]
    return {"overall": describe(rows),
            "pass_format": {f"{p}-{k}": describe([r for r in rows if r["pass"] == p and r["format"] == k])
                            for p in (1, 2) for k in ("json", "txt")},
            "paired_absolute_change_ms": {"median_nearest_rank": sorted(changes)[24] / 1e6,
                                          "max": max(changes) / 1e6},
            "verdict_252ms": "observed_miss" if any(r["verified_ns"] > 252_000_000 for r in rows)
            else "no_miss_observed"}


def run(inputs, output):
    output.mkdir(parents=True, exist_ok=False)
    if shutil.disk_usage(inputs.parent).free < 4 * SIZE:
        raise OSError("insufficient temporary space")
    metadata = json.loads(META.read_text())["files"]
    paths = {k: inputs / f"weather.{k}" for k in ("json", "txt")}
    segments = {k: index_input(p, metadata[p.name]) for k, p in paths.items()}
    save(output / "manifest.json", {
        "started_utc": datetime.now(timezone.utc).isoformat(), "python": sys.version, "host": platform.platform(),
        "seed": SEED, "block_bytes": SIZE, "buffer_bytes": CHUNK, "segment_sha256": segments,
        "source_sha256": {str(p): fingerprint(p) for p in (Path("experiments/copy_evidence.py"), PLAN, META)},
        "source_files": {p.name: metadata[p.name] for p in paths.values()}})
    rows = []
    buffer = bytearray(CHUNK)
    with tempfile.TemporaryDirectory(dir=inputs.parent, prefix="copy-study-") as tmp, (output / "trials.jsonl").open("x") as log:
        for trial, (rep, kind, index) in enumerate(schedule(), 1):
            target = Path(tmp) / f"copy-{trial}"
            record = {"trial": trial, "format": kind, "index": index, "pass": rep}
            try:
                record.update(transfer(paths[kind], target, index * SIZE, SIZE, buffer))
                record["matched"] = record["bytes"] == SIZE and record["sha256"] == segments[kind][index]
                if not record["matched"]:
                    raise ValueError("corrupt copy")
            except Exception as error:
                record["error"] = str(error)
                raise
            finally:
                log.write(json.dumps(record) + "\n")
                log.flush()
            target.unlink()
            rows.append(record)
            if trial % 10 == 0:
                print(f"{trial} verified copies", flush=True)
    result = stats(rows)
    result["trace_sha256"] = fingerprint(output / "trials.jsonl")
    save(output / "summary.json", result)
    print(json.dumps(result["overall"]))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inputs", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    options = parser.parse_args()
    run(options.inputs, options.output)
