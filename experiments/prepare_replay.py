"""Materialize matched weather replay files, preserving a single JSON array."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import time

from experiments.weather_benchmark import BLOCK_ROWS, ROW_BYTES, dump, fingerprint, reference, require


def replay_file(source, destination, size, expected_hash, copies):
    require(copies > 0 and size > 0 and size == source.stat().st_size, "invalid replay size")
    require(source.suffix in (".json", ".txt"), "unknown format")
    digest = hashlib.sha256()
    with destination.open("xb") as target:
        for cycle in range(copies):
            original = hashlib.sha256()
            with source.open("rb") as reader:
                remaining = size
                while remaining:
                    buf = bytearray(reader.read(min(remaining, BLOCK_ROWS * ROW_BYTES)))
                    require(buf, "truncated source")
                    original.update(buf)
                    if source.suffix == ".json":
                        if remaining == size:
                            require(buf[:1] == b"[", "invalid source opening")
                            if cycle:
                                buf[0] = ord(" ")
                        if remaining == len(buf):
                            require(buf[-2:] == b"]\n", "invalid source closing")
                            if cycle + 1 < copies:
                                buf[-2] = ord(",")
                    digest.update(buf)
                    require(target.write(buf) == len(buf), "short write")
                    remaining -= len(buf)
            require(original.hexdigest() == expected_hash, "base input digest mismatch")
            print(source.name, f"{cycle + 1}/{copies} cycles written", flush=True)
        target.flush()
        os.fsync(target.fileno())
    require(destination.stat().st_size == size * copies, "wrong output size")
    return {"sha256": digest.hexdigest(), "bytes": size * copies}


def prepare(inputs, output, copies):
    base = json.loads((inputs / "inputs.json").read_text())
    require(base["block_rows"] == BLOCK_ROWS and base["row_bytes"] == ROW_BYTES
            and base["rows"] % BLOCK_ROWS == 0, "need complete source blocks")
    reference(inputs, base)
    size = base["rows"] * ROW_BYTES
    output.mkdir(parents=True, exist_ok=False)
    require(shutil.disk_usage(output).free > 2 * size * copies + 40 * 2**30, "insufficient free space")
    files = {}
    started = time.monotonic()
    for name in ("weather.json", "weather.txt"):
        files[name] = replay_file(inputs / name, output / name, size, base["files"][name]["sha256"], copies)
    for name in ("inputs.json", "reference.tsv"):
        shutil.copyfile(inputs / name, output / name)
    dump(output / "replay.json", {
        "cycles": copies, "base_manifest_sha256": fingerprint(inputs / "inputs.json"),
        "files": files, "materialization_seconds": time.monotonic() - started,
        "created_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "generator_sha256": fingerprint(Path(__file__)),
    })


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inputs", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--cycles", type=int, default=10)
    args = parser.parse_args()
    prepare(args.inputs, args.output, args.cycles)
