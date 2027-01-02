"""Measure a bounded file scan, independent block checks and durable summary publication."""

import argparse
from collections import defaultdict, deque
from concurrent.futures import ProcessPoolExecutor
import ctypes
from dataclasses import asdict
import hashlib
import importlib.metadata
import json
import math
import multiprocessing
import os
from pathlib import Path
import platform
import resource
import shutil
import statistics
import subprocess
import sys
import time

from experiments.prepare_weather import BLOCK_ROWS, ROW_BYTES, fingerprint


PUBLISH_BLOCKS = 25
GROUP = ctypes.c_int64 * 6
CAPACITY = 1024
FIELDS = ("records", "missing", "flagged", "accepted", "sum")


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def dump(path, value):
    with path.open("x") as file:
        json.dump(value, file, indent=2, sort_keys=True)
        file.write("\n")


def decode_json(data, first, last):
    require(data[:1] == (b"[" if first else b" "), "bad JSON opening boundary")
    require(data[-2:] == (b"]\n" if last else b",\n"), "bad JSON closing boundary")
    entries = json.loads(b"[" + data[1:-2] + b"]")
    raw = bytearray()
    for obj in entries:
        station, date, element, daily = obj["station"], obj["yyyymm"], obj["element"], obj["daily"]
        if (len(obj) != 4 or len(station) != 11 or len(element) != 4 or len(daily) != 248
                or type(date) is not int or not 100001 <= date <= 999912 or not 1 <= date % 100 <= 12):
            raise ValueError("invalid JSON weather record")
        raw.extend(f"{station}{date}{element}{daily}\n".encode("ascii"))
    return raw


def decode_text(data):
    raw = bytearray()
    for line in data.split(b"\n")[:-1]:
        if (len(line) != 319 or line[:8] != b"station=" or line[19:26] != b"  year="
                or line[30:38] != b"  month=" or line[40:50] != b"  element="
                or line[54:70] != b"  observations=|" or line[-1:] != b"|"):
            raise ValueError("invalid text weather record")
        year, month = line[26:30], line[38:40]
        if not year.isdigit() or not month.isdigit() or year < b"1000" or not b"01" <= month <= b"12":
            raise ValueError("invalid text weather date")
        raw.extend(line[8:19] + year + month + line[50:54] + line[70:318] + b"\n")
    require(data.endswith(b"\n"), "missing final newline")
    return raw


def compile_kernel(directory):
    path = directory / ("weather.dylib" if sys.platform == "darwin" else "weather.so")
    flag = "-dynamiclib" if sys.platform == "darwin" else "-shared"
    subprocess.run(["clang++", "-std=c++17", "-Wall", "-Wextra", "-Werror", "-O3", "-fPIC", flag,
                    "custom_engine/weather_kernel.cpp", "-o", str(path)], check=True)
    return path.resolve()


def init_worker(kernel):
    global reduce_native
    reduce_native = ctypes.CDLL(str(kernel)).weather_reduce
    reduce_native.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p, ctypes.c_size_t]
    reduce_native.restype = ctypes.c_int


def reduce_rows(raw):
    output = (GROUP * CAPACITY)()
    view = (ctypes.c_ubyte * len(raw)).from_buffer(raw)
    length = reduce_native(view, len(raw), output, CAPACITY)
    require(0 < length <= CAPACITY, f"weather kernel error {length}")
    return {group[0].to_bytes(4, "big").decode("ascii"): list(group[1:]) for group in output[:length]}


def rss():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * (1 if sys.platform == "darwin" else 1024)


def scan(path, index, total, digest):
    start = time.perf_counter_ns()
    offset = index * BLOCK_ROWS
    count = min(BLOCK_ROWS, total - offset)
    with path.open("rb") as source:
        source.seek(offset * ROW_BYTES)
        data = source.read(count * ROW_BYTES)
    read = time.perf_counter_ns()
    require(len(data) == count * ROW_BYTES, "incomplete read")
    if path.suffix == ".json":
        raw = decode_json(data, index == 0, offset + count == total)
    else:
        raw = decode_text(data)
    parsed = time.perf_counter_ns()
    require(len(raw) == count * 270 and hashlib.sha256(raw).hexdigest() == digest, "source content or order differs")
    checked = time.perf_counter_ns()
    groups = reduce_rows(raw)
    end = time.perf_counter_ns()
    return {"index": index, "rows": count, "pid": os.getpid(), "peak_rss_bytes": rss(),
            "read_ns": read - start, "parse_ns": parsed - read, "digest_ns": checked - parsed,
            "reduce_ns": end - checked, "worker_ns": end - start}, groups


def reference(directory, manifest):
    path = directory / "reference.tsv"
    require(fingerprint(path) == manifest["files"][path.name]["sha256"], "reference changed")
    expected = defaultdict(dict)
    for line in path.read_text().splitlines():
        number, element, *fields = line.split("\t")
        block = expected[int(number)]
        require(element not in block and len(fields) == 5, "invalid reference group")
        values = list(map(int, fields))
        require(values[0] * 31 == sum(values[1:4]), "invalid slot count")
        block[element] = values
    blocks = math.ceil(manifest["rows"] / BLOCK_ROWS)
    require(list(expected) == list(range(blocks)) and len(manifest["raw_block_sha256"]) == blocks, "block coverage")
    return expected


def events_for(groups, index, digest, seq):
    from custom_engine import Event
    result = []
    for element, values in sorted(groups.items()):
        key = int.from_bytes(element.encode("ascii"), "big")
        payload = json.dumps([index, element, *values[:4], digest], separators=(",", ":"))
        result.append(Event(seq + len(result), key, values[4], 0, payload))
    return result


def consume(pool, workers, path, manifest, expected, engine):
    digests = manifest["raw_block_sha256"]
    pending = deque()
    timing = []
    publications = []
    for index in range(len(digests)):
        while len(pending) < workers * 2 and index + len(pending) < len(digests):
            next_index = index + len(pending)
            pending.append((time.perf_counter_ns(), pool.submit(scan, path, next_index, manifest["rows"], digests[next_index])))
        dispatched, future = pending.popleft()
        info, groups = future.result(timeout=180)
        require(info["index"] == index and groups == expected[index], f"group mismatch in block {index}")
        require(sum(group[0] for group in groups.values()) == info["rows"], "dropped rows")
        batch = events_for(groups, index, digests[index], engine.durable_count)
        engine.append(batch)
        engine.process(len(batch))
        info["dispatch_ns"] = dispatched
        timing.append(info)
        if (index + 1) % PUBLISH_BLOCKS == 0 or index + 1 == len(digests):
            before = time.perf_counter_ns()
            engine.publish()
            published = time.perf_counter_ns()
            engine.checkpoint()
            publications.append({"end_block": index, "publish_ns": published - before,
                                 "checkpoint_ns": time.perf_counter_ns() - published})
            for row in timing[(len(publications) - 1) * PUBLISH_BLOCKS:]:
                row["to_publish_ns"] = published - row.pop("dispatch_ns")
            if (index + 1) % 125 == 0:
                print(path.name, f"{index + 1}/{len(digests)} blocks published", flush=True)
    require(engine.published_count == engine.durable_count == engine.checkpointed_count, "unpublished debt")
    return timing, publications


def check_output(directory, reference_groups, manifest, state, version):
    from custom_engine import DurableEngine
    from custom_engine.delta_source import DeltaSource
    from deltalake import DeltaTable

    totals = defaultdict(lambda: [0] * 5)
    expected = []
    for index, group in reference_groups.items():
        expected.extend(events_for(group, index, manifest["raw_block_sha256"][index], len(expected)))
        for name, values in group.items():
            totals[name] = [left + right for left, right in zip(totals[name], values, strict=True)]
    sums = {int.from_bytes(name.encode("ascii"), "big"): values[4] for name, values in totals.items()}
    require(state == sums, "live state mismatch")
    started = time.perf_counter_ns()
    with DurableEngine(directory) as recovered:
        elapsed = time.perf_counter_ns() - started
        require(recovered.state == sums and recovered.published_count == recovered.durable_count == len(expected), "recovery mismatch")
    table = directory / "delta"
    reader = DeltaTable(str(table.resolve()))
    require(reader.version() == version, "unexpected Delta version")
    actual = sorted(reader.to_pyarrow_table().to_pylist(), key=lambda row: row["seq"])
    require(actual == [asdict(event) for event in expected], "independent Delta rows differ")
    snapshot = DeltaSource(table.resolve(), max_rows=max(65536, len(expected))).snapshot(version)
    require(snapshot.events == tuple(expected), "custom Delta reader differs")
    digest = hashlib.sha256(json.dumps(actual, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return {"summaries": len(actual), "output_sha256": digest, "reopen_ms": elapsed / 1e6,
            "totals": {name: dict(zip(FIELDS, fields)) for name, fields in totals.items()},
            "independent_delta": True, "custom_delta": True, "recovered_state": True}


def percentiles(values):
    ordered = sorted(values)
    return {f"p{rank}": ordered[math.ceil(rank * len(ordered) / 100) - 1] / 1e6 for rank in (50, 95, 99)}


def cpu_seconds():
    usages = [resource.getrusage(who) for who in (resource.RUSAGE_SELF, resource.RUSAGE_CHILDREN)]
    return sum(item.ru_utime + item.ru_stime for item in usages)


def trial(inputs, output, local, kind, workers, kernel):
    from custom_engine import DurableEngine

    output.mkdir()
    manifest = json.loads((inputs / "inputs.json").read_text())
    path = inputs / f"weather.{kind}"
    size = path.stat().st_size
    require(size == manifest["rows"] * ROW_BYTES == manifest["files"][path.name]["bytes"], "unexpected input size")
    expected = reference(inputs, manifest)
    cpu_start = cpu_seconds()
    start = time.perf_counter_ns()
    with DurableEngine(local) as engine:
        with ProcessPoolExecutor(max_workers=workers, mp_context=multiprocessing.get_context("spawn"),
                                 initializer=init_worker, initargs=(kernel,)) as pool:
            blocks, publications = consume(pool, workers, path, manifest, expected, engine)
        state = engine.state
        counters = engine.counters
    seconds = (time.perf_counter_ns() - start) / 1e9
    cpu = cpu_seconds() - cpu_start
    peak = rss()
    pids = sorted({item["pid"] for item in blocks})
    require(sum(row["rows"] for row in blocks) == manifest["rows"], "coverage mismatch")
    checks = check_output(local, expected, manifest, state, len(publications))
    result = {"format": kind, "workers": workers, "observed_workers": len(pids), "rows": manifest["rows"], "input_bytes": size,
              "seconds": seconds, "decimal_MB_per_s": size / 1e6 / seconds, "records_per_s": manifest["rows"] / seconds,
              "cpu_seconds": cpu, "avg_cpu_cores": cpu / seconds, "coordinator_peak_rss_bytes": peak,
              "worker_peak_rss_bytes": {pid: max(row["peak_rss_bytes"] for row in blocks if row["pid"] == pid) for pid in pids},
              "service_ms": percentiles(row["worker_ns"] for row in blocks),
              "dispatch_to_publish_ms": percentiles(row["to_publish_ns"] for row in blocks),
              "sum_worker_seconds": {key: sum(row[key] for row in blocks) / 1e9 for key in ("read_ns", "parse_ns", "digest_ns", "reduce_ns")},
              "delta_commits": len(publications), "engine": counters, "checks": checks}
    dump(output / "timings.json", {"blocks": blocks, "publications": publications})
    dump(output / "result.json", result)
    print(kind, workers, f"{seconds:.3f}s {result['decimal_MB_per_s']:.2f} MB/s", "verified", flush=True)


def run(arguments):
    output, local, inputs = arguments.output, arguments.local, arguments.inputs
    output.mkdir(parents=True, exist_ok=False)
    local.mkdir(parents=True, exist_ok=False)
    manifest = json.loads((inputs / "inputs.json").read_text())
    require(manifest["block_rows"] == BLOCK_ROWS and manifest["row_bytes"] == ROW_BYTES, "incompatible layout")
    for filename, info in manifest["files"].items():
        require(filename in {"weather.json", "weather.txt", "reference.tsv"}, "unknown input")
        require(fingerprint(inputs / filename) == info["sha256"], f"input changed: {filename}")
    for path, digest in manifest["code"].items():
        require(fingerprint(Path(path)) == digest, "preparation code changed")
    shutil.copyfile(inputs / "inputs.json", output / "inputs.json")
    kernel = compile_kernel(local)
    paths = [Path("experiments/weather_benchmark.py"), Path("custom_engine/weather_kernel.cpp"),
             *sorted(Path("custom_engine").glob("*.py")), Path("pyproject.toml"), Path("uv.lock")]
    dump(output / "run.json", {"utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
         "python": sys.version, "platform": platform.platform(), "cpus": os.cpu_count(), "sequence": arguments.sequence,
         "packages": {name: importlib.metadata.version(name) for name in ("pyarrow", "deltalake")},
         "publish_blocks": PUBLISH_BLOCKS, "sha256": {str(path): fingerprint(path) for path in paths},
         "scope": "scan, raw digest check, keyed reduction, reference comparison, durable block summaries and process shutdown"})
    results = []
    for index, spec in enumerate(arguments.sequence.split(","), 1):
        kind, workers = spec.split(":")
        require(kind in ("json", "txt") and workers in ("1", "2", "4", "6"), "bad trial specification")
        name = f"{index:02}-{kind}-{workers}"
        command = [sys.executable, "-m", "experiments.weather_benchmark", "--inputs", str(inputs),
                   "--output", str(output / name), "--local", str(local / name), "--child", str(kernel), "--sequence", spec]
        subprocess.run(command, check=True)
        result = json.loads((output / name / "result.json").read_text())
        require(not results or result["checks"]["output_sha256"] == results[0]["checks"]["output_sha256"], "outputs differ")
        results.append(result)
    summary = {}
    for spec in sorted(set(arguments.sequence.split(","))):
        chosen = [row for row in results if f"{row['format']}:{row['workers']}" == spec]
        metrics = ("seconds", "decimal_MB_per_s", "records_per_s", "avg_cpu_cores", "coordinator_peak_rss_bytes")
        summary[spec] = {key: statistics.median(row[key] for row in chosen) for key in metrics}
        summary[spec]["runs"] = len(chosen)
    dump(output / "summary.json", {"verified_runs": len(results), "output_sha256": results[0]["checks"]["output_sha256"],
                                   "medians": summary})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inputs", type=Path, required=True)
    parser.add_argument("--local", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--sequence", default="txt:4,json:4,json:4,txt:4")
    parser.add_argument("--child", type=Path)
    args = parser.parse_args()
    if args.child:
        file_type, parallelism = args.sequence.split(":")
        trial(args.inputs, args.output, args.local, file_type, int(parallelism), args.child)
    else:
        run(args)
