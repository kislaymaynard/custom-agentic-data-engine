"""Offline source-stage study for pre-existing, immutable, append-only backlogs."""

import argparse
from dataclasses import asdict, replace
import hashlib
import importlib.metadata
import itertools
import json
from pathlib import Path
import platform
import random
import statistics
import sys
import tempfile
import time

from custom_engine import DurableEngine, Event
from custom_engine.delta_source import DeltaChanges, DeltaSource, UnsupportedSource


POLICIES = ("individual", "cached", "all", "doubling", "constrained")
VERSIONS = 32
ROWS = 256
SEEDS = range(1601, 1606)
LIMIT = 4


def require(condition, reason):
    if not condition:
        raise AssertionError(reason)


def schedule(sizes, policy):
    """Return one-based indices of group endpoints, in request order."""
    if not sizes or any(type(size) is not int or size <= 0 for size in sizes) or sorted(sizes) != list(sizes):
        raise ValueError("expected positive nondecreasing prefix lengths")
    count = len(sizes)
    if policy == "doubling":
        ends = []
        offset = 0
        while offset < count:
            bound = 2 * sizes[offset]
            while offset < count and sizes[offset] <= bound:
                offset += 1
            ends.append(offset)
        return ends
    if policy != "constrained":
        raise ValueError("unknown size-aware policy")
    costs = [0]
    parent = [None]
    for end, size in enumerate(sizes, 1):
        cost, previous = min(
            (costs[start] + size, start)
            for start in range(end)
            if costs[start] + size <= LIMIT * sizes[start]
        )
        costs.append(cost)
        parent.append(previous)
    endpoints = []
    while count:
        endpoints.append(count)
        count = parent[count]
    return endpoints[::-1]


def partition_cost(sizes, endpoints):
    start = 0
    total = 0
    for end in endpoints:
        require(start < end <= len(sizes), "invalid partition")
        total += sizes[end - 1]
        if any(total > LIMIT * size for size in sizes[start:end]):
            return None
        start = end
    require(start == len(sizes), "incomplete partition")
    return total


def exhaustive_check():
    cases = 0
    for length in range(1, 9):
        for sizes in itertools.combinations_with_replacement((1, 2, 3, 8, 21), length):
            best = sum(sizes) + 1
            for mask in range(1 << (length - 1)):
                ends = [index for index in range(1, length) if mask & (1 << (index - 1))]
                cost = partition_cost(sizes, ends + [length])
                if cost is not None:
                    best = min(best, cost)
            exact = partition_cost(sizes, schedule(sizes, "constrained"))
            simple = partition_cost(sizes, schedule(sizes, "doubling"))
            require(simple is not None and best == exact <= simple, "schedule disagrees with enumeration")
            cases += 1
    return cases


class MeteredReader(DeltaSource):
    """Cache only inside one trusted fixed fixture. Never persist across runs."""

    def __init__(self, root, cache):
        super().__init__(root)
        self.cache = {} if cache else None
        self.data_bytes = self.log_bytes = self.data_reads = self.log_reads = 0
        self.cache_hits = self.decoded_rows = 0

    def _read(self, relative, limit):
        data = relative.endswith(".parquet")
        if data and self.cache is not None and relative in self.cache:
            raw = self.cache[relative]
            if len(raw) > limit:
                raise UnsupportedSource("cache exceeds byte limit")
            self.cache_hits += 1
            return raw
        raw = super()._read(relative, limit)
        if data:
            self.data_bytes += len(raw)
            self.data_reads += 1
            if self.cache is not None:
                self.cache[relative] = raw
        else:
            self.log_bytes += len(raw)
            self.log_reads += 1
        return raw

    def snapshot(self, version):
        captured = super().snapshot(version)
        self.decoded_rows += sum(len(file.events) for file in captured.files)
        return captured

    def plan(self, versions, policy):
        if policy in ("individual", "cached"):
            return list(range(1, len(versions) + 1))
        if policy == "all":
            return [len(versions)]
        total = 0
        sizes = []
        for version in range(1, versions[-1] + 1):
            raw = self._read(f"_delta_log/{version:020d}.json", self.max_log_bytes)
            for line in raw.splitlines():
                action = json.loads(line)
                if "add" in action:
                    total += action["add"]["size"]
            if version in versions:
                sizes.append(total)
        return schedule(sizes, policy)


def serve(reader, cursor, versions, ends):
    offset = 0
    for end in ends:
        batch = reader.changes(cursor, versions[end - 1])
        for index in range(offset, end):
            version = versions[index]
            if end == offset + 1:
                change = batch
            else:
                cut = batch.snapshot if version == batch.snapshot.version else batch.snapshot.prefix(version)
                if cut.prefix(cursor.version).cursor != cursor:
                    raise UnsupportedSource("predecessor mismatch")
                change = DeltaChanges(cursor, cut, tuple(file for file in cut.files if file.version > cursor.version))
            cursor = change.snapshot.cursor
            yield change, cursor, change.events
        offset = end


def fixture(root, seed, shape):
    generator = random.Random(seed)
    rows = []
    with DurableEngine(root) as engine:
        for version in range(1, VERSIONS + 1):
            size = 2048 if shape == "late-spike" and version == 25 else 32
            for _ in range(ROWS):
                index = len(rows)
                rows.append(Event(index, generator.randrange(64), generator.randint(-100, 100), index, generator.randbytes(size).hex()))
            engine.append(rows[-ROWS:])
            engine.process(ROWS)
            engine.publish()
    return tuple(rows)


def reference(root, rows):
    from deltalake import DeltaTable

    reader = DeltaSource(root)
    cursors = []
    sizes = []
    for version in range(VERSIONS + 1):
        expected = rows[:version * ROWS]
        snapshot = reader.snapshot(version)
        independent = DeltaTable(str(root), version=version).to_pyarrow_table().to_pylist()
        require(snapshot.events == expected, "baseline differs from fixture")
        require(sorted(independent, key=lambda row: row["seq"]) == [asdict(row) for row in expected], "independent reader differs")
        cursors.append(snapshot.cursor)
        sizes.append(sum(file.size for file in snapshot.files))
    return cursors, sizes


def trial(root, rows, cursors, sizes, versions, policy):
    reader = MeteredReader(root, policy == "cached")
    outputs = []
    started = time.perf_counter_ns()
    ends = reader.plan(versions, policy)
    planning_ns = time.perf_counter_ns() - started
    planning_log_bytes = reader.log_bytes
    for change, cursor, added in serve(reader, cursors[0], versions, ends):
        outputs.append((time.perf_counter_ns() - started, reader.data_bytes, change, cursor, added))
    elapsed = time.perf_counter_ns() - started
    require(len(outputs) == len(versions), "missing request")
    cuts = []
    previous = 0
    for version, (ready, fetched, change, cursor, added) in zip(versions, outputs, strict=True):
        require(cursor == cursors[version] and change.after == cursors[previous], "wrong cursor")
        require(change.snapshot.events == rows[:version * ROWS], "wrong snapshot rows")
        require(added == rows[previous * ROWS:version * ROWS], "wrong change rows")
        cuts.append({"version": version, "ready_ns": ready, "data_bytes": fetched, "solo_bytes": sizes[version],
                     "added": len(added), "cut_digest": cursor.cut_digest})
        previous = version
    violations = sum(cut["data_bytes"] > LIMIT * cut["solo_bytes"] for cut in cuts)
    if policy in ("doubling", "constrained", "cached"):
        require(not violations, "work limit exceeded")
    expected_fetch = sizes[versions[-1]] if policy == "cached" else sum(sizes[versions[end - 1]] for end in ends)
    require(expected_fetch == reader.data_bytes, "observed bytes differ from model")
    return {"policy": policy, "end_versions": [versions[end - 1] for end in ends], "cuts": cuts,
            "first_ns": cuts[0]["ready_ns"], "total_ns": elapsed, "planning_ns": planning_ns,
            "data_bytes": reader.data_bytes, "log_bytes": reader.log_bytes, "planning_log_bytes": planning_log_bytes,
            "data_reads": reader.data_reads, "log_reads": reader.log_reads, "decoded_rows": reader.decoded_rows,
            "cache_hits": reader.cache_hits, "cache_bytes": sum(map(len, (reader.cache or {}).values())),
            "limit_violations": violations, "max_ratio": max(cut["data_bytes"] / cut["solo_bytes"] for cut in cuts)}


def check_controls(root, cursors):
    rejected = []
    for case in ("wrong-predecessor", "damaged-final-file"):
        cursor = cursors[0]
        if case == "wrong-predecessor":
            cursor = replace(cursor, cut_digest="0" * 64)
        else:
            last = DeltaSource(root).snapshot(VERSIONS).files[-1]
            path = root / last.path
            original = path.read_bytes()
            path.write_bytes(original[:-1] + bytes([original[-1] ^ 1]))
        try:
            next(serve(MeteredReader(root, False), cursor, (1, VERSIONS), [2]))
        except UnsupportedSource as error:
            rejected.append({"case": case, "reason": str(error)})
        else:
            raise AssertionError("bad capture released a result")
    require(DeltaSource(root).snapshot(1).cursor == cursors[1], "earlier cut should still be readable separately")
    return rejected


def summarize(trials):
    groups = []
    for shape, requests in itertools.product(("uniform", "late-spike"), (VERSIONS, 1)):
        selected = [row for row in trials if row["shape"] == shape and len(row["cuts"]) == requests]
        candidate = {row["seed"]: row for row in selected if row["policy"] == "constrained"}
        for policy in POLICIES:
            baseline = [row for row in selected if row["policy"] == policy]
            require(sorted(row["seed"] for row in baseline) == list(SEEDS), "incomplete trial block")
            metrics = ("data_bytes", "log_bytes", "decoded_rows", "first_ns", "total_ns", "max_ratio", "limit_violations", "cache_bytes")
            medians = {name: statistics.median(row[name] for row in baseline) for name in metrics}
            pairs = {metric: [candidate[row["seed"]][metric] - row[metric] for row in baseline]
                     for metric in ("data_bytes", "first_ns", "total_ns")}
            if policy == "doubling":
                require(max(pairs["data_bytes"]) <= 0, "candidate exceeds feasible doubling")
            groups.append({"policy": policy, "shape": shape, "requests": requests, "medians": medians,
                           "constrained_minus_policy_by_seed": pairs})
    return groups


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    output = parser.parse_args().output
    output.mkdir(parents=True, exist_ok=False)
    paths = [Path("experiments/backlog_study.py"), Path("docs/backlog-study-plan.md"), Path("uv.lock"),
             Path("pyproject.toml"), *sorted(Path("custom_engine").glob("*.py"))]
    manifest = {"created_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "python": sys.version,
                "platform": platform.platform(), "packages": {name: importlib.metadata.version(name) for name in ("pyarrow", "deltalake")},
                "sha256": {str(path): hashlib.sha256(path.read_bytes()).hexdigest() for path in paths},
                "seeds": list(SEEDS), "versions": VERSIONS, "rows_per_append": ROWS, "limit": LIMIT,
                "scope": "warm local immutable offline queue, source stage only, outputs retained in memory for post-run checks"}
    (output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    enumerated = exhaustive_check()
    trials = []
    controls = []
    with (output / "trials.jsonl").open("x") as log:
        for seed, shape in itertools.product(SEEDS, ("uniform", "late-spike")):
            with tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary).resolve()
                rows = fixture(root, seed, shape)
                table = root / "delta"
                cursors, sizes = reference(table, rows)
                for versions in (list(range(1, VERSIONS + 1)), [VERSIONS]):
                    order = list(POLICIES)
                    random.Random(f"{shape}-{seed}-{len(versions)}").shuffle(order)
                    for policy in order:
                        result = trial(table, rows, cursors, sizes, versions, policy)
                        result.update(seed=seed, shape=shape)
                        trials.append(result)
                        log.write(json.dumps(result, separators=(",", ":")) + "\n")
                        log.flush()
                controls.append({"seed": seed, "shape": shape, "rejections": check_controls(table, cursors)})
                print(seed, shape, len(trials), "trials checked", flush=True)
    summary = {"enumerated_size_sequences": enumerated, "controls": controls, "groups": summarize(trials),
               "trials_sha256": hashlib.sha256((output / "trials.jsonl").read_bytes()).hexdigest()}
    (output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")


if __name__ == "__main__":
    main()
