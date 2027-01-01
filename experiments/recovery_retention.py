"""Counterfactual source retention study over existing timings. No runtime effects."""

import argparse
from collections import Counter
from functools import lru_cache
from hashlib import sha256
from itertools import product
import gzip
import json
from pathlib import Path

ROOT = Path("artifacts/empirical")
BASE = ROOT / "weather-100gb-01"
PLAN = Path("docs/recovery-research-plan.md")
BLOCK_MB = 16
WIDTH = 25
GUARD_MS = 200
NS = 1_000_000
COSTS = tuple(product((800, 1600, 3200), (2, 15)))
PROFILES = {"all": (), "mixed": tuple(range(0, WIDTH, 5)), "none": tuple(range(WIDTH))}
METHODS = ("whole", "suffix", "exact", "gap", "planner", "active_only")


def require(value, message):
    if not value:
        raise ValueError(message)


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def score(runs, rate, setup):
    mb = BLOCK_MB * sum(right - left for left, right in runs)
    return (len(runs) * setup * rate + 1000 * mb, mb, len(runs))


def greedy(indices, rate, setup):
    runs = []
    for i in indices:
        if runs and (i - runs[-1][1]) * BLOCK_MB * 1000 < setup * rate:
            runs[-1] = (runs[-1][0], i + 1)
        elif runs and i == runs[-1][1]:
            runs[-1] = (runs[-1][0], i + 1)
        else:
            runs.append((i, i + 1))
    return tuple(runs)


@lru_cache(maxsize=8500)
def optimize(indices, rate, setup):
    best = [()]
    for end in range(1, len(indices) + 1):
        options = (best[i] + ((indices[i], indices[end - 1] + 1),) for i in range(end))
        best.append(min(options, key=lambda runs: score(runs, rate, setup)))
    return best[-1]


def enumerate_runs(indices):
    if not indices:
        yield ()
        return
    for cuts in product((False, True), repeat=len(indices) - 1):
        left = indices[0]
        runs = []
        for pos, cut in enumerate(cuts):
            if cut:
                runs.append((left, indices[pos] + 1))
                left = indices[pos + 1]
        yield tuple(runs + [(left, indices[-1] + 1)])


def crosscheck():
    tested = 0
    for width in range(1, 9):
        for mask in product((False, True), repeat=width):
            indices = tuple(i for i, bit in enumerate(mask) if bit)
            for rate, setup in COSTS:
                optimal = min(score(runs, rate, setup) for runs in enumerate_runs(indices))
                for runs in (greedy(indices, rate, setup), optimize(indices, rate, setup)):
                    require(score(runs, rate, setup) == optimal, "non-optimal range cover")
                tested += 1
    return tested


def load_trace(kind, hashes):
    path = BASE / kind / "timings.json.gz"
    require(hashes[str(path)] == digest(path), "timings changed")
    with gzip.open(path, "rt") as f:
        data = json.load(f)
    rows, commits = data["blocks"], data["commits"]
    require(len(rows) == 6250 and len(commits) == 250, "incomplete trace")
    for i, row in enumerate(rows):
        require(row["index"] == i and row["rows"] == 50_000 and row["scheduled_ns"] == i * 25 * NS,
                "unexpected block")
        require(row["scheduled_ns"] <= row["append_ns"] <= row["published_ns"]
                == commits[i // WIDTH]["published_ns"], "invalid timing")
        require(not i or rows[i - 1]["append_ns"] <= row["append_ns"], "unordered trace")
    return rows


def alternatives(required, missing, rate, setup):
    planner = optimize(required, rate, setup)
    gap = greedy(required, rate, setup)
    require(score(gap, rate, setup) == score(planner, rate, setup), "cost disagreement")
    return {"whole": ((0, WIDTH),), "suffix": ((required[0], WIDTH),) if required else (),
            "exact": greedy(required, rate, 0), "gap": gap, "planner": planner,
            "active_only": greedy(missing, rate, 0)}


def evaluate(rows, ttl, profile, rate, setup):
    totals = {name: Counter(requested_mb=0, runs=0, gaps=0, unsafe_groups=0, too_slow=0, denied=0,
                            feasible_mb=0) for name in METHODS}
    pending = overdue = full = 0
    for start in range(0, len(rows), WIDTH):
        group = rows[start:start + WIDTH]
        last = group[-1]
        expiry = last["scheduled_ns"] + ttl * NS
        decision = expiry - GUARD_MS * NS
        if last["published_ns"] <= decision:
            continue
        pending += 1
        overdue += int(last["published_ns"] > expiry)
        missing = tuple(i for i, row in enumerate(group) if row["append_ns"] > decision)
        needed = tuple(sorted(set(missing).union(PROFILES[profile])))
        full += int(len(needed) == WIDTH)
        for name, runs in alternatives(needed, missing, rate, setup).items():
            covered = set()
            for left, right in runs:
                require(0 <= left < right <= WIDTH and not covered.intersection(range(left, right)), "invalid cover")
                covered.update(range(left, right))
            gaps = len(set(needed) - covered)
            require(name == "active_only" or not gaps, "missing recovery path")
            scaled_ms, mb, count = score(runs, rate, setup)
            slow = scaled_ms > GUARD_MS * rate
            denied = bool(gaps) or slow
            totals[name].update(requested_mb=mb, runs=count, gaps=gaps, unsafe_groups=int(gaps > 0),
                                too_slow=int(slow), denied=int(denied), feasible_mb=0 if denied else mb)
    return {"retention_ms": ttl, "compatible": profile, "rate_MB_s": rate, "setup_ms": setup,
            "pending": pending, "unpublished_at_expiry": overdue, "all_raw_required": full, "rules": totals}


def run(output):
    previous = ROOT / "final-source-snapshot-09.json"
    hashes = json.loads(previous.read_text())["external_evidence_sha256"]
    run_path = BASE / "run.json"
    require(digest(run_path) == hashes[str(run_path)], "changed run manifest")
    run_info = json.loads(run_path.read_text())
    require(run_info["block_bytes"] == BLOCK_MB * NS and run_info["plan"]["publish_every"] == WIDTH,
            "wrong source geometry")
    tests = crosscheck()
    cells = []
    paths = [PLAN, Path("experiments/recovery_retention.py"), previous, run_path]
    for kind in ("json", "txt"):
        rows = load_trace(kind, hashes)
        paths.append(BASE / kind / "timings.json.gz")
        for ttl, profile, (rate, setup) in product((250, 1000, 4000, 8000), PROFILES, COSTS):
            cells.append({"format": kind, **evaluate(rows, ttl, profile, rate, setup)})
    output.mkdir(parents=True, exist_ok=False)
    report = {"scope": "hypothetical source expiry, compatibility and copy cost on measured historical timestamps",
              "guard_ms": GUARD_MS, "crosschecks": tests, "sha256": {str(p): digest(p) for p in paths},
              "cells": cells}
    with (output / "study.json").open("x") as f:
        json.dump(report, f, indent=2, sort_keys=True)
        f.write("\n")
    print(len(cells), "cells", tests, "enumerated comparisons")
    for cell in cells:
        if (cell["retention_ms"], cell["compatible"], cell["rate_MB_s"], cell["setup_ms"]) == (1000,"mixed",1600,2):
            print(json.dumps(cell))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    run(parser.parse_args().output)
