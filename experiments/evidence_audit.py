"""Recompute historical evidence directly from recorded events without the planning code."""

import argparse
from collections import Counter
import gzip
import hashlib
from itertools import combinations, product
import json
from pathlib import Path

BASE = Path("artifacts/empirical")
WEATHER = BASE / "weather-100gb-01"
MODELS = [BASE / name / "study.json" for name in ("recovery-retention-01", "handoff-study-01")]
METHODS = ("whole", "suffix", "exact", "gap", "planner", "active_only")
WIDTH = 25


def check(condition, message):
    if not condition:
        raise ValueError(message)


def sha(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def read(path):
    return json.loads(path.read_text())


def check_frame(frame, index, expected, digest, seq):
    events = frame["events"]
    encoded = json.dumps(events, separators=(",", ":"), sort_keys=True, ensure_ascii=False).encode()
    check(frame["format_version"] == 1 and hashlib.sha256(encoded).hexdigest() == frame["sha256"], "log integrity")
    check(len(events) == len(expected), "log cardinality")
    for event, (element, values) in zip(events, sorted(expected.items()), strict=True):
        check(event["seq"] == seq and event["scheduled_ns"] == 0, "log order")
        check(event["key"] == int.from_bytes(element.encode(), "big") and event["value"] == values[-1],
              "summary identity or sum")
        check(json.loads(event["payload"]) == [index, element, *values[:-1], digest], "summary evidence")
        seq += 1
    return seq


def check_history(kind, local, reference, digests):
    path = local / kind / "engine/wal.jsonl"
    with gzip.open(WEATHER / kind / "timings.json.gz", "rt") as f:
        rows = json.load(f)["blocks"]
    check(len(rows) == 6250, "trace coverage")
    seq = prior = 0
    with path.open("rb") as file:
        for i, row in enumerate(rows):
            check(row["index"] == i and row["scheduled_ns"] == i * 25_000_000, "trace index")
            check(prior <= row["append_ns"] <= row["published_ns"] and
                  row["scheduled_ns"] <= row["received_ns"] <= row["append_ns"], "trace ordering")
            prior = row["append_ns"]
            original = i % len(digests)
            seq = check_frame(json.loads(next(file)), i, reference[original], digests[original], seq)
        check(not file.read(1), "extra log entry")
    check(seq == 101090, "wrong count")
    return rows, {"frames": len(rows), "summaries": seq, "wal_sha256": sha(path)}


def crossing(left, right):
    check(len(left) == len(right), "different group lengths")
    times = sorted(set(left + right))
    first = None
    crossings = 0
    for now in times:
        a = {i for i, t in enumerate(left) if t > now}
        b = {i for i, t in enumerate(right) if t > now}
        if a - b and b - a:
            crossings += 1
            if first is None:
                first = {"time_ns": now, "left_only": sorted(a - b), "right_only": sorted(b - a)}
    return len(times), crossings, first


def histories(traces, key):
    cuts = events = affected = 0
    example = None
    for start in range(0, 6250, WIDTH):
        series = [[r[key] for r in traces[k][start:start + WIDTH]] for k in ("json", "txt")]
        count, different, first = crossing(*series)
        cuts += count
        events += different
        affected += int(bool(different))
        if first and example is None:
            example = {"start_block": start, **first}
    return {"groups": 250, "event_cuts": cuts, "crossings": events, "groups_crossing": affected,
            "first_witness": example}


def cost(required, rate, setup):
    if not required:
        return (0, 0, 0)
    offsets = sorted(required)
    span = offsets[-1] - offsets[0] + 1
    holes = sorted((b - a - 1 for a, b in zip(offsets, offsets[1:]) if b > a + 1), reverse=True)

    def value(positions, requests):
        return (positions * 16000 // rate + requests * setup, positions * 16, requests)

    options = [value(span, 1)]
    for i, length in enumerate(holes, 2):
        span -= length
        options.append(value(span, i))
    return min(options)


def examine(rows, ttl, profile, rate, setup, lead):
    pending = expired = all_raw = 0
    counts = {name: Counter() for name in METHODS}
    for begin in range(0, len(rows), WIDTH):
        group = rows[begin:begin + WIDTH]
        expiry = group[-1]["scheduled_ns"] + ttl * 1_000_000
        at = expiry - lead * 1_000_000
        if group[-1]["published_ns"] <= at:
            continue
        pending += 1
        expired += int(group[-1]["published_ns"] > expiry)
        current = {i for i in range(WIDTH) if group[i]["append_ns"] > at}
        full = set(range(WIDTH))
        required = current | {"none": full, "all": set(), "mixed": {0, 5, 10, 15, 20}}[profile]
        all_raw += int(required == full)
        for name in METHODS:
            items = required
            if name == "whole":
                items = full
            elif name == "suffix":
                items = set(range(min(required, default=WIDTH), WIDTH))
            elif name == "active_only":
                items = current
            if name in ("gap", "planner"):
                ms, mb, runs = cost(items, rate, setup)
            else:
                runs = sum(i - 1 not in items for i in items)
                mb = len(items) * 16
                ms = runs * setup + mb * 1000 // rate
            gaps = len(required - items)
            denied = ms > lead or bool(gaps)
            counts[name].update(requested_mb=mb, runs=runs, gaps=gaps, unsafe_groups=int(gaps > 0),
                                too_slow=int(ms > lead), denied=int(denied), feasible_mb=0 if denied else mb)
    return pending, expired, all_raw, {k: dict(v) for k, v in counts.items()}


def verify_cells(traces, study, handoff):
    keys = set(product(traces, (250, 1000, 4000, 8000), ("none", "all", "mixed"), (800, 1600, 3200), (2, 15)))
    check(study["guard_ms"] == 200, "guard changed")
    for row in study["cells"]:
        signature = tuple(row[k] for k in ("format", "retention_ms", "compatible", "rate_MB_s", "setup_ms"))
        check(signature in keys, "unexpected or duplicate scenario")
        keys.remove(signature)
        actual = examine(traces[signature[0]], *signature[1:], 200)
        check(actual == (row["pending"], row["unpublished_at_expiry"], row["all_raw_required"], row["rules"]),
              f"scenario mismatch {signature}")
    check(not keys, "missing scenarios")
    for k in traces:
        for lead in (200, 252, 300, 500):
            pending, _, _, policies = examine(traces[k], 1000, "mixed", 1600, 2, lead)
            summary = {"groups": pending}
            for name in ("whole", "gap"):
                summary[name + "_mb"] = policies[name]["requested_mb"]
                summary[name + "_denied"] = policies[name]["denied"]
            check(summary == handoff["lead_ms"][k][str(lead)], "lead time mismatch")


def independently_count(width):
    universe = range(width)
    choices = [[set(c) for c in combinations(universe, p)] for p in range(width + 1)]
    all_sets = [s for layer in choices for s in layer]
    total = Counter()
    for a, b in product(all_sets, repeat=2):
        for pre, allocations in enumerate(choices):
            residual = min(max(len(a - c), len(b - c)) for c in allocations)
            unresolved = min(len((a | b) - c) for c in allocations)
            for post in range(width + 1):
                naive = len(a) <= pre + post and len(b) <= pre + post
                total.update(cases=1, safe_known_by_boundary=int(residual <= post),
                             safe_even_if_unresolved=int(unresolved <= post),
                             requires_timely_choice=int(residual <= post < unresolved),
                             larger_set_unsafe=int(naive and residual > post))
    return dict(total)


def run(local, output):
    output.mkdir(parents=True, exist_ok=False)
    manifest = read(BASE / "final-source-snapshot-09.json")["external_evidence_sha256"]
    for p in (WEATHER / "reference.tsv", WEATHER / "inputs.json",
              WEATHER / "json/timings.json.gz", WEATHER / "txt/timings.json.gz"):
        check(sha(p) == manifest[str(p)], "archived inputs changed")
    study, handoff = map(read, MODELS)
    for model in (study, handoff):
        for filename, expected in model["sha256"].items():
            check(sha(Path(filename)) == expected, "historical study source changed")
    reference = {}
    for line in (WEATHER / "reference.tsv").read_text().splitlines():
        index, element, *values = line.split("\t")
        ref = reference.setdefault(int(index), {})
        check(element not in ref and len(values) == 5, "bad reference")
        ref[element] = list(map(int, values))
    digests = read(WEATHER / "inputs.json")["raw_block_sha256"]
    tables, traces = {}, {}
    for k in ("json", "txt"):
        traces[k], tables[k] = check_history(k, local, reference, digests)
    verify_cells(traces, study, handoff)
    counts = {str(n): independently_count(n) for n in range(1, 6)}
    totals = dict(sum((Counter(t) for t in counts.values()), Counter()))
    check(counts == handoff["cases_by_width"] and totals == handoff["totals"], "handoff count mismatch")
    paths = [Path("experiments/evidence_audit.py"), Path("docs/evidence-audit-plan.md"), *MODELS,
             BASE / "final-source-snapshot-09.json"]
    result = {"sha256": {str(p): sha(p) for p in paths}, "logs": tables,
              "model_cells": len(study["cells"]), "lead_cells": 8, "bounded_model": totals,
              "append": histories(traces, "append_ns"), "received_diagnostic": histories(traces, "received_ns")}
    with (output / "audit.json").open("x") as f:
        json.dump(result, f, indent=2, sort_keys=True)
        f.write("\n")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--local", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    run(args.local, args.output)
