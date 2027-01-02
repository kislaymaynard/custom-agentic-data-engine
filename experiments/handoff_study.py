"""Check two-way recovery choices on bounded inputs and replay earlier decision points."""

from argparse import ArgumentParser
from collections import Counter
import json
from pathlib import Path

from experiments import recovery_retention as rr


def minimum_before(a, b, after):
    need_a = max(0, a.bit_count() - after)
    need_b = max(0, b.bit_count() - after)
    return need_a + need_b - min((a & b).bit_count(), need_a, need_b)


def witness(n, branches, before, after):
    for copied in range(1 << n):
        if copied.bit_count() <= before and all((branch & ~copied).bit_count() <= after for branch in branches):
            return copied
    return None


def bounded(n):
    counts = Counter()
    for a in range(1 << n):
        for b in range(1 << n):
            nested = (a & b) in (a, b)
            for before in range(n + 1):
                for after in range(n + 1):
                    counts["cases"] += 1
                    allowed = minimum_before(a, b, after) <= before
                    union = (a | b).bit_count() <= before + after
                    naive = max(a.bit_count(), b.bit_count()) <= before + after
                    exact = witness(n, (a, b), before, after) is not None
                    uncertain = witness(n, (a, b, a | b), before, after) is not None
                    rr.require(allowed == exact and union == uncertain, "subset oracle disagreement")
                    rr.require(not union or allowed, "union cannot lose feasibility")
                    rr.require(not allowed or naive, "necessary bound violated")
                    rr.require(not nested or allowed == union, "nested branch difference")
                    counts["safe_known_by_boundary"] += int(allowed)
                    counts["safe_even_if_unresolved"] += int(union)
                    counts["requires_timely_choice"] += int(allowed and not union)
                    counts["larger_set_unsafe"] += int(naive and not allowed)
    return dict(counts)


def earlier(rows, lead_ms):
    counts = Counter(groups=0, whole_mb=0, gap_mb=0, whole_denied=0, gap_denied=0)
    for start in range(0, len(rows), rr.WIDTH):
        group = rows[start:start + rr.WIDTH]
        when = group[-1]["scheduled_ns"] + (1000 - lead_ms) * rr.NS
        if group[-1]["published_ns"] <= when:
            continue
        raw = tuple(i for i, row in enumerate(group)
                    if row["append_ns"] > when or i in rr.PROFILES["mixed"])
        runs = rr.greedy(raw, 1600, 2)
        cost, mb, _ = rr.score(runs, 1600, 2)
        counts.update(groups=1, whole_mb=400, gap_mb=mb, whole_denied=int(252 > lead_ms),
                      gap_denied=int(cost > lead_ms * 1600))
    return dict(counts)


def run(output):
    prev = rr.ROOT / "final-source-snapshot-09.json"
    first = rr.ROOT / "recovery-retention-01" / "study.json"
    hashes = json.loads(prev.read_text())["external_evidence_sha256"]
    study = json.loads(first.read_text())
    for p, expected in study["sha256"].items():
        rr.require(rr.digest(Path(p)) == expected, "first study changed")
    timings = {}
    for kind in ("json", "txt"):
        rows = rr.load_trace(kind, hashes)
        timings[kind] = {lead: earlier(rows, lead) for lead in (200, 252, 300, 500)}
        cell, = [r for r in study["cells"] if (r["format"], r["retention_ms"], r["compatible"],
                 r["rate_MB_s"], r["setup_ms"]) == (kind, 1000, "mixed", 1600, 2)]
        baseline = timings[kind][200]
        rr.require(baseline["groups"] == cell["pending"], "pending count mismatch")
        for policy in ("gap", "whole"):
            rr.require(baseline[policy + "_denied"] == cell["rules"][policy]["denied"]
                       and baseline[policy + "_mb"] == cell["rules"][policy]["requested_mb"], "control mismatch")
    cases = {n: bounded(n) for n in range(1, 6)}
    total = sum((Counter(c) for c in cases.values()), Counter())
    paths = [Path("docs/handoff-study-plan.md"), Path("experiments/handoff_study.py"), first]
    report = {"scope": "illustrative timings and equal-size range sets, not a streaming benchmark",
              "sha256": {str(p): rr.digest(p) for p in paths}, "lead_ms": timings,
              "cases_by_width": cases, "totals": total}
    output.mkdir(parents=True, exist_ok=False)
    with (output / "study.json").open("x") as f:
        json.dump(report, f, indent=2, sort_keys=True)
        f.write("\n")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    run(parser.parse_args().output)
