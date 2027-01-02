"""Three-guest forced row exchange. See docs/sprint-2-plan.md."""

import argparse
import json
from pathlib import Path
import subprocess
import sys
import time

from agentic_engine.pilot_verify import host_gate, identity, require
from deploy.sprint1.inventory import compare, inventory


DESIGN = (
    ("uniform", 256, 101, ("key", "stripe", "adaptive")),
    ("hot", 256, 202, ("stripe", "adaptive", "key")),
    ("shift", 256, 303, ("adaptive", "key", "stripe")),
    ("heldout", 2048, 707, ("stripe", "key", "adaptive")),
)


def schedule(reverse=False):
    yield "smoke", "uniform", 2, 101, "key"
    for profile, mib, seed, policies in DESIGN:
        for policy in reversed(policies) if reverse else policies:
            yield f"{profile}-{policy}", profile, mib, seed, policy


def read(p):
    return json.loads(p.read_bytes())


def save(p, value):
    with p.open("x") as file:
        json.dump(value, file, indent=2, sort_keys=True)
        file.write("\n")


def measure(directory, label, profile, mib, seed, policy):
    before = read(directory / "before.json")
    after = read(directory / "after.json")
    elapsed = read(directory / "time.json")
    report = read(directory / "job/report.json")
    plan = read(directory / "job/plan.json")
    require(plan["operator"] == "row-shuffle-v1" and plan["profile"] == profile
            and plan["policy"] == policy and plan["seed"] == seed and plan["bytes"] == mib * 2**20
            and plan["lease_seconds"] == 600 and plan["hosts"] == ["pilot-a", "pilot-b"]
            and report["job"] == identity(plan) and report["epoch"] == 1
            and report["delta_version"] == 1, "unexpected contract")
    require(elapsed["exit"] == 0 and 0 < elapsed["ns"] < 900 * 10**9, "unsuccessful pilot")
    host_gate(report, before)
    counters = compare(before, after)
    slots = report["results"]
    for i, host in enumerate(plan["hosts"]):
        ex = slots[i]["exchange"]
        require(counters[host]["tx"] >= ex["sent"]["bytes"] and counters[host]["rx"] >= ex["received"]["bytes"],
                "NIC counters do not cover payload")
    loads = list(zip(slots[0]["loads"], slots[1]["loads"], strict=True))
    require(len(loads) == mib // 2 and all(a+b == 8192 for a, b in loads), "wrong per-block load")
    size = sum(r["exchange"]["sent"]["bytes"] for r in slots)
    require(size == mib * 2**19, "unexpected payload")
    return dict(case=label, input_bytes=plan["bytes"], policy=policy, profile=profile, seed=seed,
                source=[r["input_sha256"] for r in slots], output=identity(report["groups"]),
                seconds=elapsed["ns"] / 1e9, payload_bytes=size,
                busy_share=sum(max(a, b) for a, b in loads) / (8192 * len(loads)),
                max_share=max(max(a, b) for a, b in loads) / 8192,
                reducer_key_pairs=sum(len(r["groups"]) for r in slots),
                io_wait_seconds=[r["exchange"]["transfer_ns"] / 1e9 for r in slots],
                selected_key_blocks=[r["selected_keys"] for r in slots])


def run(root, bindings, reverse=False):
    root.mkdir(parents=True, exist_ok=False)
    expected = {}
    save(root / "order.json", [args[0] for args in schedule(reverse)])
    for args in schedule(reverse):
        label, profile, mib, seed, policy = args
        folder = root / label
        folder.mkdir()
        print("starting", label, flush=True)
        before = inventory(bindings)
        save(folder / "before.json", before)
        command = [sys.executable, "-m", "agentic_engine.pilot", str(folder / "job"),
                   "--hosts", "pilot-a", "pilot-b", "--address", before["pilot-a"]["ip"],
                   "--port", "9443", "--size", str(mib * 2**20), "--seed", str(seed),
                   "--policy", policy, "--profile", profile, "--lease-seconds", "600"]
        save(folder / "command.json", command)
        with (folder / "stdout.txt").open("x") as out, (folder / "stderr.txt").open("x") as err:
            start = time.monotonic_ns()
            result = subprocess.run(command, timeout=900, stdout=out, stderr=err)
            duration = time.monotonic_ns() - start
        save(folder / "time.json", {"exit": result.returncode, "ns": duration})
        result.check_returncode()
        save(folder / "after.json", inventory(bindings))
        row = measure(folder, *args)
        save(folder / "metrics.json", row)
        pair = row["source"], row["output"]
        require(expected.setdefault((profile, mib), pair) == pair, "different inputs or results")
        print("verified", label, row["payload_bytes"], round(row["seconds"], 3), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("bindings", type=Path)
    parser.add_argument("--reverse", action="store_true")
    args = parser.parse_args()
    run(args.output, read(args.bindings), args.reverse)
