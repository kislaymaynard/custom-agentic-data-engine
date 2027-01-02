"""Reconstruct scheduling decisions from past observations and audit all four sequences."""

import argparse
import json
from pathlib import Path
from statistics import median

from agentic_engine.pilot_verify import identity, read_delta, require
from agentic_engine.placement import HOSTS, MIB, schedule
from deploy.sprint1.inventory import compare
from experiments.placement_audit import ms, oracle, read, validate_worker, verify_export

MODES = ("stripe", "frozen", "lag", "prefix")
CHANGES = "BBAABA"


def recover_costs(reports):
    return [int(median(row["elapsed_ns"] - row["compute_ns"] for row in worker["rows"]))
            for worker in reports]


def expected(mode, rates, costs):
    """Rebuild the assignment in descending class order, including decisions on ties."""
    tasks = [[], []]
    finish = [0, 0]
    costs = [r["residual"] for r in rates] if costs is None else costs
    for k in sorted(range(32), key=lambda key: key % 4 != 0):
        if mode == "prefix" and k in (1, 2):
            continue
        field, bins = ("cheap", 1) if k % 4 else ("costly", 48)
        end = [finish[i] + costs[i] + rate[field] for i, rate in enumerate(rates)]
        owner = k % 2 if mode == "stripe" else end.index(min(end))
        finish[owner] = end[owner]
        tasks[owner].append((k, bins))
    return [sorted(t) for t in tasks]


def audit(root, prior):
    files = verify_export(root, "reversal")
    path = root / "reversal"
    before, after = read(path / "before.json"), read(path / "after.json")
    network = compare(before, after)
    compare(read(prior / "cases/after.json"), before)
    require(read(root / "inventory.json") == read(prior / "inventory.json"), "different guest allocation")
    calibration = read(path / "calibration.json")
    require(calibration == read(prior / "cases/slow-b/calibration.json"), "different calibration")
    frozen = schedule("slow-b", calibration["probes"])
    require(frozen == calibration["frozen"], "prior binding")
    fee = calibration["probe_ns"] + calibration["planner_ns"]
    groups = [[k, MIB, oracle(k)[1][1 if k % 4 else 48]] for k in range(32)]
    traffic = dict.fromkeys(HOSTS, 0)
    lines = []
    totals = {mode: [] for mode in MODES}
    stable = {mode: [] for mode in MODES}
    changed = {mode: [] for mode in MODES}
    allocations = {mode: [] for mode in MODES}
    for index in range(4):
        lag = None
        for mode in MODES:
            totals[mode].append(0 if mode == "stripe" else fee)
            allocations[mode].append([])
        for step, slow in enumerate(CHANGES):
            for mode in MODES[index:] + MODES[:index]:
                trial = path / f"{index}-{step}-{mode}"
                run = read(trial / "timing.json")
                prefix, tail = run["prefix"], run["tail"]
                job = identity([frozen["memory"], index, step, slow, mode])
                require(run["job"] == job and run["slow"] == slow and 0 < run["scan_ns"] < run["elapsed_ns"],
                        "incorrect sequence or job")
                require(len(prefix) == (2 if mode == "prefix" else 0) and len(tail) == 2, "wrong worker count")
                costs = recover_costs(prefix) if prefix else lag if mode == "lag" else None
                require(run["costs"] == costs, "unavailable telemetry")
                tasks = expected(mode, frozen["rates_ns"], costs)
                for i, host in enumerate(HOSTS):
                    boot = before[host]["boot"]
                    if prefix:
                        validate_worker(prefix[i], boot, [(i + 1, 1)], MIB)
                    validate_worker(tail[i], boot, tasks[i], MIB)
                    rows = tail[i]["rows"] + (prefix[i]["rows"] if prefix else [])
                    require(sum(r["elapsed_ns"] for r in rows) < run["scan_ns"], "scan clock")
                    traffic[host] += len(rows) * MIB
                if mode == "lag":
                    lag = recover_costs(tail)
                read_delta(trial, job, groups)
                elapsed = run["elapsed_ns"]
                totals[mode][-1] += elapsed
                allocations[mode][-1].append(len(tasks[0]) + int(bool(prefix)))
                bucket = changed if step and CHANGES[step - 1] != slow else stable
                bucket[mode].append(elapsed)
                lines.append(f"{trial.name} {slow} {round(elapsed / 1e6, 2)}")
    require(lines == (root / "sweep.log").read_text().splitlines()
            and len(list(path.rglob("timing.json"))) == len(lines), "unexpected runs")
    require(network["coordinator"]["tx"] >= sum(traffic.values()) == 96 * 32 * MIB
            and all(network[h]["rx"] >= traffic[h] for h in HOSTS), "network coverage")
    wins = {mode: sum(p < other for p, other in zip(totals["prefix"], totals[mode], strict=True))
            for mode in MODES[:-1]}
    return dict(jobs=len(lines), files=files, payload=traffic, nic=network, shards_a=allocations,
                six_job_ms={mode: list(map(ms, values)) for mode, values in totals.items()},
                median_total_ms={mode: ms(median(values)) for mode, values in totals.items()},
                stable_median_ms={mode: ms(median(values)) for mode, values in stable.items()},
                changed_median_ms={mode: ms(median(values)) for mode, values in changed.items()},
                wins=wins, passes=min(wins.values()) >= 3)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("prior", type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    result = audit(args.root, args.prior)
    with args.output.open("x") as handle:
        json.dump(result, handle, sort_keys=True, indent=2)
        handle.write("\n")
    print(result["wins"], result["passes"])
