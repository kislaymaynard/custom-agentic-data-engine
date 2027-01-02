"""Replay the per-worker dispatch traces and independently validate the queue comparison."""

import argparse
from itertools import permutations
import json
from pathlib import Path
from statistics import median

from agentic_engine.pilot_verify import identity, read_delta, require
from agentic_engine.placement import HOSTS, MIB, schedule
from deploy.sprint1.inventory import compare
from experiments.placement_audit import ms, oracle, paired, read, validate_worker, verify_export
from experiments.reversal_audit import expected

MODES = ("stripe", "prefix", "queue")


def verify_stream(run, mode, scenario, rates, before):
    reports, events = run["reports"], run["events"]
    require(len(reports) == 2 and sorted(e["key"] for e in events) == list(range(32)), "coverage")
    require(0 < run["scan_ns"] < run["elapsed_ns"], "scan duration")
    prior = run["start"]
    ready = [prior, prior]
    tasks = [[], []]
    for j, e in enumerate(events):
        i, k = e["worker"], e["key"]
        require(i in (0, 1) and max(ready[i], prior) <= e["start"] < e["finish"]
                <= run["start"] + run["scan_ns"], "overlapping or unordered work")
        ready[i], prior = e["finish"], e["start"]
        tasks[i].append((k, 48 if k % 4 == 0 else 1))
        row = reports[i]["rows"][len(tasks[i]) - 1]
        require(row["elapsed_ns"] <= e["finish"] - e["start"], "inconsistent timer")
        if scenario != "plain" and i == (1 if scenario == "slow" or j < 16 else 0):
            require(row["elapsed_ns"] >= 40_000_000, "missing pacing interval")
    for i, h in enumerate(HOSTS):
        validate_worker(reports[i], before[h]["boot"], tasks[i], MIB)
    if mode != "stripe":
        require([(e["key"], e["worker"]) for e in events[:2]] == [(1, 0), (2, 1)], "bad probes")
    if mode == "prefix":
        require(max(e["finish"] for e in events[:2]) <= events[2]["start"], "premature decision")
        costs = [p["rows"][0]["elapsed_ns"] - p["rows"][0]["compute_ns"] for p in reports]
        require(costs == run["costs"] and [q[1:] for q in tasks] == expected("prefix", rates, costs),
                "wrong feedback")
    else:
        require(run["costs"] is None, "unsolicited override")
        if mode == "queue":
            require([e["key"] for e in events[2:]] == [0, *range(3, 32)], "wrong queue order")
        else:
            require(tasks == expected("stripe", rates, None), "wrong stripe order")
    return [len(work) for work in tasks]


def audit(root, prior):
    files = verify_export(root, "queue")
    path = root / "queue"
    before = read(path / "before.json")
    network = compare(before, read(path / "after.json"))
    compare(read(prior / "cases/after.json"), before)
    require(read(root / "inventory.json") == read(prior / "inventory.json"), "different guest allocation")
    calibration = read(path / "calibration.json")
    require(calibration == read(prior / "cases/slow-b/calibration.json"), "different prior")
    frozen = schedule("slow-b", calibration["probes"])
    require(frozen == calibration["frozen"], "calibration")
    fee = calibration["probe_ns"] + calibration["planner_ns"]
    groups = [[k, MIB, oracle(k)[1][1 if k % 4 else 48]] for k in range(32)]
    lines = []
    results = {}
    traffic = dict.fromkeys(HOSTS, 0)
    prior_end = 0
    for scenario in ("plain", "slow", "switch"):
        times = {mode: [] for mode in MODES}
        allocations = {mode: [] for mode in MODES}
        for index, order in enumerate(permutations(MODES)):
            for pos, mode in enumerate(order):
                trial = path / f"{scenario}-{index}-{pos}-{mode}"
                job = identity([scenario, frozen["memory"], index, pos, mode])
                run = read(trial / "timing.json")
                require(run["job"] == job and run["start"] >= prior_end, "job identity or overlap")
                prior_end = run["start"] + run["elapsed_ns"]
                lengths = verify_stream(run, mode, scenario, frozen["rates_ns"], before)
                allocations[mode].append(lengths[0])
                for h, n in zip(HOSTS, lengths):
                    traffic[h] += n * MIB
                read_delta(trial, job, groups)
                times[mode].append(run["elapsed_ns"])
                lines.append(f"{trial.name} {round(run['elapsed_ns'] / 1e6, 2)}")
        results[scenario] = dict(
            median_ms={mode: ms(median(ns)) for mode, ns in times.items()},
            six_job_ms={mode: ms(sum(ns) + (fee if mode == "prefix" else 0)) for mode, ns in times.items()},
            shards_a=allocations, prefix_vs_queue=paired(times["queue"], times["prefix"], fee),
            queue_vs_stripe=paired(times["stripe"], times["queue"], 0))
    require(lines == (root / "sweep.log").read_text().splitlines()
            and len(list(path.rglob("timing.json"))) == len(lines), "unexpected runs")
    require(network["coordinator"]["tx"] >= sum(traffic.values()) == 54 * 32 * MIB
            and all(network[h]["rx"] >= traffic[h] for h in HOSTS), "network coverage")
    return dict(jobs=len(lines), files=files, payload=traffic, nic=network, scenarios=results)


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
    for name, data in result["scenarios"].items():
        print(name, data["median_ms"], data["prefix_vs_queue"]["passes"], data["queue_vs_stripe"]["passes"])
