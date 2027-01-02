"""Refresh transport estimates using work already completed in this or the previous job."""

from statistics import median

from agentic_engine.pilot_verify import require
from agentic_engine.placement import profile

MODES = ("stripe", "frozen", "lag", "prefix")
PREFIX = [[(1, 1)], [(2, 1)]]


def residual(reports):
    require(len(reports) == 2, "missing worker")
    costs = []
    for worker in reports:
        samples = [r["elapsed_ns"] - r["compute_ns"] for r in worker["rows"]]
        require(samples and min(samples) >= 0, "invalid transport signal")
        costs.append(int(median(samples)))
    return costs


def assign(mode, frozen, costs):
    """The dispatcher never passes pacing settings or a future sequence into this function."""
    require(mode in MODES, "unknown feedback mode")
    bins = profile("compute")["bins"]
    if mode in ("stripe", "frozen") or (mode == "lag" and costs is None):
        require(costs is None, "unexpected override")
        owners = frozen["plans"]["stripe" if mode == "stripe" else "joint"]
    else:
        require(isinstance(costs, list) and len(costs) == 2
                and all(type(c) is int and c >= 0 for c in costs), "invalid memory")
        loads = [0, 0]
        owners = [-1] * len(bins)
        for key in sorted(range(len(bins)), key=lambda k: -bins[k]):
            if mode == "prefix" and key in (1, 2):
                continue
            skill = "costly" if bins[key] == 48 else "cheap"
            finish = [loads[i] + frozen["rates_ns"][i][skill] + costs[i] for i in range(2)]
            worker = 0 if finish[0] <= finish[1] else 1
            owners[key] = worker
            loads[worker] = finish[worker]
    return [[(k, bins[k]) for k, owner in enumerate(owners) if owner == i] for i in range(2)]
