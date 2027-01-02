"""Three scheduling skills and a bounded plan selector for the two-worker experiment."""

from statistics import median

from agentic_engine.pilot_verify import identity, require

MIB = 1 << 20
HOSTS = ("pilot-a", "pilot-b")
PLANS = ("stripe", "cpu", "joint")
CASES = ("uniform", "compute", "slow-b", "tight-a")
PROBE = [(i, 1 if i % 2 == 0 else 48) for i in range(6)]
BUDGET_NS = 30_000_000_000


def profile(name):
    require(name in CASES, "unknown case")
    return {
        "bins": [48 if name != "uniform" and i % 4 == 0 else 1 for i in range(32)],
        "limit": [65536 if name == "tight-a" else MIB, MIB],
        "delay_ms": [40 if name == "tight-a" else 0, 40 if name == "slow-b" else 0],
    }


def service(rows):
    require([(r["key"], r["bins"]) for r in rows] == PROBE, "incomplete calibration")
    require(all(0 < r["compute_ns"] <= r["elapsed_ns"] for r in rows), "invalid service time")
    return dict(cheap=int(median(r["compute_ns"] for r in rows if r["bins"] == 1)),
                costly=int(median(r["compute_ns"] for r in rows if r["bins"] == 48)),
                residual=int(median(r["elapsed_ns"] - r["compute_ns"] for r in rows)))


def schedule(case, probes):
    config = profile(case)
    rates = [service(p["rows"]) for p in probes]
    require(len(rates) == 2 and [p["peak"] for p in probes] == config["limit"], "wrong calibration")
    bins = config["bins"]

    def duration(worker, key, include_io):
        rate = rates[worker]
        return rate["costly" if bins[key] == 48 else "cheap"] + (rate["residual"] if include_io else 0)

    def greedy(include_io):
        loads = [0, 0]
        owners = [-1] * len(bins)
        for key in sorted(range(len(bins)), key=lambda k: -bins[k]):
            finish = [loads[i] + duration(i, key, include_io) for i in range(2)]
            worker = min(range(2), key=lambda i: (finish[i], i))
            owners[key] = worker
            loads[worker] = finish[worker]
        return owners

    plans = dict(stripe=[i % 2 for i in range(len(bins))], cpu=greedy(False), joint=greedy(True))
    estimates = {plan: [sum(duration(i, k, True) for k, w in enumerate(owners) if w == i)
                        for i in range(2)] for plan, owners in plans.items()}
    return dict(memory=identity([case, config, probes]), rates_ns=rates, plans=plans,
                estimates_ns=estimates, minimum=min(PLANS, key=lambda p: max(estimates[p])))


def admit(case, probes, frozen, plan, worker):
    require(worker in (0, 1) and plan in PLANS, "unknown destination")
    require(schedule(case, probes) == frozen, "changed observation or plan")
    config = profile(case)
    return [(key, config["bins"][key]) for key, owner in enumerate(frozen["plans"][plan])
            if worker == owner]


def select(proposal, elapsed_ns, fallback):
    require(fallback in PLANS and type(elapsed_ns) is int and elapsed_ns >= 0, "invalid decision")
    if elapsed_ns >= BUDGET_NS:
        return fallback, "timeout"
    if type(proposal) is not dict or set(proposal) != {"plan"} or proposal["plan"] not in PLANS:
        return fallback, "invalid"
    return proposal["plan"], "accepted"
