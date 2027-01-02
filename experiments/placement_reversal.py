"""Interleave four causal policies under abrupt inter-job changes on the same two guests."""

from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path

from agentic_engine.pilot_verify import identity, require
from agentic_engine.placement import HOSTS, profile, schedule
from agentic_engine.placement_feedback import MODES, PREFIX, assign, residual
from deploy.sprint1.inventory import compare, inventory
from experiments.placement_study import CLOCK, publish, reference, send, write

SLOW = "BBAABA"


def dispatch(tasks, before, slow):
    config = profile("compute")
    config["delay_ms"] = [40 if slow == name else 0 for name in "AB"]
    with ThreadPoolExecutor(2) as pool:
        workers = [pool.submit(send, i, tasks[i], config, before[h]["boot"]) for i, h in enumerate(HOSTS)]
        return [t.result() for t in workers]


def run(root, calibration, bindings):
    root.mkdir()
    before = inventory(bindings)
    write(root / "before.json", before)
    write(root / "calibration.json", calibration)
    frozen = schedule("slow-b", calibration["probes"])
    require(frozen == calibration["frozen"] and all(before[h]["boot"] == p["boot"]
            for h, p in zip(HOSTS, calibration["probes"], strict=True)), "wrong prior")
    for key, bins in enumerate(profile("compute")["bins"]):
        reference(key, bins)
    for index in range(4):
        memory = None
        for step, slow in enumerate(SLOW):
            for mode in MODES[index:] + MODES[:index]:
                path = root / f"{index}-{step}-{mode}"
                path.mkdir()
                job = identity([frozen["memory"], index, step, slow, mode])
                start = CLOCK()
                prefix = dispatch(PREFIX, before, slow) if mode == "prefix" else []
                costs = residual(prefix) if prefix else memory if mode == "lag" else None
                tail = dispatch(assign(mode, frozen, costs), before, slow)
                if mode == "lag":
                    memory = residual(tail)
                scan = CLOCK() - start
                publish(path, job, prefix + tail)
                elapsed = CLOCK() - start
                write(path / "timing.json", dict(job=job, slow=slow, costs=costs, elapsed_ns=elapsed,
                                                scan_ns=scan, prefix=prefix, tail=tail))
                print(path.name, slow, round(elapsed / 1e6, 2), flush=True)
    after = inventory(bindings)
    compare(before, after)
    write(root / "after.json", after)


if __name__ == "__main__":
    run(Path("reversal"), json.loads(Path("cases/slow-b/calibration.json").read_text()),
        json.loads(Path("bindings.json").read_text()))
