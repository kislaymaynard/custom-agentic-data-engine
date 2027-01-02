"""Run the registered two-worker calibration or the frozen placement sweep on Linux."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from functools import cache
import hashlib
from itertools import permutations
import json
from pathlib import Path
import shlex
import subprocess
import time

from agentic_engine import placement_worker
from agentic_engine.pilot import export
from agentic_engine.pilot_verify import encode, identity, require
from agentic_engine.placement import CASES, HOSTS, MIB, PLANS, PROBE, admit, profile, schedule
from deploy.sprint1.inventory import compare, inventory

CLOCK = time.perf_counter_ns


def write(path, value):
    with path.open("xb") as output:
        output.write(encode(value) + b"\n")


@cache
def shard(key):
    return hashlib.shake_256(f"101/{key}".encode()).digest(MIB)


@cache
def reference(key, bins):
    buf = shard(key)
    counts = Counter(buf)
    return hashlib.sha256(buf).hexdigest(), sum((b + 1) * n for b, n in counts.items() if b < bins)


def check(report, work, limit, boot):
    require(report["boot"] == boot and report["peak"] == limit and report["rss_kib"] > 0,
            "identity or resource discrepancy")
    require(len(report["rows"]) == len(work), "missing or extra shard")
    for row, (key, bins) in zip(report["rows"], work):
        digest, total = reference(key, bins)
        require((row["key"], row["bins"]) == (key, bins) and row["digest"] == digest
                and row["bytes"] == MIB and row["result"] == total
                and 0 < row["compute_ns"] <= row["elapsed_ns"], "invalid worker result")


def send(worker, work, config, boot):
    limit, delay = config["limit"][worker], config["delay_ms"][worker]
    require(limit in (65536, MIB) and 0 <= delay <= 40 and work, "invalid transport budget")
    source = Path(placement_worker.__file__).read_text()
    cmd = ["python3", "-I", "-u", "-c", source, str(limit), json.dumps(work)]
    ssh = ["ssh", "-T", "-oBatchMode=yes", "-oStrictHostKeyChecking=yes", "-oForwardAgent=no",
           "-oClearAllForwardings=yes", "-oCompression=no", "-oConnectTimeout=10",
           "-oServerAliveInterval=5", "-oServerAliveCountMax=2", HOSTS[worker], shlex.join(cmd)]
    with subprocess.Popen(ssh, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as proc:
        try:
            actual = proc.stdout.readline(128).decode().strip()
            require(actual == boot, "worker boot changed")
            rows = []
            for key, _ in work:
                data = memoryview(shard(key))
                start = CLOCK()
                sent = 0
                for offset in range(0, MIB, limit):
                    if delay:
                        time.sleep(delay * limit / (1000 * MIB))
                    sent += proc.stdin.write(data[offset:offset + limit])
                    proc.stdin.flush()
                    require(proc.stdout.read(1) == b"+", "missing acknowledgement")
                row = json.loads(proc.stdout.readline(1024))
                rows.append(dict(**row, bytes=sent, elapsed_ns=CLOCK() - start))
            report = dict(boot=actual, rows=rows, **json.loads(proc.stdout.readline(1024)))
            require(proc.wait(timeout=10) == 0, "worker failed")
        finally:
            if proc.poll() is None:
                proc.kill()
    check(report, work, limit, boot)
    return report


def execute(name, work, before):
    with ThreadPoolExecutor(2) as pool:
        threads = [pool.submit(send, i, work[i], profile(name), before[host]["boot"])
                   for i, host in enumerate(HOSTS)]
        return [t.result() for t in threads]


def publish(directory, job, reports):
    groups = sorted([r["key"], r["bytes"], r["result"]] for p in reports for r in p["rows"])
    require([k for k, _, _ in groups] == list(range(32)), "invalid coverage")
    export(directory, dict(job=job, groups=groups), None)


def run(root, bindings, calibrate):
    before = inventory(bindings)
    if calibrate:
        root.mkdir()
        write(root / "before.json", before)
    else:
        compare(json.loads((root / "before.json").read_text()), before)
        write(root / "sweep.json", before)
        decisions = json.loads((root / "decisions.json").read_text())
        require(list(sorted(decisions)) == sorted(CASES), "incomplete choices")
    for case in CASES:
        path = root / case
        if calibrate:
            path.mkdir()
            for k, bins in PROBE:
                reference(k, bins)
            start = CLOCK()
            probes = execute(case, [PROBE, PROBE], before)
            elapsed = CLOCK() - start
            start = CLOCK()
            frozen = schedule(case, probes)
            write(path / "calibration.json", dict(probes=probes, frozen=frozen, probe_ns=elapsed,
                                                   planner_ns=CLOCK() - start))
            print(case, frozen["minimum"], flush=True)
            continue

        record = json.loads((path / "calibration.json").read_text())
        probes, frozen = record["probes"], record["frozen"]
        require(decisions[case]["memory"] == frozen["memory"] and decisions[case]["choice"] in PLANS,
                "unbound decision")
        for key, bins in enumerate(profile(case)["bins"]):
            reference(key, bins)
        for index, order in enumerate(permutations(PLANS)):
            for pos, plan in enumerate(order):
                trial = path / f"{index}-{pos}-{plan}"
                trial.mkdir()
                job = identity([case, frozen["memory"], index, pos, plan])
                start = CLOCK()
                tasks = [admit(case, probes, frozen, plan, i) for i in range(2)]
                reports = execute(case, tasks, before)
                scan = CLOCK() - start
                publish(trial, job, reports)
                elapsed = CLOCK() - start
                write(trial / "timing.json", dict(job=job, scan_ns=scan, elapsed_ns=elapsed, reports=reports))
                print(trial.name, case, round(elapsed / 1e6, 2), flush=True)
    after = inventory(bindings)
    compare(before, after)
    write(root / ("probed.json" if calibrate else "after.json"), after)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--calibrate", action="store_true")
    args = parser.parse_args()
    run(args.root, json.loads(Path("bindings.json").read_text()), args.calibrate)
