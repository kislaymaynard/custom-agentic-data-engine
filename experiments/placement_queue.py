"""Matched, persistent-per-job transport for fixed, sampled and work-conserving placement."""

from collections import deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
import inspect
from itertools import permutations
import json
from pathlib import Path
import shlex
import subprocess
from threading import Lock
import time

from agentic_engine.pilot_verify import identity, require
from agentic_engine.placement import HOSTS, MIB, profile, schedule
from agentic_engine.placement_feedback import PREFIX, assign, residual
from agentic_engine.placement_worker import scan
from deploy.sprint1.inventory import compare, inventory
from experiments.placement_study import CLOCK, check, publish, reference, shard, write

MODES = ("stripe", "prefix", "queue")
SCENARIOS = ("plain", "slow", "switch")

REMOTE = """import hashlib, json, pathlib, resource, sys, time
MIB = 1048576
""" + inspect.getsource(scan) + """
print(pathlib.Path('/proc/sys/kernel/random/boot_id').read_text().strip(), flush=True)
seen = set()
peak = 0
while True:
    header = sys.stdin.buffer.read(1)
    if not header:
        break
    k = header[0]
    if k in seen or k >= 32:
        raise ValueError("duplicate or invalid shard")
    seen.add(k)
    peak = max(peak, scan(sys.stdin.buffer, sys.stdout.buffer, MIB, [(k, 48 if k % 4 == 0 else 1)]))
print(json.dumps(dict(peak=peak, rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)))
"""


@contextmanager
def channel(host):
    cmd = ["ssh", "-T", "-oBatchMode=yes", "-oStrictHostKeyChecking=yes", "-oForwardAgent=no",
           "-oClearAllForwardings=yes", "-oCompression=no", "-oConnectTimeout=10",
           "-oServerAliveInterval=5", "-oServerAliveCountMax=2", host,
           shlex.join(["python3", "-I", "-u", "-c", REMOTE])]
    with subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as proc:
        try:
            yield proc
        finally:
            if proc.poll() is None:
                proc.kill()


def stream(mode, scenario, frozen, before):
    bins = profile("compute")["bins"]
    pending = deque(k for k in range(32) if k not in (1, 2))
    lock = Lock()
    events = []
    costs = None

    def reserve(i, key):
        events.append(dict(key=key, worker=i, start=CLOCK()))
        return len(events) - 1

    def transfer(i, slot):
        proc = pipes[i]
        event = events[slot]
        key = event["key"]
        start = CLOCK()
        if scenario != "plain" and i == (0 if scenario == "switch" and slot >= 16 else 1):
            time.sleep(0.04)
        proc.stdin.write(bytes([key]))
        sent = proc.stdin.write(shard(key))
        proc.stdin.flush()
        require(proc.stdout.read(1) == b"+", "bad frame")
        row = json.loads(proc.stdout.readline(1024))
        end = CLOCK()
        require(row["key"] == key and row["bins"] == bins[key]
                and (row["digest"], row["result"]) == reference(key, bins[key]), "unverified response")
        reports[i]["rows"].append(dict(**row, bytes=sent, elapsed_ns=end - start))
        event["finish"] = CLOCK()

    def feed(i, fixed, first=None):
        if first is not None:
            transfer(i, first)
        while True:
            with lock:
                queue = pending if fixed is None else fixed
                if not queue:
                    return
                slot = reserve(i, queue.popleft())
            transfer(i, slot)

    def dispatch(queues, initial):
        futures = [pool.submit(feed, i, queues[i], initial[i]) for i in range(2)]
        for f in futures:
            f.result()

    with ExitStack() as stack:
        pipes = [stack.enter_context(channel(h)) for h in HOSTS]
        reports = []
        for h, proc in zip(HOSTS, pipes):
            boot = proc.stdout.readline(128).decode().strip()
            require(boot == before[h]["boot"], "unexpected worker")
            reports.append(dict(boot=boot, rows=[]))
        with ThreadPoolExecutor(2) as pool:
            if mode == "stripe":
                dispatch([deque(range(i, 32, 2)) for i in range(2)], [None, None])
            else:
                initial = [reserve(i, PREFIX[i][0][0]) for i in range(2)]
                if mode == "prefix":
                    dispatch([deque(), deque()], initial)
                    costs = residual(reports)
                    tasks = assign("prefix", frozen, costs)
                    dispatch([deque(k for k, _ in work) for work in tasks], [None, None])
                else:
                    require(mode == "queue", "unexpected policy")
                    dispatch([None, None], initial)
        for proc in pipes:
            proc.stdin.close()
        for i, proc in enumerate(pipes):
            stats = json.loads(proc.stdout.readline(1024))
            reports[i].update(peak=stats["peak"], rss_kib=stats["rss_kib"])
            require(proc.wait(timeout=10) == 0, "lost worker")
            work = [(r["key"], bins[r["key"]]) for r in events if r["worker"] == i]
            check(reports[i], work, MIB, before[HOSTS[i]]["boot"])
    return reports, events, costs


def run(root, calibration, bindings):
    root.mkdir()
    before = inventory(bindings)
    write(root / "before.json", before)
    write(root / "calibration.json", calibration)
    frozen = schedule("slow-b", calibration["probes"])
    require(frozen == calibration["frozen"] and all(before[h]["boot"] == p["boot"]
            for h, p in zip(HOSTS, calibration["probes"], strict=True)), "wrong prior")
    for k, bins in enumerate(profile("compute")["bins"]):
        reference(k, bins)
    for scenario in SCENARIOS:
        for index, order in enumerate(permutations(MODES)):
            for pos, mode in enumerate(order):
                path = root / f"{scenario}-{index}-{pos}-{mode}"
                path.mkdir()
                job = identity([scenario, frozen["memory"], index, pos, mode])
                start = CLOCK()
                reports, events, costs = stream(mode, scenario, frozen, before)
                scan_ns = CLOCK() - start
                publish(path, job, reports)
                elapsed = CLOCK() - start
                write(path / "timing.json", dict(job=job, start=start, scan_ns=scan_ns, elapsed_ns=elapsed,
                                                events=events, reports=reports, costs=costs))
                print(path.name, round(elapsed / 1e6, 2), flush=True)
    after = inventory(bindings)
    compare(before, after)
    write(root / "after.json", after)


if __name__ == "__main__":
    run(Path("queue"), json.loads(Path("cases/slow-b/calibration.json").read_text()),
        json.loads(Path("bindings.json").read_text()))
