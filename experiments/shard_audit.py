"""Independently replay the recorded SQLite assignments, process exits and visible Delta data."""

import argparse
from collections import Counter
from contextlib import closing
import hashlib
import json
import math
from pathlib import Path
import sqlite3
from statistics import median

from agentic_engine.pilot_verify import encode, identity, read_delta, require
from deploy.sprint1.inventory import compare
from experiments.placement_audit import ms, oracle, read, verify_export

UNIT = 1048576
WORKERS = ["pilot-a", "pilot-b"]
HEALTHY = ["one", "serial", "fixed", "queue"]
FAULTS = ["lost", "late", "restart", "commit", "cut"]


def cases():
    for b in range(4):
        for mode in HEALTHY[b:] + HEALTHY[:b]:
            yield b, mode, "none"
        for fault in FAULTS[:4]:
            for mode in (["fixed", "queue"] if b % 2 == 0 else ["queue", "fixed"]):
                yield b, mode, fault
    for b in range(4):
        for mode in (["fixed", "queue"] if b % 2 == 0 else ["queue", "fixed"]):
            yield b, mode, "cut"


def p95(values):
    return sorted(values)[math.ceil(0.95 * len(values)) - 1]


def history(trial, binding, epochs):
    uri = (trial / "shards.sqlite").resolve().as_uri() + "?mode=ro&immutable=1"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        require(db.execute("PRAGMA integrity_check").fetchone() == ("ok",), "SQLite integrity")
        require(db.execute("SELECT binding,epoch FROM job").fetchall() == [(binding, epochs)], "job authority")
        db.row_factory = sqlite3.Row
        return [dict(r) for r in db.execute("SELECT * FROM attempt ORDER BY id")]


def verify_response(r, response, job, boots):
    key = r["shard"]
    bins = 1 if key % 4 else 48
    sha, totals = oracle(key)
    ticket = dict(job=job, epoch=r["epoch"], attempt=r["id"], key=key,
                  worker=r["worker"], boot=boots[r["worker"]])
    cpu = response["compute_ns"]
    expected = dict(ticket=ticket, digest=sha, key=key, bins=bins, compute_ns=cpu)
    if r["state"] != "lost":
        expected["result"] = totals[bins]
    require(type(cpu) is int and 0 < cpu <= r["closed"] - r["issued"] and encode(response) == encode(expected),
            "invalid remote response")


def replay(rows, contract, job, launches, complete, crash):
    mode, fault = contract["mode"], contract["fault"]
    boots = contract["workers"]
    states = Counter(r["state"] for r in rows)
    extra = len(rows) - 32
    unwanted = {"late": "revoked", "lost": "lost", "restart": "restart", "cut": "disconnected"}.get(fault)
    allowed = {0} if unwanted is None else {1, 2} if fault == "restart" else {1}
    require(extra in allowed and states == Counter({"accepted": 32, **({unwanted: extra} if unwanted else {})}),
            "unexpected attempt counts")
    accepted, active, dead = {}, {}, set()
    boundary = 0
    peak = 0
    latency = []
    failures = []
    for index, r in enumerate(rows):
        key, owner, epoch = r["shard"], r["worker"], r["epoch"]
        require(0 <= key < 32 and 0 <= owner < len(boots) and 1 <= epoch <= len(launches)
                and r["id"] == index + 1, "assignment identity")
        window = launches[epoch - 1]
        require(boundary <= r["issued"] and window["start"] <= r["issued"] < r["closed"],
                "nonmonotonic assignment")
        boundary = r["issued"]
        if r["state"] == "restart":
            require(epoch == 1 and launches[1]["start"] <= r["closed"] <= complete["entered"], "restart boundary")
        else:
            require(r["closed"] <= window["stop"] and r["closed"] <= complete["published"], "late acceptance")
        active = {w: prev for w, prev in active.items() if prev["closed"] > boundary}
        dead.update(prev["worker"] for prev in failures if prev["closed"] <= boundary)
        require(owner not in active and owner not in dead, "worker overlap or retired owner")
        remaining = set(range(32)) - set(accepted) - {q["shard"] for q in active.values()}
        if mode == "fixed" and not dead:
            remaining = {k for k in remaining if k % 2 == owner}
        require(remaining and min(remaining) == key, "duplicate or out-of-order assignment")
        if mode == "serial":
            require(owner == index % 2, "credit rotation")
        active[owner] = r
        peak = max(peak, len(active) * UNIT)
        require(peak <= contract["credit"], "credit violation")
        if r["state"] == "restart":
            require(r["response"] is None, "restart retained response")
        else:
            response = json.loads(r["response"])
            if r["state"] == "disconnected":
                require(response is None, "false receipt")
            else:
                verify_response(r, response, job, boots)
            if r["state"] != "accepted":
                failures.append(r)
            else:
                accepted[key] = r
                latency.append(r["closed"] - r["issued"])
        if r["state"] == "revoked":
            require(complete["published"] < r["rejected"] <= complete["measured"], "missing late rejection")
        else:
            require(r["rejected"] is None, "unexpected rejection")
    require(set(accepted) == set(range(32)), "missing key")
    fourth_b = [r for r in rows if r["worker"] == 1 and r["epoch"] == 1]
    if fault in ("late", "lost", "cut"):
        failed = failures[0]
        replacement = accepted[failed["shard"]]
        require(len(fourth_b) == 4 and failed == fourth_b[3] and replacement["worker"] == 0
                and replacement["issued"] > failed["closed"], "incorrect failover")
    elif fault == "restart":
        require(len(fourth_b) == 4 and fourth_b[3]["state"] == "restart" and fourth_b[3]["issued"] < crash["measured"],
                "wrong restart site")
        verify_response(fourth_b[3], crash["response"], job, boots)
        for row in rows:
            if row["state"] == "restart":
                require(accepted[row["shard"]]["epoch"] == 2, "missing takeover")
    elif fault == "commit":
        require(all(r["epoch"] == 1 and r["closed"] < crash["measured"] for r in rows),
                "new work after committed result")
    return accepted, peak, latency


def check_job(trial, block, mode, fault, before):
    contract = read(trial / "contract.json")
    boots = [before[h]["boot"] for h in WORKERS[:1 if mode == "one" else 2]]
    ref = [[oracle(k)[0], oracle(k)[1][48 if k % 4 == 0 else 1]] for k in range(32)]
    require(contract == dict(block=block, mode=mode, fault=fault, reference=ref, workers=boots,
                             credit=UNIT if mode in ("serial", "one") else 2 * UNIT), "changed contract")
    job = identity(contract)
    complete, timer = read(trial / "complete.json"), read(trial / "timing.json")
    launches = timer["launches"]
    expected = {"restart": [79, 0], "commit": [80, 0]}.get(fault, [0])
    require([l["code"] for l in launches] == expected, "wrong exit or recovery")
    crash = read(trial / "interruption.json") if len(expected) == 2 else None
    if crash:
        require(crash["pid"] != complete["pid"] and crash["exit"] == expected[0], "no fresh process")
    else:
        require(not (trial / "interruption.json").exists(), "unexpected interruption")
    stages = [crash, complete] if crash else [complete]
    stop = timer["start"]
    for epoch, (stage, launch) in enumerate(zip(stages, launches, strict=True), 1):
        require(stage["epoch"] == epoch and stop <= launch["start"] < stage["entered"]
                <= stage["measured"] <= launch["stop"] and stage["cpu_ns"] > 0 and stage["ledger_ns"] > 0,
                "invalid timing")
        stop = launch["stop"]
    require(stop <= timer["start"] + timer["elapsed_ns"] and complete["entered"] <= complete["published"]
            <= complete["measured"], "publication clock")
    expected_status = {"lost": [0, 71], "cut": [0, 255], "commit": []}.get(fault, [0] * len(boots))
    require(complete["statuses"] == expected_status, "unexpected worker status")
    rows = history(trial, job, len(launches))
    accepted, peak, latency = replay(rows, contract, job, launches, complete, crash)
    groups = [[k, UNIT, ref[k][1]] for k in range(32)]
    read_delta(trial, job, groups)
    return dict(elapsed_ns=timer["elapsed_ns"], peak_bytes=peak, retry_bytes=(len(rows) - 32) * UNIT,
                cpu_ns=sum(s["cpu_ns"] for s in stages), ledger_ns=sum(s["ledger_ns"] for s in stages),
                shard_ns=latency, accepted=[sum(r["worker"] == w for r in accepted.values()) for w in (0, 1)])


def check_observation(trial, fault):
    launches = read(trial / "timing.json")["launches"]
    require(len(list(trial.glob("epoch-*.stderr"))) == len(launches), "missing stderr")
    errors = {}
    for epoch in range(1, len(launches) + 1):
        path = trial / f"epoch-{epoch}.stderr"
        lines = path.read_text().splitlines()
        if lines:
            errors[str(path.relative_to(trial.parent))] = lines[-1]
    boundary = trial / "boundary.json"
    if fault not in ("commit", "restart"):
        require(not boundary.exists(), "unexpected boundary")
        return errors
    snapshot = read(boundary)
    require(launches[0]["stop"] <= snapshot["measured"] < launches[1]["start"], "snapshot outside gap")
    rows = history(trial, identity(read(trial / "contract.json")), 2)
    first = [row for row in rows if row["epoch"] == 1]
    require(len(first) == len(snapshot["rows"]), "missing first-epoch records")
    outstanding = 0
    for initial, final in zip(snapshot["rows"], first, strict=True):
        if final["response"] is not None:
            final["response"] = json.loads(final["response"])
        if final["state"] == "restart":
            outstanding += 1
            final.update(state="active", closed=None)
        require(encode(initial) == encode(final), "changed assignment across restart")
    if fault == "commit":
        directory = trial / "sink/delta"
        current = {str(p.relative_to(directory)): hashlib.sha256(p.read_bytes()).hexdigest()
                   for p in directory.rglob("*") if p.is_file()}
        require(len(first) == len(rows) == 32 and not outstanding and current == snapshot["delta"]
                and len(current) == 3, "committed files changed")
    else:
        require(1 <= outstanding <= 2 and not snapshot["delta"], "unexpected pre-commit files")
    return errors


def audit(root, observed=False):
    files = verify_export(root, "recovery")
    directory = root / "recovery"
    before = read(directory / "before.json")
    registered = read(root / "inventory.json")
    for field in ("boot", "instance", "ip"):
        require(len({r[field] for r in before.values()}) == 3 and
                all(before[h][field] == registered[h][field] for h in before), "registration")
    network = compare(before, read(directory / "after.json"))
    lines, runs, errors = [], {}, {}
    totals = [0, 0]
    for block, mode, fault in cases():
        trial = directory / f"{block}-{mode}-{fault}"
        item = check_job(trial, block, mode, fault, before)
        if observed:
            errors.update(check_observation(trial, fault))
        runs.setdefault(f"{mode}-{fault}", []).append(item)
        lines.append(f"{trial.name} {round(item['elapsed_ns']/1e6, 2)}")
        for i in range(2):
            totals[i] += item["accepted"][i] * UNIT
    require(lines == (root / "sweep.log").read_text().splitlines()
            and len(list(directory.glob("*/timing.json"))) == len(lines), "run order or completeness")
    require(network["coordinator"]["tx"] >= sum(totals)
            and all(network[h]["rx"] >= totals[i] for i, h in enumerate(WORKERS)), "insufficient traffic")
    summary = {}
    for name, group in runs.items():
        wall = [r["elapsed_ns"] for r in group]
        summary[name] = dict(wall_ms=list(map(ms, wall)), median_ms=ms(median(wall)),
                             range_ms=[ms(min(wall)), ms(max(wall))],
                             verified_mib_s=round(32e9 / median(wall), 3),
                             shard_p95_ms=ms(p95([n for r in group for n in r["shard_ns"]])),
                             cpu_ms=ms(median(r["cpu_ns"] for r in group)),
                             journal_ms=ms(median(r["ledger_ns"] for r in group)),
                             peak_bytes=max(r["peak_bytes"] for r in group),
                             retry_bytes=[r["retry_bytes"] for r in group],
                             accepted_a=[r["accepted"][0] for r in group])
    pairs = [a["elapsed_ns"] - b["elapsed_ns"]
             for a, b in zip(runs["fixed-none"], runs["queue-none"], strict=True)]
    result = dict(files=files, jobs=len(lines), accepted_bytes=totals, nic=network, summary=summary,
                  queue_savings_ms=list(map(ms, pairs)), queue_advantage=min(pairs) > 0 and
                  summary["queue-none"]["median_ms"] < summary["fixed-none"]["median_ms"])
    if observed:
        result["boundary_snapshots"] = len(list(directory.glob("*/boundary.json")))
        result["nonempty_stderr"] = errors
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--observed", action="store_true")
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    result = audit(args.root, args.observed)
    with args.output.open("x") as f:
        json.dump(result, f, sort_keys=True, indent=2)
        f.write("\n")
    print(result["jobs"], result["queue_savings_ms"])
