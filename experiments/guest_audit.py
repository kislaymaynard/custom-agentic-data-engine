"""Reconcile the exported three-guest pilot against independent source and host observations."""

import argparse
from copy import deepcopy
import json
from pathlib import Path

from agentic_engine.pilot_verify import check_directory, host_gate, identity, require, verify
from deploy.sprint1.inventory import compare


def read(path):
    return json.loads(path.read_bytes())


def lines(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def rejected(func, error, *args):
    try:
        func(*args)
    except ValueError as exc:
        require(error in str(exc), "control rejected for a different reason")
    else:
        raise ValueError("negative control accepted")


def check_stop(root, job, report, inventory):
    events = lines(root / "hypervisor.jsonl")
    require([e["event"] for e in events] == ["all_running", "active_assignment", "stop_requested",
                                             "after_stop", "coordinator_exit"], "incomplete VM observations")
    require(all(a["host_ns"] < b["host_ns"] for a, b in zip(events, events[1:])), "host clock order")
    running, active, stop, stopped, done = events
    require(running["boots"] == {k: v["boot"] for k, v in inventory.items()}, "VM identity changed")
    require(stop["instance"] == inventory["pilot-b"]["instance"] and done["code"] == 0, "wrong VM or exit")
    require(stopped["states"] == {"coordinator": "Running", "pilot-a": "Running", "pilot-b": "Stopped"},
            "worker B not stopped in isolation")
    trace = lines(job / "trace.jsonl")
    require([e["event"] for e in trace] == ["issued", "interrupted", "issued", "verified"], "bad recovery")
    first, failure, retry, end = trace
    require(failure["error"] == "EOFError" and failure["statuses"] == [None, 255]
            and failure["ns"] < first["deadline_ns"], "no timely disconnect")
    require([e["epoch"] for e in trace] == [1, 1, 2, 2] and active["epoch"] == 1, "wrong epochs")
    require([e["state"] for e in report["history"]] == ["worker_lost", "committed"], "missing reassignment")
    for index, issue in enumerate((first, retry)):
        require(issue["registrations"] == report["history"][index]["registrations"], "journal disagrees")
    for w in first["registrations"]:
        sample = active["sessions"][w["host"]]
        require(sample["pid"] == w["pid"] and sample["session"] == w["session"]
                and w["boot"] == inventory[w["host"]]["boot"], "activity on wrong guest")
    survivor, = retry["registrations"]
    require(survivor["host"] == "pilot-a" and survivor["boot"] == inventory["pilot-a"]["boot"]
            and survivor["session"] not in {w["session"] for w in first["registrations"]},
            "wrong retry worker")
    require(end["job"] == report["job"], "wrong job")
    return {"issued_to_disconnect_s": (failure["ns"] - first["ns"]) / 1e9,
            "disconnect_to_reissue_s": (retry["ns"] - failure["ns"]) / 1e9,
            "reissue_to_verified_s": (end["ns"] - retry["ns"]) / 1e9,
            "observer_stop_request_to_driver_exit_s": (done["host_ns"] - stop["host_ns"]) / 1e9}


def audit(root):
    inventory = read(root / "inventory.json")
    audit = {}
    digests = set()
    for case in ("smoke", "one", "paired", "loss"):
        folder = root / "followup" / case
        job = folder / "job"
        before = read(folder / "before.json")
        for name, row in inventory.items():
            require(all(row[k] == before[name][k] for k in ("boot", "ip", "instance", "interface")),
                    "host and guest disagree")
        if case != "loss":
            require(compare(before, read(folder / "after.json")) == read(folder / "counters.json"),
                    "counter mismatch")
        paired = case in ("smoke", "paired")
        plan, report = read(job / "plan.json"), read(job / "report.json")
        require(plan["bytes"] == (65_536 if case == "smoke" else 10**9) and plan["seed"] == 101
                and plan["lease_seconds"] == 600 and plan["transport"] == "ssh", "workload changed")
        require(plan["hosts"] == (["pilot-a"] if case == "one" else ["pilot-a", "pilot-b"])
                and report["epoch"] == (2 if case == "loss" else 1), "unexpected configuration")
        checked = check_directory(job, before if paired else None)
        require(checked == read(folder / "verified.json"), "readback mismatch")
        timing = read(folder / "timing.json")
        require(timing["exit_code"] == 0 and timing["finish_ns"] > timing["start_ns"], "bad time interval")
        info = dict(**checked, groups_sha256=identity(report["groups"]),
                    pilot_seconds=(timing["finish_ns"] - timing["start_ns"]) / 1e9)
        if case != "smoke":
            digests.add(info["groups_sha256"])
        if case == "paired":
            capture = (root / "paired-tcp.txt").read_text().splitlines()
            frames = [r["exchange"]["sent"]["bytes"] for r in report["results"]]
            a, b = before["pilot-a"]["ip"], before["pilot-b"]["ip"]
            for src, dest in ((a + ".9443", b), (b, a + ".9443")):
                require(any(s.split()[2].startswith(src + ("." if src == b else ""))
                            and s.split()[4].startswith(dest + ("." if dest == b else ":"))
                            and int(s.split()[-1]) > 0 for s in capture), "missing peer traffic")
            info.update(frame_bytes=frames, sampled_packets=len(capture))
            invalid = deepcopy(before)
            invalid["pilot-b"]["instance"] = invalid["pilot-a"]["instance"]
            rejected(host_gate, "distinct instance", report, invalid)
            malformed = deepcopy(report["results"])
            malformed[0]["exchange"]["sent"]["bytes"] += 1
            rejected(verify, "exchange evidence mismatch", plan, 1, report["registrations"], malformed)
        if case == "loss":
            info.update(check_stop(root, job, report, inventory))
        audit[case] = info
        print(case, "verified", checked["verified_rows"], flush=True)
    require(len(digests) == 1, "aggregate disagreement")
    return dict(scope="three Linux guests, one physical Mac, generated pairs", cases=audit,
                negative_controls_rejected=["duplicate VM ID", "changed exchange bytes"],
                identical_full_size_groups=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    result = audit(args.root)
    with args.output.open("x") as output:
        json.dump(result, output, indent=2, sort_keys=True)
        output.write("\n")
