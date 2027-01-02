"""Preregistered local functional matrix for research sprint 1."""

import argparse
import hashlib
import json
from pathlib import Path
import platform
import subprocess
import sys
import time

from agentic_engine.pilot import run, write_record
from agentic_engine.pilot_verify import identity, require, verify


CASES = ("one", "paired", "worker-exit", "delayed-result")
SEEDS = (101, 202, 303)
SIZE = 16 * 1024**2


def measure(root, seed, case):
    start = time.monotonic_ns()
    report = run(root, size=SIZE, seed=seed, workers=1 if case == "one" else 2,
                 fault=case if case in CASES[2:] else "none")
    elapsed = time.monotonic_ns() - start
    command = [sys.executable, "-m", "agentic_engine.pilot_verify", str(root)]
    checked = json.loads(subprocess.check_output(command, timeout=60))
    write_record(root / "readback.json", checked)
    attempts = report["history"]
    trace = [json.loads(line) for line in (root / "trace.jsonl").read_text().splitlines()]
    require(len(attempts) == (2 if case in CASES[2:] else 1), "unplanned retry")
    require(report["transport"] == "loopback" and checked["inventory_matched"] is False, "wrong scope")
    require(all(reg["boot"] == report["coordinator_boot"] for lease in attempts
                for reg in lease["registrations"]), "unexpected host")
    require(checked["verified_rows"] == SIZE // 16 and checked["groups"] == 64, "missing rows")
    details = {}
    if case == "paired":
        details["partial_frame_bytes"] = [row["exchange"]["sent"]["bytes"] for row in report["results"]]
        require(len(details["partial_frame_bytes"]) == 2 and min(details["partial_frame_bytes"]) > 0,
                "no bidirectional transfer")
    if case == "worker-exit":
        failures = [e for e in trace if e["event"] == "interrupted"]
        require(len(failures) == 1 and failures[0]["statuses"][1] == 73
                and attempts[0]["state"] == "worker_lost", "worker did not exit")
        details["exit_code"] = 73
    if case == "delayed-result":
        held = [e for e in trace if e["event"] == "delayed_rejected"]
        require(len(held) == 1 and held[0]["epoch"] == 1 and attempts[0]["state"] == "reassigned",
                "missing delayed attempt")
        plan = json.loads((root / "plan.json").read_text())
        require(verify(plan, 1, attempts[0]["registrations"], held[0]["results"]) == report["groups"],
                "withheld result was not equivalent")
        details["rejected_valid_old_epoch"] = True
    return dict(seed=seed, case=case, groups_sha256=identity(report["groups"]), elapsed_ns=elapsed,
                path=root.name, states=[a["state"] for a in attempts], **checked, **details)


def study(output):
    output.mkdir(parents=True, exist_ok=False)
    files = [Path("docs/sprint-1-plan.md"), Path("experiments/sprint_one.py"), Path("uv.lock"),
             *Path("agentic_engine").glob("pilot*.py"), *Path("custom_engine").glob("*.py")]
    manifest = dict(scope="one host, generated logical bytes, loopback TLS, no VM evidence",
                    started_utc=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                    python=platform.python_version(), platform=platform.platform(),
                    bytes_per_job=SIZE, seeds=SEEDS, cases=CASES,
                    sources={str(f): hashlib.sha256(f.read_bytes()).hexdigest() for f in files})
    write_record(output / "manifest.json", manifest)
    trials = []
    for i, seed in enumerate(SEEDS):
        for case in CASES[i:] + CASES[:i]:
            target = output / f"{seed}-{case}"
            try:
                trial = measure(target, seed, case)
                trials.append(trial)
                write_record(output / "trials.json", trials)
                print(target.name, trial["states"], trial["verified_rows"], flush=True)
            except Exception as error:
                write_record(output / "failed.json", dict(path=target.name, reason=str(error)))
                raise
        require(len({t["groups_sha256"] for t in trials if t["seed"] == seed}) == 1,
                "result differs across cases")
    require(len(trials) == 12, "missing trial")
    write_record(output / "summary.json", dict(completed=len(trials), equal_outputs_per_seed=True,
                 recovered_worker_exits=sum(t.get("exit_code") == 73 for t in trials),
                 rejected_delayed_results=sum(t.get("rejected_valid_old_epoch", False) for t in trials),
                 single_host=True, remote_capacity_measured=False,
                 evidence_sha256={str(f.relative_to(output)): hashlib.sha256(f.read_bytes()).hexdigest()
                                  for f in output.rglob("*") if f.is_file()}))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    study(parser.parse_args().output)
