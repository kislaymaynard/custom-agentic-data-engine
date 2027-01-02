"""Coordinator commands for the single-hypervisor study. Never stops a VM."""

import argparse
import json
from pathlib import Path
import subprocess
import sys
import time

from deploy.sprint1.inventory import inventory, compare


def save(path, data):
    with path.open("x") as f:
        json.dump(data, f, sort_keys=True, indent=2)
        f.write("\n")


def trial(root, case, outputs):
    folder = root / case
    folder.mkdir(parents=True, exist_ok=False)
    before = inventory(outputs)
    save(folder / "before.json", before)
    hosts = ["pilot-a"] if case == "one" else ["pilot-a", "pilot-b"]
    nbytes = 65536 if case == "smoke" else 1_000_000_000
    job = folder / "job"
    command = [sys.executable, "-m", "agentic_engine.pilot", str(job), "--seed", "101",
               "--workers", str(len(hosts)), "--hosts", *hosts, "--address", before["pilot-a"]["ip"],
               "--port", "9443", "--size", str(nbytes), "--lease-seconds", "600"]
    save(folder / "command.json", command)
    start = time.monotonic_ns()
    with (folder / "stdout.txt").open("x") as out, (folder / "stderr.txt").open("x") as err:
        outcome = subprocess.run(command, timeout=900, stdout=out, stderr=err)
    save(folder / "timing.json", dict(start_ns=start, finish_ns=time.monotonic_ns(),
                                      exit_code=outcome.returncode))
    outcome.check_returncode()
    if case != "loss":
        after = inventory(outputs)
        save(folder / "after.json", after)
        save(folder / "counters.json", compare(before, after))
    paired = case in ("smoke", "paired")
    verifier = [sys.executable, "-m", "agentic_engine.pilot_verify", str(job)]
    if paired:
        verifier += ["--inventory", str(folder / "before.json")]
    checked = json.loads(subprocess.check_output(verifier, timeout=600))
    save(folder / "verified.json", checked)
    report = json.loads((job / "report.json").read_text())
    states = [h["state"] for h in report["history"]]
    if states != (["worker_lost", "committed"] if case == "loss" else ["committed"]):
        raise ValueError("unexpected lease history")
    if checked["verified_rows"] * 16 != nbytes or checked["inventory_matched"] != paired:
        raise ValueError("volume or placement mismatch")
    if case in ("paired", "loss"):
        baseline = json.loads((root / "one/job/report.json").read_text())
        if baseline["groups"] != report["groups"]:
            raise ValueError("wrong result compared with one-worker run")
    print(case, checked, states, flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("case", choices=("smoke", "one", "paired", "loss"))
    parser.add_argument("bindings", type=Path)
    args = parser.parse_args()
    trial(args.root, args.case, json.loads(args.bindings.read_text()))
