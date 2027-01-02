"""Run a guest failover drill only in the disposable lab created by lima_setup."""

import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import subprocess
import time

from deploy.sprint1.lima_setup import shell


def check(ok, message):
    if not ok:
        raise ValueError(message)


def current():
    rows = subprocess.check_output(["limactl", "list", "--json"], text=True).splitlines()
    return {item["name"]: item for item in map(json.loads, rows)}


def observe(output, event, **fields):
    with (output / "hypervisor.jsonl").open("a") as stream:
        stamp = datetime.now(timezone.utc).isoformat()
        stream.write(json.dumps(dict(utc=stamp, host_ns=time.monotonic_ns(), event=event, **fields)) + "\n")
        stream.flush()
        os.fsync(stream.fileno())
    print(stamp, event, flush=True)


def run(output):
    hosts = json.loads((output / "inventory.json").read_text())
    home = Path(os.environ["LIMA_HOME"]).resolve()
    check(home.parent.name.startswith("ae-vm.") and home.name == "lima", "not a disposable lab")
    check(not (output / "hypervisor.jsonl").exists(), "require fresh evidence")
    check(set(hosts) == {"pilot-a", "pilot-b", "coordinator"}, "wrong targets")
    machines = current()
    check(set(machines) == set(hosts), "unexpected lab members")
    for name, info in hosts.items():
        folder = home / name
        check(Path(machines[name]["dir"]) == folder and not folder.is_symlink(), "wrong directory")
        check(machines[name]["status"] == "Running", "guest unavailable")
        check(hashlib.sha256((folder / "vz-identifier").read_bytes()).hexdigest() == info["instance"],
              "instance changed")
        check(shell(name, "cat", "/proc/sys/kernel/random/boot_id") == info["boot"], "guest rebooted")
    observe(output, "all_running", boots={name: info["boot"] for name, info in hosts.items()})
    command = ["limactl", "shell", "--workdir", "/tmp", "coordinator", "--", "sh", "-ec",
               'cd "$HOME/engine"; test -f followup/paired/verified.json; test ! -e followup/loss; '
               'PYTHONPATH=vendor python3 -m deploy.sprint1.guest_trial followup loss bindings.json']
    with subprocess.Popen(command) as runner:
        end = time.monotonic() + 25
        while time.monotonic() < end:
            check(runner.poll() is None, "coordinator ended early")
            line = shell("coordinator", "sh", "-c",
                         'head -1 "$HOME/engine/followup/loss/job/trace.jsonl" 2>/dev/null || true')
            if line:
                break
            time.sleep(0.1)
        else:
            raise TimeoutError("no assignment observed")
        first = json.loads(line)
        registrations = first["registrations"]
        check(first["event"] == "issued" and first["epoch"] == 1 and len(registrations) == 2,
              "wrong epoch")
        time.sleep(0.8)
        evidence = {}
        for w, name in zip(registrations, ("pilot-a", "pilot-b"), strict=True):
            check(w["host"] == name and w["boot"] == hosts[name]["boot"], "wrong worker")
            pid = int(w["pid"])
            sample = shell(name, "ps", "-p", str(pid), "-o", "comm=,stat=,pcpu=")
            check(sample.startswith("python") and float(sample.split()[-1]) > 0, "inactive process")
            evidence[name] = dict(pid=pid, activity=sample, session=w["session"])
        observe(output, "active_assignment", sessions=evidence, epoch=1)
        check(runner.poll() is None, "job already finished")
        observe(output, "stop_requested", instance=hosts["pilot-b"]["instance"])
        subprocess.run(["limactl", "stop", "--force", "pilot-b"], check=True, timeout=45)
        states = {k: v["status"] for k, v in current().items()}
        observe(output, "after_stop", states=states)
        check(states == {"coordinator": "Running", "pilot-a": "Running", "pilot-b": "Stopped"},
              "guest loss unconfirmed")
        code = runner.wait(timeout=900)
        observe(output, "coordinator_exit", code=code)
        check(code == 0, "recovery failed")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("output", type=Path)
    p.add_argument("--stop-disposable-pilot-b", action="store_true", required=True)
    run(p.parse_args().output)
