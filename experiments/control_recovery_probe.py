"""Abrupt local process exits at the control-plane persistence boundaries."""

import argparse
import hashlib
import itertools
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import time
from unittest.mock import patch

from agentic_engine.control import ControlPlane, fixture
from agentic_engine.coordination import Rejected


PHASES = (
    "running_committed",
    "artifact_durable",
    "receipt_transaction_uncommitted",
    "receipt_committed_before_response",
)
EXIT_CODE = 73


def child(workspace: Path, phase: str, seed: int) -> None:
    def crash(selected: str) -> None:
        if selected == phase:
            os._exit(EXIT_CODE)

    control = ControlPlane(workspace, {"test": fixture(seed=seed, rows=2048)}, fault_hook=crash)
    plan = control.propose("test", 2, 256, control.skill()["digest"])
    control.execute(plan["plan_id"], "crashed-request")
    raise AssertionError("selected crash boundary was not reached")


def check_case(workspace: Path, phase: str, seed: int) -> dict:
    workspace.mkdir(parents=True, exist_ok=False)
    process = subprocess.run(
        [sys.executable, "-m", "experiments.control_recovery_probe", "--child-workspace", str(workspace), "--phase", phase, "--seed", str(seed)],
        capture_output=True, text=True, timeout=60,
    )
    (workspace / "child.stdout.txt").write_text(process.stdout)
    (workspace / "child.stderr.txt").write_text(process.stderr)
    if process.returncode != EXIT_CODE:
        raise AssertionError(f"child did not exit at {phase}: {process.returncode}: {process.stderr}")
    rows = fixture(seed=seed, rows=2048)
    control = ControlPlane(workspace, {"test": rows})
    try:
        plan_id = control.propose("test", 2, 256, control.skill()["digest"])["plan_id"]
        status = control.receipt("crashed-request")
        completed = phase == "receipt_committed_before_response"
        expected_status = "completed" if completed else "interrupted"
        if status["status"] != expected_status:
            raise AssertionError(f"wrong recovered status: {status}")
        observations = control.memory(plan_id)["observations"]
        if len(observations) != int(completed):
            raise AssertionError("receipt and verified memory did not commit atomically")
        artifacts = sorted(workspace.glob("[a-f0-9]" * 64 + ".json"))
        if len(artifacts) != int(phase != "running_committed"):
            raise AssertionError("unexpected artifact presence at crash boundary")
        if artifacts:
            expected = [[key, sum(value for _, value in group)] for key, group in itertools.groupby(sorted(rows), key=lambda row: row[0])]
            if json.loads(artifacts[0].read_text())["groups"] != expected:
                raise AssertionError("artifact differs from independent full-source reference")
        with patch.object(control, "_run", side_effect=AssertionError("recovery must not execute workers")):
            if completed:
                recovered = control.execute(plan_id, "crashed-request")
                if recovered != status["receipt"]:
                    raise AssertionError("lost-response retry changed committed receipt")
                if len(control.memory(plan_id)["observations"]) != 1:
                    raise AssertionError("retry duplicated verified memory")
            else:
                try:
                    control.execute(plan_id, "crashed-request")
                except Rejected:
                    pass
                else:
                    raise AssertionError("interrupted attempt was silently rerun")
        return {"phase": phase, "seed": seed, "child_returncode": process.returncode, "recovered_status": status["status"], "observations": len(observations), "artifacts": len(artifacts), "artifact_reference_checked": bool(artifacts), "retry_without_execution_checked": True, "receipt": status["receipt"]}
    finally:
        control.close()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path)
    parser.add_argument("--child-workspace", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--phase", choices=PHASES, help=argparse.SUPPRESS)
    parser.add_argument("--seed", type=int, default=101, help=argparse.SUPPRESS)
    arguments = parser.parse_args()
    if arguments.child_workspace is not None:
        if arguments.phase is None:
            parser.error("child requires a phase")
        child(arguments.child_workspace, arguments.phase, arguments.seed)
        return
    if arguments.output is None or arguments.output.exists():
        parser.error("Choose a new output directory to preserve earlier evidence")
    arguments.output.mkdir(parents=True)
    sources = [Path(__file__), Path("agentic_engine/control.py"), Path("agentic_engine/coordination.py"), Path("skills/execute-bounded-shard/SKILL.md"), Path("pyproject.toml"), Path("uv.lock")]
    evidence = {"created_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "python": sys.version, "platform": platform.platform(), "scope": "local os._exit during persistence; no power loss, distributed failover, worker-time kill or throughput claim", "source_sha256": {str(path): hashlib.sha256(path.read_bytes()).hexdigest() for path in sources}, "cases": []}
    for seed in (101, 202, 303):
        for phase in PHASES:
            result = check_case(arguments.output / f"{seed}-{phase}", phase, seed)
            evidence["cases"].append(result)
            (arguments.output / "evidence.json").write_text(json.dumps(evidence, indent=2, sort_keys=True) + "\n")
            print(f"{seed} / {phase}: {result['recovered_status']} PASS", flush=True)


if __name__ == "__main__":
    main()
