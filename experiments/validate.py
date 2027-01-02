import argparse
import hashlib
import importlib.metadata
import json
from pathlib import Path
import platform
import re
import subprocess
import sys
import time


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, required=True)
    arguments = parser.parse_args()
    if arguments.output.exists():
        parser.error("Choose a new output directory to preserve earlier evidence")
    arguments.output.mkdir(parents=True)
    commands = [("unit-tests", [sys.executable, "-m", "unittest", "discover", "-s", "tests", "-v"])]
    for protocol in ("correct", "new-transaction-after-ambiguous-commit", "staged-is-committed", "missing-fencing"):
        command = [sys.executable, "-m", "experiments.fault_model", "--events", "3", "--faults", "2", "--protocol", protocol]
        if protocol != "correct":
            command.append("--expect-counterexample")
        commands.append((protocol, command))
    evidence = {"created_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "python": sys.version, "platform": platform.platform(), "commands": []}
    evidence["packages"] = {}
    for package in ("pyarrow", "deltalake", "mcp", "mcp-types", "pydantic"):
        try:
            evidence["packages"][package] = importlib.metadata.version(package)
        except importlib.metadata.PackageNotFoundError:
            evidence["packages"][package] = None
    sources = sorted([*Path("custom_engine").glob("*.py"), *Path("agentic_engine").glob("*.py"), *Path("experiments").glob("*.py"), *Path("tests").glob("*.py"), *Path("skills").rglob("SKILL.md"), Path("pyproject.toml"), Path("uv.lock")])
    evidence["source_sha256"] = {str(path): hashlib.sha256(path.read_bytes()).hexdigest() for path in sources}
    for name, command in commands:
        started = time.perf_counter_ns()
        result = subprocess.run(command, capture_output=True, text=True, timeout=120)
        (arguments.output / f"{name}.stdout.txt").write_text(result.stdout)
        (arguments.output / f"{name}.stderr.txt").write_text(result.stderr)
        entry = {"name": name, "command": command[1:], "returncode": result.returncode, "wall_ns": time.perf_counter_ns() - started}
        if name == "unit-tests":
            match = re.search(r"Ran (\d+) tests", result.stderr)
            entry["tests_run"] = int(match.group(1)) if match else None
        elif result.stdout.strip():
            entry["model"] = json.loads(result.stdout)
        evidence["commands"].append(entry)
        (arguments.output / "evidence.json").write_text(json.dumps(evidence, indent=2, sort_keys=True) + "\n")
        print(f"{name}: {'PASS' if result.returncode == 0 else 'FAIL'}", flush=True)
        if result.returncode:
            raise RuntimeError(f"Validation failed: {name}\n{result.stderr}")


if __name__ == "__main__":
    main()
