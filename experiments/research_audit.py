"""Cross-check retained measurements and reproduce two review findings in disposable directories."""

import argparse
from collections import defaultdict
from dataclasses import asdict
import gzip
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import statistics
import sys
import tempfile
import time
from unittest.mock import patch
import zipfile

from agentic_engine.control import ControlPlane, fixture
from custom_engine import DurableEngine, Event
from custom_engine.delta_source import DeltaSource
from experiments.source_activation_model import Config, explore


ROOT = Path("artifacts/empirical")


def check(condition, label):
    if not condition:
        raise AssertionError(label)


def load(path):
    return json.loads(path.read_bytes())


def lines(path):
    return [json.loads(line) for line in path.read_bytes().splitlines()]


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def archives():
    counts = {}
    for index in range(1, 7):
        path = ROOT / f"final-source-snapshot-{index:02}.zip"
        manifest = load(path.with_suffix(".json"))
        check(sha(path) == manifest["archive_sha256"], path)
        with zipfile.ZipFile(path) as archive:
            verified = {name: hashlib.sha256(archive.read(name)).hexdigest() for name in archive.namelist()}
            check(len(verified) == len(archive.namelist()) and verified == manifest["files_sha256"], path)
        counts[path.name] = len(verified)
    return counts


def difference(trials, left, right, metric, scale):
    seeds = sorted(trials)
    values = [(trials[seed][left][metric] - trials[seed][right][metric]) / scale for seed in seeds]
    check(len(values) == 5, "expected five pairs")
    mean = statistics.mean(values)
    margin = 2.776 * statistics.stdev(values) / math.sqrt(5)
    return {"mean_ms": mean, "exploratory_interval_ms": [mean - margin, mean + margin], "paired_ms": values}


def engine_runs():
    reports = {}
    for name in ("primary-01", "replication-01", "checkpoint-tail-01"):
        directory = ROOT / name
        blocks = defaultdict(lambda: defaultdict(dict))
        total = 0
        specifications = load(directory / "manifest.json")["trials"]
        paths = sorted(path for path in (directory / "trials").glob("*.json") if not path.name.endswith(".spec.json"))
        for path, spec in zip(paths, specifications, strict=True):
            trial = load(path)
            check(trial["specification"] == spec and trial["oracle"] == trial["recovery_oracle"], path)
            count = trial["completed"]
            check(count == spec["records"] == trial["admitted"] == trial["offered"] == trial["oracle"]["rows"], path)
            check(sum(operation["bytes_written"] for operation in trial["operations"].values()) == trial["total_bytes_written"], path)
            check(trial["end_publication_debt_records"] == trial["end_checkpoint_debt_records"] == 0, path)
            with gzip.open(path.parent / trial["latency_samples"], "rt") as stream:
                samples = json.load(stream)
            for kind in ("visibility", "ack"):
                values = sorted(samples[kind + "_ns"])
                check(len(values) == count and values[0] >= 0, path)
                for percentile in (50, 95, 99):
                    rank = (count * percentile + 99) // 100
                    check(values[rank - 1] / 1e6 == trial[f"{kind}_p{percentile}_ms"], path)
            group = blocks[spec["workload"]][spec["seed"]]
            check(spec["policy"] not in group, "duplicate policy")
            group[spec["policy"]] = trial
            total += count
        for workload in blocks.values():
            for group in workload.values():
                check(len(group) == 5 and len({row["oracle"]["logical_work_sha256"] for row in group.values()}) == 1, name)
        reports[name] = {"trials": len(paths), "events": total, "joint_minus_independent_p99": {
            label: difference(group, "joint", "independent", "visibility_p99_ms", 1) for label, group in blocks.items()}}
    return reports


def reuse_runs():
    reports = {}
    identities = {}
    for name in ("reuse-primary-01", "reuse-replication-01"):
        trials = lines(ROOT / name / "trials.jsonl")
        cuts = lines(ROOT / name / "cuts.jsonl")
        blocks = defaultdict(lambda: defaultdict(dict))
        seen = defaultdict(set)
        for trial in trials:
            group = blocks[trial["workload"]][trial["seed"]]
            check(trial["verified"] and trial["cuts_completed"] == 14 and trial["strategy"] not in group, name)
            group[trial["strategy"]] = trial
        for cut in cuts:
            key = (cut["workload"], cut["seed"], cut["phase"])
            identity = tuple(cut[field] for field in ("input_rows", "source_digest", "semantic_digest", "plan_id", "activation_id", "output_digest"))
            check(cut["verified"] and identities.setdefault(key, identity) == identity and cut["strategy"] not in seen[key], key)
            seen[key].add(cut["strategy"])
        check(len(trials) == 100 and len(seen) == 350 and all(len(modes) == 4 for modes in seen.values()), name)
        reports[name] = {"trials": len(trials), "cuts": len(cuts), "reference_rows": sum(row["input_rows"] for row in cuts),
                         "frontier_minus_trace": {label: difference(group, "frontier", "dependency-trace", "total_measured_ns", 1e6)
                                                  for label, group in blocks.items()}}
    return reports


def groups(rows):
    sums = defaultdict(int)
    for key, value in rows:
        sums[key] += value
    return [list(pair) for pair in sorted(sums.items())]


def check_artifact(path, rows, receipt=None):
    if receipt:
        check(receipt["artifact_name"] == path.name and sha(path) == receipt["artifact_sha256"], path)
    check(load(path)["groups"] == groups(rows), path)


def integrations():
    probe = ROOT / "agentic-probe-02"
    modes = defaultdict(list)
    matched = defaultdict(set)
    for trial in lines(probe / "trials.jsonl"):
        check(trial["verified"] and trial["input_rows"] == trial["full_oracle_input_rows"] == 65536, "coordination")
        check(len(set(trial["data_worker_pids"])) == max(1, trial["requested_workers"]), "worker PIDs")
        matched[trial["seed"]].add((trial["snapshot_digest"], trial["plan_digest"], trial["skill_digest"], trial["output_digest"]))
        modes[trial["mode"]].append(trial["end_to_end_ns"] / 1e6)
    check(len(matched) == 5 and all(len(values) == 1 for values in matched.values()), "mode disagreement")
    check(len(modes) == 4 and all(len(times) == 5 for times in modes.values()), "mode count")
    faults = load(probe / "fault-cases.json")["cases"]
    check(len(faults) == 9 and all(case["rejected"] for case in faults), "faults")
    for name in ("mcp-bridge-01", "mcp-bridge-02"):
        receipt = load(ROOT / name / "evidence.json")["receipt"]
        check_artifact(ROOT / name / "runtime" / receipt["artifact_name"], fixture(), receipt)
    recovery = ROOT / "control-recovery-01"
    cases = load(recovery / "evidence.json")["cases"]
    check(len({(case["seed"], case["phase"]) for case in cases}) == len(cases) == 12, "crash count")
    for case in cases:
        completed = case["phase"] == "receipt_committed_before_response"
        check(case["child_returncode"] == 73 and case["observations"] == int(completed), case["phase"])
        check(case["recovered_status"] == ("completed" if completed else "interrupted"), case["phase"])
        paths = list((recovery / f"{case['seed']}-{case['phase']}").glob("*.json"))
        check(len(paths) == int(case["phase"] != "running_committed"), case["phase"])
        for path in paths:
            check_artifact(path, fixture(case["seed"], 2048), case["receipt"])
    delta = ROOT / "delta-source-03"
    evidence = load(delta / "evidence.json")
    snapshots = ranges = 0
    for item in evidence["sources"]:
        base = delta / f"source-{item['seed']}"
        raw = [row for frame in lines(base / "wal.jsonl") for row in frame["events"]]
        reader = DeltaSource(base / "delta")
        previous = None
        for record in item["cuts"]:
            version = record["cursor"]["version"]
            snapshot = reader.snapshot(version)
            check(record["cursor"] == asdict(snapshot.cursor), "cursor changed")
            check([asdict(row) for row in snapshot.events] == raw[:record["rows"]], "source mismatch")
            if previous is not None:
                added = reader.changes(previous.cursor, version).events
                check(previous.events + added == snapshot.events, "append mismatch")
                ranges += 1
            previous = snapshot
            snapshots += 1
    for receipt in evidence["mcp"]["receipts"]:
        snapshot = DeltaSource(delta / "source-101/delta").snapshot(receipt["source_cut"]["version"])
        check(asdict(snapshot.cursor) == receipt["source_cut"], "wrong source cut")
        check_artifact(delta / "mcp-runtime" / receipt["artifact_name"], snapshot.pairs(), receipt)
    return {"mode_median_ms": {mode: statistics.median(values) for mode, values in modes.items()},
            "rejections": len(faults), "crash_records": len(cases), "delta_snapshots": snapshots,
            "delta_ranges": ranges, "bridge_artifacts": 2, "delta_job_artifacts": len(evidence["mcp"]["receipts"])}


def activation():
    previous = load(ROOT / "source-activation-model-01/evidence.json")["cases"]
    for case in previous:
        live_json = json.loads(json.dumps(explore(Config(**case["config"]))))
        check(live_json == case, "activation model drift")
    additional = explore(Config(cuts=3, faults=2))
    check(additional["ok"] and not additional["capped"], "extended activation model did not exhaust")
    return {"reproduced": len(previous), "additional": additional}


def reproduce(root):
    findings = {}
    for case in ("sync-error", "partial-write"):
        path = root / case
        batch = [Event(0, 2, 3, 4)]
        with DurableEngine(path) as engine:
            def partial(descriptor, data):
                os.write(descriptor, data[:17])
                raise OSError("injected after 17 bytes")

            inject = patch.object(engine, "_write_all", side_effect=partial) if case == "partial-write" else patch.object(
                engine, "_sync", side_effect=OSError("injected sync failure"))
            with inject:
                try:
                    engine.append(batch)
                except OSError as error:
                    outcome = {"first_error": str(error), "reported_count": engine.durable_count,
                               "wal_bytes_after_error": (path / "wal.jsonl").stat().st_size}
                else:
                    raise AssertionError("injection missed")
            try:
                engine.append(batch)
            except RuntimeError as error:
                check("reopen" in str(error), "unexpected retry rejection")
                outcome["retry_rejected"] = True
            else:
                raise AssertionError("ambiguous retry succeeded")
        with DurableEngine(path) as recovered:
            outcome["recovered_count"] = recovered.durable_count
            check(recovered.durable_count == int(case == "sync-error"), "wrong recovered prefix")
        findings[case] = outcome
    snapshot = DeltaSource(ROOT / "delta-source-03/source-101/delta").snapshot(2)
    control = ControlPlane(root / "state", {"source": snapshot})
    try:
        exposed = control.catalog()["datasets"][0]["source_cut"]
        exposed["version"] = 101
        plan = control.propose("source", 1, 256, control.skill()["digest"])
        receipt = control.execute(plan["plan_id"], "review")
        artifact = root / "state" / receipt["artifact_name"]
        check_artifact(artifact, snapshot.pairs(), receipt)
        check(receipt["source_cut"] == asdict(snapshot.cursor), "catalog alias")
        findings["catalog-alias"] = {"actual_cut": asdict(snapshot.cursor), "reported_cut": receipt["source_cut"],
                                     "artifact_groups_match_actual": True, "scope": "direct Python API, no stdio alias"}
    finally:
        control.close()
    return findings


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    output = parser.parse_args().output
    output.mkdir(parents=True, exist_ok=False)
    paths = [Path("experiments/research_audit.py"), Path("experiments/source_activation_model.py"), Path("uv.lock"),
             *sorted(Path("custom_engine").glob("*.py")), *sorted(Path("agentic_engine").glob("*.py"))]
    report = {"created_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "python": sys.version,
              "platform": platform.platform(), "sha256": {str(path): sha(path) for path in paths},
              "scope": "same-workspace reanalysis, abstract rerun and disposable fault demonstrations",
              "archives": archives(), "engine": engine_runs(), "reuse": reuse_runs(), "integrations": integrations(),
              "activation": activation()}
    with tempfile.TemporaryDirectory() as temporary:
        report["repair_checks"] = reproduce(Path(temporary))
    (output / "audit.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    print(json.dumps(report["repair_checks"], indent=2))


if __name__ == "__main__":
    main()
