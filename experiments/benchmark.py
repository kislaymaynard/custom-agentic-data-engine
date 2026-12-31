import argparse
import bisect
import csv
import gzip
import hashlib
import importlib.metadata
import json
import math
import os
from pathlib import Path
import platform
import random
import resource
import shutil
import statistics
import subprocess
import sys
import tempfile
import time

from experiments.policies import POLICIES, Observation, Settings, decide


WORKLOADS = ("steady", "bursty", "state-heavy")


def write_json(path: Path, value: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


def percentile(values: list[int | float], fraction: float) -> float:
    if not values:
        raise ValueError("Cannot compute a percentile of an empty collection")
    ordered = sorted(values)
    return float(ordered[max(0, math.ceil(fraction * len(ordered)) - 1)])


def generate(specification: dict, origin_ns: int) -> tuple[list, list[int]]:
    from custom_engine.engine import Event

    generator = random.Random(specification["seed"])
    count = specification["records"]
    duration_ns = int(specification["duration_s"] * 1e9)
    workload = specification["workload"]
    events = []
    offsets = []
    for sequence in range(count):
        position = sequence / max(count - 1, 1)
        if workload == "bursty":
            block_position = position * 8
            block = min(7, int(block_position))
            position = (block + (block_position - block) * 0.2) / 8
        offset = int(position * duration_ns)
        if workload == "state-heavy":
            key = sequence
            payload = "d" * 256
        elif workload == "bursty":
            key = 0 if generator.random() < 0.8 else generator.randrange(2048)
            payload = "b" * generator.choice((64, 128, 512))
        else:
            key = generator.randrange(1024)
            payload = "s" * 128
        events.append(Event(sequence, key, generator.randint(-10, 10), origin_ns + offset, payload))
        offsets.append(offset)
    return events, offsets


def normalized_state(state: dict) -> dict[int, int]:
    return {int(key): int(value) for key, value in state.items() if value != 0}


def verify_table(table_path: Path, events: list) -> dict:
    from deltalake import DeltaTable

    table = DeltaTable(str(table_path)).to_pyarrow_table(columns=["seq", "key", "value", "scheduled_ns", "payload"])
    columns = table.to_pydict()
    rows = sorted(zip(columns["seq"], columns["key"], columns["value"], columns["scheduled_ns"], columns["payload"]))
    expected = [(event.seq, event.key, event.value, event.scheduled_ns, event.payload) for event in events]
    if rows != expected:
        raise AssertionError("Independent Delta reader found lost, duplicate, or incorrect output rows")
    digest = hashlib.sha256(json.dumps(expected, separators=(",", ":")).encode()).hexdigest()
    logical_work = [(event.seq, event.key, event.value, event.payload) for event in events]
    logical_digest = hashlib.sha256(json.dumps(logical_work, separators=(",", ":")).encode()).hexdigest()
    return {"reader": "deltalake", "version": importlib.metadata.version("deltalake"), "rows": table.num_rows, "exact_rows_sha256": digest, "logical_work_sha256": logical_digest}


def run_trial(specification: dict, output: Path) -> dict:
    from custom_engine.engine import DurableEngine

    origin_ns = time.perf_counter_ns()
    events, offsets = generate(specification, origin_ns)
    expected_state = {}
    for event in events:
        expected_state[event.key] = expected_state.get(event.key, 0) + event.value
    generation_ns = time.perf_counter_ns() - origin_ns
    settings = Settings(**specification["settings"])
    policy = specification["policy"]
    metrics = {operation: {"bytes_written": 0, "files_written": 0, "fsync_count": 0, "duration_ns": 0, "calls": 0} for operation in ("append", "process", "checkpoint", "publish")}
    visibility_latencies = []
    acknowledgement_latencies = []
    checkpoint_costs = []
    publication_costs = []
    processing_costs = []
    admission = 0
    max_source_backlog = 0
    max_execution_backlog = 0
    max_pending_output = 0
    max_replay = 0
    chunk_records = 64
    queue_bound = 4096
    timeout_s = max(15.0, specification["duration_s"] * 30)

    with tempfile.TemporaryDirectory(prefix="custom-engine-empirical-") as temporary:
        directory = Path(temporary)
        engine = DurableEngine(directory / "live")
        metrics["startup"] = {**engine.counters, "calls": 1}
        start_ns = time.perf_counter_ns()
        origin_shift = start_ns - origin_ns
        from dataclasses import replace

        events = [replace(event, scheduled_ns=event.scheduled_ns + origin_shift) for event in events]
        last_publication_ns = start_ns

        def execute(action: str, count: int = 0) -> None:
            nonlocal last_publication_ns
            operation_start = time.perf_counter_ns()
            delay_ms = specification.get("checkpoint_delay_ms", 0.0) if action == "checkpoint" else 0.0
            if delay_ms:
                time.sleep(delay_ms / 1000)
            if action == "append":
                result = engine.append(events[admission:admission + count])
            elif action == "process":
                result = engine.process(count)
            elif action == "checkpoint":
                result = engine.checkpoint()
            else:
                result = engine.publish()
            completion_ns = time.perf_counter_ns()
            for metric in ("bytes_written", "files_written", "fsync_count", "duration_ns"):
                if metric not in result:
                    raise AssertionError(f"Engine metric missing: {action}.{metric}")
                metrics[action][metric] += result[metric]
            metrics[action]["calls"] += 1
            elapsed = completion_ns - operation_start
            if action == "append":
                acknowledgement_latencies.extend(completion_ns - event.scheduled_ns for event in events[admission:admission + count])
            elif action == "process" and count:
                processing_costs.append(elapsed / count)
            elif action == "checkpoint":
                checkpoint_costs.append(elapsed)
            elif action == "publish":
                published_events = result["published_events"]
                visibility_latencies.extend(completion_ns - event.scheduled_ns for event in published_events)
                publication_costs.append(elapsed)
                last_publication_ns = completion_ns

        while engine.published_count < len(events):
            now_ns = time.perf_counter_ns()
            elapsed_ns = now_ns - start_ns
            if elapsed_ns > timeout_s * 1e9:
                raise TimeoutError(f"Trial exceeded {timeout_s}s; work is not silently dropped")
            offered = bisect.bisect_right(offsets, elapsed_ns)
            max_source_backlog = max(max_source_backlog, offered - admission)
            if admission < offered and engine.durable_count - engine.processed_count < queue_bound:
                chunk_end = min(admission + chunk_records, len(events))
                if chunk_end <= offered and engine.durable_count - engine.processed_count + chunk_end - admission <= queue_bound:
                    execute("append", chunk_end - admission)
                    admission = chunk_end
            now_ns = time.perf_counter_ns()
            ready = engine.processed_count - engine.published_count
            max_execution_backlog = max(max_execution_backlog, engine.durable_count - engine.processed_count)
            max_pending_output = max(max_pending_output, ready)
            max_replay = max(max_replay, engine.processed_count - engine.checkpointed_count)
            if admission == len(events) and engine.processed_count == len(events):
                if ready:
                    execute("publish")
                continue
            observation = Observation(
                now_ns=now_ns,
                durable=engine.durable_count,
                processed=engine.processed_count,
                published=engine.published_count,
                checkpointed=engine.checkpointed_count,
                oldest_pending_ns=events[engine.published_count].scheduled_ns if engine.published_count < engine.durable_count else None,
                since_publish_ns=now_ns - last_publication_ns,
                process_ns_per_record=max(processing_costs[-8:], default=5_000.0),
                checkpoint_ns=max(checkpoint_costs[-8:], default=2_000_000.0),
                publish_ns=max(publication_costs[-8:], default=2_000_000.0),
            )
            decision = decide(policy, observation, settings)
            if decision.action == "wait":
                time.sleep(0.0005)
            else:
                execute(decision.action, decision.records)

        publication_complete_ns = time.perf_counter_ns()
        live_rss_peak_bytes = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * (1 if sys.platform == "darwin" else 1024)
        if normalized_state(engine.state) != normalized_state(expected_state):
            raise AssertionError("Live aggregate differs from the integer reference calculation")
        replay_records = engine.durable_count - engine.checkpointed_count
        recovery_copy = directory / "recovery"
        shutil.copytree(directory / "live", recovery_copy)
        recovery_start = time.perf_counter_ns()
        recovered = DurableEngine(recovery_copy)
        while recovered.processed_count < recovered.durable_count:
            recovered.process(1024)
        if recovered.pending_count:
            recovered.publish()
        recovery_ns = time.perf_counter_ns() - recovery_start
        if normalized_state(recovered.state) != normalized_state(expected_state):
            raise AssertionError("Recovered aggregate differs from the reference calculation")
        recovery_oracle = verify_table(recovered.table_path, events)
        recovered.close()
        final_checkpoint_ns = 0
        if engine.checkpointed_count < engine.processed_count:
            final_checkpoint_start = time.perf_counter_ns()
            execute("checkpoint")
            final_checkpoint_ns = time.perf_counter_ns() - final_checkpoint_start
        drain_complete_ns = time.perf_counter_ns()
        oracle = verify_table(engine.table_path, events)
        engine.close()

    if len(visibility_latencies) != len(events) or len(acknowledgement_latencies) != len(events):
        raise AssertionError("Every offered record must have an ACK and published observation")
    latency_path = output.with_suffix(".latencies.json.gz")
    with gzip.open(latency_path, "wt") as latency_file:
        json.dump({"ack_ns": acknowledgement_latencies, "visibility_ns": visibility_latencies}, latency_file, separators=(",", ":"))
    measured_wall_ns = publication_complete_ns - start_ns
    total_bytes = sum(operation["bytes_written"] for operation in metrics.values())
    input_payload_bytes = sum(len(event.payload.encode()) + 32 for event in events)
    result = {
        "specification": specification,
        "offered": len(events), "admitted": admission, "rejected": 0, "completed": len(visibility_latencies),
        "generation_ns": generation_ns, "publication_wall_ns": measured_wall_ns,
        "complete_work_wall_ns_excluding_probe": measured_wall_ns + final_checkpoint_ns,
        "final_checkpoint_wall_ns": final_checkpoint_ns,
        "drain_complete_wall_ns_including_recovery_probe": drain_complete_ns - start_ns,
        "ack_p50_ms": percentile(acknowledgement_latencies, 0.5) / 1e6,
        "ack_p95_ms": percentile(acknowledgement_latencies, 0.95) / 1e6,
        "ack_p99_ms": percentile(acknowledgement_latencies, 0.99) / 1e6,
        "visibility_p50_ms": percentile(visibility_latencies, 0.5) / 1e6,
        "visibility_p95_ms": percentile(visibility_latencies, 0.95) / 1e6,
        "visibility_p99_ms": percentile(visibility_latencies, 0.99) / 1e6,
        "recovery_ms": recovery_ns / 1e6, "recovery_replay_records": replay_records,
        "recovery_scope": "same-process warm-cache engine reopen/replay from a coherent local copy; excludes interpreter startup, failure detection and copy creation; validates full retained WAL/output history",
        "visibility_measurement": "scheduled arrival to successful publish() return; independent reader validates final snapshots, not per-event reader polling",
        "total_bytes_written": total_bytes, "input_payload_bytes": input_payload_bytes,
        "byte_amplification": total_bytes / input_payload_bytes,
        "operations": metrics, "oracle": oracle, "recovery_oracle": recovery_oracle,
        "max_source_backlog": max_source_backlog, "max_execution_backlog": max_execution_backlog,
        "max_pending_output": max_pending_output, "max_replay_records": max_replay,
        "end_publication_debt_records": 0, "end_checkpoint_debt_records": 0,
        "live_process_rss_peak_bytes": live_rss_peak_bytes,
        "whole_trial_rss_peak_bytes": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * (1 if sys.platform == "darwin" else 1024),
        "latency_samples": latency_path.name,
    }
    write_json(output, result)
    return result


def paired_interval(differences: list[float]) -> dict:
    count = len(differences)
    average = statistics.mean(differences)
    critical = {1: 12.706, 2: 4.303, 3: 3.182, 4: 2.776, 5: 2.571, 6: 2.447, 7: 2.365, 8: 2.306, 9: 2.262}.get(count - 1, 2.262)
    margin = critical * statistics.stdev(differences) / math.sqrt(count) if count > 1 else None
    return {"paired_trials": count, "mean_difference": average, "ci95_low": None if margin is None else average - margin, "ci95_high": None if margin is None else average + margin, "method": "paired Student-t interval, approximate normality; exploratory and no multiplicity correction"}


def summarize(directory: Path) -> dict:
    trials = [json.loads(path.read_text()) for path in sorted((directory / "trials").glob("*.json")) if not path.name.endswith(".spec.json")]
    groups = {}
    for result in trials:
        key = (result["specification"]["workload"], result["specification"]["policy"])
        groups.setdefault(key, []).append(result)
    summary_rows = []
    for (workload, policy), results in sorted(groups.items()):
        summary_rows.append({
            "workload": workload, "policy": policy, "trials": len(results),
            "mean_visibility_p99_ms": statistics.mean(result["visibility_p99_ms"] for result in results),
            "max_visibility_p99_ms": max(result["visibility_p99_ms"] for result in results),
            "mean_recovery_ms": statistics.mean(result["recovery_ms"] for result in results),
            "mean_bytes_written": statistics.mean(result["total_bytes_written"] for result in results),
            "mean_byte_amplification": statistics.mean(result["byte_amplification"] for result in results),
            "mean_publication_files": statistics.mean(result["operations"]["publish"]["files_written"] for result in results),
            "visibility_pass_trials": sum(result["visibility_p99_ms"] <= result["specification"]["settings"]["visibility_ms"] for result in results),
            "recovery_probe_pass_trials": sum(result["recovery_ms"] <= result["specification"]["settings"]["recovery_ms"] for result in results),
        })
    comparisons = []
    for workload in sorted({key[0] for key in groups}):
        candidate = {result["specification"]["seed"]: result for result in groups.get((workload, "joint"), [])}
        for baseline in POLICIES:
            if baseline == "joint":
                continue
            controls = {result["specification"]["seed"]: result for result in groups.get((workload, baseline), [])}
            seeds = sorted(candidate.keys() & controls.keys())
            if not seeds:
                continue
            comparisons.append({"workload": workload, "baseline": baseline,
                "bytes_joint_minus_baseline": paired_interval([candidate[seed]["total_bytes_written"] - controls[seed]["total_bytes_written"] for seed in seeds]),
                "p99_ms_joint_minus_baseline": paired_interval([candidate[seed]["visibility_p99_ms"] - controls[seed]["visibility_p99_ms"] for seed in seeds])})
    summary = {"trial_count": len(trials), "groups": summary_rows, "paired_comparisons": comparisons}
    write_json(directory / "summary.json", summary)
    if summary_rows:
        with (directory / "summary.csv").open("w", newline="") as summary_file:
            writer = csv.DictWriter(summary_file, fieldnames=list(summary_rows[0]))
            writer.writeheader()
            writer.writerows(summary_rows)
    return summary


def main() -> None:
    parser = argparse.ArgumentParser()
    subparsers = parser.add_subparsers(dest="command", required=True)
    run_parser = subparsers.add_parser("run")
    run_parser.add_argument("--output", type=Path, required=True)
    run_parser.add_argument("--seeds", default="101,202,303,404,505")
    run_parser.add_argument("--workloads", default=",".join(WORKLOADS))
    run_parser.add_argument("--policies", default=",".join(POLICIES))
    run_parser.add_argument("--records", type=int, default=8192)
    run_parser.add_argument("--duration", type=float, default=1.2)
    run_parser.add_argument("--checkpoint-delay-ms", type=float, default=0.0)
    trial_parser = subparsers.add_parser("trial")
    trial_parser.add_argument("--spec", type=Path, required=True)
    trial_parser.add_argument("--output", type=Path, required=True)
    summary_parser = subparsers.add_parser("summarize")
    summary_parser.add_argument("directory", type=Path)
    arguments = parser.parse_args()
    if arguments.command == "trial":
        result = run_trial(json.loads(arguments.spec.read_text()), arguments.output)
        print(json.dumps({"completed": result["completed"], "p99_ms": result["visibility_p99_ms"]}))
        return
    if arguments.command == "summarize":
        print(json.dumps(summarize(arguments.directory), indent=2))
        return
    if arguments.records < 64 or arguments.duration <= 0 or arguments.checkpoint_delay_ms < 0:
        parser.error("records >= 64, duration > 0, and checkpoint delay >= 0 required")
    seeds = [int(seed) for seed in arguments.seeds.split(",")]
    workloads = arguments.workloads.split(",")
    policies = arguments.policies.split(",")
    if len(seeds) != len(set(seeds)) or len(workloads) != len(set(workloads)) or len(policies) != len(set(policies)):
        parser.error("Seeds, workloads and policies must be unique")
    if not set(workloads) <= set(WORKLOADS) or not set(policies) <= set(POLICIES):
        parser.error("Unknown workload or policy")
    if arguments.output.exists():
        parser.error("Output directory exists; choose a fresh evidence directory")
    arguments.output.mkdir(parents=True)
    settings = Settings().__dict__
    specifications = []
    for workload in workloads:
        for seed in seeds:
            block = [{"workload": workload, "seed": seed, "policy": policy, "records": arguments.records, "duration_s": arguments.duration, "settings": settings, "checkpoint_delay_ms": arguments.checkpoint_delay_ms} for policy in policies]
            random.Random(seed).shuffle(block)
            specifications.extend(block)
    source_paths = sorted([*Path("custom_engine").glob("*.py"), *Path("experiments").glob("*.py"), Path("docs/empirical-validation-plan.md"), Path("pyproject.toml"), Path("uv.lock")])
    manifest = {"created_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "python": sys.version, "platform": platform.platform(), "cpu_count": os.cpu_count(), "packages": {name: importlib.metadata.version(name) for name in ("pyarrow", "deltalake")}, "clock": str(time.get_clock_info("perf_counter")), "source_sha256": {str(path): hashlib.sha256(path.read_bytes()).hexdigest() for path in source_paths if path.exists()}, "trials": specifications, "scope": "single local machine; synthetic open-loop inputs and real filesystem/Parquet/Delta operations; no distributed or PB validation"}
    write_json(arguments.output / "manifest.json", manifest)
    for position, specification in enumerate(specifications, 1):
        stem = f'{position:03}-{specification["workload"]}-{specification["seed"]}-{specification["policy"]}'
        spec_path = arguments.output / "trials" / f"{stem}.spec.json"
        result_path = arguments.output / "trials" / f"{stem}.json"
        write_json(spec_path, specification)
        process = subprocess.run([sys.executable, "-m", "experiments.benchmark", "trial", "--spec", str(spec_path), "--output", str(result_path)], capture_output=True, text=True, timeout=max(60, arguments.duration * 60))
        if process.returncode:
            write_json(arguments.output / "failure.json", {"specification": specification, "stdout": process.stdout, "stderr": process.stderr, "returncode": process.returncode})
            raise RuntimeError(f"Trial failed: {stem}\n{process.stderr}")
        result = json.loads(result_path.read_text())
        print(f'{position}/{len(specifications)} {stem}: p99={result["visibility_p99_ms"]:.2f}ms bytes={result["total_bytes_written"]} recovery={result["recovery_ms"]:.2f}ms', flush=True)
    print(json.dumps(summarize(arguments.output), indent=2))


if __name__ == "__main__":
    main()
