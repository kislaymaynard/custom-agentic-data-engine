"""Measure trusted-local DAG reuse and live-root maintenance, not PB streaming."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
import hashlib
from itertools import groupby
import json
import math
import os
from pathlib import Path
import platform
import random
import statistics
import sys
import time

from agentic_engine.reuse import Ledger, leaf, make_plan, make_segment, merge, source_range


STRATEGIES = ("recompute", "whole-cut", "dependency-trace", "frontier")
WORKLOADS = ("repeated", "append-correct", "local-skill", "global-change", "retained-roots")
SEEDS = (101, 202, 303, 404, 505)


@dataclass(frozen=True)
class FixtureCut:
    rows: tuple[tuple[tuple[int, int], ...], ...]
    multipliers: tuple[int, ...]
    versions: tuple[int, ...]


def content_digest(value: object) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def fixtures(seed: int, workload: str, cuts: int, segment_rows: int) -> tuple[FixtureCut, ...]:
    if workload not in WORKLOADS:
        raise ValueError("unknown workload")
    generator = random.Random(seed)
    rows = [tuple((generator.randrange(64), generator.randint(-100, 100)) for _ in range(segment_rows)) for _ in range(16)]
    multipliers = [1] * 16
    versions = [1] * 16
    result = []
    for phase in range(cuts):
        visible = min(16, 8 + phase) if workload == "append-correct" else 16
        if phase:
            if workload == "append-correct" and phase > 8:
                selected = (phase - 9) % 16
                rows[selected] = tuple((key, value + phase) for key, value in rows[selected])
            elif workload == "local-skill":
                selected = (phase - 1) % 16
                multipliers[selected] = phase + 1
                versions[selected] = phase + 1
            elif workload == "global-change":
                multipliers = [phase + 1] * 16
                versions = [phase + 1] * 16
            elif workload == "retained-roots":
                selected = (phase - 1) % 16
                rows[selected] = tuple((key, value - phase) for key, value in rows[selected])
        result.append(FixtureCut(tuple(rows[:visible]), tuple(multipliers[:visible]), tuple(versions[:visible])))
    return tuple(result)


def direct_reference(cut: FixtureCut) -> tuple[tuple[int, int], ...]:
    values = sorted(
        (key, value * multiplier)
        for segment, multiplier in zip(cut.rows, cut.multipliers, strict=True)
        for key, value in segment
    )
    return tuple((key, sum(value for _, value in entries)) for key, entries in groupby(values, key=lambda entry: entry[0]))


def build_plan(cut: FixtureCut, previous_segments: dict) -> tuple[object, dict]:
    segments = {}
    nodes = []
    for index, (rows, multiplier, version) in enumerate(zip(cut.rows, cut.multipliers, cut.versions, strict=True)):
        segment_id = f"segment-{index:04}"
        previous = previous_segments.get(segment_id)
        segment = previous if previous is not None and previous.rows is rows else make_segment(segment_id, rows)
        segments[segment_id] = segment
        nodes.append(leaf(segment, multiplier=multiplier, skill=f"dict-scale-v{version}", version=version))
    while len(nodes) > 1:
        nodes = [merge(tuple(nodes[start:start + 2])) if len(nodes[start:start + 2]) == 2 else nodes[start] for start in range(0, len(nodes), 2)]
    expected_cut = tuple(source_range(segment) for segment in segments.values())
    return make_plan(nodes[0], expected_cut), segments


def _delta(before: dict, after: dict) -> dict:
    return {key: after[key] - before.get(key, 0) for key in after if type(after[key]) is int}


def run_trial(seed: int, workload: str, strategy: str, cuts: int = 14, segment_rows: int = 256, budget: int = 512) -> tuple[dict, list[dict]]:
    generated = time.perf_counter_ns()
    inputs = fixtures(seed, workload, cuts, segment_rows)
    generation_ns = time.perf_counter_ns() - generated
    ledger = Ledger(strategy, max_live_artifacts=budget)
    segments = {}
    held = []
    expected_readers = {}
    rows = []
    preparation_ns = 0
    ledger_ns = 0
    oracle_ns = 0
    total_measured_ns = 0
    reader_checks = 0
    retention = 8 if workload == "retained-roots" else 2
    recovery_retention = 8 if workload == "retained-roots" else 3
    for phase, cut in enumerate(inputs):
        started = time.perf_counter_ns()
        plan, segments = build_plan(cut, segments)
        prepared = time.perf_counter_ns()
        before = dict(ledger.stats)
        maintenance_started = time.perf_counter_ns()
        for expires, pin_id in tuple(held):
            if expires <= phase:
                retained = ledger.read_pin(pin_id)
                if retained.groups != expected_readers.pop(pin_id):
                    raise AssertionError("a held historical root changed or was reclaimed")
                reader_checks += 1
                ledger.unpin(pin_id)
                held.remove((expires, pin_id))
        ledger.collect()
        outcome = ledger.activate(plan, expected_predecessor=ledger.active_id, epoch=1, request_id=phase + 1)
        activated = time.perf_counter_ns()
        expected = direct_reference(cut)
        checked = time.perf_counter_ns()
        if outcome.groups != expected or any(type(value) is not int for group in outcome.groups for value in group):
            raise AssertionError("full source-reference output differs from the activated root")
        pinned_started = time.perf_counter_ns()
        pin_id = f"reader-{phase}"
        ledger.pin(pin_id, outcome.activation_id)
        held.append((phase + retention, pin_id))
        expected_readers[pin_id] = expected
        if phase % 3 == 0:
            pin_id = f"recovery-{phase}"
            ledger.pin(pin_id, outcome.activation_id)
            held.append((phase + recovery_retention, pin_id))
            expected_readers[pin_id] = expected
        finished = time.perf_counter_ns()
        phase_preparation = prepared - started
        phase_ledger = activated - maintenance_started + finished - pinned_started
        phase_oracle = checked - activated
        preparation_ns += phase_preparation
        ledger_ns += phase_ledger
        oracle_ns += phase_oracle
        total_measured_ns += finished - started
        after = dict(ledger.stats)
        rows.append({
            "seed": seed,
            "workload": workload,
            "strategy": strategy,
            "phase": phase,
            "input_rows": sum(len(segment) for segment in cut.rows),
            "source_digest": content_digest(cut.rows),
            "semantic_digest": content_digest((cut.multipliers, cut.versions)),
            "plan_id": plan.plan_id,
            "activation_id": outcome.activation_id,
            "output_digest": content_digest(outcome.groups),
            "preparation_ns": phase_preparation,
            "ledger_ns": phase_ledger,
            "oracle_ns": phase_oracle,
            "total_measured_ns": finished - started,
            "stats_delta": _delta(before, after),
            "stats": after,
            "verified": True,
        })
    started = time.perf_counter_ns()
    for _, pin_id in held:
        retained = ledger.read_pin(pin_id)
        if retained.groups != expected_readers[pin_id]:
            raise AssertionError("historical root differs during final retention drain")
        reader_checks += 1
        ledger.unpin(pin_id)
    ledger.collect()
    drain_ns = time.perf_counter_ns() - started
    ledger_ns += drain_ns
    total_measured_ns += drain_ns
    stats = dict(ledger.stats)
    return {
        "seed": seed,
        "workload": workload,
        "strategy": strategy,
        "cuts_completed": len(rows),
        "verified": all(row["verified"] for row in rows),
        "reader_checks": reader_checks,
        "input_generation_ns": generation_ns,
        "preparation_ns": preparation_ns,
        "ledger_ns": ledger_ns,
        "oracle_ns": oracle_ns,
        "retention_drain_ns": drain_ns,
        "total_measured_ns": total_measured_ns,
        "stats": stats,
        "output_sequence_digest": content_digest([row["output_digest"] for row in rows]),
        "source_sequence_digest": content_digest([row["source_digest"] for row in rows]),
        "plan_sequence_digest": content_digest([row["plan_id"] for row in rows]),
    }, rows


def interval(values: list[float]) -> dict:
    mean = statistics.mean(values)
    if len(values) != 5:
        return {"n": len(values), "mean": mean, "low": None, "high": None}
    margin = 2.7764451051977987 * statistics.stdev(values) / math.sqrt(len(values))
    return {"n": len(values), "mean": mean, "low": mean - margin, "high": mean + margin}


def summarize(trials: list[dict]) -> dict:
    groups = []
    comparisons = []
    for workload in sorted({trial["workload"] for trial in trials}):
        by_strategy = {}
        for strategy in STRATEGIES:
            selected = [trial for trial in trials if trial["workload"] == workload and trial["strategy"] == strategy]
            if not selected:
                continue
            by_strategy[strategy] = {trial["seed"]: trial for trial in selected}
            groups.append({
                "workload": workload,
                "strategy": strategy,
                "trials": len(selected),
                "mean_ledger_ms": statistics.mean(trial["ledger_ns"] / 1e6 for trial in selected),
                "mean_preparation_ms": statistics.mean(trial["preparation_ns"] / 1e6 for trial in selected),
                "mean_oracle_ms": statistics.mean(trial["oracle_ns"] / 1e6 for trial in selected),
                "mean_total_ms": statistics.mean(trial["total_measured_ns"] / 1e6 for trial in selected),
                "mean_leaf_rows_computed": statistics.mean(trial["stats"]["leaf_rows_computed"] for trial in selected),
                "mean_nodes_computed": statistics.mean(trial["stats"]["nodes_computed"] for trial in selected),
                "mean_metadata_node_visits": statistics.mean(trial["stats"]["metadata_node_visits"] for trial in selected),
                "max_peak_live_artifacts": max(trial["stats"]["peak_live_artifacts"] for trial in selected),
                "all_cuts_verified": all(trial["verified"] for trial in selected),
            })
        if "frontier" in by_strategy and "dependency-trace" in by_strategy:
            candidate = by_strategy["frontier"]
            baseline = by_strategy["dependency-trace"]
            seeds = sorted(candidate.keys() & baseline.keys())
            for metric in ("ledger_ns", "total_measured_ns"):
                differences = [(candidate[seed][metric] - baseline[seed][metric]) / 1e6 for seed in seeds]
                comparisons.append({"workload": workload, "metric": metric.replace("_ns", "_ms"), "frontier_minus_dependency_trace": interval(differences)})
    return {"groups": groups, "paired_comparisons": comparisons}


def _write_json(path: Path, value: object) -> None:
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--seeds", type=int, nargs="+", default=list(SEEDS))
    parser.add_argument("--workloads", nargs="+", choices=WORKLOADS, default=list(WORKLOADS))
    parser.add_argument("--cuts", type=int, default=14)
    parser.add_argument("--segment-rows", type=int, default=256)
    parser.add_argument("--budget", type=int, default=512)
    arguments = parser.parse_args()
    if arguments.output.exists():
        parser.error("choose a new output destination to preserve earlier evidence")
    if min(arguments.cuts, arguments.segment_rows, arguments.budget) < 1:
        parser.error("cuts, segment rows and budget must be positive")
    if len(set(arguments.seeds)) != len(arguments.seeds) or len(set(arguments.workloads)) != len(arguments.workloads):
        parser.error("seeds and workloads must not repeat")
    arguments.output.mkdir(parents=True)
    source_paths = sorted([
        *Path("agentic_engine").glob("*.py"),
        *Path("experiments").glob("reuse*.py"),
        *Path("tests").glob("*reuse*.py"),
        Path("docs/reuse-validation-plan.md"),
        Path("pyproject.toml"),
        Path("uv.lock"),
    ])
    manifest = {
        "created_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "python": sys.version,
        "platform": platform.platform(),
        "cpu_count": os.cpu_count(),
        "configuration": {"seeds": arguments.seeds, "workloads": arguments.workloads, "cuts": arguments.cuts, "segment_rows": arguments.segment_rows, "max_live_artifacts": arguments.budget, "strategies": STRATEGIES},
        "source_sha256": {str(path): hashlib.sha256(path.read_bytes()).hexdigest() for path in source_paths},
        "scope": "trusted-local in-memory immutable integer DAGs and logical cut/retention sequence; no concurrent source, Delta, MCP, LLM or distributed durability",
        "timing": "preparation, ledger activation/retention/drain, independent full oracle measured separately and totaled; input generation/evidence hashing/writing excluded",
        "budget": "unique live artifact count including current+candidate handoff; not bytes, RSS or full-system memory",
        "trial_order": [],
    }
    _write_json(arguments.output / "manifest.json", manifest)
    trials = []
    with (arguments.output / "trials.jsonl").open("x") as trial_file, (arguments.output / "cuts.jsonl").open("x") as cut_file:
        for workload in arguments.workloads:
            for seed in arguments.seeds:
                order = list(STRATEGIES)
                random.Random(f"{workload}-{seed}").shuffle(order)
                block = {}
                for strategy in order:
                    manifest["trial_order"].append({"workload": workload, "seed": seed, "strategy": strategy})
                    _write_json(arguments.output / "manifest.json", manifest)
                    result, cut_rows = run_trial(seed, workload, strategy, arguments.cuts, arguments.segment_rows, arguments.budget)
                    block[strategy] = result
                    trials.append(result)
                    trial_file.write(json.dumps(result, sort_keys=True) + "\n")
                    trial_file.flush()
                    for row in cut_rows:
                        cut_file.write(json.dumps(row, sort_keys=True) + "\n")
                    cut_file.flush()
                    print(f'{workload} seed={seed} {strategy}: ledger={result["ledger_ns"] / 1e6:.3f}ms total={result["total_measured_ns"] / 1e6:.3f}ms', flush=True)
                for field in ("cuts_completed", "reader_checks", "output_sequence_digest", "source_sequence_digest", "plan_sequence_digest"):
                    if len({trial[field] for trial in block.values()}) != 1:
                        raise AssertionError(f"unequal logical work or output across strategies: {field}")
                for field in ("leaf_rows_computed", "leaf_rows_verified", "nodes_computed", "nodes_verified", "nodes_reused", "retained_artifacts", "peak_live_artifacts"):
                    if block["frontier"]["stats"][field] != block["dependency-trace"]["stats"][field]:
                        raise AssertionError(f"candidate and correct dependency baseline differ in work/budget: {field}")
    summary = summarize(trials)
    summary.update({"trial_count": len(trials), "cuts_completed": sum(trial["cuts_completed"] for trial in trials), "all_verified": all(trial["verified"] for trial in trials)})
    _write_json(arguments.output / "summary.json", summary)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
