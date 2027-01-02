"""Isolate decoding from byte validation in the synthetic progressive study."""

import argparse
from dataclasses import replace
import hashlib
import importlib.metadata
import itertools
import json
from pathlib import Path
import platform
import random
import statistics
import sys
import tempfile
import time
from unittest.mock import patch

from custom_engine.delta_source import DeltaSource, UnsupportedSource
from experiments import backlog_study as study
from experiments.backlog_study import MeteredReader
from experiments.progressive_study import Progressive


SEEDS = range(3601, 3611)


class Rechecked(Progressive):
    """An exception invalidates this single-use queue reader."""

    def _verify_logs(self, history):
        for version, expected in enumerate(history.log_hashes[1:], 1):
            raw = MeteredReader._read(self, f"_delta_log/{version:020d}.json", self.max_log_bytes)
            if hashlib.sha256(raw).hexdigest() != expected:
                raise UnsupportedSource("historical log changed")

    def snapshot(self, version):
        history = self.previous
        if history is not None:
            self._verify_logs(history)
            for file in history.files:
                raw = MeteredReader._read(self, file.path, file.size)
                if len(raw) != file.size or hashlib.sha256(raw).hexdigest() != file.sha256:
                    raise UnsupportedSource("historical data changed")
        snapshot = super().snapshot(version)
        if history is not None:
            self._verify_logs(history)
        return snapshot


READERS = {"individual": MeteredReader, "progressive": Progressive, "rechecked": Rechecked}


def controls():
    results = {}
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary).resolve()
        study.fixture(root, 3600, "uniform")
        table = root / "delta"
        source = DeltaSource(table)
        zero = source.snapshot(0).cursor
        initial, first, second = [table / "_delta_log" / f"{version:020d}.json" for version in range(3)]
        old, new = [table / item.path for item in source.snapshot(2).files]
        for case, path in (("wrong-cursor", None), ("duplicate", second), ("initial", initial), ("incoming", new),
                           ("historical", old), ("missing", old), ("historical-log", first)):
            strict = DeltaSource(table)
            incremental = Rechecked(table)
            cursor = strict.changes(zero, 1).snapshot.cursor
            study.require(cursor == incremental.changes(zero, 1).snapshot.cursor, "setup cursor mismatch")
            if path is None:
                cursor = replace(cursor, cut_digest="0" * 64)
            else:
                raw = path.read_bytes()
                if case == "duplicate":
                    path.write_bytes(first.read_bytes())
                elif case == "missing":
                    path.unlink()
                elif case in ("initial", "historical-log"):
                    path.write_bytes(b" " + raw)
                else:
                    path.write_bytes(raw[:-1] + bytes([raw[-1] ^ 1]))
            results[case] = {}
            try:
                for reader in (strict, incremental):
                    try:
                        reader.changes(cursor, 2)
                    except UnsupportedSource as error:
                        results[case][type(reader).__name__] = str(error)
                    else:
                        raise AssertionError(f"{type(reader).__name__} accepted {case}")
            finally:
                if path is not None:
                    path.write_bytes(raw)
    return results


def compare(records):
    groups = []
    for shape in ("uniform", "late-spike"):
        trials = {(row["policy"], row["seed"]): row for row in records if row["shape"] == shape}
        study.require(len(trials) == len(SEEDS) * len(READERS), "missing block")
        for seed in SEEDS:
            strict = trials["individual", seed]
            tested = trials["rechecked", seed]
            for metric in ("data_bytes", "log_bytes", "data_reads", "log_reads", "limit_violations"):
                study.require(strict[metric] == tested[metric], f"unequal validation work in {metric}")
            study.require(tested["decoded_rows"] == study.VERSIONS * study.ROWS, "repeated decoding")
        for name in READERS:
            metrics = ("first_ns", "total_ns", "data_bytes", "log_bytes", "decoded_rows", "max_ratio", "limit_violations")
            medians = {metric: statistics.median(trials[name, seed][metric] for seed in SEEDS) for metric in metrics}
            pairs = [trials["rechecked", seed]["total_ns"] - trials[name, seed]["total_ns"] for seed in SEEDS]
            ratios = [trials[name, seed]["total_ns"] / trials["rechecked", seed]["total_ns"] for seed in SEEDS]
            groups.append({"shape": shape, "policy": name, "medians": medians, "rechecked_minus_policy_ns": pairs,
                           "median_paired_policy_over_rechecked": statistics.median(ratios)})
    return groups


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    output = parser.parse_args().output
    output.mkdir(parents=True, exist_ok=False)
    paths = [Path("uv.lock"), Path("pyproject.toml"), *sorted(Path("custom_engine").glob("*.py"))]
    for name in ("recheck", "progressive", "backlog"):
        paths.extend([Path(f"experiments/{name}_study.py"), Path(f"docs/{name}-study-plan.md")])
    manifest = {"created_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "python": sys.version,
                "platform": platform.platform(), "packages": {name: importlib.metadata.version(name) for name in ("pyarrow", "deltalake")},
                "sha256": {str(path): hashlib.sha256(path.read_bytes()).hexdigest() for path in paths},
                "seeds": list(SEEDS), "versions": study.VERSIONS, "rows_per_append": study.ROWS,
                "scope": "post-hoc local capture only, old bytes verified on each individual and rechecked call"}
    (output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    (output / "controls.json").write_text(json.dumps(controls(), indent=2) + "\n")
    records = []
    versions = list(range(1, study.VERSIONS + 1))
    with (output / "trials.jsonl").open("x") as log:
        for seed, shape in itertools.product(SEEDS, ("uniform", "late-spike")):
            with tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary).resolve()
                rows = study.fixture(root, seed, shape)
                table = root / "delta"
                cursors, sizes = study.reference(table, rows)
                order = list(READERS)
                random.Random(f"recheck-{seed}-{shape}").shuffle(order)
                for name in order:
                    accounting = "cached" if name == "progressive" else "individual"
                    with patch.object(study, "MeteredReader", READERS[name]):
                        result = study.trial(table, rows, cursors, sizes, versions, accounting)
                    result.update(seed=seed, shape=shape, policy=name)
                    records.append(result)
                    log.write(json.dumps(result, separators=(",", ":")) + "\n")
                    log.flush()
                print(seed, shape, len(records), "trials checked", flush=True)
    summary = {"groups": compare(records), "trials_sha256": hashlib.sha256((output / "trials.jsonl").read_bytes()).hexdigest()}
    (output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")


if __name__ == "__main__":
    main()
