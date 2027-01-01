"""Post-hoc comparison on fixed append-only synthetic queues, never an ingestion API."""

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

from custom_engine.delta_source import DeltaSnapshot, DeltaSource, UnsupportedSource
from experiments import backlog_study as study


SEEDS = range(2601, 2611)
MODES = (*study.POLICIES, "progressive")


class Progressive(study.MeteredReader):
    """Apply the existing two-version parser to v0 and each successive append."""

    def __init__(self, root, cache=False):
        super().__init__(root, False)
        self.previous = None
        self.append_number = 0
        self.source_sizes = {}
        self.paths = set()

    def _read(self, relative, limit):
        if relative == "_delta_log/00000000000000000001.json":
            relative = f"_delta_log/{self.append_number:020d}.json"
        raw = super()._read(relative, limit)
        self.source_sizes[relative] = len(raw)
        if sum(self.source_sizes.values()) > self.max_bytes:
            raise UnsupportedSource("combined byte cap")
        return raw

    def snapshot(self, version):
        if type(version) is not int or version != self.append_number + 1 or version >= self.max_versions:
            raise UnsupportedSource("expected the next append within the fixture")
        self.append_number = version
        pair = super().snapshot(1)
        if len(pair.files) != 1 or pair.files[0].version != 1:
            raise UnsupportedSource("expected empty initial commit and one addition")
        if self.previous is None:
            self.previous = pair.prefix(0)
        if pair.prefix(0).cursor != self.previous.prefix(0).cursor:
            raise UnsupportedSource("initial history changed")
        added = replace(pair.files[0], version=version)
        if added.path in self.paths:
            raise UnsupportedSource("duplicate path across versions")
        if len(self.paths) >= self.max_files or self.decoded_rows > self.max_rows:
            raise UnsupportedSource("combined file or row cap")
        self.paths.add(added.path)
        self.previous = DeltaSnapshot(pair.table_id, version, self.previous.log_hashes + pair.log_hashes[1:],
                                      self.previous.files + (added,))
        return self.previous

    def changes(self, after, until):
        if self.previous is not None and self.previous.cursor != after:
            raise UnsupportedSource("wrong retained predecessor")
        return super().changes(after, until)


def controls():
    results = {}
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary).resolve()
        study.fixture(root, 2600, "uniform")
        table = root / "delta"
        source = DeltaSource(table)
        zero = source.snapshot(0).cursor
        expected = source.snapshot(2)
        initial, first, second = [table / "_delta_log" / f"{version:020d}.json" for version in range(3)]
        old_data, new_data = [table / item.path for item in expected.files]
        for case, path in (("wrong-cursor", None), ("duplicate-path", second), ("initial-change", initial),
                           ("incoming-damage", new_data), ("historical-damage", old_data)):
            reader = Progressive(table)
            cursor = reader.changes(zero, 1).snapshot.cursor
            if path is None:
                cursor = replace(cursor, cut_digest="0" * 64)
            else:
                raw = path.read_bytes()
                if case == "duplicate-path":
                    path.write_bytes(first.read_bytes())
                elif case == "initial-change":
                    path.write_bytes(b" " + raw)
                else:
                    path.write_bytes(raw[:-1] + bytes([raw[-1] ^ 1]))
            try:
                result = reader.changes(cursor, 2)
            except UnsupportedSource as error:
                study.require(case != "historical-damage", "unexpected sensitivity outcome")
                results[case] = str(error)
            else:
                study.require(case == "historical-damage" and result.snapshot == expected, "unexpected acceptance")
                try:
                    source.changes(cursor, 2)
                except UnsupportedSource as error:
                    results[case] = {"progressive": "served cached history", "strict": str(error)}
                else:
                    raise AssertionError("strict history check failed")
            finally:
                if path is not None:
                    path.write_bytes(raw)
    return results


def summarize(records):
    summary = []
    for shape in ("uniform", "late-spike"):
        selected = [row for row in records if row["shape"] == shape]
        progressive = {row["seed"]: row for row in selected if row["policy"] == "progressive"}
        for policy in MODES:
            baseline = [row for row in selected if row["policy"] == policy]
            study.require([row["seed"] for row in baseline] == list(SEEDS), "incomplete trial block")
            fields = ("first_ns", "total_ns", "data_bytes", "log_bytes", "data_reads", "decoded_rows", "max_ratio", "limit_violations")
            paired = {name: [progressive[row["seed"]][name] - row[name] for row in baseline] for name in fields}
            summary.append({"shape": shape, "policy": policy, "progressive_minus_policy_by_seed": paired,
                            "medians": {name: statistics.median(row[name] for row in baseline) for name in fields}})
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    output = parser.parse_args().output
    output.mkdir(parents=True, exist_ok=False)
    paths = [Path("experiments/progressive_study.py"), Path("experiments/backlog_study.py"), Path("uv.lock"),
             Path("docs/progressive-study-plan.md"), Path("docs/backlog-study-plan.md"), Path("pyproject.toml"),
             *sorted(Path("custom_engine").glob("*.py"))]
    manifest = {"created_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "python": sys.version,
                "platform": platform.platform(), "packages": {name: importlib.metadata.version(name) for name in ("pyarrow", "deltalake")},
                "sha256": {str(path): hashlib.sha256(path.read_bytes()).hexdigest() for path in paths},
                "seeds": list(SEEDS), "versions": study.VERSIONS, "rows_per_append": study.ROWS,
                "scope": "follow-up only, immutable fixture, progressive retains prior decoded files without rechecking them"}
    (output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    checks = controls()
    (output / "controls.json").write_text(json.dumps(checks, indent=2) + "\n")
    records = []
    versions = list(range(1, study.VERSIONS + 1))
    with (output / "trials.jsonl").open("x") as log:
        for seed, shape in itertools.product(SEEDS, ("uniform", "late-spike")):
            with tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary).resolve()
                rows = study.fixture(root, seed, shape)
                table = root / "delta"
                cursors, sizes = study.reference(table, rows)
                order = list(MODES)
                random.Random(f"followup-{seed}-{shape}").shuffle(order)
                for policy in order:
                    if policy == "progressive":
                        with patch.object(study, "MeteredReader", Progressive):
                            result = study.trial(table, rows, cursors, sizes, versions, "cached")
                        result["policy"] = policy
                        study.require(result["decoded_rows"] == len(rows) and result["data_reads"] == len(versions),
                                      "expected a single pass")
                    else:
                        result = study.trial(table, rows, cursors, sizes, versions, policy)
                    result.update(seed=seed, shape=shape)
                    records.append(result)
                    log.write(json.dumps(result, separators=(",", ":")) + "\n")
                    log.flush()
                print(seed, shape, len(records), "trials checked", flush=True)
    summary = {"groups": summarize(records), "trials_sha256": hashlib.sha256((output / "trials.jsonl").read_bytes()).hexdigest()}
    (output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")


if __name__ == "__main__":
    main()
