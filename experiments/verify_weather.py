"""Audit saved Delta summaries by decoding the output independently of the writer."""

import argparse
from collections import Counter
import csv
import hashlib
import json
from pathlib import Path
import statistics

from deltalake import DeltaTable

from experiments.prepare_weather import fingerprint


def verify(source, local, metrics):
    inputs = json.loads((metrics / "inputs.json").read_text())
    runs = json.loads((metrics / "run.json").read_text())
    summary = json.loads((metrics / "summary.json").read_text())
    for path, digest in {**inputs["code"], **runs["sha256"]}.items():
        if fingerprint(Path(path)) != digest:
            raise ValueError(f"research code changed: {path}")
    for filename, metadata in inputs["files"].items():
        if fingerprint(source / filename) != metadata["sha256"]:
            raise ValueError(f"changed input: {filename}")
    expected = {}
    counts = Counter()
    with (source / "reference.tsv").open() as raw:
        for fields in csv.reader(raw, delimiter="\t"):
            key = int(fields[0]), fields[1]
            if key in expected:
                raise ValueError("duplicate reference key")
            expected[key] = tuple(map(int, fields[2:]))
            counts.update(dict(zip(("records", "missing", "flagged", "accepted"), expected[key][:4], strict=True)))
    if counts["records"] != inputs["rows"] or sum(counts[field] for field in ("missing", "flagged", "accepted")) != 31 * inputs["rows"]:
        raise ValueError("slot accounting mismatch")
    trials = []
    for position, spec in enumerate(runs["sequence"].split(","), 1):
        name = f"{position:02}-" + spec.replace(":", "-")
        result = json.loads((metrics / name / "result.json").read_text())
        details = json.loads((metrics / name / "timings.json").read_text())
        blocks = details["blocks"]
        if [block["index"] for block in blocks] != list(range(len(inputs["raw_block_sha256"]))):
            raise ValueError("incorrect block order")
        if sum(block["rows"] for block in blocks) != inputs["rows"] or result["input_bytes"] != inputs["rows"] * inputs["row_bytes"]:
            raise ValueError("input accounting mismatch")
        if result["observed_workers"] != len({item["pid"] for item in blocks}):
            raise ValueError("worker accounting mismatch")
        if result["checks"]["output_sha256"] != summary["output_sha256"]:
            raise ValueError("inconsistent output digest")
        reader = DeltaTable(str((local / name / "delta").resolve()))
        if reader.version() != len(details["publications"]) or reader.version() != result["delta_commits"]:
            raise ValueError("Delta commit count differs")
        actual = {}
        rows = sorted(reader.to_pyarrow_table().to_pylist(), key=lambda row: row["seq"])
        for seq, row in enumerate(rows):
            block, element, count, missing, flagged, accepted, digest = json.loads(row["payload"])
            if row["seq"] != seq or row["scheduled_ns"] != 0 or row["key"].to_bytes(4, "big").decode("ascii") != element:
                raise ValueError("incorrect summary identity")
            if (block, element) in actual or inputs["raw_block_sha256"][block] != digest:
                raise ValueError("duplicate or mismatched source block")
            actual[block, element] = (count, missing, flagged, accepted, row["value"])
        encoded = json.dumps(rows, sort_keys=True, separators=(",", ":")).encode()
        if actual != expected or hashlib.sha256(encoded).hexdigest() != summary["output_sha256"]:
            raise ValueError("persisted output differs from reference")
        trials.append({"trial": name, "verified_summaries": len(rows), "blocks": len(blocks),
                       "peak_worker_mib": max(result["worker_peak_rss_bytes"].values()) / 2**20,
                       "publish_median_ms": statistics.median(item["publish_ns"] for item in details["publications"]) / 1e6})
    if len(trials) != summary["verified_runs"]:
        raise ValueError("missing trial")
    return {"per_scan": counts, "elements": len({element for _, element in expected}), "trials": trials,
            "output_sha256": summary["output_sha256"], "verifier_sha256": fingerprint(Path(__file__)),
            "scope": "post-run source fingerprints, complete Delta summary fields and group counts vs separate raw-record reference"}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inputs", required=True, type=Path)
    parser.add_argument("--local", required=True, type=Path)
    parser.add_argument("--metrics", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    options = parser.parse_args()
    report = verify(options.inputs, options.local, options.metrics)
    with options.output.open("x") as output:
        json.dump(report, output, indent=2, sort_keys=True)
        output.write("\n")
    print(json.dumps(report))
