"""Independently recheck paced replay files, observed timelines and persisted Delta rows."""

import argparse
from collections import Counter
import csv
import gzip
import hashlib
import json
from pathlib import Path

from experiments.weather_benchmark import dump, fingerprint, require


def timeline(detail, run, result, count):
    plan = run["plan"]
    interval = plan["interval_ns"]
    group = plan["publish_every"]
    cut, restore, fault = (plan[key] for key in ("pressure_start", "pressure_end", "failure"))
    blocks, commits, lost = detail["blocks"], detail["commits"], detail["failure"]
    require(len(blocks) == count and len(commits) == result["delta_commits"] == (count + group - 1) // group,
            "incomplete trace")
    require(lost["exit_code"] == 73 and lost["index"] == fault and lost["pid"] != lost["replacement_pid"]
            and lost["replacement_pid"] == blocks[fault]["pid"], "wrong retry process")
    require(lost["dispatch_ns"] <= lost["before_exit_ns"] <= lost["detected_ns"] <= blocks[fault]["dispatch_ns"],
            "invalid recovery timeline")
    require(lost["rows"] == blocks[fault]["rows"] and lost["peak_rss_bytes"] <= run["reader_credit_bytes"],
            "invalid lost attempt")
    require(result["input_bytes"] == count * run["block_bytes"]
            and result["bytes_with_retry"] == (count + 1) * run["block_bytes"], "bad byte accounting")
    prior_dispatch = prior_append = 0
    backlog = []
    for i, row in enumerate(blocks):
        dispatched = lost["dispatch_ns"] if i == fault else row["dispatch_ns"]
        readers = 1 if cut <= i < restore else plan["readers"]
        require(row["index"] == i and row["readers"] == readers and row["scheduled_ns"] == i * interval,
                "incorrect order, credits or clock")
        require(row["peak_rss_bytes"] <= run["reader_credit_bytes"], "reader peak above reservation")
        require(i * interval <= dispatched <= row["dispatch_ns"] <= row["received_ns"]
                <= row["append_ns"] <= row["published_ns"] <= result["elapsed_ns"], "invalid timeline")
        require(prior_dispatch <= dispatched and prior_append <= row["append_ns"], "non-monotone progress")
        if i >= 2 * readers:
            require(dispatched >= blocks[i - 2 * readers]["append_ns"], "unbounded resequencing")
        if i >= fault:
            require(row["pid"] != lost["pid"], "dead worker returned a result")
        commit = commits[i // group]
        require(commit["end_exclusive"] == min(count, (i // group + 1) * group)
                and row["published_ns"] == commit["published_ns"], "incorrect commit boundary")
        backlog.append(min(count, 1 + dispatched // interval) - i)
        prior_dispatch, prior_append = dispatched, row["append_ns"]
    for index in (cut, restore, fault):
        dispatch = lost["dispatch_ns"] if index == fault else blocks[index]["dispatch_ns"]
        require(blocks[index - 1]["published_ns"] <= dispatch, "overlapping phases")
    require(len({row["pid"] for row in blocks[cut:restore]}) == 1, "multiple pressure workers")
    first = next((i for i in range(restore, count - group + 1)
                  if all(b["dispatch_ns"] - b["scheduled_ns"] <= interval for b in blocks[i:i + group])), None)
    require(result["recovery_block"] == first, "wrong catch-up estimate")
    require(sum(row["rows"] for row in blocks) == result["records"], "wrong row total")
    return {
        "max_waiting_blocks_before_first_dispatch": max(backlog),
        "max_waiting_bytes_before_first_dispatch": max(backlog) * run["block_bytes"],
        "max_waiting_at_block": backlog.index(max(backlog)),
        "pressure_phase_seconds": (blocks[restore - 1]["published_ns"] - blocks[cut - 1]["published_ns"]) / 1e9,
        "active_reader_pids": len({row["pid"] for row in blocks} | {lost["pid"]}),
        "first_recovered_block": first, "recovered_before_fault": first is not None and first + group <= fault,
        "verified_blocks": count, "verified_commits": len(commits),
        "lost_pid": lost["pid"], "replacement_pid": lost["replacement_pid"], "worker_exit": lost["exit_code"],
    }


def verify(inputs, local, metrics):
    from deltalake import DeltaTable

    run = json.loads((metrics / "run.json").read_text())
    replay = json.loads((metrics / "replay.json").read_text())
    base = json.loads((metrics / "inputs.json").read_text())
    for path, digest in {**run["sha256"], **base["code"]}.items():
        require(fingerprint(Path(path)) == digest, f"changed source {path}")
    require(fingerprint(Path("experiments/prepare_replay.py")) == replay["generator_sha256"], "wrong generator")
    require(fingerprint(metrics / "inputs.json") == replay["base_manifest_sha256"], "wrong base")
    require(fingerprint(metrics / "reference.tsv") == base["files"]["reference.tsv"]["sha256"], "wrong reference")
    for name in ("inputs.json", "reference.tsv", "replay.json"):
        require(fingerprint(inputs / name) == fingerprint(metrics / name), "copied metadata differs")
    reference = {}
    totals = Counter()
    with (metrics / "reference.tsv").open() as source:
        for index, name, *fields in csv.reader(source, delimiter="\t"):
            key = int(index), name
            require(key not in reference, "duplicate reference key")
            reference[key] = tuple(map(int, fields))
            totals.update(dict(zip(["records", "missing", "flagged", "accepted"], reference[key][:-1], strict=True)))
    cycles = replay["cycles"]
    base_blocks = len(base["raw_block_sha256"])
    count = cycles * base_blocks
    counts = {name: value * cycles for name, value in totals.items()}
    require(counts["records"] == base["rows"] * cycles, "invalid reference count")
    require(counts["missing"] + counts["flagged"] + counts["accepted"] == 31 * counts["records"], "slot mismatch")
    require(run["sequence"] == ["json", "txt"], "missing format")
    reports = {}
    digests = set()
    for kind in run["sequence"]:
        path = inputs / f"weather.{kind}"
        info = replay["files"][path.name]
        require(path.stat().st_size == info["bytes"] == count * run["block_bytes"], "bad file size")
        print("Rechecking", path.name, info["bytes"], "bytes", flush=True)
        require(fingerprint(path) == info["sha256"], "changed replay file")
        result = json.loads((metrics / kind / "result.json").read_text())
        require(result["format"] == kind and result["checks"]["counts"] == counts, "wrong totals")
        with gzip.open(metrics / kind / "timings.json.gz", "rt") as file:
            detail = json.load(file)
        trace = timeline(detail, run, result, count)
        reader = DeltaTable(str((local / kind / "engine" / "delta").resolve()))
        require(reader.version() == result["delta_commits"], "wrong Delta version")
        rows = sorted(reader.to_pyarrow_table().to_pylist(), key=lambda row: row["seq"])
        require(len(rows) == len(reference) * cycles == result["checks"]["summaries"], "missing summaries")
        seen = set()
        for seq, row in enumerate(rows):
            block, element, n, missing, flagged, accepted, digest = json.loads(row["payload"])
            require(row["seq"] == seq and row["scheduled_ns"] == 0 and (block, element) not in seen,
                    "missing sequence or duplicate key")
            require(row["key"].to_bytes(4, "big").decode("ascii") == element and 0 <= block < count,
                    "wrong summary key")
            original = block % base_blocks
            require(base["raw_block_sha256"][original] == digest and
                    reference[original, element] == (n, missing, flagged, accepted, row["value"]), "wrong result")
            seen.add((block, element))
        canonical = hashlib.sha256(json.dumps(rows, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        require(canonical == result["checks"]["output_sha256"], "changed logical output")
        digests.add(canonical)
        reports[kind] = {**trace, "input_sha256": info["sha256"], "verified_summaries": len(rows)}
        print(kind, "verified", len(rows), "summaries", flush=True)
    require(len(digests) == 1, "formats differ")
    return {"formats": reports, "output_sha256": digests.pop(), "counts_per_format": counts,
            "auditor_sha256": fingerprint(Path(__file__))}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inputs", type=Path, required=True)
    parser.add_argument("--local", type=Path, required=True)
    parser.add_argument("--metrics", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    dump(args.output, verify(args.inputs, args.local, args.metrics))
