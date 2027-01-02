"""Audit the archived single-host NOAA runs and count hypothetical routed items."""

import argparse
from collections import Counter
import csv
import gzip
import json
from pathlib import Path
from zlib import crc32

from experiments.audit_replay import timeline
from experiments.weather_benchmark import dump, fingerprint, require


ARCHIVE = Path("artifacts/empirical/weather-100gb-01")
SNAPSHOT = ARCHIVE.parent / "final-source-snapshot-09.json"
PLAN = Path("docs/scale-audit-plan.md")
KINDS = ("json", "txt")


def histogram(lines, blocks, rows_per_block):
    pairs = {}
    counts = [0] * blocks
    for block, key, records, missing, flagged, accepted, total in csv.reader(lines, delimiter="\t"):
        i, n = int(block), int(records)
        require(0 <= i < blocks and n > 0 and len(key) == 4 and key.isascii(), "bad reference")
        require((i, key) not in pairs, "duplicate reference pair")
        pairs[i, key] = n
        counts[i] += n
    require(counts == [rows_per_block] * blocks, "incomplete reference")
    return pairs


def routing(pairs, workers):
    """Counting model only. No sockets, timing or bytes estimated."""
    require(workers > 0 and pairs, "empty routing problem")
    rows = [0] * workers
    partials = [0] * workers
    remote_rows = remote_partials = 0
    for (block, key), count in pairs.items():
        owner = crc32(key.encode("ascii")) % workers
        rows[owner] += count
        partials[owner] += 1
        if owner != block % workers:
            remote_rows += count
            remote_partials += 1
    require(sum(rows) == sum(pairs.values()) and sum(partials) == len(pairs), "routing loss")
    return {
        "workers": workers, "rows_by_reducer": rows, "partials_by_reducer": partials,
        "remote_rows": remote_rows, "remote_partials": remote_partials,
        "largest_row_share": max(rows) / sum(rows),
    }


def audit():
    pinned = json.loads(SNAPSHOT.read_text())["external_evidence_sha256"]
    files = ["inputs.json", "reference.tsv", "run.json", "replay.json", "audit.json"]
    files += [f"{k}/{name}" for k in KINDS for name in ("result.json", "timings.json.gz")]
    hashes = {str(ARCHIVE / f): fingerprint(ARCHIVE / f) for f in files}
    for path, digest in hashes.items():
        require(pinned[path] == digest, f"changed archive {path}")

    base, run, replay, checked = (json.loads((ARCHIVE / f"{name}.json").read_text())
                                  for name in ("inputs", "run", "replay", "audit"))
    require(replay["base_manifest_sha256"] == hashes[str(ARCHIVE / "inputs.json")], "wrong base")
    require(base["files"]["reference.tsv"]["sha256"] == hashes[str(ARCHIVE / "reference.tsv")],
            "wrong reference")
    blocks, cycles = len(base["raw_block_sha256"]), replay["cycles"]
    size, interval = run["block_bytes"], run["plan"]["interval_ns"]
    require(blocks * base["block_rows"] == base["rows"]
            and base["block_rows"] * base["row_bytes"] == size, "invalid geometry")
    with (ARCHIVE / "reference.tsv").open() as source:
        pairs = histogram(source, blocks, base["block_rows"])
    totals = Counter()
    for (_, key), count in pairs.items():
        totals[key] += count
    hottest, frequency = totals.most_common(1)[0]
    results = {}
    for kind in KINDS:
        result = json.loads((ARCHIVE / kind / "result.json").read_text())
        with gzip.open(ARCHIVE / kind / "timings.json.gz") as file:
            trace = json.load(file)
        previous = checked["formats"][kind]
        verified = timeline(trace, run, result, blocks * cycles)
        require(all(previous[k] == v for k, v in verified.items()), "audit disagreement")
        name = f"weather.{kind}"
        require(base["files"][name]["bytes"] == blocks * size
                and replay["files"][name]["bytes"] == result["input_bytes"] == blocks * cycles * size
                and replay["files"][name]["sha256"] == previous["input_sha256"]
                and result["records"] == sum(totals.values()) * cycles
                and previous["verified_summaries"] == len(pairs) * cycles
                and checked["output_sha256"] == result["checks"]["output_sha256"], "replay mismatch")
        times = sorted(b["published_ns"] - b["scheduled_ns"] for b in trace["blocks"])
        p99 = times[(99 * len(times) - 1) // 100] / 1e6
        require(p99 == result["all"]["release_to_publish_ms"]["p99"], "wrong p99")
        results[kind] = {
            "logical_input_bytes": result["input_bytes"],
            "retry_bytes": result["bytes_with_retry"] - result["input_bytes"],
            "elapsed_ns": result["elapsed_ns"],
            "logical_MB_per_s": result["input_bytes"] * 1000 / result["elapsed_ns"],
            "scheduled_to_commit_p99_ms": p99, "blocks_over_one_second": sum(t > 10**9 for t in times),
            "engine_accounted_write_bytes": result["engine"]["bytes_written"],
            "max_configured_readers": max(b["readers"] for b in trace["blocks"]),
            "reader_processes_over_run": verified["active_reader_pids"],
            "data_commits": verified["verified_commits"], "summary_rows": previous["verified_summaries"],
        }
    return {
        "inputs_sha256": hashes,
        "analysis_sha256": {str(p): fingerprint(p) for p in (PLAN, SNAPSHOT, Path("experiments/scale_audit.py"),
                                                             Path("experiments/audit_replay.py"))},
        "scope": "archived single-host replay, no new input scan or distributed trial",
        "observed_hosts_per_run": 1, "interhost_shuffle_bytes": None,
        "distributed_capacity_B_per_s": None, "petabyte_claim_supported": False,
        "base_sample": {"rows": base["rows"], "blocks": blocks, "framed_bytes_per_format": blocks * size,
                        "distinct_block_hashes": len(set(base["raw_block_sha256"])),
                        "element_keys": len(totals), "block_key_pairs": len(pairs), "hottest_key": hottest,
                        "hottest_rows": frequency, "hottest_share": frequency / base["rows"]},
        "replay_cycles_per_format": cycles, "offered_MB_per_s": size * 1000 / interval,
        "archived_replays": results,
        "hypothetical_routing_one_base_sample": [routing(pairs, n) for n in (1, 2, 4, 8, 16)],
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    report = audit()
    args.output.mkdir(parents=True, exist_ok=False)
    dump(args.output / "results.json", report)
