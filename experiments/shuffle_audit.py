"""Reconstruct every shuffle stream from the saved plans and verify the exported results."""

import argparse
import hashlib
from pathlib import Path

from agentic_engine.pilot_verify import check_directory, require
from experiments.shuffle_study import DESIGN, measure, read, save, schedule


def audit(root):
    inventory = read(root / "inventory.json")
    reverse = (root / "cases-repeat").is_dir()
    cases = "cases-repeat" if reverse else "cases"
    observed_schedule = list(schedule(reverse))
    if reverse:
        require(read(root / cases / "order.json") == [case[0] for case in observed_schedule], "wrong order")
    hashes = {}
    for line in (root / "export.sha256").read_text().splitlines():
        digest, filename = line.split("  ", 1)
        name = Path(filename)
        require(filename not in hashes and name.parts[0] == cases and ".." not in name.parts,
                "invalid export path")
        hashes[filename] = digest
    actual = {str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest()
              for p in (root / cases).rglob("*") if p.is_file()}
    require(actual == hashes, "export changed")
    require(set(p.name for p in (root / cases).iterdir() if p.is_dir()) == {args[0] for args in observed_schedule},
            "missing or unexpected case")
    rows = {}
    previous = 0
    for spec in observed_schedule:
        label = spec[0]
        folder = root / cases / label
        history = read(folder / "job/report.json")["history"]
        require(len(history) == 1 and previous < history[0]["issued_ns"] < history[0]["closed_ns"],
                "trial order or epoch changed")
        previous = history[0]["closed_ns"]
        row = measure(folder, *spec)
        require(row == read(folder / "metrics.json"), "guest metrics disagree")
        before = read(folder / "before.json")
        for host, metadata in inventory.items():
            require(all(metadata[field] == before[host][field] for field in ("instance", "ip", "interface", "boot")),
                    "unmatched VM inventory")
        result = check_directory(folder / "job", before)
        require(result["verified_rows"] * 256 == row["input_bytes"] and result["groups"] == 64,
                "independent readback mismatch")
        rows[label] = row
        print(label, "verified", row["payload_bytes"], flush=True)
    checks = {}
    for profile, *_ in DESIGN:
        key, stripe, adaptive = (rows[f"{profile}-{p}"] for p in ("key", "stripe", "adaptive"))
        for metric in ("source", "output", "payload_bytes"):
            require(key[metric] == stripe[metric] == adaptive[metric], "comparison mismatch")
        gain = (key["busy_share"] - adaptive["busy_share"]) * 100
        checks[profile] = {"improvement_pp": gain,
                           "balance_pass": gain >= {"uniform": -2, "hot": 20, "shift": 20, "heldout": 10}[profile],
                           "merge_pass": adaptive["reducer_key_pairs"] < stripe["reducer_key_pairs"]}
    return dict(exported_files=len(hashes), checks=checks, rows=rows, host_count=1, vm_count=3,
                measured_payload_bytes=sum(r["payload_bytes"] for label, r in rows.items() if label != "smoke"))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    save(args.output, audit(args.root))
