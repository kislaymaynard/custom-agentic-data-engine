"""Offline integrity and paired-cost audit of a Sprint 3 export. No network or model needed."""

import argparse
from functools import cache
import hashlib
from itertools import permutations
import json
from pathlib import Path
from statistics import median
import tarfile

from agentic_engine.pilot_verify import identity, read_delta, require
from agentic_engine.placement import CASES, HOSTS, MIB, PLANS, PROBE, profile, schedule, select
from deploy.sprint1.inventory import compare
from experiments.placement_advisor import DIGEST, parse, request


def read(path):
    return json.loads(path.read_text())


def digest(data):
    return hashlib.sha256(data).hexdigest()


def verify_export(root, directory="cases"):
    with tarfile.open(root / "guest-source.tgz") as archive:
        for entry in (root / "build.sha256").read_text().splitlines():
            expected, filename = entry.split("  ", 1)
            require(digest(archive.extractfile(filename).read()) == expected, "source mismatch")
    expected = {}
    for line in (root / "export.sha256").read_text().splitlines():
        sha, filename = line.split("  ", 1)
        require(filename not in expected, "duplicate manifest entry")
        expected[filename] = sha
    actual = {str(p.relative_to(root)): digest(p.read_bytes())
              for p in (root / directory).rglob("*") if p.is_file()}
    require(actual == expected, "export differs from manifest")
    return len(actual)


@cache
def oracle(key):
    data = hashlib.shake_256(b"101/" + str(key).encode("ascii")).digest(1048576)
    cheap = costly = 0
    for byte in data:
        cheap += byte == 0
        if byte < 48:
            costly += byte + 1
    return digest(data), {1: cheap, 48: costly}


def validate_worker(report, boot, tasks, limit):
    require(report["boot"] == boot and report["peak"] == limit and report["rss_kib"] > 0,
            "worker identity or memory")
    require(len(report["rows"]) == len(tasks), "task count")
    for (key, bins), row in zip(tasks, report["rows"]):
        sha, values = oracle(key)
        require((row["key"], row["bins"], row["bytes"]) == (key, bins, MIB)
                and row["digest"] == sha and row["result"] == values[bins]
                and 0 < row["compute_ns"] <= row["elapsed_ns"], "bad worker evidence")


def ms(ns):
    return round(ns / 1e6, 4)


def paired(base, contender, fee):
    savings = [a - b for a, b in zip(base, contender, strict=True)]
    wins = sum(s > 0 for s in savings)
    return dict(wins=wins, paired_savings_ms=list(map(ms, savings)),
                median_ms=ms(median(savings)), range_ms=[ms(min(savings)), ms(max(savings))],
                median_one_use_net_ms=ms(median(savings) - fee), six_use_net_ms=ms(sum(savings) - fee),
                passes=wins >= 5 and sum(savings) > fee)


def analyze_case(path, decision, before, traffic, lines):
    case = path.name
    config = profile(case)
    calibration = read(path / "calibration.json")
    probes = calibration["probes"]
    for i, host in enumerate(HOSTS):
        validate_worker(probes[i], before[host]["boot"], PROBE, config["limit"][i])
    frozen = schedule(case, probes)
    require(calibration["frozen"] == frozen and frozen["memory"] == decision["memory"],
            "calibration binding")
    require(decision["request"] == request(case, frozen) and decision["digest"] == DIGEST,
            "advisor request")
    minimum = frozen["minimum"]
    model, status = select(parse(decision["response"]), decision["elapsed_ns"], minimum)
    require((model, status) == (decision["choice"], decision["status"]), "changed choice")
    groups = [[k, MIB, oracle(k)[1][bins]] for k, bins in enumerate(config["bins"])]
    times = {p: [] for p in PLANS}
    scans = {p: [] for p in PLANS}
    peak = [0, 0]
    for index, order in enumerate(permutations(PLANS)):
        for pos, plan in enumerate(order):
            trial = path / f"{index}-{pos}-{plan}"
            observed = read(trial / "timing.json")
            job = identity([case, frozen["memory"], index, pos, plan])
            elapsed = observed["elapsed_ns"]
            require(observed["job"] == job and 0 < observed["scan_ns"] < elapsed
                    and len(observed["reports"]) == 2, "wrong job or timing")
            times[plan].append(elapsed)
            scans[plan].append(observed["scan_ns"])
            lines.append(f"{trial.name} {case} {round(elapsed / 1e6, 2)}")
            for i, host in enumerate(HOSTS):
                tasks = [(k, config["bins"][k]) for k, owner in enumerate(frozen["plans"][plan]) if owner == i]
                report = observed["reports"][i]
                validate_worker(report, before[host]["boot"], tasks, config["limit"][i])
                require(sum(r["elapsed_ns"] for r in report["rows"]) < observed["scan_ns"], "scan clock")
                traffic[host] += len(tasks) * MIB
                peak[i] = max(peak[i], report["rss_kib"])
            read_delta(trial, job, groups)
    fee = calibration["probe_ns"] + calibration["planner_ns"]
    model_fee = decision["elapsed_ns"]
    require(min(calibration["probe_ns"], calibration["planner_ns"], model_fee) > 0, "missing fee")
    return dict(deterministic=minimum, model=model, model_status=status, peak_rss_kib=peak,
                calibration_ms=ms(calibration["probe_ns"]), planning_ms=ms(calibration["planner_ns"]),
                inference_ms=ms(model_fee), median_winner=min(PLANS, key=lambda p: median(times[p])),
                candidates={p: dict(shards_a=frozen["plans"][p].count(0),
                                    predicted_ms=ms(max(frozen["estimates_ns"][p])),
                                    end_to_end_ms=list(map(ms, times[p])),
                                    median_scan_ms=ms(median(scans[p])), median_ms=ms(median(times[p])))
                            for p in PLANS},
                deterministic_vs_stripe=paired(times["stripe"], times[minimum], fee),
                model_vs_stripe=paired(times["stripe"], times[model], fee + model_fee),
                model_vs_deterministic=paired(times[minimum], times[model], model_fee))


def audit(root):
    files = verify_export(root)
    cases = root / "cases"
    before = read(cases / "before.json")
    registered = read(root / "inventory.json")
    for field in ("boot", "ip", "instance"):
        require(len({b[field] for b in before.values()}) == 3
                and all(before[h][field] == registered[h][field] for h in before), "registration")
    probed, sweep = read(cases / "probed.json"), read(cases / "sweep.json")
    calibration_network = compare(before, probed)
    compare(probed, sweep)
    network = compare(sweep, read(cases / "after.json"))
    decisions = read(cases / "decisions.json")
    require(decisions == read(root / "decisions.json") and set(decisions) == set(CASES), "advisor log")
    traffic = dict.fromkeys(HOSTS, 0)
    lines = []
    results = {c: analyze_case(cases / c, decisions[c], before, traffic, lines) for c in CASES}
    require(lines == (root / "sweep.log").read_text().splitlines(), "sweep order or timing")
    require(len(list(cases.rglob("timing.json"))) == len(lines), "extra trials")
    for counts, sent in [(network, traffic),
                         (calibration_network, dict.fromkeys(HOSTS, len(CASES) * len(PROBE) * MIB))]:
        require(counts["coordinator"]["tx"] >= sum(sent.values())
                and all(counts[h]["rx"] >= sent[h] for h in HOSTS), "network counters below payload")
    passed = {k: [c for c in CASES[1:] if results[c][k]["passes"]]
              for k in ("deterministic_vs_stripe", "model_vs_stripe", "model_vs_deterministic")}
    return dict(cases=results, jobs=len(lines), files=files, payload=traffic, nic=network,
                probe_nic=calibration_network, passing_heterogeneous_cases=passed)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    result = audit(args.root)
    with args.output.open("x") as handle:
        json.dump(result, handle, indent=2, sort_keys=True)
        handle.write("\n")
    print(result["passing_heterogeneous_cases"])
