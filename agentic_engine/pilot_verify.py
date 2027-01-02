"""Independent reference calculation and readback for the bounded exchange pilot."""

import argparse
from collections import defaultdict
import hashlib
import ipaddress
import json
from pathlib import Path
import re
import sqlite3
from contextlib import closing


def require(condition, message):
    if not condition:
        raise ValueError(message)


def encode(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def identity(plan):
    return hashlib.sha256(encode(plan)).hexdigest()


def reference(begin, end, seed):
    """Independent integer arithmetic and encoding, no worker or engine imports."""
    buckets = defaultdict(int)
    counts = defaultdict(int)
    digest = hashlib.sha256()
    buf = bytearray()
    k = (seed + 17 * begin) & 63
    for n in range(begin + 1, end + 1):
        value = seed - n if n % 3 == 1 else seed + n
        buf.extend(k.to_bytes(8, "big"))
        buf.extend(value.to_bytes(8, "big", signed=True))
        if len(buf) == 65536:
            digest.update(buf)
            buf.clear()
        buckets[k] += value
        counts[k] += 1
        k = (k + 17) & 63
    digest.update(buf)
    return digest.hexdigest(), {key: (counts[key], value) for key, value in buckets.items()}


def verify(plan, epoch, registrations, results):
    """Rebuild each split and each cross-worker frame before allowing publication."""
    job = identity(plan)
    n = len(registrations)
    require(n in (1, 2) and len(results) == n, "incomplete assignment")
    require(type(epoch) is int and epoch >= 1, "invalid epoch")
    owners = [item["session"] for item in registrations]
    require(len(set(owners)) == n and all(re.fullmatch("[a-f0-9]{32}", s) for s in owners),
            "invalid or duplicate session")
    require(all(r["boot"] and type(r["pid"]) is int and r["pid"] > 0 for r in registrations),
            "incomplete registration")
    if plan["operator"] == "row-shuffle-v1":
        from agentic_engine.shuffle_verify import verify_shuffle
        return verify_shuffle(plan, job, epoch, owners, results)
    count = plan["bytes"] // 16
    require(type(plan["bytes"]) is int and 4096 <= plan["bytes"] <= 1_000_000_000
            and plan["bytes"] % 32 == 0 and type(plan["seed"]) is int and 0 <= plan["seed"] < 2**31
            and plan["operator"] == "integer-pairs-v1", "invalid workload")
    partials = []
    for slot, item in enumerate(results):
        begin, end = count * slot // n, count * (slot + 1) // n
        expected = dict(job=job, slot=slot, epoch=epoch, start=begin, end=end, session=owners[slot])
        require(encode({k: item[k] for k in expected}) == encode(expected), "wrong assignment or stale epoch")
        checksum, partial = reference(begin, end, plan["seed"])
        require(item["input_sha256"] == checksum, "source digest mismatch")
        partials.append(partial)

    if n == 1:
        require(results[0]["exchange"] is None, "unexpected transfer")
    else:
        for src in (0, 1):
            dest = 1 - src
            frame = {"job": job, "epoch": epoch, "owners": owners, "from": src, "to": dest,
                     "groups": [[k, *partials[src][k]] for k in range(dest, 64, 2)]}
            data = encode(frame) + b"\n"
            receipt = {"from": src, "to": dest, "bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()}
            sent, received = results[src]["exchange"], results[dest]["exchange"]
            require(encode(sent["sent"]) == encode(receipt) == encode(received["received"]),
                    "exchange evidence mismatch")
            require(sent["local_ip"] == received["peer_ip"], "unmatched exchange endpoint")

    groups = [[key, sum(p[key][0] for p in partials), sum(p[key][1] for p in partials)]
              for key in range(64)]
    for slot, result in enumerate(results):
        require(encode(result["groups"]) == encode(groups[slot::n]), "wrong reducer output")
    return groups


def host_gate(report, inventory):
    """Minimum corroboration for three distinct VMs. Physical separation needs extra evidence."""
    require(report["transport"] == "ssh" and len(report["registrations"]) == 2, "requires two SSH workers")
    hosts = ["coordinator"] + [r["host"] for r in report["registrations"]]
    require(len(set(hosts)) == 3 and set(hosts) == set(inventory), "wrong inventory")
    boots = [report["coordinator_boot"]] + [r["boot"] for r in report["registrations"]]
    require(len(set(boots)) == 3 and all(boot and inventory[h]["boot"] == boot
                                       for h, boot in zip(hosts, boots, strict=True)), "boot IDs disagree")
    ids = [inventory[h]["instance"] for h in hosts]
    require(all(ids) and len(set(ids)) == 3, "distinct instance records required")
    ips = [ipaddress.ip_address(inventory[h]["ip"]) for h in hosts]
    require(len(set(ips)) == 3 and all(ip.is_private and not ip.is_loopback and not ip.is_unspecified
                                      for ip in ips), "distinct private addresses required")
    for slot, result in enumerate(report["results"]):
        require(result["exchange"]["local_ip"] == str(ips[slot + 1]), "unmatched instance address")


def read_delta(root, job, groups):
    from deltalake import DeltaTable
    from pyarrow.parquet import ParquetFile

    directory = (root / "sink/delta").resolve()
    table = DeltaTable(str(directory))
    require(table.version() == 1, "expected exactly one data commit")
    files = table.file_uris()
    require(len(files) == 1 and Path(files[0]).resolve().parent == directory, "wrong active files")
    # This sink contract has one local file and no deletion vectors. Keep the tiny
    # read synchronous so Arrow cannot outlive the standalone verifier process.
    with ParquetFile(files[0]) as parquet:
        rows = sorted(parquet.read(use_threads=False).to_pylist(), key=lambda r: r["seq"])
    expected = [dict(seq=i, key=k, value=value, scheduled_ns=0,
                     payload=encode({"job": job, "count": count}).decode())
                for i, (k, count, value) in enumerate(groups)]
    require(rows == expected, "published Delta rows differ from the reference")


def check_directory(root, inventory=None):
    report = json.loads((root / "report.json").read_text())
    plan = json.loads((root / "plan.json").read_text())
    require(report["job"] == identity(plan), "changed input contract")
    require(report["transport"] == plan["transport"] and report["coordinator_boot"] == plan["coordinator_boot"]
            and report["delta_version"] == 1, "contradictory report")
    history = report["history"]
    require(history and [a["epoch"] for a in history] == list(range(1, len(history) + 1))
            and all(a["state"] in {"worker_lost", "timeout", "reassigned", "coordinator_reopened"}
                    for a in history[:-1]), "unexpected lease history")
    final = history[-1]
    require(final["epoch"] == report["epoch"] and final["state"] == "committed"
            and final["issued_ns"] <= final["closed_ns"] < final["deadline_ns"]
            and final["registrations"] == report["registrations"], "unfenced decision")
    require(all(a["deadline_ns"] - a["issued_ns"] == plan["lease_seconds"] * 10**9 for a in history),
            "lease duration mismatch")
    uri = (root / "authority.sqlite").resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        db.row_factory = sqlite3.Row
        journal = db.execute("SELECT binding,decision FROM job").fetchall()
        require(len(journal) == 1 and journal[0]["binding"] == report["job"], "wrong authority")
        sealed = {k: report[k] for k in ("job", "epoch", "registrations", "results", "groups")}
        require(journal[0]["decision"] == encode(sealed), "report differs from committed decision")
        leases = [dict(r) for r in db.execute("SELECT * FROM leases ORDER BY epoch")]
        for lease in leases:
            lease["registrations"] = json.loads(lease["registrations"])
        require(encode(leases) == encode(history), "report differs from recorded leases")
    expected_hosts = plan["hosts"] or ["localhost"] * plan["workers"]
    require([r["host"] for r in history[0]["registrations"]] == expected_hosts
            and all(r["host"] in expected_hosts for r in report["registrations"]), "wrong workers")
    if len(report["results"]) == 2:
        require(report["results"][0]["exchange"]["local_ip"] == plan["address"], "wrong listener")
    groups = verify(plan, report["epoch"], report["registrations"], report["results"])
    require(encode(report["groups"]) == encode(groups), "changed final groups")
    read_delta(root, report["job"], groups)
    if inventory is not None:
        host_gate(report, inventory)
    return {"job": report["job"], "epoch": report["epoch"], "verified_rows": sum(g[1] for g in groups),
            "groups": len(groups), "inventory_matched": inventory is not None}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--inventory", type=Path)
    args = parser.parse_args()
    inventory = json.loads(args.inventory.read_text()) if args.inventory else None
    print(json.dumps(check_directory(args.root, inventory), sort_keys=True))
